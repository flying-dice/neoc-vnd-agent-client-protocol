//! The connection under `agent_client_protocol`: the SDK's v1 client running over the script's own `read` and `write`
//! functions.
//!
//! **Why it blocks.** A native module is built without mlua's `async` and `send` (module mode refuses both), so a call
//! cannot yield the script's coroutine, and a script's function is never called from another thread. The SDK's
//! connection is async, so it runs on a **current-thread Tokio runtime this connection owns**, and that runtime runs
//! only inside a call, on the calling thread. A call is a pump:
//!
//! 1. run the SDK until it has nothing left to do without input (it is *settled*: three rounds of the runtime in which
//!    neither the transport's incoming stream nor its outgoing sink moved);
//! 2. give the script's `write` every line the SDK produced;
//! 3. if the call's answer is there, return it;
//! 4. otherwise the agent owes the call something: call the script's `read` (it may wait as long as it likes) and hand
//!    the line to the SDK, then start again.
//!
//! So the script's functions are called from the calling thread, one at a time, never inside the runtime, and never
//! with a runtime or a borrow of the connection held across the call a script could re-enter. A script's `read` or
//! `write` may call `close()` on the connection (that is how a script bounds a wait), and nothing else on it.
//!
//! The SDK's connection advances only while a call is in progress: between calls nothing is read from the agent or
//! written to it.

use std::cell::{Cell, RefCell};
use std::collections::HashMap;
use std::future::{Future, poll_fn};
use std::pin::pin;
use std::rc::Rc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::task::Poll;

use acp::v1::{ActiveSession, ConnectionTo, SessionMessage, schema};
use acp::{Agent, Client, Dispatch, Lines};
use neoc_module::mlua::Function;
use neoc_module::mlua_ir::ir::{Field, Ty, TypeBody};
use neoc_module::mlua_ir::{Registry, Shape};
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::{Value, json};
use tokio::runtime::{Builder, Runtime};
use tokio::sync::{mpsc, oneshot};

use crate::Data;
use crate::api::{
    AcpError, ContentBlock, Implementation, InitializeRequest, InitializeResponse,
    LoadSessionRequest, LoadSessionResponse, NewSessionRequest, NewSessionResponse,
    PermissionOption, PermissionOutcome, SessionMessage as Message, SessionModeState,
    SessionUpdate, StopReason, ToolCallUpdate,
};

fn invalid(reason: String) -> AcpError {
    AcpError::InvalidInput { reason }
}

fn closed(reason: &str) -> AcpError {
    AcpError::Closed {
        reason: reason.to_owned(),
    }
}

// ---------------------------------------------------------------------------------------------------------------
// Between the script's tables and the SDK's types
// ---------------------------------------------------------------------------------------------------------------

/// `mime_type` as `mimeType`.
fn camel_key(key: &str) -> String {
    let mut out = String::with_capacity(key.len());
    let mut upper = false;
    for c in key.chars() {
        if c == '_' && !out.is_empty() {
            upper = true;
        } else if upper {
            out.push(c.to_ascii_uppercase());
            upper = false;
        } else {
            out.push(c);
        }
    }
    out
}

/// `value` with every object key in camelCase. Only for what a script sends: those types hold no map (every key is
/// a field name).
fn camel(value: Value) -> Value {
    match value {
        Value::Object(fields) => Value::Object(
            fields
                .into_iter()
                .map(|(key, value)| (camel_key(&key), camel(value)))
                .collect(),
        ),
        Value::Array(items) => Value::Array(items.into_iter().map(camel).collect()),
        other => other,
    }
}

/// `mimeType` as `mime_type`.
fn snake_key(key: &str) -> String {
    let mut out = String::with_capacity(key.len() + 2);
    for c in key.chars() {
        if c.is_ascii_uppercase() {
            out.push('_');
            out.push(c.to_ascii_lowercase());
        } else {
            out.push(c);
        }
    }
    out
}

/// The declared types a script's table is made of, by name.
type Declared = HashMap<String, TypeBody>;

/// `value`, from the wire, as the script's type `ty` has it: the fields that type declares under their snake_case
/// names, and the ones it does not declare left out (a record of the module refuses a key it does not have). The
/// shape says what is a field: data whose shape the agent decides (a tool's raw input) is kept as it came.
fn shaped(value: Value, ty: &Ty, declared: &Declared) -> Value {
    match (ty, value) {
        (Ty::Optional { inner }, value) => shaped(value, inner, declared),
        (Ty::List { item }, Value::Array(items)) => Value::Array(
            items
                .into_iter()
                .map(|value| shaped(value, item, declared))
                .collect(),
        ),
        (Ty::Map { value: of, .. }, Value::Object(entries)) => Value::Object(
            entries
                .into_iter()
                .map(|(key, value)| (key, shaped(value, of, declared)))
                .collect(),
        ),
        (Ty::Named { name }, value) => match (declared.get(name), value) {
            (Some(TypeBody::Record { fields }), Value::Object(given)) => {
                Value::Object(record(given, fields, declared))
            }
            (Some(TypeBody::TaggedUnion { tag, variants }), Value::Object(given)) => {
                let kind = given.get(tag).and_then(Value::as_str).map(str::to_owned);
                match variants
                    .iter()
                    .find(|variant| Some(&variant.tag_value) == kind.as_ref())
                {
                    Some(variant) => {
                        let mut fields = record(given, &variant.fields, declared);
                        fields.insert(tag.clone(), Value::String(variant.tag_value.clone()));
                        Value::Object(fields)
                    }
                    // a kind the type does not have: refused as it is
                    None => Value::Object(given),
                }
            }
            (Some(TypeBody::Alias { ty }), value) => shaped(value, ty, declared),
            (_, value) => value,
        },
        (_, value) => value,
    }
}

fn record(
    given: serde_json::Map<String, Value>,
    fields: &[Field],
    declared: &Declared,
) -> serde_json::Map<String, Value> {
    given
        .into_iter()
        .filter_map(|(key, value)| {
            let name = snake_key(&key);
            let field = fields.iter().find(|field| field.name == name)?;
            Some((name, shaped(value, &field.ty, declared)))
        })
        .collect()
}

/// `value`, from the wire, read as the script's type `T`.
fn script<T: Shape + DeserializeOwned>(value: Value) -> Result<T, serde_json::Error> {
    let mut registry = Registry::new();
    let ty = T::shape(&mut registry);
    let declared: Declared = registry
        .into_types()
        .into_iter()
        .map(|def| (def.name, def.body))
        .collect();
    serde_json::from_value(shaped(value, &ty, &declared))
}

/// A script's table as the SDK's type: the wire's names, and no `type` on a `stdio` MCP server.
fn to_sdk<T: DeserializeOwned>(params: &impl Serialize) -> Result<T, AcpError> {
    let mut value = camel(serde_json::to_value(params).map_err(|e| invalid(e.to_string()))?);
    if let Some(Value::Array(servers)) = value.get_mut("mcpServers") {
        for server in servers.iter_mut().filter_map(Value::as_object_mut) {
            if server.get("type").and_then(Value::as_str) == Some("stdio") {
                server.remove("type");
            }
        }
    }
    serde_json::from_value(value).map_err(|e| invalid(e.to_string()))
}

/// The SDK's value as the script's table.
fn from_sdk<T: Shape + DeserializeOwned>(
    value: &impl Serialize,
    what: &str,
) -> Result<T, AcpError> {
    serde_json::to_value(value)
        .and_then(script)
        .map_err(|e| AcpError::Protocol {
            reason: format!("{what} is not what ACP v1 says: {e}"),
        })
}

/// A `session/update` as a script reads it: the wire's `sessionUpdate` is its `type`. An update that does not read
/// as its kind (or of a kind the module does not know) is `other`, as it was sent.
fn session_update(update: Value) -> SessionUpdate {
    let kind = update
        .get("sessionUpdate")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_owned();
    if let Value::Object(fields) = &update {
        let mut typed = fields.clone();
        typed.remove("sessionUpdate");
        typed.insert("type".to_owned(), Value::String(kind.clone()));
        if kind != "other"
            && let Ok(read) = script(Value::Object(typed))
        {
            return read;
        }
    }
    SessionUpdate::Other {
        session_update: kind,
        update: Data(update),
    }
}

/// A request that failed on `connection`, as the script's error.
fn failure(connection: &ConnectionTo<Agent>, error: &acp::Error) -> AcpError {
    if acp::is_incoming_transport_closed(error) || connection.is_incoming_closed() {
        return closed("the agent closed the connection");
    }
    // a send to a connection that has ended fails with an internal error of its own
    if acp::is_connection_terminated(error) || connection.termination().is_some() {
        return closed("the connection is closed");
    }
    let reason = match &error.data {
        Some(data) => format!("{} ({data})", error.message),
        None => error.message.clone(),
    };
    AcpError::Rpc {
        code: i64::from(i32::from(error.code)),
        reason,
    }
}

/// The refusal of a call made from the script's `read` or `write` while a call of the connection is pumping them.
fn in_use() -> AcpError {
    invalid("the connection is in use: a transport function may only call close() on it".to_owned())
}

fn cancelled() -> schema::RequestPermissionResponse {
    schema::RequestPermissionResponse::new(schema::RequestPermissionOutcome::Cancelled)
}

// ---------------------------------------------------------------------------------------------------------------
// The connection and its sessions
// ---------------------------------------------------------------------------------------------------------------

/// Permission requests given to the script and not answered yet, by the id the script names them by.
type Permissions = Mutex<HashMap<String, acp::Responder<schema::RequestPermissionResponse>>>;

/// Answer every waiting permission request `cancelled`. Whether a line is queued for the agent is the caller's to
/// say (`Link::queued`).
fn cancel_all(permissions: &Permissions) -> bool {
    let waiting: Vec<_> = permissions
        .lock()
        .map(|mut held| held.drain().collect())
        .unwrap_or_default();
    let any = !waiting.is_empty();
    for (_, responder) in waiting {
        let _ = responder.respond(cancelled());
    }
    any
}

/// A session this connection started or loaded.
pub(crate) struct Session {
    pub(crate) id: String,
    pub(crate) modes: Option<SessionModeState>,
    /// The SDK's session: what the agent sends for it, in order.
    active: tokio::sync::Mutex<ActiveSession<'static, Agent>>,
    /// The permission requests given to the script and not answered.
    permissions: Arc<Permissions>,
    /// The connection: a session held keeps it open (the link holds no session, so this is no cycle).
    link: Rc<Link>,
}

impl Drop for Session {
    fn drop(&mut self) {
        // answered in the SDK; the line reaches the agent with the next call that pumps
        if cancel_all(&self.permissions) {
            self.link.queued.set(true);
        }
    }
}

/// What a message the agent sent for a session is to the script: a message, or nothing (it was answered, or
/// ignored). `queued` says a line for the agent was queued.
fn message_of(
    permissions: &Permissions,
    message: Dispatch,
    queued: &Cell<bool>,
) -> Option<Message> {
    let message = match message {
        Dispatch::Notification(notification) => {
            // read from the wire's JSON, not the SDK's type: an update of a kind the SDK's stable schema lacks is
            // still given, as `other`
            if notification.method() == "session/update" {
                let update = notification
                    .params()
                    .get("update")
                    .cloned()
                    .unwrap_or(Value::Null);
                return Some(Message::Update {
                    update: session_update(update),
                });
            }
            return None;
        }
        other => other,
    };
    match message.into_request::<schema::RequestPermissionRequest>() {
        Ok(Ok((request, responder))) => {
            // the JSON-RPC id, integers and strings written without quotes
            let id = responder.id().to_string();
            let tool_call: Result<ToolCallUpdate, _> =
                from_sdk(&request.tool_call, "a permission request");
            let options: Result<Vec<PermissionOption>, _> =
                from_sdk(&request.options, "a permission request");
            let (Ok(tool_call), Ok(options)) = (tool_call, options) else {
                let _ = responder.respond_with_error(acp::Error::invalid_params());
                queued.set(true);
                return None;
            };
            if let Ok(mut held) = permissions.lock() {
                held.insert(id.clone(), responder);
            }
            Some(Message::RequestPermission {
                id,
                tool_call,
                options,
            })
        }
        // fs/*, terminal/* and anything else: this client offers none of it
        Ok(Err(Dispatch::Request(_, responder))) => {
            let _ = responder.respond_with_error(acp::Error::method_not_found());
            queued.set(true);
            None
        }
        // a malformed request is answered by the SDK when its responder is dropped
        Ok(Err(_)) | Err(_) => None,
    }
}

impl Session {
    pub(crate) fn send_prompt(&self, prompt: Vec<ContentBlock>) -> Result<(), AcpError> {
        if self.link.cx.termination().is_some() || self.link.closed().is_some() {
            return Err(closed("the connection is closed"));
        }
        // before anything is queued: a refused call leaves nothing for the next call to write
        self.link.ensure_idle()?;
        let prompt: Vec<schema::ContentBlock> = to_sdk(&prompt)?;
        let sent = match self.active.try_lock() {
            Ok(mut active) => {
                let _runtime = self.link.enter();
                active
                    .send_prompt_blocks(prompt)
                    .map_err(|e| failure(&self.link.cx, &e))
            }
            Err(_) => Err(invalid(format!(
                "session {} is being read; send the prompt first",
                self.id
            ))),
        };
        sent?;
        self.link.flush()
    }

    pub(crate) fn read_update(&self) -> Result<Message, AcpError> {
        self.link
            .run(self.next_message())?
            .map_err(|e| self.link.explain(e))
    }

    /// The next message for the script, as the pump runs it.
    async fn next_message(&self) -> Result<Message, AcpError> {
        let mut active = self.active.lock().await;
        let connection = self.link.cx.clone();
        let lost = || closed("the connection is closed");
        loop {
            // the session's stream stays open after the connection ends (the session holds a sender of its own):
            // what was queued is read first, then the end of the connection ends the read
            let message = tokio::select! {
                biased;
                message = active.read_update() => message,
                () = async { connection.terminated().await; } => Err(acp::Error::internal_error()),
            };
            let Ok(message) = message else {
                return Err(lost());
            };
            match message {
                SessionMessage::PromptResponse(Ok(response)) => {
                    // the turn is over: what it asked and was not answered is answered `cancelled`
                    if cancel_all(&self.permissions) {
                        self.link.queued.set(true);
                    }
                    let stop_reason: StopReason =
                        from_sdk(&response.stop_reason, "the answer to session/prompt")?;
                    return Ok(Message::PromptResponse { stop_reason });
                }
                SessionMessage::PromptResponse(Err(e)) => {
                    if cancel_all(&self.permissions) {
                        self.link.queued.set(true);
                    }
                    return Err(failure(&connection, &e));
                }
                SessionMessage::Message(message) => {
                    if let Some(message) =
                        message_of(&self.permissions, message.into_raw(), &self.link.queued)
                    {
                        return Ok(message);
                    }
                }
                _ => {}
            }
        }
    }

    pub(crate) fn respond(&self, id: &str, outcome: &PermissionOutcome) -> Result<(), AcpError> {
        // before the request is taken: a refused call leaves it waiting, to be answered by a later one
        self.link.ensure_idle()?;
        let responder = self
            .permissions
            .lock()
            .ok()
            .and_then(|mut held| held.remove(id));
        let responder =
            responder.ok_or_else(|| invalid(format!("no permission request `{id}` is waiting")))?;
        let answer: schema::RequestPermissionResponse = to_sdk(&json!({ "outcome": outcome }))?;
        responder
            .respond(answer)
            .map_err(|_| closed("the connection is closed"))?;
        self.link.queued.set(true);
        self.link.flush()
    }
}

// ---------------------------------------------------------------------------------------------------------------
// The script's transport
// ---------------------------------------------------------------------------------------------------------------

/// The script's two functions and the two queues that join them to the SDK. Used only inside a call.
struct Wire {
    read: Function,
    write: Function,
    /// What the SDK reads: `None` once the agent's side has ended or the transport failed (the SDK sees the end).
    incoming: Option<mpsc::UnboundedSender<std::io::Result<String>>>,
    /// What the SDK wrote and the script's `write` has not been given yet.
    outgoing: mpsc::UnboundedReceiver<String>,
}

impl Wire {
    /// Give `write` every line the SDK has produced. A failure ends the transport: the SDK sees the end of what the
    /// agent says, which is what ends what waits on it. Once `closed` holds (`write` called `close()`) no further line
    /// is given to the script: what is left is dropped with the connection.
    fn give_lines(&mut self, closed: impl Fn() -> bool) -> Result<(), String> {
        while !closed()
            && let Ok(line) = self.outgoing.try_recv()
        {
            if let Err(e) = self.write.call::<()>(line) {
                let reason = format!("write failed: {}", plain(&e));
                self.end(Some(&reason));
                return Err(reason);
            }
        }
        Ok(())
    }

    /// The agent's side has ended, or failed with `reason`.
    fn end(&mut self, reason: Option<&str>) {
        if let (Some(incoming), Some(reason)) = (&self.incoming, reason) {
            let _ = incoming.send(Err(std::io::Error::other(reason.to_owned())));
        }
        self.incoming = None;
    }
}

/// What a script's function raised, as its message: without Luau's stack traceback.
fn plain(error: &neoc_module::mlua::Error) -> String {
    let text = error.to_string();
    let message = text
        .split(
            "
stack traceback:",
        )
        .next()
        .unwrap_or(&text);
    message
        .strip_prefix("runtime error: ")
        .unwrap_or(message)
        .trim_end()
        .to_owned()
}

/// How many times the transport moved: the SDK asked for the next line, or wrote one. Settling waits for it to hold
/// still.
type Activity = Arc<AtomicU64>;

/// The SDK's transport: lines the script's `read` gave it, and lines for the script's `write`.
#[allow(clippy::type_complexity)]
fn transport(
    activity: Activity,
) -> (
    Lines<
        impl futures_util::Sink<String, Error = std::io::Error> + Send,
        impl futures_util::Stream<Item = std::io::Result<String>> + Send,
    >,
    mpsc::UnboundedSender<std::io::Result<String>>,
    mpsc::UnboundedReceiver<String>,
) {
    let (to_sdk, from_script) = mpsc::unbounded_channel::<std::io::Result<String>>();
    let (to_script, from_sdk) = mpsc::unbounded_channel::<String>();
    let moved = Arc::clone(&activity);
    let outgoing = futures_util::sink::unfold(to_script, move |to_script, line: String| {
        moved.fetch_add(1, Ordering::Relaxed);
        async move {
            to_script
                .send(line)
                .map_err(|_| std::io::Error::other("the script's transport is gone"))?;
            Ok::<_, std::io::Error>(to_script)
        }
    });
    let moved = activity;
    let incoming = futures_util::stream::unfold(from_script, move |mut from_script| {
        moved.fetch_add(1, Ordering::Relaxed);
        async move { from_script.recv().await.map(|line| (line, from_script)) }
    });
    (Lines::new(outgoing, incoming), to_sdk, from_sdk)
}

/// A connection, as the script's handles hold it. When the last one is dropped the connection closes.
pub(crate) struct Link {
    /// The runtime the SDK's connection runs on; taken when the link is dropped.
    runtime: Option<Runtime>,
    cx: ConnectionTo<Agent>,
    name: String,
    /// Ends the SDK's connection, which drops the transport.
    close: Mutex<Option<oneshot::Sender<()>>>,
    /// The permissions of the sessions started on it, by session: what a cancel answers.
    sessions: Mutex<HashMap<String, Weak<Permissions>>>,
    wire: RefCell<Wire>,
    activity: Activity,
    /// Something was queued for the agent that no call has given to `write` yet.
    queued: Cell<bool>,
    /// Why the transport failed, when a function of the script's did: what a `closed` error then says.
    reason: RefCell<Option<String>>,
}

impl Drop for Link {
    fn drop(&mut self) {
        self.close();
        // never `drop(Runtime)` here: a script's function may run in a context where blocking is not allowed
        if let Some(runtime) = self.runtime.take() {
            runtime.shutdown_background();
        }
    }
}

impl Link {
    /// Start the SDK's v1 client over the script's `read` and `write`.
    pub(crate) fn start(read: Function, write: Function, name: String) -> Result<Link, AcpError> {
        let runtime = Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|e| closed(&format!("the connection's runtime could not start: {e}")))?;
        let activity: Activity = Arc::default();
        let (lines, incoming, outgoing) = transport(Arc::clone(&activity));
        let (connection_tx, connection_rx) = oneshot::channel::<ConnectionTo<Agent>>();
        let (close_tx, close_rx) = oneshot::channel::<()>();
        runtime.spawn(Client.v1().name(name.clone()).connect_with(
            lines,
            async move |cx: ConnectionTo<Agent>| {
                let _ = connection_tx.send(cx.clone());
                // until the script closes the connection (or lets go of every handle to it), or the agent hangs up
                futures_util::future::select(close_rx, std::pin::pin!(cx.incoming_closed())).await;
                Ok(())
            },
        ));
        // the SDK hands over its connection once it runs: no input from the agent is needed for that
        let cx = runtime
            .block_on(settled(&activity, Some(connection_rx)))
            .and_then(Result::ok)
            .ok_or_else(|| closed("the connection is closed"))?;
        Ok(Link {
            runtime: Some(runtime),
            cx,
            name,
            close: Mutex::new(Some(close_tx)),
            sessions: Mutex::new(HashMap::new()),
            wire: RefCell::new(Wire {
                read,
                write,
                incoming: Some(incoming),
                outgoing,
            }),
            activity,
            queued: Cell::new(false),
            reason: RefCell::new(None),
        })
    }

    /// `error`, with the transport's failure as its reason when it is a `closed` one and a function of the script's
    /// failed.
    fn explain(&self, error: AcpError) -> AcpError {
        match (&error, &*self.reason.borrow()) {
            (AcpError::Closed { .. }, Some(reason)) => closed(reason),
            _ => error,
        }
    }

    fn runtime(&self) -> &Runtime {
        // present from `start` until the link is dropped
        self.runtime
            .as_ref()
            .unwrap_or_else(|| unreachable!("the runtime lives as long as the link"))
    }

    /// The runtime's context, for calls into the SDK that start work (they are made on the calling thread).
    fn enter(&self) -> tokio::runtime::EnterGuard<'_> {
        self.runtime().enter()
    }

    fn is_closed(&self) -> bool {
        self.close
            .lock()
            .map(|close| close.is_none())
            .unwrap_or(true)
    }

    fn closed(&self) -> Option<AcpError> {
        self.is_closed()
            .then(|| closed("the connection was closed"))
    }

    /// Refuse a call made while a call of the connection is pumping the script's functions (the wire is borrowed).
    /// A call that changes anything (answers a request, queues a line) makes this check first: `flush` would refuse it
    /// too, but only after the change was made and left for the next call to write.
    fn ensure_idle(&self) -> Result<(), AcpError> {
        match self.wire.try_borrow_mut() {
            Ok(_) => Ok(()),
            Err(_) => Err(in_use()),
        }
    }

    /// Run `op` to its answer, pumping the script's transport as the module doc says.
    fn run<T>(&self, op: impl Future<Output = T>) -> Result<T, AcpError> {
        let Ok(mut wire) = self.wire.try_borrow_mut() else {
            return Err(in_use());
        };
        let mut op = pin!(op);
        loop {
            let answer = self
                .runtime()
                .block_on(settled(&self.activity, Some(op.as_mut())));
            let given = wire.give_lines(|| self.is_closed());
            if let Err(reason) = &given {
                self.reason.replace(Some(reason.clone()));
            }
            if let Some(answer) = answer {
                // lines produced by answering (a refusal, a cancel) go out before the answer is returned. `queued` is
                // read as the answer left it: clearing it here would drop the cancel of a permission request that
                // the turn's end answered, which no later call may be left to write
                self.give_pending(&mut wire);
                return Ok(answer);
            }
            // the SDK has settled and `give_lines` gave `write` everything it produced: nothing is queued
            self.queued.set(false);
            if given.is_err() {
                // the transport ended: the SDK sees it, and the next round answers the call
                continue;
            }
            if let Some(closed) = self.closed() {
                return Err(closed);
            }
            if wire.incoming.is_none() {
                // the agent's side ended and the SDK has settled on it with nothing to answer the call with
                return Err(self.explain(closed("the agent closed the connection")));
            }
            match wire.read.call::<Option<String>>(()) {
                Ok(Some(line)) => {
                    if let Some(incoming) = &wire.incoming {
                        let _ = incoming.send(Ok(line));
                    }
                }
                Ok(None) => wire.end(None),
                Err(e) => {
                    let reason = format!("read failed: {}", plain(&e));
                    wire.end(Some(&reason));
                    self.reason.replace(Some(reason));
                }
            }
            if let Some(closed) = self.closed() {
                return Err(closed);
            }
        }
    }

    /// Lines queued by the SDK for the agent while a call was being answered, when something said it queued some.
    fn give_pending(&self, wire: &mut Wire) {
        if self.queued.replace(false) {
            self.runtime().block_on(quiet(&self.activity));
            let _ = wire.give_lines(|| self.is_closed());
        }
    }

    /// Settle the SDK and give `write` what it produced: for a call that sends and waits for nothing.
    pub(crate) fn flush(&self) -> Result<(), AcpError> {
        let Ok(mut wire) = self.wire.try_borrow_mut() else {
            return Err(in_use());
        };
        self.queued.set(false);
        self.runtime().block_on(quiet(&self.activity));
        wire.give_lines(|| self.is_closed())
            .map_err(|reason| closed(&reason))
    }

    /// Send `initialize` and wait for the agent's answer.
    pub(crate) fn initialize(
        &self,
        request: InitializeRequest,
    ) -> Result<InitializeResponse, AcpError> {
        if let Some(closed) = self.closed() {
            return Err(closed);
        }
        let client_info = request.client_info.unwrap_or_else(|| Implementation {
            name: self.name.clone(),
            title: None,
            version: env!("CARGO_PKG_VERSION").to_owned(),
        });
        let initialize: schema::InitializeRequest = to_sdk(&json!({
            "protocol_version": request.protocol_version,
            "client_capabilities": { "fs": { "read_text_file": false, "write_text_file": false }, "terminal": false },
            "client_info": client_info,
        }))?;
        let answer = self.run(async { self.cx.send_request(initialize).block_task().await })?;
        let answer = answer.map_err(|e| self.explain(failure(&self.cx, &e)))?;
        // another version is refused by the SDK's protocol guard (-32600)
        from_sdk(&answer, "the answer to initialize")
    }

    fn session(
        this: &Rc<Self>,
        active: ActiveSession<'static, Agent>,
        modes: Option<SessionModeState>,
    ) -> Session {
        let id = active.session_id().to_string();
        let permissions = Arc::new(Permissions::default());
        if let Ok(mut sessions) = this.sessions.lock() {
            sessions.retain(|_, permissions| permissions.strong_count() > 0);
            sessions.insert(id.clone(), Arc::downgrade(&permissions));
        }
        Session {
            id,
            modes,
            active: tokio::sync::Mutex::new(active),
            permissions,
            link: Rc::clone(this),
        }
    }

    pub(crate) fn new_session(
        this: &Rc<Self>,
        params: &NewSessionRequest,
    ) -> Result<Session, AcpError> {
        if let Some(closed) = this.closed() {
            return Err(closed);
        }
        let request: schema::NewSessionRequest = to_sdk(params)?;
        let setup = this.run(async {
            this.cx
                .build_session_from(request)
                .block_task()
                .start_session()
                .await
        })?;
        let setup = setup.map_err(|e| this.explain(failure(&this.cx, &e)))?;
        let response: NewSessionResponse = from_sdk(&setup.response, "the answer to session/new")?;
        Ok(Self::session(this, setup.session, response.modes))
    }

    pub(crate) fn load_session(
        this: &Rc<Self>,
        params: &LoadSessionRequest,
    ) -> Result<Session, AcpError> {
        if let Some(closed) = this.closed() {
            return Err(closed);
        }
        let request: schema::LoadSessionRequest = to_sdk(params)?;
        let setup = this.run(async {
            this.cx
                .load_session_from(request)
                .block_task()
                .start_session()
                .await
        })?;
        let setup = setup.map_err(|e| this.explain(failure(&this.cx, &e)))?;
        let response: LoadSessionResponse =
            from_sdk(&setup.response, "the answer to session/load")?;
        let mut active = setup.session;
        // the history the agent replayed came before its answer, so it is all queued now: drop it (a request in it
        // is answered `cancelled`)
        let permissions = Permissions::default();
        let queued = Cell::new(false);
        {
            let mut drain = pin!(async {
                while let Some(Ok(message)) =
                    futures_util::FutureExt::now_or_never(active.read_update())
                {
                    if let SessionMessage::Message(message) = message {
                        let _ = message_of(&permissions, message.into_raw(), &queued);
                        cancel_all(&permissions);
                    }
                }
            });
            let _ = this
                .runtime()
                .block_on(settled(&this.activity, Some(drain.as_mut())));
        }
        if queued.get() {
            this.flush()?;
        }
        Ok(Self::session(this, active, response.modes))
    }

    pub(crate) fn cancel(&self, session_id: &str) -> Result<(), AcpError> {
        if let Some(closed) = self.closed() {
            return Err(closed);
        }
        // before the waiting requests are cancelled and the notification queued: a refused call changes nothing
        self.ensure_idle()?;
        let waiting = self
            .sessions
            .lock()
            .ok()
            .and_then(|sessions| sessions.get(session_id).and_then(Weak::upgrade));
        if let Some(permissions) = waiting {
            cancel_all(&permissions);
        }
        let cancel: schema::CancelNotification = to_sdk(&json!({ "session_id": session_id }))?;
        {
            let _runtime = self.enter();
            self.cx
                .send_notification(cancel)
                .map_err(|e| failure(&self.cx, &e))?;
        }
        self.flush()
    }

    pub(crate) fn close(&self) {
        if let Ok(mut close) = self.close.lock()
            && let Some(close) = close.take()
        {
            let _ = close.send(());
        }
    }
}

/// Drive the runtime this task runs in until the SDK is settled: until `op`, when there is one, is ready (its answer),
/// or until the transport has held still for three rounds of the runtime (`None`). A round runs every task the
/// runtime has ready, and what they wake, before the next: so after three rounds in which the SDK neither asked for
/// the next line nor wrote one, nothing it holds can move without more input.
async fn settled<T>(activity: &Activity, op: Option<impl Future<Output = T>>) -> Option<T> {
    let mut op = op.map(Box::pin);
    let mut quiet = 0_u8;
    loop {
        let before = activity.load(Ordering::Relaxed);
        if let Some(op) = op.as_mut()
            && let Poll::Ready(answer) = poll_fn(|cx| Poll::Ready(op.as_mut().poll(cx))).await
        {
            return Some(answer);
        }
        tokio::task::yield_now().await;
        if activity.load(Ordering::Relaxed) == before {
            quiet += 1;
            if quiet >= 3 {
                return None;
            }
        } else {
            quiet = 0;
        }
    }
}

/// `settled` with nothing to wait for: the SDK's quiet.
async fn quiet(activity: &Activity) {
    settled(activity, None::<std::future::Pending<()>>).await;
}

/// The shape of a record field, for the module's declarations.
pub(crate) fn field(name: &str, doc: &str, ty: Ty) -> Field {
    Field {
        name: name.to_owned(),
        doc: Some(doc.to_owned()),
        ty,
        default: None,
        readonly: false,
    }
}
