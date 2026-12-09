//! Unit tests: the module against agents in this process, over the lines a script's own functions read and write.
//! An agent runs on a thread of its own and tells the test what it was sent through a channel; every wait has a
//! limit, and nothing sleeps to wait for an event. One test runs the same turn over real pipes.

use std::io::{BufRead, BufReader, Write};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError, Sender};
use std::thread::JoinHandle;
use std::time::Duration;

use neoc_module::mlua::{self, Lua};
use serde_json::{Value, json};

/// Nothing in these tests waits this long unless it is stuck.
const WAIT: Duration = Duration::from_secs(20);

// ---------------------------------------------------------------------------------------------------------------
// the agent
// ---------------------------------------------------------------------------------------------------------------

/// An agent's end of one connection: the lines the client wrote, and the lines it reads.
struct Agent {
    from_client: Receiver<String>,
    /// `None` once the agent hung up.
    to_client: Option<Sender<String>>,
}

impl Agent {
    /// The next message the client sent; `None` once the client's side is gone.
    fn recv(&mut self) -> Option<Value> {
        match self.from_client.recv_timeout(WAIT) {
            Ok(line) => Some(serde_json::from_str(&line).expect("the client writes JSON")),
            Err(RecvTimeoutError::Disconnected) => None,
            Err(RecvTimeoutError::Timeout) => panic!("the agent waited for the client in vain"),
        }
    }

    fn send(&mut self, message: &Value) {
        if let Some(to_client) = &self.to_client {
            let _ = to_client.send(message.to_string());
        }
    }

    /// Hang up: what the script reads ends.
    fn close(&mut self) {
        self.to_client = None;
    }

    fn answer(&mut self, request: &Value, result: Value) {
        self.send(&json!({ "jsonrpc": "2.0", "id": request["id"], "result": result }));
    }

    fn refuse(&mut self, request: &Value, code: i64, message: &str) {
        self.send(&json!({ "jsonrpc": "2.0", "id": request["id"], "error": { "code": code, "message": message } }));
    }

    fn update(&mut self, session: &str, update: &Value) {
        self.send(&json!({
            "jsonrpc": "2.0", "method": "session/update", "params": { "sessionId": session, "update": update }
        }));
    }

    /// Read `initialize` and answer it as an ACP v1 agent that can load sessions; the request.
    fn initialize(&mut self) -> Value {
        let request = self.recv().expect("initialize");
        assert_eq!(request["method"], "initialize");
        self.answer(
            &request,
            json!({ "protocolVersion": 1, "agentCapabilities": { "loadSession": true } }),
        );
        request
    }

    /// Read `session/new` and answer it with `session`.
    fn new_session(&mut self, session: &str) -> Value {
        let request = self.recv().expect("session/new");
        assert_eq!(request["method"], "session/new");
        self.answer(&request, json!({ "sessionId": session }));
        request
    }

    fn request_permission(&mut self, id: &Value, session: &str, call: &Value, options: &Value) {
        self.send(&json!({
            "jsonrpc": "2.0", "id": id, "method": "session/request_permission",
            "params": { "sessionId": session, "toolCall": call, "options": options }
        }));
    }
}

fn text(text: &str) -> Value {
    json!({ "type": "text", "text": text })
}

fn chunk(words: &str) -> Value {
    json!({ "sessionUpdate": "agent_message_chunk", "content": text(words) })
}

const PRELUDE: &str = r#"
local acp = require("agent_client_protocol")
-- the call must have failed: its kind
local function failed(r, e)
  assert(r == nil, "expected an error")
  return e.kind
end
-- the messages of `session` up to the answer to its prompt: (messages, stop reason)
local function turn(session)
  local out = {}
  while true do
    local message = assert(session:read_update())
    if message.type == "prompt_response" then return out, message.stop_reason end
    table.insert(out, message)
  end
end
-- a transport on the agent the test serves
local function lines()
  return acp.Lines.from_functions({ read = agent_read, write = agent_write })
end
"#;

/// A Lua state with the module and an agent served by `serve` on a thread of its own, reachable through the globals
/// `agent_read()` (it waits for the agent's next message, `nil` once the agent hung up) and `agent_write(line)`:
/// what a script's functions for `Lines.from_functions` call, as they would read and write a container's streams.
fn lua_with_agent<F>(serve: F) -> (Lua, JoinHandle<()>)
where
    F: FnOnce(Agent) + Send + 'static,
{
    let lua = neoc_module::testing::lua();
    let module = crate::agent_client_protocol(&lua).expect("the module opens");
    lua.globals()
        .set("agent_client_protocol", module)
        .expect("a global");
    let require = lua
        .create_function(|lua, name: String| lua.globals().get::<mlua::Value>(name))
        .expect("require");
    lua.globals().set("require", require).expect("a global");
    let (to_agent, from_client) = mpsc::channel::<String>();
    let (to_client, from_agent) = mpsc::channel::<String>();
    let agent = std::thread::spawn(move || {
        serve(Agent {
            from_client,
            to_client: Some(to_client),
        })
    });
    let read = lua
        .create_function(move |_, ()| match from_agent.recv_timeout(WAIT) {
            Ok(line) => Ok(Some(line)),
            Err(RecvTimeoutError::Disconnected) => Ok(None),
            Err(RecvTimeoutError::Timeout) => Err(mlua::Error::runtime("agent_read timed out")),
        })
        .expect("agent_read");
    let write = lua
        .create_function(move |_, line: String| {
            let _ = to_agent.send(line);
            Ok(())
        })
        .expect("agent_write");
    lua.globals().set("agent_read", read).expect("global");
    lua.globals().set("agent_write", write).expect("global");
    (lua, agent)
}

fn run(lua: &Lua, body: &str) -> String {
    lua.load(format!("{PRELUDE}\n{body}"))
        .eval()
        .unwrap_or_else(|e| panic!("script failed: {e}"))
}

/// The agent's thread ended without a failed assertion.
fn finished(agent: JoinHandle<()>) {
    agent.join().expect("the agent's assertions held");
}

// ---------------------------------------------------------------------------------------------------------------
// a turn
// ---------------------------------------------------------------------------------------------------------------

#[test]
fn a_turn_streams_the_agents_updates_asks_for_permission_and_ends_with_the_answer() {
    let (seen, said) = mpsc::channel::<Value>();
    let (lua, agent) = lua_with_agent(move |mut agent| {
        let initialize = agent.recv().expect("initialize");
        let _ = seen.send(initialize.clone());
        agent.answer(
            &initialize,
            json!({
                "protocolVersion": 1,
                "agentCapabilities": {
                    "loadSession": true, "promptCapabilities": { "image": true },
                    "mcpCapabilities": { "http": true }, "sessionCapabilities": {}
                },
                "agentInfo": { "name": "fake", "title": "Fake", "version": "1.0" },
                "authMethods": [{ "id": "login", "name": "Log in" }],
            }),
        );
        let new = agent.new_session("s1");
        let _ = seen.send(new);
        // sent between turns: the next turn gives it
        agent.update(
            "s1",
            &json!({
                "sessionUpdate": "available_commands_update",
                "availableCommands": [{ "name": "review", "description": "Review", "input": { "hint": "what" } }]
            }),
        );
        let prompt = agent.recv().expect("session/prompt");
        let _ = seen.send(prompt.clone());

        agent.update("s1", &chunk("Hel"));
        // a session this connection does not have
        agent.update("s2", &chunk("no"));
        agent.update(
            "s1",
            &json!({ "sessionUpdate": "agent_thought_chunk", "content": text("hmm") }),
        );
        // a request the client offers nothing for
        agent.send(&json!({
            "jsonrpc": "2.0", "id": 100, "method": "fs/read_text_file",
            "params": { "sessionId": "s1", "path": "/etc/passwd" }
        }));
        agent.update(
            "s1",
            &json!({
                "sessionUpdate": "tool_call", "toolCallId": "c1", "title": "Edit a", "kind": "edit",
                "status": "pending", "locations": [{ "path": "/w/a", "line": 3 }],
                "content": [{ "type": "diff", "path": "/w/a", "oldText": "x", "newText": "y" }],
                "rawInput": { "filePath": "/w/a", "n": null }
            }),
        );
        agent.request_permission(
            &json!("p1"),
            "s1",
            &json!({ "toolCallId": "c1", "title": "Edit a" }),
            &json!([
                { "optionId": "yes", "name": "Allow", "kind": "allow_once" },
                { "optionId": "no", "name": "Reject", "kind": "reject_once" }
            ]),
        );
        // the refusal of the fs request, then the permission's answer
        for _ in 0..2 {
            let _ = seen.send(agent.recv().expect("an answer"));
        }
        agent.update("s1", &json!({ "sessionUpdate": "tool_call_update", "toolCallId": "c1", "status": "completed" }));
        agent.update(
            "s1",
            &json!({
                "sessionUpdate": "plan",
                "entries": [{ "content": "edit a", "priority": "high", "status": "in_progress" }]
            }),
        );
        agent.update(
            "s1",
            &json!({ "sessionUpdate": "from_the_future", "used": 1 }),
        );
        // a known kind that is not what ACP says: given as it was sent
        agent.update("s1", &json!({ "sessionUpdate": "plan", "entries": "none" }));
        agent.update("s1", &chunk("lo"));
        agent.answer(&prompt, json!({ "stopReason": "end_turn" }));
        let _ = seen.send(json!({ "after": agent.recv() }));
    });

    let got = run(
        &lua,
        r#"
        local cx = assert(acp.Client.v1():name("vos"):connect(lines()))
        local agent = assert(cx:send_request({ protocol_version = 1, client_info = { name = "vos", version = "2" } }))
        assert(agent.protocol_version == 1 and agent.agent_info.name == "fake" and agent.agent_info.title == "Fake")
        local caps = agent.agent_capabilities
        assert(caps.load_session and caps.prompt_capabilities.image and not caps.prompt_capabilities.audio)
        assert(caps.mcp_capabilities.http and not caps.mcp_capabilities.sse)
        assert(#agent.auth_methods == 1 and agent.auth_methods[1].id == "login")

        local session = assert(cx:build_session("/w")
          :with_mcp_server({ type = "http", name = "vos", url = "http://10.0.0.1:1/mcp", headers = { { name = "Authorization", value = "Bearer k" } } })
          :with_mcp_server({ type = "stdio", name = "local", command = "run", args = { "a" }, env = { { name = "K", value = "v" } } })
          -- no arguments, variables or headers: a script's empty table is an empty list
          :with_mcp_server({ type = "stdio", name = "bare", command = "go", args = {}, env = {} })
          :with_mcp_server({ type = "http", name = "open", url = "http://10.0.0.1:2/mcp", headers = {} })
          :start_session())
        assert(session.session_id == "s1" and session.modes == nil)
        assert(session:send_prompt("hi"))
        local out, text = {}, ""
        while true do
          local event, err = session:read_update()
          assert(err == nil, tostring(err))
          if event.type == "update" then
            local u = event.update
            table.insert(out, u.type)
            if u.type == "available_commands_update" then
              assert(u.available_commands[1].name == "review" and u.available_commands[1].input.hint == "what")
            end
            if u.type == "agent_message_chunk" and u.content.type == "text" then text ..= u.content.text end
            if u.type == "agent_thought_chunk" and u.content.type == "text" then assert(u.content.text == "hmm") end
            if u.type == "tool_call" then
              assert(u.tool_call_id == "c1" and u.kind == "edit" and u.status == "pending")
              assert(u.locations[1].line == 3)
              local diff = u.content[1]
              assert(diff.type == "diff" and diff.path == "/w/a" and diff.old_text == "x" and diff.new_text == "y")
              -- the agent's own data keeps its names
              assert(u.raw_input.filePath == "/w/a" and u.raw_input.n == nil)
            end
            if u.type == "tool_call_update" then assert(u.status == "completed" and u.title == nil) end
            if u.type == "plan" then
              local entry = u.entries[1]
              assert(entry.content == "edit a" and entry.priority == "high" and entry.status == "in_progress")
            end
            if u.type == "other" then
              table.insert(out, u.session_update)
              assert(u.update.sessionUpdate == u.session_update)
            end
          elseif event.type == "request_permission" then
            table.insert(out, "permission " .. event.id)
            assert(event.tool_call.tool_call_id == "c1" and event.tool_call.title == "Edit a")
            assert(#event.options == 2 and event.options[2].kind == "reject_once")
            assert(session:respond_permission(event.id, { outcome = "selected", option_id = event.options[1].option_id }))
            -- answered once
            assert(failed(session:respond_permission(event.id, { outcome = "cancelled" })) == "invalid_input")
          else
            table.insert(out, "done " .. event.stop_reason)
            break
          end
        end
        cx:close()
        return table.concat(out, " ") .. " | " .. text
        "#,
    );
    assert_eq!(
        got,
        "available_commands_update agent_message_chunk agent_thought_chunk tool_call permission p1 tool_call_update \
         plan other from_the_future other plan agent_message_chunk done end_turn | Hello"
    );
    drop(lua);

    let initialize = said.recv().expect("initialize");
    let params = &initialize["params"];
    assert_eq!(params["protocolVersion"], 1, "{initialize}");
    assert_eq!(
        params["clientCapabilities"]["fs"],
        json!({ "readTextFile": false, "writeTextFile": false })
    );
    assert_eq!(params["clientCapabilities"]["terminal"], false);
    assert_eq!(
        params["clientInfo"],
        json!({ "name": "vos", "version": "2" })
    );
    let new = said.recv().expect("session/new");
    assert_eq!(new["params"]["cwd"], "/w");
    assert_eq!(
        new["params"]["mcpServers"],
        json!([
            { "type": "http", "name": "vos", "url": "http://10.0.0.1:1/mcp",
              "headers": [{ "name": "Authorization", "value": "Bearer k" }] },
            { "name": "local", "command": "run", "args": ["a"], "env": [{ "name": "K", "value": "v" }] },
            { "name": "bare", "command": "go", "args": [], "env": [] },
            { "type": "http", "name": "open", "url": "http://10.0.0.1:2/mcp", "headers": [] },
        ])
    );
    let prompt = said.recv().expect("session/prompt");
    assert_eq!(prompt["method"], "session/prompt");
    assert_eq!(
        prompt["params"],
        json!({ "sessionId": "s1", "prompt": [{ "type": "text", "text": "hi" }] })
    );
    let refusal = said.recv().expect("the refusal");
    assert_eq!(
        (&refusal["id"], &refusal["error"]["code"]),
        (&json!(100), &json!(-32601)),
        "{refusal}"
    );
    let permission = said.recv().expect("the permission's answer");
    assert_eq!(permission["id"], "p1");
    assert_eq!(
        permission["result"]["outcome"],
        json!({ "outcome": "selected", "optionId": "yes" })
    );
    // the script's functions were not called again after `close()`, and the transport ended with the Lua state
    assert_eq!(said.recv().expect("the end"), json!({ "after": null }));
    finished(agent);
}

#[test]
fn a_loaded_sessions_history_is_dropped_and_a_cancel_answers_the_waiting_permission_first() {
    let (seen, said) = mpsc::channel::<Value>();
    let (lua, agent) = lua_with_agent(move |mut agent| {
        agent.initialize();
        let load = agent.recv().expect("session/load");
        let _ = seen.send(load["params"].clone());
        agent.update(
            "s1",
            &json!({ "sessionUpdate": "user_message_chunk", "content": text("before") }),
        );
        agent.update("s1", &chunk("before"));
        agent.answer(
            &load,
            json!({ "modes": { "currentModeId": "ask", "availableModes": [{ "id": "ask", "name": "Ask" }] } }),
        );
        let prompt = agent.recv().expect("session/prompt");
        agent.request_permission(
            &json!(7),
            "s1",
            &json!({ "toolCallId": "c1" }),
            &json!([{ "optionId": "yes", "name": "Allow", "kind": "allow_always" }]),
        );
        // the permission's answer, then the cancel
        for _ in 0..2 {
            let _ = seen.send(agent.recv().expect("a message"));
        }
        agent.answer(&prompt, json!({ "stopReason": "cancelled" }));
    });
    let got = run(
        &lua,
        r#"
        local cx = assert(acp.Client.v1():connect(lines()))
        assert(cx:send_request({ protocol_version = 1 }))
        local loaded = assert(cx:load_session("s1", "/w"):start_session())
        assert(loaded.session_id == "s1")
        assert(loaded.modes.current_mode_id == "ask" and loaded.modes.available_modes[1].name == "Ask")
        assert(loaded:send_prompt_blocks({ { type = "text", text = "go" } }))
        local first = assert(loaded:read_update())
        assert(first.type == "request_permission" and first.id == "7", first.type)
        assert(cx:send_notification({ session_id = "s1" }))
        local last = assert(loaded:read_update())
        assert(last.type == "prompt_response")
        assert(failed(loaded:respond_permission("7", { outcome = "cancelled" })) == "invalid_input")
        return last.stop_reason
        "#,
    );
    assert_eq!(got, "cancelled");
    let load = said.recv().expect("load");
    assert_eq!(
        (&load["sessionId"], &load["cwd"], &load["mcpServers"]),
        (&json!("s1"), &json!("/w"), &json!([]))
    );
    let permission = said.recv().expect("the permission's answer");
    assert_eq!(
        (&permission["id"], &permission["result"]["outcome"]),
        (&json!(7), &json!({ "outcome": "cancelled" }))
    );
    let cancel = said.recv().expect("the cancel");
    assert_eq!(
        (&cancel["method"], &cancel["params"]["sessionId"]),
        (&json!("session/cancel"), &json!("s1"))
    );
    drop(lua);
    finished(agent);
}

#[test]
fn a_loaded_sessions_replayed_request_is_answered_cancelled() {
    let (seen, said) = mpsc::channel::<Value>();
    let (lua, agent) = lua_with_agent(move |mut agent| {
        agent.initialize();
        let load = agent.recv().expect("session/load");
        agent.request_permission(
            &json!(9),
            "s1",
            &json!({ "toolCallId": "old" }),
            &json!([{ "optionId": "yes", "name": "Allow", "kind": "allow_once" }]),
        );
        agent.send(&json!({ "jsonrpc": "2.0", "id": 10, "method": "terminal/create", "params": { "sessionId": "s1" } }));
        agent.answer(&load, json!({}));
        for _ in 0..2 {
            let _ = seen.send(agent.recv().expect("an answer"));
        }
    });
    let got = run(
        &lua,
        r#"
        local cx = assert(acp.Client.v1():connect(lines()))
        assert(cx:send_request({ protocol_version = 1 }))
        local loaded = assert(cx:load_session("s1", "/w"):start_session())
        return loaded.session_id .. " " .. tostring(loaded.modes)
        "#,
    );
    assert_eq!(got, "s1 nil");
    let mut answers = [said.recv().expect("first"), said.recv().expect("second")];
    answers.sort_by_key(|answer| answer["id"].as_i64());
    assert_eq!(
        answers[0]["result"]["outcome"],
        json!({ "outcome": "cancelled" }),
        "{:?}",
        answers[0]
    );
    assert_eq!(answers[1]["error"]["code"], -32601, "{:?}", answers[1]);
    drop(lua);
    finished(agent);
}

#[test]
fn a_sessions_messages_are_read_in_order_across_prompts() {
    let (lua, agent) = lua_with_agent(|mut agent| {
        agent.initialize();
        agent.new_session("s1");
        let first = agent.recv().expect("the first prompt");
        let second = agent.recv().expect("the second prompt");
        agent.update("s1", &chunk("first"));
        agent.answer(&first, json!({ "stopReason": "end_turn" }));
        agent.update("s1", &chunk("second"));
        agent.answer(&second, json!({ "stopReason": "max_tokens" }));
    });
    let got = run(
        &lua,
        r#"
        local cx = assert(acp.Client.v1():connect(lines()))
        assert(cx:send_request({ protocol_version = 1 }))
        local session = assert(cx:build_session("/w"):start_session())
        assert(session:send_prompt("1"))
        assert(session:send_prompt("2"))
        local out = {}
        for _ = 1, 2 do
          local messages, stop = turn(session)
          for _, m in messages do
            if m.type == "update" and m.update.type == "agent_message_chunk" and m.update.content.type == "text" then
              table.insert(out, m.update.content.text)
            end
          end
          table.insert(out, stop)
        end
        return table.concat(out, " ")
        "#,
    );
    assert_eq!(got, "first end_turn second max_tokens");
    drop(lua);
    finished(agent);
}

#[test]
fn a_prompt_of_blocks_is_sent_as_the_wire_has_it() {
    let (seen, said) = mpsc::channel::<Value>();
    let (lua, agent) = lua_with_agent(move |mut agent| {
        agent.initialize();
        agent.new_session("s1");
        let prompt = agent.recv().expect("session/prompt");
        let _ = seen.send(prompt["params"].clone());
        agent.answer(&prompt, json!({ "stopReason": "refusal" }));
    });
    let got = run(
        &lua,
        r#"
        local cx = assert(acp.Client.v1():connect(lines()))
        assert(cx:send_request({ protocol_version = 1 }))
        local session = assert(cx:build_session("/w"):start_session())
        assert(session:send_prompt_blocks({
          { type = "text", text = "look" },
          { type = "image", data = "AAAA", mime_type = "image/png" },
          { type = "resource_link", uri = "file:///w/a", name = "a", mime_type = "text/plain", size = 3 },
          { type = "resource", resource = { uri = "file:///w/b", text = "b" } },
        }))
        local _, stop = turn(session)
        -- a block that is not one is refused before anything is sent
        local ok = pcall(session.send_prompt_blocks :: any, session, { { type = "video" } })
        return stop .. " " .. tostring(ok)
        "#,
    );
    assert_eq!(got, "refusal false");
    assert_eq!(
        said.recv().expect("the prompt"),
        json!({
            "sessionId": "s1",
            "prompt": [
                { "type": "text", "text": "look" },
                { "type": "image", "data": "AAAA", "mimeType": "image/png" },
                { "type": "resource_link", "uri": "file:///w/a", "name": "a", "mimeType": "text/plain", "size": 3 },
                { "type": "resource", "resource": { "uri": "file:///w/b", "text": "b" } },
            ]
        })
    );
    drop(lua);
    finished(agent);
}

// ---------------------------------------------------------------------------------------------------------------
// what fails
// ---------------------------------------------------------------------------------------------------------------

#[test]
fn what_is_not_an_acp_v1_agent_is_an_error_with_a_kind() {
    let (lua, agent) = lua_with_agent(|mut agent| {
        let request = agent.recv().expect("initialize");
        agent.refuse(&request, -32000, "sign in first");
    });
    let got = run(
        &lua,
        r#"
        local cx = assert(acp.Client.v1():connect(lines()))
        local none, e = cx:send_request({ protocol_version = 1 })
        assert(none == nil and e.kind == "rpc" and e.code == -32000 and e.reason == "sign in first", tostring(e))
        assert(tostring(e):find("rpc: -32000: sign in first", 1, true), tostring(e))
        return e.kind
        "#,
    );
    assert_eq!(got, "rpc");
    drop(lua);
    finished(agent);

    // the SDK's protocol guard refuses another version
    let (lua, agent) = lua_with_agent(|mut agent| {
        let request = agent.recv().expect("initialize");
        agent.answer(&request, json!({ "protocolVersion": 2 }));
    });
    let got = run(
        &lua,
        r#"
        local cx = assert(acp.Client.v1():connect(lines()))
        local _, v2 = cx:send_request({ protocol_version = 1 })
        assert(v2 ~= nil and v2.kind == "rpc" and v2.code == -32600 and v2.reason:find("protocol version 1"), tostring(v2))
        return v2.kind
        "#,
    );
    assert_eq!(got, "rpc");
    drop(lua);
    finished(agent);

    // an answer that is not what ACP says it is
    let (lua, agent) = lua_with_agent(|mut agent| {
        let request = agent.recv().expect("initialize");
        agent.answer(
            &request,
            json!({ "protocolVersion": 1, "agentInfo": "who" }),
        );
    });
    let got = run(
        &lua,
        r#"
        local cx = assert(acp.Client.v1():connect(lines()))
        local init = assert(cx:send_request({ protocol_version = 1 }))
        -- a field read leniently is taken as absent
        return tostring(init.agent_info) .. " " .. tostring(#init.auth_methods)
        "#,
    );
    assert_eq!(got, "nil 0");
    drop(lua);
    finished(agent);
}

#[test]
fn a_transport_is_used_once_and_a_wrong_argument_is_raised() {
    let (lua, agent) = lua_with_agent(|_agent| {});
    let got = run(
        &lua,
        r#"
        local out = {}
        local transport = lines()
        assert(acp.Client.v1():connect(transport))
        table.insert(out, failed(acp.Client.v1():connect(transport)))
        local function raised(...)
          local ok = pcall(acp.Lines.from_functions :: any, ...)
          table.insert(out, if ok then "accepted" else "raised")
        end
        raised({ read = agent_read })
        raised({ write = agent_write })
        raised({ read = agent_read, write = "agent_write" })
        raised({ read = agent_read, write = agent_write, close = agent_write })
        raised({ read = agent_read, write = agent_write, [1] = agent_write })
        raised("ws://127.0.0.1:1/acp")
        local ok = pcall(acp.Client.v1().connect :: any, acp.Client.v1(), "not a transport")
        table.insert(out, if ok then "accepted" else "raised")
        return table.concat(out, " ")
        "#,
    );
    assert_eq!(
        got,
        "invalid_input raised raised raised raised raised raised raised"
    );
    drop(lua);
    finished(agent);
}

#[test]
fn an_agent_error_and_a_lost_connection_end_what_waits_on_them() {
    let (lua, agent) = lua_with_agent(|mut agent| {
        agent.initialize();
        let new = agent.recv().expect("session/new");
        agent.refuse(&new, -32602, "cwd must be absolute");
        agent.new_session("s1");
        let prompt = agent.recv().expect("session/prompt");
        agent.refuse(&prompt, -32603, "model down");
        let _ = agent.recv().expect("session/prompt");
        agent.update("s1", &chunk("a"));
        // the agent goes away mid-turn
        agent.close();
    });
    let got = run(
        &lua,
        r#"
        local cx = assert(acp.Client.v1():connect(lines()))
        assert(cx:send_request({ protocol_version = 1 }))
        local none, e = cx:build_session("w"):start_session()
        assert(none == nil and e.kind == "rpc" and e.code == -32602 and e.reason == "cwd must be absolute", tostring(e))
        local session = assert(cx:build_session("/w"):start_session())
        assert(session:send_prompt("a"))
        local none, e = session:read_update()
        assert(none == nil and e.kind == "rpc" and e.code == -32603, tostring(e))

        -- the session goes on after an error
        assert(session:send_prompt("b"))
        assert(assert(session:read_update()).type == "update")
        local lost = failed(session:read_update())
        return lost .. " " .. failed(cx:build_session("/w"):start_session())
        "#,
    );
    assert_eq!(got, "closed closed");
    drop(lua);
    finished(agent);
}

#[test]
fn an_agent_that_hangs_up_ends_what_waits_on_it() {
    let (lua, agent) = lua_with_agent(|mut agent| {
        agent.initialize();
        agent.new_session("s1");
        let _ = agent.recv().expect("session/prompt");
        agent.update("s1", &chunk("a"));
        // what the script reads ends
        agent.close();
    });
    let got = run(
        &lua,
        r#"
        local cx = assert(acp.Client.v1():connect(lines()))
        assert(cx:send_request({ protocol_version = 1 }))
        local session = assert(cx:build_session("/w"):start_session())
        assert(session:send_prompt("a"))
        assert(assert(session:read_update()).type == "update")
        return failed(session:read_update()) .. " " .. failed(cx:build_session("/w"):start_session())
        "#,
    );
    assert_eq!(got, "closed closed");
    drop(lua);
    finished(agent);
}

#[test]
fn what_fails_before_initialize_is_an_error_with_a_kind() {
    // the agent answers nothing, and never hangs up
    let (lua, agent) = lua_with_agent(|mut agent| while agent.recv().is_some() {});
    let got = run(
        &lua,
        r#"
        local out = {}
        local function try(transport)
          -- the transport may end before the connection is up, or after
          local cx, refused = acp.Client.v1():connect(acp.Lines.from_functions(transport))
          table.insert(out, if cx then failed(cx:send_request({ protocol_version = 1 })) else refused.kind)
        end
        -- the agent's side is closed from the start
        try({ read = function(): string? return nil end, write = function(_: string) end })
        -- reading fails: and what it says is what the error says
        local reason
        local cx = assert(acp.Client.v1():connect(acp.Lines.from_functions({
          read = function(): string? error("the container is gone") end,
          write = function(_: string) end,
        })))
        local none, e = cx:send_request({ protocol_version = 1 })
        assert(none == nil and e.kind == "closed")
        table.insert(out, e.kind)
        -- writing fails
        try({ read = agent_read, write = function(_: string) error("the input is closed") end })
        return table.concat(out, " ")
        "#,
    );
    assert_eq!(got, "closed closed closed");
    drop(lua);
    // the agent's `recv` ends when the Lua state, and with it the sender of `agent_write`, is gone
    finished(agent);
}

#[test]
fn a_failed_transport_function_says_why_when_the_agent_had_said_nothing() {
    let (lua, agent) = lua_with_agent(|mut agent| while agent.recv().is_some() {});
    let got = run(
        &lua,
        r#"
        local cx = assert(acp.Client.v1():connect(acp.Lines.from_functions({
          read = agent_read,
          write = function(_: string) error("the input is closed") end,
        })))
        local none, e = cx:send_request({ protocol_version = 1 })
        assert(none == nil)
        return e.kind .. ": " .. e.reason
        "#,
    );
    assert!(got.starts_with("closed: "), "{got}");
    assert!(got.contains("the input is closed"), "{got}");
    drop(lua);
    finished(agent);
}

// ---------------------------------------------------------------------------------------------------------------
// closing, and the connection's life
// ---------------------------------------------------------------------------------------------------------------

#[test]
fn closing_the_connection_ends_every_later_call_and_stops_calling_the_transport() {
    let (lua, agent) = lua_with_agent(|mut agent| {
        agent.initialize();
        while agent.recv().is_some() {}
    });
    let got = run(
        &lua,
        r#"
        local reads, writes = 0, 0
        local cx = assert(acp.Client.v1():connect(acp.Lines.from_functions({
          read = function(): string? reads += 1 return agent_read() end,
          write = function(line: string) writes += 1 agent_write(line) end,
        })))
        assert(cx:send_request({ protocol_version = 1 }))
        local before_reads, before_writes = reads, writes
        cx:close()
        cx:close()
        local _, e = cx:build_session("/w"):start_session()
        local _, c = cx:send_notification({ session_id = "s1" })
        local _, i = cx:send_request({ protocol_version = 1 })
        assert(reads == before_reads and writes == before_writes, "the transport was called after close")
        return e.kind .. " " .. c.kind .. " " .. i.kind
        "#,
    );
    assert_eq!(got, "closed closed closed");
    drop(lua);
    finished(agent);
}

#[test]
fn a_read_that_closes_the_connection_ends_a_wait_the_agent_never_answers() {
    // the agent takes the lines and answers nothing: an application bounds `initialize` by closing the connection
    let (lua, agent) = lua_with_agent(|mut agent| while agent.recv().is_some() {});
    let got = run(
        &lua,
        r#"
        local cx
        local reads = 0
        cx = assert(acp.Client.v1():connect(acp.Lines.from_functions({
          -- the script's own deadline, here after the third wait
          read = function(): string?
            reads += 1
            if reads == 3 then
              cx:close()
              return nil
            end
            return nil
          end,
          write = agent_write,
        })))
        local e = failed(cx:send_request({ protocol_version = 1 }))
        return e
        "#,
    );
    assert_eq!(got, "closed");
    drop(lua);
    finished(agent);
}

#[test]
fn a_transport_function_may_only_close_its_own_connection() {
    let (lua, agent) = lua_with_agent(|mut agent| while agent.recv().is_some() {});
    let got = run(
        &lua,
        r#"
        local cx
        local seen = "none"
        cx = assert(acp.Client.v1():connect(acp.Lines.from_functions({
          read = function(): string?
            local none, e = cx:send_notification({ session_id = "s1" })
            seen = if none == nil then e.kind else "accepted"
            cx:close()
            return nil
          end,
          write = agent_write,
        })))
        failed(cx:send_request({ protocol_version = 1 }))
        return seen
        "#,
    );
    assert_eq!(got, "invalid_input");
    drop(lua);
    finished(agent);
}

/// An agent that asks for permission `5` (and `6` when `second`), sends an update, and then reports every line the client
/// writes to the test, in order, until the client's side is gone (`Null` is the end).
fn serve_permissions(second: bool, seen: Sender<Value>) -> impl FnOnce(Agent) + Send + 'static {
    move |mut agent| {
        agent.initialize();
        agent.new_session("s1");
        let _ = agent.recv().expect("session/prompt");
        let options = json!([{ "optionId": "yes", "name": "Allow", "kind": "allow_once" }]);
        agent.request_permission(&json!(5), "s1", &json!({ "toolCallId": "c5" }), &options);
        if second {
            agent.request_permission(&json!(6), "s1", &json!({ "toolCallId": "c6" }), &options);
        }
        agent.update("s1", &chunk("more"));
        loop {
            let line = agent.recv().unwrap_or(Value::Null);
            let end = line.is_null();
            let _ = seen.send(line);
            if end {
                break;
            }
        }
    }
}

/// `{ id, outcome }` of an answer to a permission request, `method` of anything else.
fn described(line: &Value) -> Value {
    match line["method"].as_str() {
        Some(method) => json!(method),
        None if line.is_null() => json!("end"),
        None => json!([line["id"], line["result"]["outcome"]["outcome"]]),
    }
}

#[test]
fn a_call_made_from_read_while_the_connection_reads_is_refused_before_it_changes_anything() {
    let (seen, said) = mpsc::channel::<Value>();
    let (lua, agent) = lua_with_agent(serve_permissions(false, seen));
    let got = run(
        &lua,
        r#"
        local nested = false
        local refused = {}
        local session, cx
        cx = assert(acp.Client.v1():connect(acp.Lines.from_functions({
          read = function(): string?
            if nested then
              nested = false
              table.insert(refused, failed(session:respond_permission("5", { outcome = "cancelled" })))
              table.insert(refused, failed(cx:send_notification({ session_id = "s1" })))
              table.insert(refused, failed(session:send_prompt("again")))
            end
            return agent_read()
          end,
          write = agent_write,
        })))
        assert(cx:send_request({ protocol_version = 1 }))
        session = assert(cx:build_session("/w"):start_session())
        assert(session:send_prompt("go"))
        assert(assert(session:read_update()).type == "request_permission")
        nested = true
        assert(assert(session:read_update()).type == "update")
        assert(#refused == 3, "the transport function was not called")
        -- the request is still waiting: nothing was answered, cancelled or queued by the refused calls
        assert(session:respond_permission("5", { outcome = "selected", option_id = "yes" }))
        return table.concat(refused, " ")
        "#,
    );
    assert_eq!(got, "invalid_input invalid_input invalid_input");
    drop(lua);
    finished(agent);
    let lines: Vec<Value> = said.try_iter().map(|line| described(&line)).collect();
    // initialize, session/new and the prompt were read by the agent before; what follows is only the real answer
    assert_eq!(lines, vec![json!([5, "selected"]), json!("end")]);
}

#[test]
fn a_call_made_from_write_while_the_connection_writes_is_refused_before_it_changes_anything() {
    let (seen, said) = mpsc::channel::<Value>();
    let (lua, agent) = lua_with_agent(serve_permissions(true, seen));
    let got = run(
        &lua,
        r#"
        local nested = false
        local refused = {}
        local session, cx
        cx = assert(acp.Client.v1():connect(acp.Lines.from_functions({
          read = agent_read,
          write = function(line: string)
            if nested then
              nested = false
              table.insert(refused, failed(session:respond_permission("6", { outcome = "cancelled" })))
              table.insert(refused, failed(cx:send_notification({ session_id = "s1" })))
              table.insert(refused, failed(session:send_prompt("again")))
            end
            agent_write(line)
          end,
        })))
        assert(cx:send_request({ protocol_version = 1 }))
        session = assert(cx:build_session("/w"):start_session())
        assert(session:send_prompt("go"))
        assert(assert(session:read_update()).type == "request_permission")
        assert(assert(session:read_update()).type == "request_permission")
        nested = true
        assert(session:respond_permission("5", { outcome = "selected", option_id = "yes" }))
        assert(#refused == 3, "the transport function was not called")
        -- request 6 is still waiting, and a later call writes nothing the refused calls left behind
        assert(session:respond_permission("6", { outcome = "selected", option_id = "yes" }))
        assert(cx:send_notification({ session_id = "s1" }))
        return table.concat(refused, " ")
        "#,
    );
    assert_eq!(got, "invalid_input invalid_input invalid_input");
    drop(lua);
    finished(agent);
    let lines: Vec<Value> = said.try_iter().map(|line| described(&line)).collect();
    assert_eq!(
        lines,
        vec![
            json!([5, "selected"]),
            json!([6, "selected"]),
            json!("session/cancel"),
            json!("end")
        ]
    );
}

#[test]
fn a_write_that_closes_the_connection_is_not_given_the_rest_of_the_batch() {
    let (seen, said) = mpsc::channel::<Value>();
    let (lua, agent) = lua_with_agent(serve_permissions(true, seen));
    let got = run(
        &lua,
        r#"
        local armed = false
        local writes = 0
        local session, cx
        cx = assert(acp.Client.v1():connect(acp.Lines.from_functions({
          read = agent_read,
          write = function(line: string)
            agent_write(line)
            if armed then
              writes += 1
              -- the first of a batch: two cancelled answers and the notification are waiting behind it
              cx:close()
            end
          end,
        })))
        assert(cx:send_request({ protocol_version = 1 }))
        session = assert(cx:build_session("/w"):start_session())
        assert(session:send_prompt("go"))
        assert(assert(session:read_update()).type == "request_permission")
        assert(assert(session:read_update()).type == "request_permission")
        armed = true
        cx:send_notification({ session_id = "s1" })
        local during = writes
        -- closing again is a no-op, later calls are refused as closed, and none reaches the transport
        cx:close()
        local _, a = cx:send_notification({ session_id = "s1" })
        local _, b = session:send_prompt("again")
        assert(writes == during, "the transport was written to after close")
        return during .. " " .. a.kind .. " " .. b.kind
        "#,
    );
    assert_eq!(got, "1 closed closed");
    drop(lua);
    finished(agent);
    let lines: Vec<Value> = said.try_iter().map(|line| described(&line)).collect();
    // only the first line of the batch reached the agent, then the end of the client's side
    assert_eq!(lines.len(), 2, "{lines:?}");
    assert_eq!(lines[0][1], json!("cancelled"), "{lines:?}");
    assert_eq!(lines[1], json!("end"));
}

#[test]
fn a_session_keeps_its_connection_open_when_the_connection_handle_is_collected() {
    let (lua, agent) = lua_with_agent(|mut agent| {
        agent.initialize();
        agent.new_session("s1");
        let prompt = agent.recv().expect("session/prompt");
        agent.update("s1", &chunk("still here"));
        agent.answer(&prompt, json!({ "stopReason": "end_turn" }));
    });
    // the connection and its builder are locals of the first script: only the session is kept
    run(
        &lua,
        r#"
        local cx = assert(acp.Client.v1():connect(lines()))
        assert(cx:send_request({ protocol_version = 1 }))
        SESSION = assert(cx:build_session("/w"):start_session())
        return ""
        "#,
    );
    lua.gc_collect().expect("collect");
    lua.gc_collect().expect("collect");
    let got = run(
        &lua,
        r#"
        assert(SESSION:send_prompt("hi"))
        local messages, stop = turn(SESSION)
        return messages[1].update.content.text .. " " .. stop
        "#,
    );
    assert_eq!(got, "still here end_turn");
    drop(lua);
    finished(agent);
}

#[test]
fn a_collected_session_answers_its_waiting_permission_cancelled_with_the_next_call() {
    let (seen, said) = mpsc::channel::<Value>();
    let (lua, agent) = lua_with_agent(move |mut agent| {
        agent.initialize();
        agent.new_session("s1");
        let _ = agent.recv().expect("session/prompt");
        agent.request_permission(
            &json!(3),
            "s1",
            &json!({ "toolCallId": "c" }),
            &json!([{ "optionId": "yes", "name": "Allow", "kind": "allow_once" }]),
        );
        // the permission is answered `cancelled` when the session is collected; the line goes with the next call
        let _ = seen.send(agent.recv().expect("the cancelled answer"));
    });
    let got = run(
        &lua,
        r#"
        CX = assert(acp.Client.v1():connect(lines()))
        assert(CX:send_request({ protocol_version = 1 }))
        do
          local session = assert(CX:build_session("/w"):start_session())
          assert(session:send_prompt("go"))
          assert(assert(session:read_update()).type == "request_permission")
        end
        return ""
        "#,
    );
    assert_eq!(got, "");
    lua.gc_collect().expect("collect");
    lua.gc_collect().expect("collect");
    // any call that pumps gives the line to the agent
    run(
        &lua,
        r#"assert(CX:send_notification({ session_id = "s1" })) return """#,
    );
    let answer = said.recv().expect("the answer");
    assert_eq!(
        (&answer["id"], &answer["result"]["outcome"]),
        (&json!(3), &json!({ "outcome": "cancelled" }))
    );
    drop(lua);
    finished(agent);
}

// ---------------------------------------------------------------------------------------------------------------
// the end of a turn with a permission request still outstanding
// ---------------------------------------------------------------------------------------------------------------

/// An agent that, on the prompt, asks for permission `5` and ends the turn without waiting for the answer: with the
/// answer to the prompt, or with an error when `fail`. It keeps its side open until the client's is gone.
fn serve_unanswered_permission(fail: bool) -> impl FnOnce(Agent) + Send + 'static {
    move |mut agent| {
        agent.initialize();
        agent.new_session("s1");
        let prompt = agent.recv().expect("session/prompt");
        agent.request_permission(
            &json!(5),
            "s1",
            &json!({ "toolCallId": "c1" }),
            &json!([{ "optionId": "yes", "name": "Allow", "kind": "allow_once" }]),
        );
        // the turn ends with the request unanswered
        if fail {
            agent.refuse(&prompt, -32603, "the turn failed");
        } else {
            agent.answer(&prompt, json!({ "stopReason": "end_turn" }));
        }
        while agent.recv().is_some() {}
    }
}

/// Run `ending`, the script's last steps, on a connection whose `write` records every line it is given. Returns what
/// `ending` returned and the lines recorded by the time it did: the script makes no client call after `ending`'s last,
/// so a line recorded by then was written inside a call, and no later call pumped the connection to carry it.
fn ended_turn(fail: bool, ending: &str) -> (String, Vec<Value>) {
    let (lua, agent) = lua_with_agent(serve_unanswered_permission(fail));
    let got = run(
        &lua,
        &format!(
            r#"
        local written = {{}}
        local cx = assert(acp.Client.v1():connect(acp.Lines.from_functions({{
          read = agent_read,
          write = function(line: string)
            table.insert(written, line)
            agent_write(line)
          end,
        }})))
        assert(cx:send_request({{ protocol_version = 1 }}))
        local session = assert(cx:build_session("/w"):start_session())
        assert(session:send_prompt("go"))
        local asked = assert(session:read_update())
        assert(asked.type == "request_permission" and asked.id == "5", asked.type)
        local result = (function()
          {ending}
        end)()
        return result .. "\n" .. table.concat(written, "\n")
        "#
        ),
    );
    drop(lua);
    finished(agent);
    let (result, lines) = got
        .split_once('\n')
        .expect("the result and the lines written");
    let lines = lines
        .lines()
        .map(|line| serde_json::from_str(line).expect("the client writes JSON"))
        .collect();
    (result.to_string(), lines)
}

/// The line the client wrote to answer the agent's permission request 5.
fn answer_to_permission(lines: &[Value]) -> Option<&Value> {
    lines
        .iter()
        .find(|line| line["id"] == json!(5) && line.get("method").is_none())
}

#[test]
fn the_end_of_a_turn_writes_the_cancelled_answer_for_a_permission_request_still_waiting() {
    let (got, lines) = ended_turn(
        false,
        r#"
        local ended = assert(session:read_update())
        assert(ended.type == "prompt_response")
        return ended.stop_reason
        "#,
    );
    assert_eq!(got, "end_turn");
    let answer = answer_to_permission(&lines).unwrap_or_else(|| {
        panic!("the cancelled answer was not written before the turn's end was returned: {lines:?}")
    });
    assert_eq!(
        answer["result"]["outcome"],
        json!({ "outcome": "cancelled" })
    );
}

#[test]
fn a_failed_turn_writes_the_cancelled_answer_for_a_permission_request_still_waiting() {
    let (got, lines) = ended_turn(
        true,
        r#"
        local r, e = session:read_update()
        assert(r == nil, "expected the turn's error")
        return e.kind
        "#,
    );
    assert_eq!(got, "rpc");
    let answer = answer_to_permission(&lines).unwrap_or_else(|| {
        panic!(
            "the cancelled answer was not written before the turn's error was returned: {lines:?}"
        )
    });
    assert_eq!(
        answer["result"]["outcome"],
        json!({ "outcome": "cancelled" })
    );
}

// ---------------------------------------------------------------------------------------------------------------
// over real pipes
// ---------------------------------------------------------------------------------------------------------------

#[test]
fn over_pipes_a_turn_streams_asks_for_permission_and_ends_with_the_answer() {
    // an agent on the other end of two OS pipes, as a program's standard streams: lines in, lines out
    let (client_reads, agent_writes) = std::io::pipe().expect("pipe");
    let (agent_reads, client_writes) = std::io::pipe().expect("pipe");
    let agent = std::thread::spawn(move || {
        let mut input = BufReader::new(agent_reads);
        let mut output = agent_writes;
        let mut recv = || -> Value {
            let mut line = String::new();
            input.read_line(&mut line).expect("a line");
            serde_json::from_str(&line).expect("JSON")
        };
        let mut send = |message: Value| writeln!(output, "{message}").expect("a line out");
        let initialize = recv();
        send(
            json!({ "jsonrpc": "2.0", "id": initialize["id"], "result": { "protocolVersion": 1 } }),
        );
        let new = recv();
        send(json!({ "jsonrpc": "2.0", "id": new["id"], "result": { "sessionId": "p1" } }));
        let prompt = recv();
        send(json!({
            "jsonrpc": "2.0", "method": "session/update",
            "params": { "sessionId": "p1", "update": chunk("pipe") }
        }));
        send(json!({
            "jsonrpc": "2.0", "id": 5, "method": "session/request_permission",
            "params": {
                "sessionId": "p1", "toolCall": { "toolCallId": "c" },
                "options": [{ "optionId": "ok", "name": "Ok", "kind": "allow_once" }]
            }
        }));
        let answer = recv();
        assert_eq!(
            answer["result"]["outcome"],
            json!({ "outcome": "selected", "optionId": "ok" })
        );
        send(
            json!({ "jsonrpc": "2.0", "id": prompt["id"], "result": { "stopReason": "end_turn" } }),
        );
        // the client's side ends when the Lua state goes: nothing more to read
        let mut rest = String::new();
        input.read_line(&mut rest).expect("the end");
        assert_eq!(rest, "");
    });
    let lua = neoc_module::testing::lua();
    let module = crate::agent_client_protocol(&lua).expect("the module opens");
    lua.globals().set("acp", module).expect("a global");
    let mut reader = BufReader::new(client_reads);
    let read = lua
        .create_function_mut(move |_, ()| {
            let mut line = String::new();
            match reader.read_line(&mut line) {
                Ok(0) => Ok(None),
                Ok(_) => Ok(Some(line.trim_end().to_owned())),
                Err(e) => Err(mlua::Error::runtime(e.to_string())),
            }
        })
        .expect("read");
    let mut writer = client_writes;
    let write = lua
        .create_function_mut(move |_, line: String| {
            writeln!(writer, "{line}").map_err(|e| mlua::Error::runtime(e.to_string()))?;
            writer
                .flush()
                .map_err(|e| mlua::Error::runtime(e.to_string()))
        })
        .expect("write");
    lua.globals().set("pipe_read", read).expect("global");
    lua.globals().set("pipe_write", write).expect("global");
    let got: String = lua
        .load(
            r#"
            local cx = assert(acp.Client.v1():connect(acp.Lines.from_functions({ read = pipe_read, write = pipe_write })))
            assert(cx:send_request({ protocol_version = 1 }))
            local session = assert(cx:build_session("/w"):start_session())
            assert(session:send_prompt("go"))
            local out = {}
            while true do
              local m = assert(session:read_update())
              if m.type == "prompt_response" then table.insert(out, m.stop_reason) break end
              if m.type == "request_permission" then
                assert(session:respond_permission(m.id, { outcome = "selected", option_id = "ok" }))
              else
                table.insert(out, m.update.content.text)
              end
            end
            return table.concat(out, " ")
            "#,
        )
        .eval()
        .unwrap_or_else(|e| panic!("script failed: {e}"));
    assert_eq!(got, "pipe end_turn");
    drop(lua);
    finished(agent);
}
