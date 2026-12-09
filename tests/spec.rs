//! The executable spec: the Gherkin features in `features/`, plus the standard ones neoc-module-spec ships (require,
//! types, performance), run against the built module as a black box by the neoc module kit (`neoc-kit spec`).
//!
//! Every scenario is one Luau script that talks to the scripted agent of `bench/workloads.lua`, which lives in the
//! script and speaks ACP v1 through the two functions `Lines.from_functions` carries: nothing is dialled and nothing
//! outside the scenario is touched. The agent's options are what the `Given` steps say; the `When` steps are the
//! script a user would write.

use cucumber::{given, then, when};
use neoc_module_spec::Spec;

/// bench/workloads.lua: the agent the scenarios talk to (and the benches time), run inside the script.
const WORKLOADS: &str = include_str!("../bench/workloads.lua");

/// The options of the scenario's agent, as the entries of a Luau table.
#[derive(Default)]
struct Agent(Vec<String>);

impl Agent {
    fn table(&self) -> String {
        format!("{{ {} }}", self.0.join(", "))
    }
}

/// Luau every scenario script has, after the module as `agent_client_protocol`.
const PRELUDE: &str = r#"
local acp = agent_client_protocol
local workloads = (function()
__WORKLOADS__
end)()
local agent = workloads.agent(__AGENT__)
local function transport()
  return acp.Lines.from_functions({ read = agent.read, write = agent.write })
end
-- a connection that is initialized
local function open()
  local cx = assert(acp.Client.v1():name("spec"):connect(transport()))
  local init = assert(cx:send_request({ protocol_version = 1 }))
  return cx, init
end
-- the kind of an error, from what a call returned
local function kind(r, e)
  assert(r == nil, "expected an error")
  return e.kind
end
-- a turn read to its end: what the agent said and why it ended, or `nil, err`; `answer` is what a permission request
-- is answered with
local function turn(session, answer)
  local parts = {}
  while true do
    local message, err = session:read_update()
    if message == nil then return nil, err end
    if message.type == "prompt_response" then
      return table.concat(parts), message.stop_reason
    elseif message.type == "request_permission" then
      assert(session:respond_permission(message.id, answer or { outcome = "cancelled" }))
    elseif message.update.type == "agent_message_chunk" and message.update.content.type == "text" then
      parts[#parts + 1] = message.update.content.text
    end
  end
end
-- the same, as one line
local function summary(session, answer)
  local text, stop = turn(session, answer)
  if text == nil then return nil, stop end
  return text .. "|" .. stop
end
"#;

/// The scenario's script: the prelude with its agent, then `body`, which `return`s what the Then steps judge.
fn script(world: &mut Spec, body: &str) {
    let agent = world.state::<Agent>().table();
    let prelude = PRELUDE
        .replace("__WORKLOADS__", WORKLOADS)
        .replace("__AGENT__", &agent);
    world.call = Some(format!("(function()\n{prelude}\n{body}\nend)()"));
}

// ---------------------------------------------------------------- the agent

#[given(regex = r"^an agent that says (\d+) message chunks? in answer to a prompt$")]
fn chunks(world: &mut Spec, count: usize) {
    world.state::<Agent>().0.push(format!("chunks = {count}"));
}

#[given(regex = r"^an agent that says (\d+) message chunks? of (\d+) (KB|MB) each$")]
fn big_chunks(world: &mut Spec, count: usize, amount: usize, unit: String) {
    let bytes = amount * if unit == "MB" { 1 << 20 } else { 1 << 10 };
    let agent = world.state::<Agent>();
    agent.0.push(format!("chunks = {count}"));
    agent.0.push(format!("words = string.rep(\"x\", {bytes})"));
}

#[given(regex = r"^an agent that asks permission half way through its turn$")]
fn permission(world: &mut Spec) {
    world.state::<Agent>().0.push("permission = true".into());
}

#[given(regex = r"^an agent that asks to read a file before it answers$")]
fn file_request(world: &mut Spec) {
    world.state::<Agent>().0.push("fs_request = true".into());
}

#[given(regex = r"^an agent that replays a loaded session's history$")]
fn history(world: &mut Spec) {
    world.state::<Agent>().0.push("history = true".into());
}

#[given(regex = r#"^an agent that answers (\S+) with the error (-?\d+) "([^"]*)"$"#)]
fn refuses(world: &mut Spec, method: String, code: i64, message: String) {
    world.state::<Agent>().0.push(format!(
        "refuse = {{ method = \"{method}\", code = {code}, message = \"{message}\" }}"
    ));
}

#[given(regex = r"^an agent that answers initialize with protocol version (\d+)$")]
fn protocol(world: &mut Spec, version: u32) {
    world
        .state::<Agent>()
        .0
        .push(format!("protocol = {version}"));
}

#[given(regex = r"^an agent that sends updates of kinds ACP v1 does not have$")]
fn unknown_updates(world: &mut Spec) {
    world
        .state::<Agent>()
        .0
        .push("unknown_update = true".into());
}

#[given(regex = r"^an agent that hangs up in the middle of its turn$")]
fn hangs_up(world: &mut Spec) {
    world.state::<Agent>().0.push("hang_up = true".into());
}

#[given(regex = r#"^an agent that answers a prompt with the error "([^"]*)"$"#)]
fn prompt_error(world: &mut Spec, message: String) {
    world
        .state::<Agent>()
        .0
        .push(format!("prompt_error = \"{message}\""));
}

#[given(regex = r"^an agent that sends a line that is not JSON before each answer$")]
fn garbage(world: &mut Spec) {
    world.state::<Agent>().0.push("garbage = true".into());
}

// ---------------------------------------------------------------- connecting

#[when(regex = r"^I connect and initialize$")]
fn connect(world: &mut Spec) {
    script(
        world,
        r#"
        local cx, init = open()
        local caps = init.agent_capabilities
        return `{init.protocol_version} {init.agent_info.name} {init.agent_info.title} {caps.load_session} {caps.prompt_capabilities.image} {caps.prompt_capabilities.audio} {#init.auth_methods}`
        "#,
    );
}

#[when(regex = r"^I initialize and ask how it ends$")]
fn initialize_ends(world: &mut Spec) {
    script(
        world,
        r#"
        local cx = assert(acp.Client.v1():connect(transport()))
        local init, e = cx:send_request({ protocol_version = 1 })
        if init then return "ok" end
        return `{e.kind} {e.code}`
        "#,
    );
}

#[when(regex = r"^I connect twice over the same transport$")]
fn connect_twice(world: &mut Spec) {
    script(
        world,
        r#"
        local lines = transport()
        assert(acp.Client.v1():connect(lines))
        return kind(acp.Client.v1():connect(lines))
        "#,
    );
}

#[when(regex = r"^I make a transport from (.+)$")]
fn bad_transport(world: &mut Spec, what: String) {
    script(
        world,
        &format!(
            r#"
            local ok = pcall(acp.Lines.from_functions :: any, {what})
            return if ok then "accepted" else "raised"
            "#
        ),
    );
}

// ---------------------------------------------------------------- sessions

#[when(regex = r#"^I start a session in "([^"]*)"$"#)]
fn start_session(world: &mut Spec, cwd: String) {
    script(
        world,
        &format!(
            r#"
            local cx = open()
            local session = assert(cx:build_session("{cwd}"):start_session())
            return `{{session.session_id}} {{agent.saw('"cwd":"{cwd}"')}}`
            "#
        ),
    );
}

#[when(regex = r"^I start a session with (a stdio|an http) MCP server$")]
fn mcp_server(world: &mut Spec, kind: String) {
    let (server, wire) = if kind == "a stdio" {
        (
            r#"{ type = "stdio", name = "local", command = "run", args = { "a" }, env = { { name = "K", value = "v" } } }"#,
            r#"{"name":"local","command":"run","args":["a"],"env":[{"name":"K","value":"v"}]}"#,
        )
    } else {
        (
            r#"{ type = "http", name = "web", url = "http://127.0.0.1:1/mcp", headers = { { name = "Authorization", value = "Bearer k" } } }"#,
            r#"{"type":"http","name":"web","url":"http://127.0.0.1:1/mcp","headers":[{"name":"Authorization","value":"Bearer k"}]}"#,
        )
    };
    script(
        world,
        &format!(
            r#"
            local cx = open()
            assert(cx:build_session("/w"):with_mcp_server({server}):start_session())
            return agent.saw('{wire}')
            "#
        ),
    );
}

#[when(regex = r"^I start a session with a stdio MCP server that has no arguments or variables$")]
fn bare_mcp_server(world: &mut Spec) {
    script(
        world,
        r#"
        local cx = open()
        assert(cx:build_session("/w")
          :with_mcp_server({ type = "stdio", name = "bare", command = "go", args = {}, env = {} })
          :start_session())
        return agent.saw('{"name":"bare","command":"go","args":[],"env":[]}')
        "#,
    );
}

#[when(regex = r#"^I load the session "([^"]*)"$"#)]
fn load_session(world: &mut Spec, id: String) {
    script(
        world,
        &format!(
            r#"
            local cx = open()
            local loaded = assert(cx:load_session("{id}", "/w"):start_session())
            return `{{loaded.session_id}} {{loaded.modes.current_mode_id}} {{loaded.modes.available_modes[1].name}}`
            "#
        ),
    );
}

#[when(regex = r"^I start a session and ask how it ends$")]
fn session_ends(world: &mut Spec) {
    script(
        world,
        r#"
        local cx = open()
        local session, e = cx:build_session("/w"):start_session()
        if session then return "ok" end
        return `{e.kind} {e.code} {e.reason}`
        "#,
    );
}

// ---------------------------------------------------------------- turns

#[when(regex = r#"^I send the prompt "([^"]*)" and read the turn$"#)]
fn read_turn(world: &mut Spec, prompt: String) {
    script(
        world,
        &format!(
            r#"
            local cx = open()
            local session = assert(cx:build_session("/w"):start_session())
            assert(session:send_prompt("{prompt}"))
            return summary(session)
            "#
        ),
    );
}

#[when(regex = r#"^I read the turn, answering permission requests with the option "([^"]*)"$"#)]
fn read_turn_answering(world: &mut Spec, option: String) {
    script(
        world,
        &format!(
            r#"
            local cx = open()
            local session = assert(cx:build_session("/w"):start_session())
            assert(session:send_prompt("go"))
            local text = assert(turn(session, {{ outcome = "selected", option_id = "{option}" }}))
            return `{{text}}|{{agent.option}}`
            "#
        ),
    );
}

#[when(regex = r"^I read the turn and the agent's file request is refused$")]
fn read_turn_refusing(world: &mut Spec) {
    script(
        world,
        r#"
        local cx = open()
        local session = assert(cx:build_session("/w"):start_session())
        assert(session:send_prompt("go"))
        local text = assert(turn(session))
        return `{text} {agent.refused}`
        "#,
    );
}

#[when(regex = r"^I cancel the turn while a permission request waits$")]
fn cancel_waiting(world: &mut Spec) {
    script(
        world,
        r#"
        local cx = open()
        local session = assert(cx:build_session("/w"):start_session())
        assert(session:send_prompt("go"))
        local waiting = assert(session:read_update())
        while waiting.type ~= "request_permission" do waiting = assert(session:read_update()) end
        assert(cx:send_notification({ session_id = session.session_id }))
        -- the request is answered once: by the cancel
        local again = kind(session:respond_permission(waiting.id, { outcome = "cancelled" }))
        local text, stop = turn(session)
        return `{stop} {agent.permission} {agent.cancelled} {again}`
        "#,
    );
}

#[when(regex = r"^I read the turn and note the kinds of what the agent sent$")]
fn turn_kinds(world: &mut Spec) {
    script(
        world,
        r#"
        local cx = open()
        local session = assert(cx:build_session("/w"):start_session())
        assert(session:send_prompt("go"))
        local kinds = {}
        while true do
          local message = assert(session:read_update())
          if message.type == "prompt_response" then break end
          if message.update.type == "other" then
            table.insert(kinds, `other:{message.update.session_update}:{message.update.update.sessionUpdate}`)
          else
            table.insert(kinds, message.update.type)
          end
        end
        return table.concat(kinds, " ")
        "#,
    );
}

#[when(regex = r"^I read two turns in a row$")]
fn two_turns(world: &mut Spec) {
    script(
        world,
        r#"
        local cx = open()
        local session = assert(cx:build_session("/w"):start_session())
        assert(session:send_prompt("1"))
        local first, e = turn(session)
        local failed = if first == nil then `{e.kind} {e.code} {e.reason}` else first
        assert(session:send_prompt("2"))
        local second = turn(session)
        return `{failed} / {second}`
        "#,
    );
}

#[when(regex = r"^I read the turn and measure what the agent said$")]
fn measure_turn(world: &mut Spec) {
    script(
        world,
        r#"
        local cx = open()
        local session = assert(cx:build_session("/w"):start_session())
        assert(session:send_prompt("go"))
        local text, stop = assert(turn(session))
        return `{#text} {stop}`
        "#,
    );
}

#[when(regex = r"^I read the turn and then ask for the next message$")]
fn after_turn(world: &mut Spec) {
    script(
        world,
        r#"
        local cx = open()
        local session = assert(cx:build_session("/w"):start_session())
        assert(session:send_prompt("go"))
        local text, e = turn(session)
        -- the turn ended with the agent's side
        local next = session:read_update()
        local second, e2 = session:read_update()
        return `{if text == nil then "lost" else text} {kind(second, e2)}`
        "#,
    );
}

#[when(regex = r"^I send a prompt of (\d+) blocks and read its turn$")]
fn prompt_blocks(world: &mut Spec, count: usize) {
    script(
        world,
        &format!(
            r#"
            local cx = open()
            local session = assert(cx:build_session("/w"):start_session())
            local blocks = {{}}
            for i = 1, {count} do blocks[i] = {{ type = "text", text = "block " .. i }} end
            assert(session:send_prompt_blocks(blocks))
            local text, stop = turn(session)
            return `{{text}} {{agent.saw('"text":"block {count}"')}}`
            "#
        ),
    );
}

// ---------------------------------------------------------------- closing

#[when(regex = r"^I close the connection and use it again$")]
fn close_then_use(world: &mut Spec) {
    script(
        world,
        r#"
        local cx = open()
        cx:close()
        cx:close()
        local a = kind(cx:build_session("/w"):start_session())
        local b = kind(cx:send_notification({ session_id = "s1" }))
        local c = kind(cx:send_request({ protocol_version = 1 }))
        return `{a} {b} {c}`
        "#,
    );
}

#[when(regex = r"^I close the connection from the transport's read while the agent says nothing$")]
fn close_from_read(world: &mut Spec) {
    script(
        world,
        r#"
        local cx
        local waits = 0
        cx = assert(acp.Client.v1():connect(acp.Lines.from_functions({
          read = function(): string?
            waits += 1
            cx:close()
            return nil
          end,
          write = function(_: string) end,
        })))
        return `{kind(cx:send_request({ protocol_version = 1 }))} {waits}`
        "#,
    );
}

#[when(regex = r"^a transport function calls another call on its own connection$")]
fn reenter(world: &mut Spec) {
    script(
        world,
        r#"
        local cx
        local seen = "none"
        cx = assert(acp.Client.v1():connect(acp.Lines.from_functions({
          read = function(): string?
            local r, e = cx:send_notification({ session_id = "s1" })
            seen = if r == nil then e.kind else "accepted"
            cx:close()
            return nil
          end,
          write = function(_: string) end,
        })))
        cx:send_request({ protocol_version = 1 })
        return seen
        "#,
    );
}

#[when(regex = r#"^the transport's (read|write) raises the error "([^"]*)"$"#)]
fn transport_raises(world: &mut Spec, which: String, message: String) {
    let (read, write) = if which == "read" {
        (
            format!("function(): string? error(\"{message}\") end"),
            "function(_: string) end".to_owned(),
        )
    } else {
        (
            "agent.read".to_owned(),
            format!("function(_: string) error(\"{message}\") end"),
        )
    };
    script(
        world,
        &format!(
            r#"
            local cx = assert(acp.Client.v1():connect(acp.Lines.from_functions({{ read = {read}, write = {write} }})))
            local r, e = cx:send_request({{ protocol_version = 1 }})
            return `{{kind(r, e)}}: {{e.reason}}`
            "#
        ),
    );
}

// ---------------------------------------------------------------- the answers

#[then(regex = r#"^the answer mentions "([^"]*)"$"#)]
fn answer_mentions(world: &mut Spec, text: String) {
    let got = world.value_text();
    assert!(got.contains(&text), "{got:?} does not mention {text:?}");
}

fn main() {
    // SAFETY: nothing else has started: no thread reads the environment yet, and every neoc the spec runs inherits it.
    // Plain-text diagnostics: miette's narrow fallback width would break `neoc-{module}` at the hyphen.
    unsafe { std::env::set_var("NO_GRAPHICS", "1") };
    neoc_module_spec::run(env!("CARGO_MANIFEST_DIR"));
}
