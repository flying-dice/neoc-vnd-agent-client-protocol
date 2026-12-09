//! Unit benches: instructions per call of the module's own functions, counted by callgrind (gungraun), with Luau
//! embedded. Deterministic, so a change of 1% shows. The neoc module kit runs them (`kit units`, and
//! `-- --save-baseline=NAME` / `-- --baseline=NAME` to compare).
//!
//! The agent is bench/workloads.lua's scripted agent, the one the kit's bench times against the Lute reference, served by
//! two functions of the script's own: no thread, no socket, nothing outside the Lua state. Each bench builds its Lua
//! state, connection and session in a setup that is not counted, and returns the state, so that dropping it is not
//! counted either.

use std::hint::black_box;

use gungraun::prelude::*;
use neoc_module::mlua::prelude::*;

/// bench/workloads.lua's sizes: the chunks of a small and of a large turn.
const WORKLOADS: &str = include_str!("../bench/workloads.lua");

/// A Lua state as neoc sets one up, with the module as `acp` and the workloads as `workloads`.
fn state() -> Lua {
    let lua = neoc_module::testing::lua();
    let exports = agent_client_protocol::agent_client_protocol(&lua).unwrap();
    lua.globals().set("acp", exports).unwrap();
    let workloads: LuaTable = lua.load(WORKLOADS).eval().expect("workloads.lua runs");
    lua.globals().set("workloads", workloads).unwrap();
    lua
}

/// Luau that defines `connect(chunks)`: an initialized connection to a new scripted agent.
const CONNECT: &str = r#"
function connect(chunks)
    local agent = workloads.agent({ quiet = true, chunks = chunks })
    local transport = acp.Lines.from_functions({ read = agent.read, write = agent.write })
    local cx = assert(acp.Client.v1():name("units"):connect(transport))
    assert(cx:send_request({ protocol_version = 1 }))
    return cx
end
"#;

fn chunks(size: &str) -> usize {
    let lua = state();
    let workloads: LuaTable = lua.globals().get("workloads").unwrap();
    workloads
        .get::<LuaTable>("sizes")
        .unwrap()
        .get(size)
        .unwrap()
}

// connect and initialize: the runtime, the SDK's connection and the first request.
fn connecting(_: ()) -> (Lua, LuaFunction) {
    let lua = state();
    lua.load(CONNECT).exec().unwrap();
    let call: LuaFunction = lua
        .load(
            r#"return function()
                local cx = connect(0)
                cx:close()
            end"#,
        )
        .eval()
        .unwrap();
    (lua, call)
}

#[library_benchmark]
#[bench::connect_initialize(args = (()), setup = connecting)]
fn connect_initialize((lua, call): (Lua, LuaFunction)) -> (Lua, LuaFunction) {
    black_box(&call).call::<()>(()).unwrap();
    (lua, call)
}

// start a session on a connection that is up.
fn starting(_: ()) -> (Lua, LuaFunction) {
    let lua = state();
    lua.load(CONNECT).exec().unwrap();
    let call: LuaFunction = lua
        .load(
            r#"local cx = connect(0)
            return function()
                return assert(cx:build_session("/w"):start_session())
            end"#,
        )
        .eval()
        .unwrap();
    (lua, call)
}

#[library_benchmark]
#[bench::start_session(args = (()), setup = starting)]
fn start_session((lua, call): (Lua, LuaFunction)) -> (Lua, LuaValue) {
    let session: LuaValue = black_box(&call).call(()).unwrap();
    (lua, session)
}

// a turn: the prompt and every message up to the answer, of a small and of a large turn.
fn turning(size: &str) -> (Lua, LuaFunction) {
    let count = chunks(size);
    let lua = state();
    lua.load(CONNECT).exec().unwrap();
    let call: LuaFunction = lua
        .load(format!(
            r#"local cx = connect({count})
            local session = assert(cx:build_session("/w"):start_session())
            return function()
                assert(session:send_prompt("go"))
                local n = 0
                while true do
                    local message = assert(session:read_update())
                    if message.type == "prompt_response" then return n end
                    n += 1
                end
            end"#
        ))
        .eval()
        .unwrap();
    (lua, call)
}

#[library_benchmark]
#[bench::small(args = ("small"), setup = turning)]
#[bench::large(args = ("large"), setup = turning)]
fn turn((lua, call): (Lua, LuaFunction)) -> (Lua, usize) {
    let messages: usize = black_box(&call).call(()).unwrap();
    (lua, messages)
}

library_benchmark_group!(name = calls; benchmarks = connect_initialize, start_session, turn);
main!(library_benchmark_groups = calls);
