-- agent_client_protocol's operations for the kit's bench: this module under neoc, and a hand-written Luau client of the
-- same JSON-RPC calls (bench.lute.luau) on Lute. Both talk to the identical scripted agent of workloads.lua through
-- two functions of the script's own, so the same calls run on both sides.
local harness = require("harness")
local workloads = require("workloads")
local acp = require("agent_client_protocol")

local function connect(agent)
    local transport = acp.Lines.from_functions({ read = agent.read, write = agent.write })
    local cx = assert(acp.Client.v1():name("bench"):connect(transport))
    local init = assert(cx:send_request({ protocol_version = 1 }))
    return cx, init
end

-- One turn on a session: the prompt, then every message up to the answer. The result is what the agent said, and why
-- the turn ended.
local function turn(session)
    assert(session:send_prompt("go"))
    local parts = {}
    while true do
        local message = assert(session:read_update())
        if message.type == "prompt_response" then
            return table.concat(parts) .. "|" .. message.stop_reason
        end
        if message.type == "update" and message.update.type == "agent_message_chunk" then
            parts[#parts + 1] = message.update.content.text
        end
    end
end

local operations = {
    -- a connection made, initialized and closed
    {
        name = "connect_initialize",
        fn = function(_)
            local cx, init = connect(workloads.agent({ quiet = true }))
            cx:close()
            return init.agent_info.name
        end,
        input = 0,
    },
}

-- a session started on a connection that is up
do
    local cx = connect(workloads.agent({ quiet = true }))
    table.insert(operations, {
        name = "start_session",
        fn = function(_)
            return assert(cx:build_session("/w"):start_session()).session_id
        end,
        input = 0,
    })
end

-- a turn of each size, on a session of a connection that is up
for _, size in ipairs({ "small", "large" }) do
    local cx = connect(workloads.agent({ quiet = true, chunks = workloads.sizes[size] }))
    local session = assert(cx:build_session("/w"):start_session())
    table.insert(operations, {
        name = "turn_" .. size,
        fn = function(_)
            return turn(session)
        end,
        input = 0,
    })
end

harness.run(operations)
