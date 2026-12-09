-- agent_client_protocol's reference on Lute: a minimal client written for this benchmark, in Luau over Lute's own
-- `@std/json`. It makes the same calls as bench.lua (initialize, session/new, a prompt and the messages of its turn)
-- against the same scripted agent, and builds the same message tables for what the agent says. No ACP client for Lute
-- exists to compare with; this is what a script would write by hand. It is NOT an ACP implementation: it does not
-- check the agent's answers against the ACP schema, keep a session's messages apart, or answer the agent's requests,
-- all of which the module does through the official SDK.
local harness = require("./harness")
local workloads = require("./workloads")
local json = require("@std/json")
local process = require("@lute/process")

local function connect(agent)
	local next_id = 0
	local connection = {}

	local function send(method: string, params: any): number
		local id = next_id
		next_id += 1
		agent.write(json.serialize({ jsonrpc = "2.0", id = id, method = method, params = params }))
		return id
	end

	local function read(): any
		local line = agent.read()
		if line == nil then
			error("the agent closed the connection")
		end
		return json.deserialize(line)
	end

	local function answer(id: number): any
		while true do
			local message = read()
			if message.id == id then
				if message.error then
					error(message.error.message)
				end
				return message.result
			end
		end
	end

	function connection.initialize()
		local result = answer(send("initialize", {
			protocolVersion = 1,
			clientCapabilities = { fs = { readTextFile = false, writeTextFile = false }, terminal = false },
			clientInfo = { name = "bench", version = "0" },
		}))
		return { protocol_version = result.protocolVersion, agent_info = result.agentInfo }
	end

	function connection.new_session(cwd: string)
		local result = answer(send("session/new", { cwd = cwd, mcpServers = {} }))
		return result.sessionId
	end

	function connection.prompt(session: string, text: string): string
		local id = send("session/prompt", { sessionId = session, prompt = { { type = "text", text = text } } })
		local parts = {}
		while true do
			local message = read()
			if message.method == "session/update" then
				local update = message.params.update
				local read_update = { type = "update", update = { type = update.sessionUpdate, content = update.content } }
				if read_update.update.type == "agent_message_chunk" and read_update.update.content.type == "text" then
					parts[#parts + 1] = read_update.update.content.text
				end
			elseif message.id == id then
				if message.error then
					error(message.error.message)
				end
				return table.concat(parts) .. "|" .. message.result.stopReason
			end
		end
	end

	return connection
end

local operations = {
	{
		name = "connect_initialize",
		fn = function(_)
			local connection = connect(workloads.agent({ quiet = true }))
			return connection.initialize().agent_info.name
		end,
		input = 0,
	},
}

do
	local connection = connect(workloads.agent({ quiet = true }))
	connection.initialize()
	table.insert(operations, {
		name = "start_session",
		fn = function(_)
			return connection.new_session("/w")
		end,
		input = 0,
	})
end

for _, size in ipairs({ "small", "large" }) do
	local connection = connect(workloads.agent({ quiet = true, chunks = workloads.sizes[size] }))
	connection.initialize()
	local session = connection.new_session("/w")
	table.insert(operations, {
		name = "turn_" .. size,
		fn = function(_)
			return connection.prompt(session, "go")
		end,
		input = 0,
	})
end

harness.run(operations, process.args)
