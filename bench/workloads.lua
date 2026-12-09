-- agent_client_protocol's inputs, defined once: bench.lua times them against the reference, benches/units.rs counts their
-- instructions, and the Gherkin steps (tests/spec.rs) run them as the agent a scenario talks to. Plain Luau, so the same
-- file runs under neoc and under Lute (bench.lute.luau).
--
-- The agent is a program in the script: `agent.read()` gives the next line it says (`nil` when it has nothing more to
-- say) and `agent.write(line)` takes a line from the client, which is what `Lines.from_functions` carries. It speaks
-- ACP v1 just far enough for a session and a turn, and it matches the client's JSON by its `method` and `id` alone
-- (whatever the spacing: Lute's `@std/json` writes `": "`).
local workloads = {}

-- Message chunks in one turn: what the benchmarks' two sizes are.
workloads.sizes = { small = 8, large = 400 }

local function chunk(session: string, words: string): string
	return '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"'
		.. session
		.. '","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"'
		.. words
		.. '"}}}}'
end

-- The text of chunk `n`, as the agent says it.
function workloads.words(n: number): string
	return "w" .. n .. " "
end

-- The text of a whole turn of `chunks` chunks.
function workloads.text(chunks: number): string
	local parts = {}
	for n = 1, chunks do
		parts[n] = workloads.words(n)
	end
	return table.concat(parts)
end

-- An agent. `options`:
--   chunks            message chunks it says to a prompt (default 0)
--   session           the id of the session it gives (default "s1")
--   permission        it asks permission (request id "perm1") half way through the turn and goes on when answered
--   fs_request        it asks to read a file (request id 100) at the start of the turn, which the client refuses
--   history           a loaded session's replayed history: two chunks before the answer to session/load
--   refuse            { method = "session/new", code = -32602, message = "..." }: it answers that method with an error
--   protocol          the version it answers initialize with (default 1)
--   unknown_update    it sends an update of a kind ACP v1 does not have, and one that is not what ACP says
--   hang_up           it says one chunk of the turn and then nothing: its side has closed
--   garbage           it sends a line that is not JSON before its answers
--   prompt_error      it answers a prompt with this error message instead of a stop reason
--   words             the text of every chunk (default "w<n> " for chunk n)
--   quiet             it keeps no record of what the client wrote (a long benchmark)
-- What it saw: `agent.seen` (every line the client wrote), `agent.saw(text)` (whether one holds `text`),
-- `agent.permission` and `agent.option` (the outcome, and the option, the client gave its permission request),
-- `agent.refused` (the code the client refused
-- its file request with), `agent.cancelled` (a `session/cancel` came). A turn whose permission request was answered
-- `cancelled` ends `cancelled`.
function workloads.agent(options: any?)
	local opts = options or {}
	local session = opts.session or "s1"
	local chunks = opts.chunks or 0
	local queue, head, tail = {}, 1, 0
	local agent = { seen = {}, permission = nil, option = nil, refused = nil, cancelled = false }
	local pending_prompt = nil

	local function push(line: string)
		tail += 1
		queue[tail] = line
	end
	local function respond(id: string, result: string)
		push('{"jsonrpc":"2.0","id":' .. id .. ',"result":' .. result .. "}")
	end
	local function refuse(id: string, code: number, message: string)
		push('{"jsonrpc":"2.0","id":' .. id .. ',"error":{"code":' .. code .. ',"message":"' .. message .. '"}}')
	end
	local function say(from: number, to: number)
		for n = from, to do
			push(chunk(session, opts.words or workloads.words(n)))
		end
	end
	local function finish(id: string, reason: string?)
		if opts.hang_up then
			return
		end
		if opts.prompt_error then
			refuse(id, -32603, opts.prompt_error)
			return
		end
		respond(id, '{"stopReason":"' .. (reason or "end_turn") .. '"}')
	end

	function agent.write(line: string)
		if not opts.quiet then
			table.insert(agent.seen, line)
		end
		local method = string.match(line, '"method"%s*:%s*"([^"]+)"')
		local id = string.match(line, '"id"%s*:%s*("?[%w_%-]+"?)')
		if method == nil then
			-- an answer to what the agent asked
			if id == '"perm1"' and pending_prompt then
				agent.permission = string.match(line, '"outcome":"(%w+)"')
				agent.option = string.match(line, '"optionId":"([^"]+)"')
				if agent.permission == "cancelled" then
					finish(pending_prompt, "cancelled")
				else
					say(math.floor(chunks / 2) + 1, chunks)
					finish(pending_prompt)
				end
				pending_prompt = nil
			elseif id == "100" then
				agent.refused = tonumber(string.match(line, '"code":(%-?%d+)'))
			end
			return
		end
		if id == nil then
			if method == "session/cancel" then
				agent.cancelled = true
			end
			return
		end
		if opts.refuse and opts.refuse.method == method then
			refuse(id, opts.refuse.code, opts.refuse.message)
			return
		end
		if opts.garbage then
			push("this is not JSON")
		end
		if method == "initialize" then
			respond(
				id,
				'{"protocolVersion":'
					.. (opts.protocol or 1)
					.. ',"agentCapabilities":{"loadSession":true,"promptCapabilities":{"image":true}},'
					.. '"agentInfo":{"name":"fixture","title":"Fixture","version":"1"}}'
			)
		elseif method == "session/new" then
			respond(id, '{"sessionId":"' .. session .. '"}')
		elseif method == "session/load" then
			if opts.history then
				push(
					'{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"'
						.. session
						.. '","update":{"sessionUpdate":"user_message_chunk","content":{"type":"text","text":"before"}}}}'
				)
				push(chunk(session, "before"))
			end
			respond(id, '{"modes":{"currentModeId":"ask","availableModes":[{"id":"ask","name":"Ask"}]}}')
		elseif method == "session/prompt" then
			if opts.fs_request then
				push(
					'{"jsonrpc":"2.0","id":100,"method":"fs/read_text_file","params":{"sessionId":"'
						.. session
						.. '","path":"/etc/hostname"}}'
				)
			end
			if opts.unknown_update then
				push(
					'{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"'
						.. session
						.. '","update":{"sessionUpdate":"from_the_future","used":1}}}'
				)
				push(
					'{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"'
						.. session
						.. '","update":{"sessionUpdate":"plan","entries":"none"}}}'
				)
			end
			if opts.permission then
				say(1, math.floor(chunks / 2))
				push(
					'{"jsonrpc":"2.0","id":"perm1","method":"session/request_permission","params":{"sessionId":"'
						.. session
						.. '","toolCall":{"toolCallId":"c1","title":"Edit a"},"options":['
						.. '{"optionId":"yes","name":"Allow","kind":"allow_once"},'
						.. '{"optionId":"no","name":"Reject","kind":"reject_once"}]}}'
				)
				pending_prompt = id
			elseif opts.hang_up then
				say(1, 1)
			else
				say(1, chunks)
				finish(id)
			end
		end
	end

	function agent.read(): string?
		if head > tail then
			return nil
		end
		local line = queue[head]
		queue[head] = nil
		head += 1
		return line
	end

	function agent.saw(text: string): boolean
		for _, line in agent.seen do
			if string.find(line, text, 1, true) then
				return true
			end
		end
		return false
	end

	return agent
end

return workloads
