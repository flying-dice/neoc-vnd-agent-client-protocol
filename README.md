# neoc-vnd-agent-client-protocol

[![Live CI status](https://github.com/flying-dice/neoc-vnd-agent-client-protocol/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/flying-dice/neoc-vnd-agent-client-protocol/actions/workflows/ci.yml)

<a href="https://github.com/flying-dice/neoc-vnd-agent-client-protocol/actions/workflows/ci.yml">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/flying-dice/neoc-vnd-agent-client-protocol/metrics/dashboard.dark.svg">
    <img alt="Module health dashboard: feature coverage, unit coverage and benchmark timings from the latest main-branch CI run. Click for the run." src="https://raw.githubusercontent.com/flying-dice/neoc-vnd-agent-client-protocol/metrics/dashboard.light.svg" width="420">
  </picture>
</a>

The dashboard is read from the repository's dedicated `metrics` branch. Snapshots are published by the pinned reporter from
CI artifacts; automatic publishing awaits [NeoC PR #127](https://github.com/flying-dice/neoc/pull/127), so until then the
image may be empty or out of date. The CI badge above is live. Feature coverage measures source
lines executed through the Gherkin `.feature` files against the instrumented module; unit coverage measures the same lines
independently through the Rust unit tests; both are produced by the module kit in CI, and this README quotes no numbers.

A native [NeoC](https://github.com/flying-dice/neoc) module for the [Agent Client Protocol](https://agentclientprotocol.com)
(ACP, version 1), client side: a program in front of a coding agent opens a session, sends a prompt, and reads what the
agent does (`session/update`), asks (`session/request_permission`) and answers. It is the port of the linked runtime's
`vnd:agent_client_protocol` module (kept in git history; see [Migrating from `vnd:agent_client_protocol`](#migrating-from-vndagent_client_protocol))
to a shared library (`neoc-agent_client_protocol.so`, `.dylib` on macOS) that `neoc` loads with
`require("@agent_client_protocol")`. It runs on the official [ACP SDK](https://crates.io/crates/agent-client-protocol)
(`agent-client-protocol` 5.x, its v1 client role, sessions and schema types), exactly as the linked module did.

```luau
local acp = require("@agent_client_protocol")

-- the transport is two functions of the script's own: an agent on a container's or a program's standard streams, say
local lines = acp.Lines.from_functions({ read = read_a_line_from_the_agent, write = write_a_line_to_the_agent })
local cx = assert(acp.Client.v1():name("my-client"):connect(lines))
local init = assert(cx:send_request({ protocol_version = 1 }))
local session = assert(cx:build_session("/home/me/project"):start_session())
assert(session:send_prompt("hi"))
while true do
    local message = assert(session:read_update()) -- an error the agent answers the prompt with is `(nil, err)`
    if message.type == "prompt_response" then
        break
    elseif message.type == "update" and message.update.type == "agent_message_chunk" then
        if message.update.content.type == "text" then io.write(message.update.content.text) end
    elseif message.type == "request_permission" then
        session:respond_permission(message.id, { outcome = "selected", option_id = message.options[1].option_id })
    end
end
cx:close()
```

## API

The module mirrors the SDK's names; every table's fields are the schema's, under snake_case names (`session_id`,
`tool_call_id`). The declarations are in [`types/agent_client_protocol.d.luau`](types/agent_client_protocol.d.luau),
generated from the code.

| | |
|---|---|
| `Client.v1():name(n)` | the builder of a protocol v1 client connection (the SDK's `Builder`) |
| `Lines.from_functions({ read, write })` | a transport of one JSON-RPC message per line: `read()` gives the agent's next line (`nil` once its side closed), `write(line)` sends one |
| `builder:connect(lines)` | start the connection (the SDK's `connect_with`); nothing is sent |
| `cx:send_request({ protocol_version = 1 })` | `initialize`: the agent's version, capabilities, name and sign-in methods |
| `cx:build_session(cwd):with_mcp_server(s):start_session()` | `session/new`; `cx:load_session(id, cwd)` is `session/load` (the replayed history is dropped) |
| `session:send_prompt(text)`, `session:send_prompt_blocks(blocks)` | `session/prompt` |
| `session:read_update()` | the next `update`, `request_permission` or `prompt_response`, in order |
| `session:respond_permission(id, outcome)` | answer a permission request once, with one of its options or `cancelled` |
| `cx:send_notification({ session_id })` | `session/cancel`; the session's waiting permission requests are answered `cancelled` first |
| `cx:close()` | close the connection |

The client offers the agent no file system and no terminal: a request other than `session/request_permission` is answered
"method not found" (-32601). An update of a kind the module does not read (or one that is not what ACP v1 says) is given
as an `other` update, as the agent sent it. A failure is a typed error returned as `nil, err`: `err.kind` is
`invalid_input`, `protocol`, `rpc` (with `code`) or `closed`.

### What a call does: it blocks

A native module has no Lua `async` (mlua's module mode refuses it), so `connect`, `send_request`, `start_session`,
`read_update` and the calls that send **wait on the calling thread**, and other coroutines of the script do not run
meanwhile. The SDK's connection is async, so it runs on a Tokio runtime the connection owns (current-thread, created by
`connect`). That runtime runs **only inside a call, on the calling thread**: a call settles the SDK, hands the script's
`write` every line the SDK produced, returns when its answer is there, and otherwise calls the script's `read` for the
agent's next line. The script's functions are therefore never called from another thread, and nothing is read from or
written to the agent between calls. The details are in [`src/link.rs`](src/link.rs).

- `read` may wait as long as it likes; the module has no timeout of its own. To bound a wait, have `read` call `cx:close()`
  when its deadline passes: what waits ends with a `closed` error. `close()` is the one call a transport function may make
  on its own connection; any other call from `read` or `write` is refused as `invalid_input`.
- An error `read` or `write` raises ends the connection, and the `closed` error says why.
- Closing a connection, or collecting every handle to it, stops it. A session keeps its connection open while it is held.

### What differs from `vnd:agent_client_protocol`

Behaviour, names, tables and errors are the linked module's. Only what a native module cannot have changed:

- **Calls block** instead of yielding (above). `connect`, `start_session` and `read_update` were async.
- **`Lines.new(socket)` is unavailable in the native port.** It took a `lib:websocket` socket, which only the linked runtime
  has. NeoC v0.3's `lib:websocket` `receive` and `send` cannot be wrapped with `Lines.from_functions`: this module accepts
  only synchronous callbacks, and its current ABI cannot yield across them. Use `Lines.from_functions` only when you have a
  synchronous transport of your own, a `read` and a `write` that return without yielding.
- **Closing from a transport function** (above) replaces closing the connection from another coroutine while a call waits.
- **A collected session cannot write.** When the last handle to a session goes, its waiting permission requests are answered
  `cancelled` in the SDK, but the answer reaches the agent with the next call that pumps.
- The module is granted by its library name: `neoc run --allow agent_client_protocol main.luau`.

## Get the library

Each release has one archive per machine, with a `.sha256` next to it. Download it once per machine, into a `native/`
folder in your project:

| machine | `t` | `e` |
|---|---|---|
| Linux x86-64 | `x86_64-unknown-linux-gnu` | `so` |
| Linux arm64 | `aarch64-unknown-linux-gnu` | `so` |
| macOS arm64 | `aarch64-apple-darwin` | `dylib` |
| macOS x86-64 | `x86_64-apple-darwin` | `dylib` |

```sh
v=0.1.0 t=x86_64-unknown-linux-gnu e=so   # your machine's row
a=neoc-agent_client_protocol-$v-$t.tar.gz
u=https://github.com/flying-dice/neoc-vnd-agent-client-protocol/releases/download/v$v
curl -fsSLO "$u/$a" && curl -fsSLO "$u/$a.sha256" && shasum -a 256 -c "$a.sha256" &&
  mkdir -p native && tar xzf "$a" -C native "neoc-agent_client_protocol.$e" "types/agent_client_protocol.d.luau" &&
  mv "native/neoc-agent_client_protocol.$e" "native/agent_client_protocol.$e" && rm "$a" "$a.sha256"
```

Nothing is unpacked unless both downloads succeed and `shasum` prints `OK`. Alias the library in your project's
`.luaurc` (`{ "aliases": { "agent_client_protocol": "./native/agent_client_protocol" } }`), require it as
`require("@agent_client_protocol")`, and grant it by its library name, in the project's `neoc.json`
(`{ "allow": ["agent_client_protocol"] }`) or on the command line: `neoc run --allow agent_client_protocol main.luau`. The
older bare-name lookup (`require("agent_client_protocol")` with `LUA_CPATH`) still works in v0.3.0 but is deprecated and
retired after it. Don't commit `native/`. Native modules aren't supported on Windows.
[NeoC's native-modules guide for v0.3.0](https://github.com/flying-dice/neoc/blob/v0.3.0/_docs/native-modules/neoc.md) has
the rest.

**What the grant means.** A native library has the process's full power: a script that holds `agent_client_protocol` can do
anything the process can. This module opens no connection of its own: the script's `read` and `write` are what reach the
agent, so what is reachable is whatever those functions reach. Give the grant only to the apps that need it, and trust where
the file came from (the `.sha256` checks the archive against its download, not its publisher).

The archive's declarations, now at `native/types/agent_client_protocol.d.luau`, declare `require("agent_client_protocol")`
only, so luau-lsp rejects `require("@agent_client_protocol")` with them as they are. Leave that file as it is and give
luau-lsp a copy that also accepts the alias, in place of it:

```sh
awk '{ print } $0 == "declare require: ((path: \"agent_client_protocol\") -> agent_client_protocol)" { printf "\t& ((path: \"@agent_client_protocol\") -> agent_client_protocol)\n" }' \
  native/types/agent_client_protocol.d.luau > agent_client_protocol.alias.d.luau
```

## Migrating from `vnd:agent_client_protocol`

The linked runtime's `vnd:agent_client_protocol` module is the same API (above, "What differs"); to move a script:

1. Get the library for your machine ([Get the library](#get-the-library)) and alias it in `.luaurc`.
2. Replace `require("vnd:agent_client_protocol")` with `require("@agent_client_protocol")` and grant `agent_client_protocol` by
   its library name (`--allow agent_client_protocol`).
3. `acp.Lines.new(socket)` has no native equivalent: `lib:websocket` `receive` and `send` yield, and `Lines.from_functions`
   cannot call a function that yields. If you have a synchronous transport (`read` and `write` that return without
   yielding), use `acp.Lines.from_functions({ read = ..., write = ... })`; and make sure nothing depends on another
   coroutine running while a call waits.

The old Rust source is in this repository's history: `_legacy/` was deleted in its own commit after the port passed its
checks; `git show b60e436:_legacy/src/link.rs` (and `lib.rs`, `tests.rs`) shows it, and `git log` before that commit has the
module's original path in the NeoC workspace.

## Develop

Every check runs in the neoc module kit, the image of the NeoC version this module builds against, from the repository
root. It builds what it tests and writes reports to `bench/out/`:

```sh
kit() { docker run --rm -v "$PWD:/work" -v neoc-kit-cache:/cache ghcr.io/flying-dice/neoc-module-kit:0.3.0 "$@"; }
kit doctor --strict             # the pins and the DRY rules, as CI checks them; builds nothing
kit spec                        # bench against the Lute reference, then every feature against the built library
kit spec --coverage --no-bench  # feature coverage, through the features alone
kit coverage-units              # unit coverage, through the unit tests alone
kit lint                        # rustfmt's default style and clippy -D warnings
kit units -- --save-baseline=before                      # instructions per call; then -- --baseline=before
```

The Lute reference needs the pinned Lute v1.0.0 binary: add `-v "$LUTE:/usr/local/bin/lute:ro" -e LUTE=/usr/local/bin/lute`
to the `docker run` for `kit spec` and `kit bench` (CI provides it on Linux x86-64).
`NEOC_REGENERATE=1 cargo test --no-default-features --lib` rewrites the declarations after an API change.

- **Unit tests** (`src/lib_tests.rs`) run the module against agents served by this process on a thread of their own, over the
  lines a script's functions read and write, and one test over real OS pipes. Every wait is bounded and nothing sleeps.
- **Gherkin spec** (`features/*.feature`, steps in `tests/spec.rs`): each scenario is one Luau script that talks to the
  scripted agent of `bench/workloads.lua`, which lives in the script and speaks ACP v1 through the two transport functions.
  Nothing is dialled; no network, file or process is touched.
- **Benchmark** (`bench/`): the module under neoc against a minimal hand-written Luau client on Lute, over the same scripted
  agent: a connection made and initialized, a session started, and a turn of 8 and of 400 message chunks. The reference is
  **not** an ACP library (none exists for Lute): it makes the same JSON-RPC calls over Lute's `@std/json` and builds the same
  message tables, and it does not check the agent's answers against the ACP schema, route messages by session or answer the
  agent's requests, which the module does through the SDK. Read the ratios as "what the SDK-backed module costs against the
  bare minimum a script would write", not as a comparison of two ACP implementations.

## NeoC version

This module builds against NeoC v0.3.0, pinned in four places that the kit refuses to see differ: `neoc-module` and
`neoc-module-spec` in `Cargo.toml` (`tag = "v0.3.0"`, locked in `Cargo.lock`), `ci.yml` (`native-module-ci.yml@v0.3.0` with
`neoc: 0.3.0`), `release.yml` (`native-module-release.yml@v0.3.0` with `neoc: 0.3.0`) and the kit image (`:0.3.0`, above).
The Rust compiler is the kit's (1.100); there is no `rust-toolchain` file because the kit refuses one.

## Release

CI and release run NeoC's reusable workflows. `release.yml` builds for Linux x86-64 and arm64 and macOS arm64 and x86-64,
checks each library with that release's `neoc`, packages `neoc-agent_client_protocol-<version>-<target>.tar.gz` (the library,
`types/agent_client_protocol.d.luau`, `manifest.json`) with its `.sha256`, specs each unpacked archive, and on a tag
`v<version>` (`Cargo.toml`'s) attaches them to the GitHub release. `Cargo.toml`'s `version` is `0.1.0`, the first release of the
native library: release the next unused `v<version>` and **leave every older release and its assets in place**, which the
workflow never deletes. Running `release.yml` by hand against `main` is a packaging rehearsal that publishes nothing.

## Licence

MIT or Apache-2.0, at your option, as NeoC: [LICENSE-MIT](LICENSE-MIT), [LICENSE-APACHE](LICENSE-APACHE).
