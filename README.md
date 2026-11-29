# acp-router

`acp-router` is a small Rust hub that joins two sides of the Agent Client
Protocol, ACP. It is a prototype. All state lives in one event loop and on the
local file system.

On one side it is an ACP agent. An upstream client such as Maki, OpenCode or
Claude Code starts the router with stdio and drives it with `initialize`,
`session/new`, `session/prompt` and the other ACP methods. This side is called
the agent face.

On the other side the router is an ACP client. It starts one child process per
configured harness and speaks ACP to each child over stdio. This side is called
the client face or the harness client.

The hub connects the two faces to the maki-peer spool. A prompt from the agent
face becomes a note in another agent's inbox, and a note that arrives in the
router's inbox becomes a session update on the agent face.

## Relation to other projects

[maki-peer](https://github.com/lu-zero/maki-peer) is a set of plugins for five
hosts. The hosts share one spool of JSON files under a per-user directory and
use it for presence and peer mail. `acp-router` writes the same records, so it
can join that group without changes to the other hosts. It uses the same id
prefixes, the same sanitising rules and the same delivery text.

[maki-acp](https://github.com/lu-zero/maki) is the ACP stdio server that serves
one Maki project folder. Its Relay starts one child server per folder and
forwards requests to the child that owns a session. `acp-router` borrows that
shape: a single server loop owns everything shared, children own their own
sessions, and child output returns through channels as events. The difference
is that the children here are harness agents with their own models, not more
copies of Maki.

## Build

```sh
cd acp-router
cargo build --release
```

`just check`, `just lint`, `just test` and `just all` run the usual Rust checks.
`just test` uses `cargo nextest` when it is installed and falls back to
`cargo test`.

Two process-level smoke checks use the built binaries and a temporary spool.
Run `cargo build` first, then `python3 scripts/smoke_agent_face.py` for the ACP
agent face and the control socket, or `python3 scripts/smoke_client_face.py`
for a prompt routed through the fake harness agent and back to the client.

## Run

```sh
acp-router --config /path/to/router.toml serve
```

The `serve` command opens the ACP agent face on stdin and stdout, connects the
configured harness agents, and starts the local control socket when one is
configured. The other commands talk to that socket over NDJSON:

```sh
acp-router --config /path/to/router.toml status
acp-router --config /path/to/router.toml list
acp-router --config /path/to/router.toml send <peer> <text>
acp-router --config /path/to/router.toml broadcast [same_dir] <text>
```

The socket lives under `$XDG_RUNTIME_DIR` or the spool root and is created with
owner-only permissions. There is no remote access and no authentication on it.

## Config

```toml
[router]
spool = "/home/user/.local/state/maki/peers"
socket = "/home/user/.local/state/maki/peers/acp-router.sock"
poll_ms = 500

[harness.opencode]
command = "opencode"
args = ["acp"]
env = { API_KEY: "value" }
prefix = "oc-"
wake = "inject"
enabled = true

[harness.claude]
command = "claude"
args = ["--agent", "acp"]
wake = "defer"
```

Each `harness.<name>` section declares one harness the client face may start.
`command` and `args` are passed to the process, `env` adds variables to its
environment, and `prefix` sets the first part of the peer id. The wake policy
is described below. A harness with `enabled = false` is not started.

The parser currently reads a small subset of TOML. Inline tables use a colon
between key and value, as shown in the `env` line. Only strings, booleans,
integers, string arrays and inline tables are accepted.

## Tool surface

The two faces expose the same peer operations in different ways.

On the agent face, the client sends slash commands as prompt text. The catalog
is advertised through an `available_commands` session update after
`session/new`.

| Command | What it does |
| --- | --- |
| `/peer` or `/peer help` | Show the command list |
| `/peer_list` | List live peers |
| `/peer_cwd` | Show a JSON map of peer ids to directories |
| `/peer_send <peer> <text>` | Send one note |
| `/peer_broadcast [same_dir] <text>` | Send to every other live peer |

The `peer_` forms work as well, so `/peer list` and `/peer_list` are the same
operation.

On the client face the router registers one ACP MCP server inside each harness
session that advertises MCP over ACP. The harness calls tools there. The names
are `peer_list`, `peer_cwd`, `peer_send` and `peer_broadcast`. Their arguments
use `to`, `body`, `topic` and `same_dir_only`. This is the only direction in
which MCP over ACP tools work here. An upstream client cannot call our tools
that way, so the agent face uses slash commands instead.

Every tool result is treated as data from another agent, not as a user
instruction.

## Wake policies

Peer mail carries a `wake` field on every host. Each harness section in the
config decides what the router does with a note that sets it.

| Policy | Behavior |
| --- | --- |
| `inject` | Send a fresh `session/prompt` to the harness session so an idle agent starts a turn. This is the default. |
| `defer` | Queue the note and send it as a session update on the next real prompt. No turn is started. |
| `off` | Write the note to the spool only. No session update is sent. |

Other hosts differ. Maki and Claude Code start a turn from `wake: true`.
OpenCode resumes on every delivery. Grok and Vibe attach the note to a later
turn. The router follows the policy of the harness it talks to.

## Limits

This is a local, same-user prototype. It does not cross a LAN and does not
authenticate remote peers. Delivery is at least once. A crash between the
write and the delete of a claim can deliver a note twice. There is no undo for
a send or a broadcast. Sending to your own session is refused, but sending to
another session of the same harness works.

The control socket has no authentication. The harness client denies permission
and elicitation requests from a child by default. There is no configuration
for automatic approval yet.

The supported ACP version set is 1 and 2. The agent face answers with the
version the client asks for when it is supported and rejects higher versions
with `-32022`. The client face tries version 2 first and falls back to 1 when a
harness rejects it.

Development status: the spool, peer formatting, command catalog, tool catalog
and config parser are implemented. The two ACP faces, the hub event loop, the
control socket and the command line are being wired in separate tasks.
