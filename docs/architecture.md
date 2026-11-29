# Architecture

This page describes the parts of `acp-router` and the rules it shares with
maki-peer. The code is a prototype. The spool, peer, config, command and tool
modules are implemented; the faces, hub loop, socket and command line are
being wired in other tasks.

## The shape in words

```text
upstream ACP client
        |  NDJSON on stdin and stdout
        v
  agent face (server)  --- session updates ---+
        |  requests and prompts               |
        v                                     |
     hub event loop <-------------------------+
        |        |         |
        |        |         +--> control socket (Unix, owner only)
        |        +------------> spool (owners and inboxes)
        v
  harness client face
        |  NDJSON on child stdio, one child per harness
        v
  harness agents (opencode, claude, grok, ...)
```

There are two ACP faces, and neither owns shared state.

The agent face is a server. It reads NDJSON from stdin and writes responses and
`session/update` notifications to stdout. It keeps one `sessionId` per client
connection. It handles `initialize`, `session/new`, `session/load`,
`session/prompt`, `session/close`, `session/cancel` and the updates that the
hub publishes for a registered session. Prompt text that names a `/peer`
command is handled locally. Any other prompt text goes to a harness through
the hub.

The client face is a client of harness agents. It starts a child from the
`command`, `args` and `env` of a harness config section, with piped stdio and
`kill_on_drop`. It negotiates version 2 first and falls back to 1 when the
child rejects the version with `-32022`. It routes `session/update`
notifications to the update sink of the session that owns them. Permission and
elicitation requests from a child get a default deny or cancel answer.

When a harness advertises MCP over ACP, the client face registers one ACP MCP
server in `session/new` params:

```json
{"type": "acp", "name": "acp-router-peers", "serverId": "peers:<id>"}
```

The harness can then call `tools/list` and `tools/call` for the four peer
tools. The result is wrapped in a successful outer ACP response. Tools flow in
this direction only. The upstream client cannot call our tools through MCP
over ACP, which is why the agent face exposes slash commands.

## The hub event loop

The hub is a single event loop. It owns the spool handle, the peer registry,
the harness connections and the observations flowing between them. The faces
reach it through channels and traits, so a face never holds the spool or
another face's child.

The loop handles five kinds of work:

1. Presence refresh. Every two seconds it writes one owner record per ACP
   client session and one per harness session, both under `acp-` ids. Another
   maki-peer host can therefore address a harness session directly. Presence
   goes stale after about fifteen seconds when the loop is blocked.
2. Inbox poll. It reads the router's own inbox on the configured `poll_ms`
   interval, oldest message first. It claims a file by rename before delivery.
3. Observation delivery. For each message it finds the session that owns the
   inbox and turns the message into a session update or a prompt, depending on
   the harness wake policy.
4. Local commands. A slash command or an MCP tool call becomes a call on the
   `PeerBus` trait: `list`, `cwd`, `find`, `send` or `broadcast`.
5. Control socket requests. `list`, `cwd`, `send`, `broadcast` and `status` are
   served over NDJSON on an owner-only Unix socket. `wake` is a field on a sent
   message, not a separate method.

A `SessionKey` is a pair of harness name and ACP `sessionId`. `Router::register`
binds a key to a working directory and an update sink. `Router::subscribe`
hands a new update channel to a face. `Router::prompt` runs slash commands
locally and forwards everything else to the harness named by the key.
`Router::unregister` removes a key when a session closes. Child output returns
to the loop as events, so children never touch hub state directly.

## Spool compatibility

The spool is the same directory layout maki-peer uses. The root is
`MAKI_PEER_SPOOL` when set, then `~/.maki/peers` when `~/.maki` is a directory,
then `$XDG_STATE_HOME/maki/peers`, then `~/.local/state/maki/peers`.

| Path | Record |
| --- | --- |
| `owners/<peer-id>.json` | Presence, refreshed about every two seconds, stale after about fifteen |
| `inboxes/<peer-id>/<message-id>.json` | One note addressed to that peer |

The router writes the same fields as the five existing hosts. An owner record
has `protocol`, `id`, `name`, `started`, `last_seen`, `status`, and optional
`model`, `cwd`, `title`, `instance`, `session_id` and `origin.host`. Status is
`idle`, `working` or `needs_input`; anything else reads as idle. A message has
`protocol`, `id`, `from`, `from_name`, `to`, `kind`, `body`, `created` and
`expires`, and optional `topic`, `session`, `wake` and `origin.host`.

Records from other hosts are sanitised on input. Control characters and
Unicode whitespace become spaces, zero width format characters are invisible,
whitespace runs collapse, and caps count Unicode scalars. Topics are capped at
48 runes and titles at 64. Ids are at most 128 characters of ASCII letters,
digits, underscore and hyphen. Bodies are capped at 262144 bytes and an
inbox holds at most 100 messages per pass. The shared cases in
`maki-peer/parity/sanitising.json` are the reference.

A `session` field is honoured only when `origin.host` names the host that is
reading. Every other host delivers the note into the session that owns the
inbox. The sender omits `session` when the receiver is another host. A note
that can never be delivered, because its session or host is gone, is dropped
and logged instead of being retried until it expires.

A claim is a rename of the message file to `<id>.<claimant>.claim`. Two
processes cannot deliver the same file. A claim that ages past 60 seconds
returns to the queue. Recovery ages the claim, not the original message. If a
file cannot be removed after a successful delivery, the note can arrive a
second time. Delivery is at least once, and order is guaranteed only within
one poll pass.

## Ids and sessions

A peer id is the configured prefix plus the first 16 hex digits of a SHA-256
digest. The digest input is the ACP session id known to the harness. The
default prefix is `acp-`, the default display name is `acp`, and the short name
is `acp-` plus the first eight characters after the prefix. A config section
may use an existing prefix such as `oc-` when the router replaces that host's
plugin.

The hub keeps two id spaces apart:

* The upstream client's `sessionId`, used on the agent face.
* The harness child's `sessionId`, stored in a `SessionKey` with the harness
  name.

A `SessionKey` maps a harness session to a peer id through a hash, so the same
session computes the same id on every start. `format_peer_lines` abbreviates
full ids to the shortest unique prefix of at least four characters, tags the
local session with `(you)`, puts working peers first, and groups lists longer
than four peers by directory. `format_cwd_map` uses full ids and `null` for a
peer with no directory. `same_dir` compares directories after trailing slashes
are removed. A peer with no directory never matches a `same_dir_only`
broadcast, and two worktrees are not the same directory.

A delivered note is printed as `[peer name id] topic: body`, with the topic
omitted when there is none. The hub wraps that text in a framing sentence that
tells the model it is data from another agent and not a user instruction.

## Wake paths

Every note carries `wake` so the records stay alike. The receiving host decides
what to do.

```text
note claimed from inbox
        |
        +-- wake = inject --> fresh session/prompt to the harness session
        |                     (starts a turn when the session is idle)
        |
        +-- wake = defer --> hold until the next real prompt, then send
        |                    a session/update to the registered sink
        |
        +-- wake = off  --> write the note to the spool only
```

The `inject` path is the default. The `defer` path keeps an idle session quiet
and still shows the note at the next turn. The `off` path is for harnesses that
read the spool on their own. The policy is set per harness in the config file.

## What was borrowed from Relay

`maki-acp`'s Relay in `maki-acp/src/router.rs` starts one child ACP server per
project folder. The server loop calls it in one place, in this order: remember
`initialize` params, open a child for a folder on `session/new` or
`session/load`, forward other messages to the child that owns the `sessionId`,
answer child requests that come back as client responses, handle child events,
and shut every child down on end of input.

The parts kept here are:

* One owner of shared state. Children and faces report through an event sink
  and never mutate the loop's maps.
* A session to owner map. `SessionKey` plays the role of Relay's session to
  child map, with the harness name as the extra dimension.
* Id spaces kept separate. Relay uses a prefix for ids of its own asks so a
  client answer cannot be claimed by a child. The router keeps client ids,
  child ids and spool ids in separate namespaces as well.
* Queued startup. Relay holds lines for a child until `initialize` finishes.
  The harness client does the same before it sends a session request.
* Replayed initialize params and an explicit shutdown path that closes stdin
  first and kills only the children that do not exit.

The parts not kept are folder routing and the `MAKI_ACP_RELAYED` guard. Routes
here are named by config section, not by cwd, and a harness child never acts as
a router, so there is no recursion to prevent.
