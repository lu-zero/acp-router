# Contributing

Read [`CONTRACTS.md`](./CONTRACTS.md) and
[`docs/architecture.md`](./docs/architecture.md) first. `CONTRACTS.md` is the
module boundary and the public signature contract. `docs/architecture.md` is the
design: keep it true as the code changes. The README is the canonical home for
usage.

Keep it minimal. Most behavior belongs in one of the two ACP faces or in the
hub, and the spool format is a shared contract with maki-peer. If a change can
be expressed as config or as a harness adapter, prefer that over a new protocol
surface.

## Tasks

The tasks are recipes of [`just`](https://github.com/casey/just); `just --list`
shows them all.

```
cargo test                          # library and integration tests
just check                          # type check every target
just lint                           # clippy -D warnings on every target
just test                           # nextest when present, cargo test otherwise
just all                            # check, lint, test
cargo build                         # build both binaries before the smoke checks
python3 scripts/smoke_agent_face.py # ACP agent face and control socket
python3 scripts/smoke_client_face.py # a prompt through a fake harness and back
```

`just all` passes before a commit. `cargo nextest` does not run doctests; there
are none today, but a future doctest needs plain `cargo test` as well. The smoke
scripts use a temporary spool under `/tmp/opencode` and never touch a real one.

## Layout

- `src/spool.rs` — maki-peer compatible records, atomic writes, claims and
  sanitising.
- `src/peer.rs` — ids, target resolution, list formatting and note text.
- `src/config.rs` — harness definitions, wake policy and the small TOML subset.
- `src/hub.rs` — the event loop, `PeerBus`, `Router` and the concrete `Hub`.
- `src/acp/wire.rs` — envelope parsing and JSON-RPC responses.
- `src/acp/client.rs` — the client face toward harness agents.
- `src/acp/server.rs` — the agent face toward ACP clients.
- `src/acp/commands.rs` — slash command catalog and prompt parsing.
- `src/acp/tools.rs` — peer tools shared by both faces.
- `src/socket.rs` — owner-only Unix control socket and its client helper.
- `src/main.rs` — CLI wiring.
- `tests/` — protocol, spool, peer, config and integration suites.
- `tests/support/fake_acp_agent.rs` — a real binary that speaks NDJSON ACP with
  fixed answers, so tests need no harness login.
- `scripts/` — process-level smoke checks.

## Design rules

- Core speaks ACP and routes notes. Harness-specific behavior goes in config
  or in the client face, not in the spool records.
- Do not change the spool record fields or claim rules without a case that the
  five existing maki-peer hosts cannot serve. Additive fields need defaults.
- A new tool needs a concrete call from a harness or an ACP client. MCP-over-ACP
  tools only travel from a harness agent to us. Upstream clients use slash
  commands.
- A new protocol version or wake policy starts as a design note in
  `CONTRACTS.md`, or an issue once the project has a remote. Check for an open
  or closed issue on the same topic before posting.
- New harness support needs the exact stdio command and its ACP version in the
  report. No live model calls in tests.
- When opening an issue, say which ACP version and which harness you used. For
  a bug, include the NDJSON lines around the failure when possible.

## Dependencies

The tree builds from a fresh clone. Every dependency comes from crates.io with
a semver requirement. No git or path dependency and no `[patch]` to a local
checkout: what is built and tested is what a user gets. A new dependency needs
a concrete reason and belongs in the root manifest with `workspace = true` in
the member manifest.

`rust-version` is the MSRV. It moves in the commit that starts using a newer
feature. The ACP v2 and MCP-over-ACP features of
`agent-client-protocol-schema` are preview surfaces: keep them behind their
feature flags and do not rely on `ProtocolVersion::LATEST`, which disappears
when v2 is enabled.

## Style

- `rustfmt`, no dead code, no unused dependencies, no `unsafe`.
- Rust 2024, no wildcard imports, constants at the top of the file, explicit
  `Result<T, E>` over panics, `thiserror` for domain errors, `tracing` for logs.
- No locks across `.await`. The hub owns shared state and faces use channels.
- Comments say why, briefly. No line over 150 characters, no paragraph over 5
  lines, nothing that restates the code or cites a task, commit or issue.
- Unit tests in a `#[cfg(test)] mod tests`. Behavior that must hold across two
  faces goes in `tests/`, where one module per feature shares a binary.
- No test touches the real spool, the network or a model. Set
  `MAKI_PEER_SPOOL` to a temporary directory, or build a `Spool` directly.
- One test at the real decision point beats a test added so that "added a
  function, added a test" is true.

## Commits

[Conventional Commits](https://www.conventionalcommits.org/): `feat`, `fix`,
`refactor`, `docs`, `test`, `build`, `ci`, `chore`. Put one logical change in a
commit, with its tests. The body follows the comment limits: no line over 150
characters, no paragraph over 5 lines. Write the message about the change, not
the diff, with no em-dashes and no generated summary.

A commit significantly assisted by an AI tool says so with an `Assisted-by:`
trailer in the kernel's format (`Assisted-by: OpenCode:hy4-flash-free`), not
`Co-Authored-By`. [`AGENTS.md`](./AGENTS.md) has the rules for coding agents.
