# For coding agents

[`CONTRIBUTING.md`](./CONTRIBUTING.md) is the project's conventions: tasks,
layout, design rules, dependencies, style and commits. Read it first. This file
adds what an agent in particular gets wrong.

## Slop warning

Most of this prototype was written with AI help. Be skeptical of existing code,
comments and docs: a pattern being there does not make it correct.

## Working here

- `just all` passes before a commit. There is no git hook and no CI yet.
- Sibling checkouts (`../maki`, `../maki-peer`) are for reading: never copy code
  from them and never build against them. The MIT license was copied from
  maki-peer on purpose, and nothing else was.
- Use `/tmp/opencode` for scratch spools and smoke output. Do not commit scratch
  files, and do not point a test at the real spool.
- A commit you assisted carries `Assisted-by: OpenCode:hy4-flash-free`. Never
  add `Co-Authored-By` or `Signed-off-by`: the sign-off is the human's.

## Wire and spool rules

- ACP messages are one JSON object per line, never a batch, never a request
  with `id: null`. The version chosen during `initialize` stays fixed for that
  connection. Keep v1 and v2 shapes separate.
- `ProtocolVersion::LATEST` does not exist when `unstable_protocol_v2` is on.
- MCP-over-ACP tools run in one direction only: a harness agent asks us for
  tools. Upstream ACP clients get slash commands instead.
- Claims use rename. Recovery ages a claim from the time it was taken, not from
  when the message was written. Delivery is at least once.
- A `session` field on a spool message is honoured only when `origin.host`
  names the reading host. Never use a title as an address.
- Records from other hosts are sanitised on read. Keep writes byte-compatible
  with the five existing maki-peer hosts.

## Unslop rules

Enforced. Each is something a past pass got wrong and had to clean up.

**Comments**

- Default to no comment. Add one only when the *why* is non-obvious: a hidden
  constraint, a workaround for a specific bug, an invariant a reader would
  break without warning.
- One sentence beats a paragraph. Never restate what the names already say.
- Never reference the task, a commit, a PR, an issue or a session. That belongs
  in the commit message. No commented-out code and no `// removed: …` markers.
- Hard limits: no comment line over **150 characters**, no paragraph over
  **5 lines**. Longer justification goes in `CONTRACTS.md` or the commit.

**Dead weight**

- No speculative abstraction for a single call site: no knob, trait or feature
  flag without a second caller that needs it today.
- No error handling, fallback or validation for a case the caller's own
  guarantees rule out. `#[allow(dead_code)]` does not keep something "just in
  case": delete it.

**Never downgrade a domain type to make code fast**

- `String`/`&str` is for text that is just text. A path stays `PathBuf` or
  `OsString`. A session id stays a session id.
- When a typed value is hot, use a cheap accessor at the comparison site, not
  a weaker field type.

**Tests exercise project logic, not the standard library**

- No test whose assertions would hold for any correct implementation of the
  primitive underneath.
- One test at the real decision point, a branch, an edge case or a regression,
  beats a test added so that "added a function, added a test" is true.

**Scope: stay inside what you were asked for**

- When work surfaces a different, deeper subsystem, stop and report before
  editing it. Agreement that an idea has merit is not authorization.
- A signature change that cascades through many call sites is a point to
  confirm the shape before the mechanical part.
- A change that was reverted once needs fresh, explicit confirmation to try
  again.
