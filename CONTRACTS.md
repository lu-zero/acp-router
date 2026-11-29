# acp-router prototype contracts

One crate, `acp-router`, edition 2024, tokio multi-thread. The hub is a single
event loop that owns the spool, the peer registry, the harness client
connections and the observations flowing between them. Two ACP faces talk to it
through channels; neither face owns shared state.

## Wire

- NDJSON over stdio. One JSON object per line, no batches, no `id: null`
  requests. Responses and notifications are plain `serde_json::Value` built
  with `agent_client_protocol_schema` types where the shape is defined.
- The agent face negotiates v2 when the client requests it and answers v1
  otherwise (`initialize.params.protocolVersion` is an integer, 1 or 2).
- The client face sends `protocolVersion: 2` to harness agents and falls back
  to 1 when the agent rejects with `-32022`.

## Modules already written (do not change without asking)

- `spool.rs` — maki-peer wire-compatible `Owner`, `PeerMessage`, `Spool`,
  `parse_owner`, `parse_message`, `sanitize`, `resolve_spool_root`.
- `peer.rs` — `peer_id_for`, `name_from_peer_id`, `abbreviate`, `same_dir`,
  `live`, `resolve_target`, `format_peer_lines`, `format_cwd_map`,
  `delivery_text`, `observation_prompt`.
- `config.rs` — `Config`, `HarnessConfig`, `WakePolicy`, `Config::from_path`.

## Module contracts

### `hub.rs`

```rust
pub struct SessionKey {
    pub harness: String,
    pub session: String, // ACP sessionId as known to the harness
}

#[derive(Debug)]
pub struct HubSnapshot {
    pub peer_id: String,
    pub owners: Vec<Owner>,
    pub sessions: Vec<SessionKey>,
}

pub trait PeerBus: Send + Sync {
    fn self_id(&self) -> &str;
    fn list(&self) -> Vec<Owner>;
    fn cwd_map(&self) -> serde_json::Value;
    fn find(&self, query: &str) -> Result<Owner, peer::ResolveError>;
    fn send(&self, to: &str, body: &str, topic: Option<&str>, wake: bool) -> Result<(), RouterError>;
    fn broadcast(&self, body: &str, topic: Option<&str>, same_dir_only: bool, wake: bool) -> Result<usize, RouterError>;
}

pub trait Router: Send + Sync {
    fn bus(&self) -> Arc<dyn PeerBus>;
    fn subscribe(&self, key: &SessionKey) -> Option<mpsc::UnboundedReceiver<serde_json::Value>>;
    fn register(&self, key: SessionKey, cwd: Option<String>, updates: mpsc::UnboundedSender<serde_json::Value>);
    fn unregister(&self, key: &SessionKey);
    fn prompt(&self, key: &SessionKey, text: &str) -> futures::future::BoxFuture<'_, Result<String, RouterError>>;
}
```

`Router::prompt` runs `/peer ...` commands locally. Any other text is forwarded
to the harness named by `SessionKey::harness`; the harness agent's
`session/update` notifications are forwarded to the registered update sink.

### `acp/wire.rs`

```rust
pub const JSONRPC: &str = "2.0";
pub fn parse_envelope(line: &str) -> Result<Envelope, WireError>;
pub fn response(id: Value, result: Result<Value, AcpError>) -> Value;
pub fn notification(method: &str, params: Value) -> Value;
pub enum Envelope { Request { id: Value, method: String, params: Value }, Notification { method: String, params: Value }, Response { id: Value, result: Option<Value>, error: Option<AcpError> }, Invalid }
pub struct AcpError { pub code: i32, pub message: String, pub data: Option<Value> }
pub fn spawn_reader<R>(reader: R) -> mpsc::UnboundedReceiver<String> where R: AsyncRead + Unpin + Send + 'static;
```

Wire errors use ACP codes: `-32600` invalid request, `-32601` method not found,
`-32602` invalid params, `-32603` internal error, `-32022` unsupported version.

### `acp/client.rs` — client face toward harness agents

```rust
pub struct HarnessClient {
    pub name: String,
    pub protocol_version: u16,
    /* private: child process, stdin, in-flight ids */
}
impl HarnessClient {
    pub async fn connect(config: &HarnessConfig) -> Result<Self, ClientError>;
    pub async fn new_session(&mut self, cwd: &Path) -> Result<String, ClientError>;
    pub async fn prompt(&mut self, session: &str, text: &str, updates_tx: mpsc::UnboundedSender<Value>) -> Result<String, ClientError>;
    pub async fn close_session(&mut self, session: &str) -> Result<(), ClientError>;
    pub async fn shutdown(&mut self) -> Result<(), ClientError>;
}
```

Spawn `config.command` with `config.args` and `config.env`, piped stdio,
`kill_on_drop`. Initialize with v2 then fall back to v1. Route notifications
(`session/update`) to `updates_tx`, route server requests (permissions,
elicitation) with a default deny/cancel response unless a future config allows
auto-approval.

When the harness advertises MCP-over-ACP (`agentCapabilities.mcpCapabilities.acp`
in v1, `capabilities.session.mcp.acp` in v2), register one ACP MCP server in
`session/new` params: `{"type":"acp","name":"acp-router-peers","serverId":"peers:<id>"}`.
Answer the harness's `mcp/message` requests with `tools/list` (from
`acp::tools::tool_descriptors()`) and `tools/call` (from `acp::tools::call`),
wrapping results in a successful outer response. This is the only supported
direction for MCP-over-ACP tools: the upstream client cannot call our tools
this way, so the agent face uses `/peer` slash commands instead.

### `acp/server.rs`, `acp/commands.rs`, `acp/tools.rs` — agent face

```rust
pub async fn serve(router: Arc<dyn Router>, cwd: Option<PathBuf>) -> Result<(), ServerError>;
```

`serve` reads stdin, writes stdout, keeps one `sessionId` per client connection
and implements `initialize`, `session/new`, `session/list`, `session/load`,
`session/prompt`, `session/close`, `session/cancel`, and `session/update`
notifications from `Router::subscribe`.

`commands.rs` owns the `/peer` command catalog and parser; `tools.rs` owns the
peer tool dispatch (`peer_list`, `peer_cwd`, `peer_send`, `peer_broadcast`) used
by both slash commands and the MCP-over-ACP tool surface. Advertise commands
through `session/update` with an `available_commands` update after `session/new`.

### `socket.rs` — local control API

```rust
pub async fn serve(path: PathBuf, router: Arc<dyn Router>, snapshot: Arc<dyn Fn() -> HubSnapshot + Send + Sync>) -> Result<(), SocketError>;
```

NDJSON over a Unix socket. Requests are `{"id":N,"method":"list"|"cwd"|"send"|"broadcast"|"status","params":{...}}`;
responses mirror ACP envelopes. No authentication: the socket is created with
owner-only permissions under `$XDG_RUNTIME_DIR` or the spool root.

### `main.rs`

CLI: `acp-router serve` (stdio agent face + hub + harness clients + socket),
`acp-router status` / `list` / `send` / `broadcast` over the control socket,
`acp-router config <path>` override via `--config`.
