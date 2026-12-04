use std::collections::BTreeMap;
use std::path::Path;
use std::process::Stdio;
use std::sync::Arc;
use std::sync::RwLock;
use std::sync::atomic::{AtomicU16, AtomicU64, Ordering};
use std::time::Duration;

use agent_client_protocol_schema::{ProtocolVersion, v1, v2};
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::process::{Child, Command};
use tokio::sync::{Mutex, mpsc, oneshot};
use tokio::time::timeout;

use crate::acp::wire::{self, AcpError, Envelope};
use crate::config::HarnessConfig;
use crate::hub::PeerBus;

const REQUEST_TIMEOUT: Duration = Duration::from_secs(5);
const TURN_TIMEOUT: Duration = Duration::from_secs(3);
const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(2);

static NEXT_CONNECTION: AtomicU64 = AtomicU64::new(1);

#[derive(Debug, thiserror::Error)]
pub enum ClientError {
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
    #[error("json error: {0}")]
    Json(#[from] serde_json::Error),
    #[error("harness {0} said: {1}")]
    Agent(String, String),
    #[error("{0}")]
    Other(String),
}

enum Outgoing {
    Message(Value),
    Close,
}

struct Shared {
    pending: Mutex<BTreeMap<String, oneshot::Sender<Result<Value, AcpError>>>>,
    sinks: Mutex<BTreeMap<String, mpsc::UnboundedSender<Value>>>,
    turns: Mutex<BTreeMap<String, mpsc::UnboundedSender<Value>>>,
    bus: RwLock<Option<Arc<dyn PeerBus>>>,
    version: AtomicU16,
}

impl Shared {
    fn new() -> Self {
        Self {
            pending: Mutex::new(BTreeMap::new()),
            sinks: Mutex::new(BTreeMap::new()),
            turns: Mutex::new(BTreeMap::new()),
            bus: RwLock::new(None),
            version: AtomicU16::new(0),
        }
    }
}

pub struct HarnessClient {
    pub name: String,
    pub protocol_version: u16,
    server_id: String,
    mcp_over_acp: bool,
    child: Option<Child>,
    outgoing: mpsc::UnboundedSender<Outgoing>,
    next_id: AtomicU64,
    shared: Arc<Shared>,
}

impl HarnessClient {
    pub async fn connect(config: &HarnessConfig) -> Result<Self, ClientError> {
        let mut command = Command::new(&config.command);
        command.args(&config.args);
        command.envs(&config.env);
        command
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        command.kill_on_drop(true);
        let mut child = command.spawn()?;
        let stdin = child
            .stdin
            .take()
            .ok_or_else(|| ClientError::Other("no harness stdin".into()))?;
        let stdout = child
            .stdout
            .take()
            .ok_or_else(|| ClientError::Other("no harness stdout".into()))?;
        let stderr = child
            .stderr
            .take()
            .ok_or_else(|| ClientError::Other("no harness stderr".into()))?;
        tokio::spawn(async move {
            let mut lines = BufReader::new(stderr).lines();
            while let Ok(Some(line)) = lines.next_line().await {
                tracing::debug!(target: "acp-router", %line, "harness stderr");
            }
        });
        let mut client = Self::from_io(config.name.clone(), stdin, stdout, Some(child));
        client.initialize().await?;
        Ok(client)
    }

    /// The peer bus is provided after construction by the hub, so the public
    /// `connect` entry point stays independent of hub wiring.
    pub fn set_bus(&mut self, bus: Arc<dyn PeerBus>) {
        if let Ok(mut guard) = self.shared.bus.write() {
            *guard = Some(bus);
        }
    }

    fn from_io<W, R>(name: String, stdin: W, stdout: R, child: Option<Child>) -> Self
    where
        W: AsyncWrite + Unpin + Send + 'static,
        R: AsyncRead + Unpin + Send + 'static,
    {
        let (outgoing, incoming) = mpsc::unbounded_channel();
        let shared = Arc::new(Shared::new());
        spawn_writer(stdin, incoming);
        spawn_reader(stdout, outgoing.clone(), Arc::clone(&shared));
        let connection = NEXT_CONNECTION.fetch_add(1, Ordering::Relaxed);
        Self {
            name,
            protocol_version: 0,
            server_id: format!("peers:{connection}"),
            mcp_over_acp: false,
            child,
            outgoing,
            next_id: AtomicU64::new(1),
            shared,
        }
    }

    async fn initialize(&mut self) -> Result<(), ClientError> {
        let info = v2::Implementation::new("acp-router", "0.1.0");
        let params = serde_json::to_value(v2::InitializeRequest::new(ProtocolVersion::V2, info))?;
        let response = self.request("initialize", params).await?;
        let result = match response {
            Ok(result) => result,
            Err(error) if error.code == -32022 => return self.initialize_v1().await,
            Err(error) => return Err(self.agent_error("initialize", error)),
        };
        let version = result
            .get("protocolVersion")
            .and_then(Value::as_u64)
            .unwrap_or(0);
        if version < u64::from(ProtocolVersion::V2.as_u16()) {
            return self.initialize_v1().await;
        }
        self.protocol_version = ProtocolVersion::V2.as_u16();
        self.mcp_over_acp = advertises_mcp_over_acp(self.protocol_version, &result);
        self.shared
            .version
            .store(self.protocol_version, Ordering::Relaxed);
        Ok(())
    }

    async fn initialize_v1(&mut self) -> Result<(), ClientError> {
        let info = v1::Implementation::new("acp-router", "0.1.0");
        let params = serde_json::to_value(
            v1::InitializeRequest::new(ProtocolVersion::V1).client_info(info),
        )?;
        let result = self.call("initialize", params).await?;
        self.protocol_version = ProtocolVersion::V1.as_u16();
        self.mcp_over_acp = advertises_mcp_over_acp(self.protocol_version, &result);
        self.shared
            .version
            .store(self.protocol_version, Ordering::Relaxed);
        Ok(())
    }

    async fn request(
        &self,
        method: &str,
        params: Value,
    ) -> Result<Result<Value, AcpError>, ClientError> {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let (sender, receiver) = oneshot::channel();
        self.shared
            .pending
            .lock()
            .await
            .insert(id.to_string(), sender);
        let message = json!({
            "jsonrpc": wire::JSONRPC,
            "id": id,
            "method": method,
            "params": params,
        });
        if self.outgoing.send(Outgoing::Message(message)).is_err() {
            self.shared.pending.lock().await.remove(&id.to_string());
            return Err(ClientError::Other("harness connection closed".into()));
        }
        match timeout(REQUEST_TIMEOUT, receiver).await {
            Ok(Ok(result)) => Ok(result),
            Ok(Err(_)) => {
                self.shared.pending.lock().await.remove(&id.to_string());
                Err(ClientError::Other(format!(
                    "harness closed before answering {method}"
                )))
            }
            Err(_) => {
                self.shared.pending.lock().await.remove(&id.to_string());
                Err(ClientError::Other(format!(
                    "timed out waiting for {method}"
                )))
            }
        }
    }

    async fn call(&self, method: &str, params: Value) -> Result<Value, ClientError> {
        match self.request(method, params).await? {
            Ok(value) => Ok(value),
            Err(error) => Err(self.agent_error(method, error)),
        }
    }

    fn agent_error(&self, method: &str, error: AcpError) -> ClientError {
        ClientError::Agent(
            self.name.clone(),
            format!("{method} failed ({})", error.message),
        )
    }

    pub async fn new_session(&mut self, cwd: &Path) -> Result<String, ClientError> {
        let cwd = cwd.to_string_lossy().into_owned();
        let mut servers = Vec::new();
        if self.mcp_over_acp {
            if self.protocol_version == ProtocolVersion::V2.as_u16() {
                let server = v2::McpServer::Acp(v2::McpServerAcp::new(
                    "acp-router-peers",
                    self.server_id.clone(),
                ));
                servers.push(serde_json::to_value(server)?);
            } else {
                let server = v1::McpServer::Acp(v1::McpServerAcp::new(
                    "acp-router-peers",
                    self.server_id.clone(),
                ));
                servers.push(serde_json::to_value(server)?);
            }
        }
        let params = json!({"cwd": cwd, "mcpServers": servers});
        let result = self.call("session/new", params).await?;
        let session = if self.protocol_version == ProtocolVersion::V2.as_u16() {
            serde_json::from_value::<v2::NewSessionResponse>(result)?
                .session_id
                .to_string()
        } else {
            serde_json::from_value::<v1::NewSessionResponse>(result)?
                .session_id
                .to_string()
        };
        Ok(session)
    }

    pub async fn prompt(
        &mut self,
        session: &str,
        text: &str,
        updates_tx: mpsc::UnboundedSender<Value>,
    ) -> Result<String, ClientError> {
        let (turn_tx, mut turn_rx) = mpsc::unbounded_channel();
        self.shared
            .sinks
            .lock()
            .await
            .insert(session.to_owned(), updates_tx);
        self.shared
            .turns
            .lock()
            .await
            .insert(session.to_owned(), turn_tx);
        let content = if self.protocol_version == ProtocolVersion::V2.as_u16() {
            serde_json::to_value(v2::ContentBlock::Text(v2::TextContent::new(text)))?
        } else {
            serde_json::to_value(v1::ContentBlock::Text(v1::TextContent::new(text)))?
        };
        let params = json!({"sessionId": session, "prompt": [content]});
        let result = match self.call("session/prompt", params).await {
            Ok(result) => result,
            Err(error) => {
                self.shared.turns.lock().await.remove(session);
                return Err(error);
            }
        };
        let outcome = if self.protocol_version == ProtocolVersion::V2.as_u16() {
            let message_id = serde_json::from_value::<v2::PromptResponse>(result)?
                .message_id
                .to_string();
            loop {
                match timeout(TURN_TIMEOUT, turn_rx.recv()).await {
                    Ok(Some(update)) if is_idle_update(&update) => break,
                    Ok(Some(_)) => {}
                    Ok(None) => return Err(ClientError::Other("harness closed mid-turn".into())),
                    Err(_) => {
                        return Err(ClientError::Other(format!(
                            "timed out waiting for idle state in session {session}"
                        )));
                    }
                }
            }
            message_id
        } else {
            let stop_reason = serde_json::from_value::<v1::PromptResponse>(result)?.stop_reason;
            match serde_json::to_value(stop_reason)? {
                Value::String(reason) => reason,
                other => other.to_string(),
            }
        };
        self.shared.turns.lock().await.remove(session);
        Ok(outcome)
    }

    pub async fn close_session(&mut self, session: &str) -> Result<(), ClientError> {
        let params = if self.protocol_version == ProtocolVersion::V2.as_u16() {
            serde_json::to_value(v2::CloseSessionRequest::new(v2::SessionId::new(session)))?
        } else {
            serde_json::to_value(v1::CloseSessionRequest::new(v1::SessionId::new(session)))?
        };
        self.call("session/close", params).await?;
        self.shared.sinks.lock().await.remove(session);
        self.shared.turns.lock().await.remove(session);
        Ok(())
    }

    pub async fn shutdown(&mut self) -> Result<(), ClientError> {
        let _ = self.outgoing.send(Outgoing::Close);
        if let Some(child) = self.child.as_mut() {
            match timeout(SHUTDOWN_TIMEOUT, child.wait()).await {
                Ok(Ok(_)) => {}
                Ok(Err(error)) => return Err(error.into()),
                Err(_) => {
                    let _ = child.kill().await;
                    let _ = timeout(SHUTDOWN_TIMEOUT, child.wait()).await;
                }
            }
        }
        Ok(())
    }
}

fn advertises_mcp_over_acp(version: u16, result: &Value) -> bool {
    if version == ProtocolVersion::V2.as_u16() {
        serde_json::from_value::<v2::InitializeResponse>(result.clone())
            .ok()
            .and_then(|response| response.capabilities.session)
            .and_then(|session| session.mcp)
            .and_then(|mcp| mcp.acp)
            .is_some()
    } else {
        serde_json::from_value::<v1::InitializeResponse>(result.clone())
            .ok()
            .map(|response| response.agent_capabilities.mcp_capabilities.acp)
            .unwrap_or(false)
    }
}

fn is_idle_update(params: &Value) -> bool {
    let update = params.get("update").unwrap_or(params);
    serde_json::from_value::<v2::StateUpdate>(update.clone())
        .map(|state| matches!(state, v2::StateUpdate::Idle(_)))
        .unwrap_or_else(|_| update.get("state").and_then(Value::as_str) == Some("idle"))
}

fn internal_error(error: serde_json::Error) -> AcpError {
    AcpError::new(-32603, format!("json error: {error}"))
}

fn spawn_writer<W>(mut stdin: W, mut incoming: mpsc::UnboundedReceiver<Outgoing>)
where
    W: AsyncWrite + Unpin + Send + 'static,
{
    tokio::spawn(async move {
        while let Some(outgoing) = incoming.recv().await {
            let value = match outgoing {
                Outgoing::Close => break,
                Outgoing::Message(value) => value,
            };
            let Ok(value) = serde_json::to_string(&value) else {
                continue;
            };
            let mut line = value;
            line.push('\n');
            if stdin.write_all(line.as_bytes()).await.is_err() || stdin.flush().await.is_err() {
                break;
            }
        }
    });
}

fn spawn_reader<R>(stdout: R, outgoing: mpsc::UnboundedSender<Outgoing>, shared: Arc<Shared>)
where
    R: AsyncRead + Unpin + Send + 'static,
{
    tokio::spawn(async move {
        let mut lines = BufReader::new(stdout).lines();
        while let Ok(Some(line)) = lines.next_line().await {
            if line.trim().is_empty() {
                continue;
            }
            let envelope = match wire::parse_envelope(&line) {
                Ok(envelope) => envelope,
                Err(_) => continue,
            };
            match envelope {
                Envelope::Response { id, result, error } => {
                    let reply = match error {
                        Some(error) => Err(error),
                        None => Ok(result.unwrap_or(Value::Null)),
                    };
                    let mut pending = shared.pending.lock().await;
                    if let Some(sender) = pending.remove(&id.to_string()) {
                        let _ = sender.send(reply);
                    }
                }
                Envelope::Notification { method, params } => {
                    if method != "session/update" {
                        continue;
                    }
                    let Some(session) = params.get("sessionId").and_then(Value::as_str) else {
                        continue;
                    };
                    if let Some(sink) = shared.sinks.lock().await.get(session) {
                        let _ = sink.send(params.clone());
                    }
                    if let Some(turn) = shared.turns.lock().await.get(session) {
                        let _ = turn.send(params.clone());
                    }
                }
                Envelope::Request { id, method, params } => {
                    let version = shared.version.load(Ordering::Relaxed);
                    let reply = match agent_request(&method, &params, version, &shared) {
                        Ok(result) => json!({
                            "jsonrpc": wire::JSONRPC,
                            "id": id,
                            "result": result,
                        }),
                        Err(error) => json!({
                            "jsonrpc": wire::JSONRPC,
                            "id": id,
                            "error": error,
                        }),
                    };
                    let _ = outgoing.send(Outgoing::Message(reply));
                }
                Envelope::Invalid => {}
            }
        }
    });
}

fn agent_request(
    method: &str,
    params: &Value,
    version: u16,
    shared: &Shared,
) -> Result<Value, AcpError> {
    match method {
        "session/request_permission" => {
            if version == ProtocolVersion::V2.as_u16() {
                serde_json::to_value(v2::RequestPermissionOutcome::Cancelled(
                    v2::CancelledPermissionOutcome::new(),
                ))
                .map_err(internal_error)
            } else {
                serde_json::to_value(v1::RequestPermissionOutcome::Cancelled)
                    .map_err(internal_error)
            }
        }
        "elicitation/create" => {
            if version == ProtocolVersion::V2.as_u16() {
                serde_json::to_value(v2::CreateElicitationResponse::new(
                    v2::ElicitationAction::Cancel,
                ))
                .map_err(internal_error)
            } else {
                serde_json::to_value(v1::CreateElicitationResponse::new(
                    v1::ElicitationAction::Cancel,
                ))
                .map_err(internal_error)
            }
        }
        "authenticate" | "auth/login" => Err(AcpError::new(
            -32000,
            "authentication declined by acp-router",
        )),
        "mcp/message" => mcp_message(params, version, shared),
        "$/cancel_request" | "session/cancel" => Ok(Value::Null),
        other => Err(AcpError::new(
            -32601,
            format!("unsupported agent request {other}"),
        )),
    }
}

fn mcp_message(params: &Value, version: u16, shared: &Shared) -> Result<Value, AcpError> {
    let (method, arguments) = if version == ProtocolVersion::V2.as_u16() {
        let request: v2::MessageMcpRequest =
            serde_json::from_value(params.clone()).map_err(internal_error)?;
        (request.method, request.params.unwrap_or_default())
    } else {
        let request: v1::MessageMcpRequest =
            serde_json::from_value(params.clone()).map_err(internal_error)?;
        (request.method, request.params.unwrap_or_default())
    };
    let inner = match method.as_str() {
        "tools/list" => json!({"tools": crate::acp::tools::tool_descriptors()}),
        "tools/call" => {
            let name = arguments
                .get("name")
                .and_then(Value::as_str)
                .unwrap_or_default();
            let call_arguments = arguments
                .get("arguments")
                .cloned()
                .unwrap_or_else(|| json!({}));
            let bus = shared.bus.read().ok().and_then(|guard| guard.clone());
            let Some(bus) = bus else {
                return Ok(mcp_failure(
                    version,
                    -32000,
                    "no peer bus configured for acp-router",
                ));
            };
            match crate::acp::tools::call(&*bus, name, &call_arguments) {
                Ok(text) => json!({
                    "content": [{"type": "text", "text": text}],
                }),
                Err(error) => {
                    return Ok(mcp_failure(version, -32000, error.to_string()));
                }
            }
        }
        other => {
            return Ok(mcp_failure(
                version,
                -32601,
                format!("unknown MCP method {other}"),
            ));
        }
    };
    Ok(mcp_success(version, inner))
}

fn mcp_success(version: u16, inner: Value) -> Value {
    let response = if version == ProtocolVersion::V2.as_u16() {
        serde_json::to_value(v2::MessageMcpResponse::success(inner))
    } else {
        serde_json::to_value(v1::MessageMcpResponse::success(inner))
    };
    response.unwrap_or_else(|_| json!({"result": null}))
}

fn mcp_failure(version: u16, code: i32, message: impl Into<String>) -> Value {
    let response = if version == ProtocolVersion::V2.as_u16() {
        serde_json::to_value(v2::MessageMcpResponse::error(v2::McpError::new(
            code, message,
        )))
    } else {
        serde_json::to_value(v1::MessageMcpResponse::error(v1::McpError::new(
            code, message,
        )))
    };
    response.unwrap_or_else(|_| json!({"error": {"code": code, "message": "serialization failed"}}))
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use serde_json::{Value, json};
    use tokio::io::{
        AsyncBufReadExt, AsyncWriteExt, BufReader, DuplexStream, ReadHalf, WriteHalf, split,
    };
    use tokio::sync::mpsc;
    use tokio::time::{Duration, timeout};

    use super::{HarnessClient, ProtocolVersion};
    use crate::acp::tools::tool_descriptors;

    struct MockAgent {
        lines: tokio::io::Lines<BufReader<ReadHalf<DuplexStream>>>,
        write: WriteHalf<DuplexStream>,
    }

    impl MockAgent {
        async fn read(&mut self) -> Value {
            let line = timeout(Duration::from_secs(2), self.lines.next_line())
                .await
                .expect("timed out reading client message")
                .expect("io error")
                .expect("client closed connection");
            serde_json::from_str(&line).expect("invalid client message")
        }

        async fn send(&mut self, value: Value) {
            let mut line = serde_json::to_string(&value).expect("serialize agent message");
            line.push('\n');
            self.write
                .write_all(line.as_bytes())
                .await
                .expect("write agent message");
            self.write.flush().await.expect("flush agent message");
        }

        async fn respond(&mut self, request: &Value, result: Value) {
            self.send(json!({
                "jsonrpc": "2.0",
                "id": request.get("id").cloned().unwrap_or(Value::Null),
                "result": result,
            }))
            .await;
        }

        async fn expect_init(&mut self, version: u16, mcp: bool) {
            let request = self.read().await;
            assert_eq!(request["method"], "initialize");
            assert_eq!(request["params"]["protocolVersion"], 2);
            assert_eq!(
                request["params"]["info"],
                json!({
                    "name": "acp-router",
                    "version": "0.1.0",
                })
            );
            if version == ProtocolVersion::V2.as_u16() {
                let capabilities = if mcp {
                    json!({"session": {"mcp": {"acp": {}}}})
                } else {
                    json!({})
                };
                self.respond(
                    &request,
                    json!({
                        "protocolVersion": 2,
                        "info": {"name": "mock", "version": "1"},
                        "capabilities": capabilities,
                        "authMethods": [],
                    }),
                )
                .await;
                return;
            }
            self.respond(
                &request,
                json!({
                    "protocolVersion": 1,
                    "agentCapabilities": {},
                    "authMethods": [],
                }),
            )
            .await;
            let request = self.read().await;
            assert_eq!(request["method"], "initialize");
            assert_eq!(request["params"]["protocolVersion"], 1);
            assert!(request["params"]["clientInfo"].is_object());
            assert!(request["params"]["clientCapabilities"].is_object());
            self.respond(
                &request,
                json!({
                    "protocolVersion": 1,
                    "agentCapabilities": {"mcpCapabilities": {"acp": mcp}},
                    "authMethods": [],
                    "agentInfo": {"name": "mock", "version": "1"},
                }),
            )
            .await;
        }
    }

    fn mock_client() -> (HarnessClient, MockAgent) {
        let (ours, theirs) = tokio::io::duplex(64 * 1024);
        let (read, write) = split(ours);
        let (agent_read, agent_write) = split(theirs);
        let client = HarnessClient::from_io("mock".to_owned(), write, read, None);
        (
            client,
            MockAgent {
                lines: BufReader::new(agent_read).lines(),
                write: agent_write,
            },
        )
    }

    #[tokio::test]
    async fn init_negotiates_v2() {
        let (mut client, agent) = mock_client();
        let agent_task = tokio::spawn(async move {
            let mut agent = agent;
            agent.expect_init(2, false).await;
        });
        client.initialize().await.expect("initialize");
        agent_task.await.expect("agent task");
        assert_eq!(client.protocol_version, 2);
        assert!(!client.mcp_over_acp);
    }

    #[tokio::test]
    async fn init_falls_back_to_v1_on_unsupported_version() {
        let (mut client, agent) = mock_client();
        let agent_task = tokio::spawn(async move {
            let mut agent = agent;
            let request = agent.read().await;
            assert_eq!(request["params"]["protocolVersion"], 2);
            agent
                .send(json!({
                    "jsonrpc": "2.0",
                    "id": request["id"].clone(),
                    "error": {"code": -32022, "message": "unsupported version"},
                }))
                .await;
            let request = agent.read().await;
            assert_eq!(request["params"]["protocolVersion"], 1);
            assert!(request["params"]["clientInfo"].is_object());
            assert!(request["params"]["clientCapabilities"].is_object());
            agent
                .respond(
                    &request,
                    json!({
                        "protocolVersion": 1,
                        "agentCapabilities": {"mcpCapabilities": {"acp": true}},
                        "authMethods": [],
                    }),
                )
                .await;
        });
        client.initialize().await.expect("initialize");
        agent_task.await.expect("agent task");
        assert_eq!(client.protocol_version, 1);
        assert!(client.mcp_over_acp);
    }

    #[tokio::test]
    async fn init_falls_back_when_agent_returns_lower_version() {
        let (mut client, agent) = mock_client();
        let agent_task = tokio::spawn(async move {
            let mut agent = agent;
            let request = agent.read().await;
            agent
                .respond(
                    &request,
                    json!({
                        "protocolVersion": 1,
                        "agentCapabilities": {},
                        "authMethods": [],
                    }),
                )
                .await;
            let request = agent.read().await;
            assert_eq!(request["params"]["protocolVersion"], 1);
            agent
                .respond(
                    &request,
                    json!({
                        "protocolVersion": 1,
                        "agentCapabilities": {},
                        "authMethods": [],
                    }),
                )
                .await;
        });
        client.initialize().await.expect("initialize");
        agent_task.await.expect("agent task");
        assert_eq!(client.protocol_version, 1);
    }

    #[tokio::test]
    async fn new_session_registers_peer_mcp_server() {
        let (mut client, agent) = mock_client();
        let agent_task = tokio::spawn(async move {
            let mut agent = agent;
            agent.expect_init(2, true).await;
            let request = agent.read().await;
            assert_eq!(request["method"], "session/new");
            assert_eq!(request["params"]["cwd"], "/tmp/work");
            assert_eq!(request["params"]["mcpServers"][0]["type"], "acp");
            assert_eq!(
                request["params"]["mcpServers"][0]["name"],
                "acp-router-peers"
            );
            assert!(
                request["params"]["mcpServers"][0]["serverId"]
                    .as_str()
                    .expect("serverId")
                    .starts_with("peers:")
            );
            agent.respond(&request, json!({"sessionId": "s1"})).await;
        });
        client.initialize().await.expect("initialize");
        let session = client
            .new_session(Path::new("/tmp/work"))
            .await
            .expect("new_session");
        agent_task.await.expect("agent task");
        assert_eq!(session, "s1");
    }

    #[tokio::test]
    async fn prompt_forwards_updates_and_returns_stop_reason() {
        let (mut client, agent) = mock_client();
        let agent_task = tokio::spawn(async move {
            let mut agent = agent;
            agent.expect_init(1, false).await;
            let request = agent.read().await;
            agent.respond(&request, json!({"sessionId": "s1"})).await;
            let request = agent.read().await;
            assert_eq!(request["method"], "session/prompt");
            assert_eq!(
                request["params"]["prompt"],
                json!([{"type": "text", "text": "hello"}])
            );
            agent.send(json!({
                "jsonrpc": "2.0",
                "method": "session/update",
                "params": {
                    "sessionId": "s1",
                    "update": {"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": "hi"}},
                },
            })).await;
            agent
                .respond(&request, json!({"stopReason": "end_turn"}))
                .await;
        });
        client.initialize().await.expect("initialize");
        assert_eq!(
            client.new_session(Path::new("/tmp/work")).await.unwrap(),
            "s1"
        );
        let (tx, mut rx) = mpsc::unbounded_channel();
        let result = client.prompt("s1", "hello", tx).await.expect("prompt");
        agent_task.await.expect("agent task");
        assert_eq!(result, "end_turn");
        let update = timeout(Duration::from_secs(2), rx.recv())
            .await
            .expect("update timeout")
            .expect("update channel closed");
        assert_eq!(update["sessionId"], "s1");
        assert_eq!(update["update"]["content"]["text"], "hi");
    }

    #[tokio::test]
    async fn v2_prompt_waits_for_idle_state() {
        let (mut client, agent) = mock_client();
        let agent_task = tokio::spawn(async move {
            let mut agent = agent;
            agent.expect_init(2, false).await;
            let request = agent.read().await;
            agent.respond(&request, json!({"sessionId": "s1"})).await;
            let request = agent.read().await;
            assert_eq!(request["method"], "session/prompt");
            agent.respond(&request, json!({"messageId": "m1"})).await;
            agent
                .send(json!({
                    "jsonrpc": "2.0",
                    "method": "session/update",
                    "params": {
                        "sessionId": "s1",
                        "update": {"sessionUpdate": "state_update", "state": "idle"},
                    },
                }))
                .await;
        });
        client.initialize().await.expect("initialize");
        assert_eq!(
            client.new_session(Path::new("/tmp/work")).await.unwrap(),
            "s1"
        );
        let (tx, _rx) = mpsc::unbounded_channel();
        let result = client.prompt("s1", "hello", tx).await.expect("prompt");
        agent_task.await.expect("agent task");
        assert_eq!(result, "m1");
    }

    #[tokio::test]
    async fn permission_request_is_auto_denied() {
        let (mut client, agent) = mock_client();
        let agent_task = tokio::spawn(async move {
            let mut agent = agent;
            agent.expect_init(1, false).await;
            agent
                .send(json!({
                    "jsonrpc": "2.0",
                    "id": 88,
                    "method": "session/request_permission",
                    "params": {"sessionId": "s1", "options": []},
                }))
                .await;
            let response = agent.read().await;
            assert_eq!(response["id"], 88);
            assert_eq!(response["result"]["outcome"], "cancelled");
        });
        client.initialize().await.expect("initialize");
        agent_task.await.expect("agent task");
    }

    #[tokio::test]
    async fn mcp_message_handles_tools_list_and_missing_bus() {
        let (mut client, agent) = mock_client();
        let agent_task = tokio::spawn(async move {
            let mut agent = agent;
            agent.expect_init(1, true).await;
            agent
                .send(json!({
                    "jsonrpc": "2.0",
                    "id": 9,
                    "method": "mcp/message",
                    "params": {
                        "serverId": "peers:1",
                        "requestId": "m1",
                        "method": "tools/list",
                        "params": {},
                    },
                }))
                .await;
            let response = agent.read().await;
            assert_eq!(response["id"], 9);
            assert_eq!(
                response["result"]["result"]["tools"],
                json!(tool_descriptors())
            );
            agent
                .send(json!({
                    "jsonrpc": "2.0",
                    "id": 10,
                    "method": "mcp/message",
                    "params": {
                        "serverId": "peers:1",
                        "requestId": "m2",
                        "method": "tools/call",
                        "params": {"name": "peer_list", "arguments": {}},
                    },
                }))
                .await;
            let response = agent.read().await;
            assert_eq!(response["id"], 10);
            assert_eq!(response["result"]["error"]["code"], -32000);
        });
        client.initialize().await.expect("initialize");
        agent_task.await.expect("agent task");
    }
}
