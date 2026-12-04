use std::collections::HashMap;
use std::io::{self, Read, Write};
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::{SystemTime, UNIX_EPOCH};

use serde_json::{Value, json};
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt, ReadBuf};
use tokio::sync::mpsc;
use tokio_util::task::AbortOnDropHandle;

use crate::acp::commands::{self, Command};
use crate::acp::tools;
use crate::acp::wire::{self, AcpError};
use crate::hub::{Router, SessionKey};
use crate::spool;

const NAME: &str = "acp-router";
const VERSION: &str = "0.1.0";
const SUPPORTED: [u16; 2] = [1, 2];
const SESSION_UPDATE: &str = "session/update";
const STOP_REASONS: [&str; 5] = [
    "end_turn",
    "max_tokens",
    "max_turn_requests",
    "refusal",
    "cancelled",
];

fn is_stop_reason(text: &str) -> bool {
    STOP_REASONS.contains(&text)
}

#[derive(Debug, thiserror::Error)]
pub enum ServerError {
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
    #[error("json error: {0}")]
    Json(#[from] serde_json::Error),
    #[error("{0}")]
    Other(String),
}

struct Session {
    key: SessionKey,
    cwd: Option<String>,
    pump: AbortOnDropHandle<()>,
}

struct State {
    router: Arc<dyn Router>,
    cwd: Option<PathBuf>,
    version: Option<u16>,
    other_request_seen: bool,
    next_id: u64,
    sessions: HashMap<String, Session>,
    out_tx: mpsc::UnboundedSender<Value>,
}

impl State {
    fn new(
        router: Arc<dyn Router>,
        cwd: Option<PathBuf>,
        out_tx: mpsc::UnboundedSender<Value>,
    ) -> Self {
        Self {
            router,
            cwd,
            version: None,
            other_request_seen: false,
            next_id: 0,
            sessions: HashMap::new(),
            out_tx,
        }
    }

    fn identifier(&mut self, prefix: &str) -> String {
        self.next_id += 1;
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |duration| duration.as_nanos());
        format!(
            "{prefix}-{}-{nanos:x}-{:x}",
            std::process::id(),
            self.next_id
        )
    }

    fn version(&self) -> u16 {
        self.version.unwrap_or(1)
    }

    async fn handle<W>(
        &mut self,
        envelope: wire::Envelope,
        writer: &mut W,
    ) -> Result<(), ServerError>
    where
        W: AsyncWrite + Unpin,
    {
        match envelope {
            wire::Envelope::Request { id, method, params } => {
                if method != "initialize" {
                    self.other_request_seen = true;
                }
                let result = match method.as_str() {
                    "initialize" => return self.initialize(writer, &id, &params).await,
                    "session/new" => return self.new_session(writer, &id, &params).await,
                    "session/list" => Ok(self.list_sessions()),
                    "session/load" => self.load_session(&params),
                    "session/prompt" => return self.prompt(writer, &id, &params).await,
                    "session/close" => self.close_session(&params),
                    _ => Err(AcpError::new(wire::METHOD_NOT_FOUND, "method not found")),
                };
                self.respond(writer, &id, result).await
            }
            wire::Envelope::Notification { method, .. } => match method.as_str() {
                "session/cancel" | "$/cancel_request" => Ok(()),
                _ => Ok(()),
            },
            wire::Envelope::Response { .. } => Ok(()),
            wire::Envelope::Invalid => {
                let error = AcpError::new(wire::INVALID_REQUEST, "invalid request");
                send(writer, wire::response(Value::Null, Err(error))).await
            }
        }
    }

    async fn respond<W>(
        &self,
        writer: &mut W,
        id: &Value,
        result: Result<Value, AcpError>,
    ) -> Result<(), ServerError>
    where
        W: AsyncWrite + Unpin,
    {
        send(writer, wire::response(id.clone(), result)).await
    }

    async fn initialize<W>(
        &mut self,
        writer: &mut W,
        id: &Value,
        params: &Value,
    ) -> Result<(), ServerError>
    where
        W: AsyncWrite + Unpin,
    {
        let requested = params
            .get("protocolVersion")
            .and_then(Value::as_u64)
            .filter(|version| *version <= u16::MAX as u64);
        let Some(requested) = requested else {
            return self
                .respond(
                    writer,
                    id,
                    Err(AcpError::new(
                        wire::INVALID_PARAMS,
                        "invalid protocolVersion",
                    )),
                )
                .await;
        };
        if self
            .version
            .is_some_and(|current| self.other_request_seen || current != 2)
        {
            return self
                .respond(
                    writer,
                    id,
                    Err(AcpError::new(wire::INVALID_REQUEST, "already initialized")),
                )
                .await;
        }
        let Some(negotiated) = SUPPORTED
            .iter()
            .rev()
            .find(|version| **version as u64 <= requested)
        else {
            let error = AcpError::with_data(
                wire::UNSUPPORTED_VERSION,
                "unsupported protocol version",
                json!({"requested": requested, "supported": SUPPORTED}),
            );
            return self.respond(writer, id, Err(error)).await;
        };
        self.version = Some(*negotiated);
        let result = if *negotiated == 1 {
            json!({
                "protocolVersion": 1,
                "agentCapabilities": {
                    "loadSession": false,
                    "promptCapabilities": {"image": false, "embeddedContext": false},
                    "mcpCapabilities": {"http": false, "sse": false},
                    "sessionCapabilities": {"list": {}, "close": {}},
                    "mcp": {"acp": false}
                },
                "authMethods": [],
                "agentInfo": {"name": NAME, "version": VERSION}
            })
        } else {
            json!({
                "protocolVersion": 2,
                "info": {"name": NAME, "version": VERSION},
                "capabilities": {"session": {"prompt": {}, "mcp": {}}},
                "authMethods": []
            })
        };
        self.respond(writer, id, Ok(result)).await
    }

    async fn new_session<W>(
        &mut self,
        writer: &mut W,
        id: &Value,
        params: &Value,
    ) -> Result<(), ServerError>
    where
        W: AsyncWrite + Unpin,
    {
        let cwd = params
            .get("cwd")
            .and_then(Value::as_str)
            .map(str::to_owned)
            .or_else(|| {
                self.cwd
                    .as_ref()
                    .map(|path| path.to_string_lossy().into_owned())
            });
        let session_id = self.identifier("s");
        let key = SessionKey {
            harness: "client".into(),
            session: session_id.clone(),
        };
        let (updates_tx, updates_rx) = mpsc::unbounded_channel();
        drop(updates_rx);
        self.router.register(key.clone(), cwd.clone(), updates_tx);
        let Some(subscriber) = self.router.subscribe(&key) else {
            return self
                .respond(
                    writer,
                    id,
                    Err(AcpError::new(
                        wire::INTERNAL_ERROR,
                        "cannot subscribe to session",
                    )),
                )
                .await;
        };
        let pump = AbortOnDropHandle::new(tokio::spawn(pump(
            subscriber,
            self.out_tx.clone(),
            session_id.clone(),
        )));
        self.sessions
            .insert(session_id.clone(), Session { key, cwd, pump });
        let version = self.version();
        let result = if version == 1 {
            json!({"sessionId": session_id})
        } else {
            json!({"sessionId": session_id, "availableCommands": v2_commands()})
        };
        self.respond(writer, id, Ok(result)).await?;
        self.session_update(
            writer,
            &session_id,
            json!({
                "sessionUpdate": "available_commands_update",
                "availableCommands": if version == 1 { v1_commands() } else { v2_commands() }
            }),
        )
        .await
    }

    fn list_sessions(&self) -> Value {
        let sessions: Vec<Value> = self
            .sessions
            .iter()
            .map(|(session_id, session)| {
                json!({
                    "sessionId": session_id,
                    "cwd": session.cwd.clone().unwrap_or_default(),
                    "title": NAME
                })
            })
            .collect();
        json!({"sessions": sessions})
    }

    fn load_session(&self, params: &Value) -> Result<Value, AcpError> {
        if self.version() == 2 {
            return Err(AcpError::new(wire::METHOD_NOT_FOUND, "method not found"));
        }
        let session_id = params.get("sessionId").and_then(Value::as_str);
        if session_id.is_some_and(|id| self.sessions.contains_key(id)) {
            Ok(json!({}))
        } else {
            Err(AcpError::new(wire::INVALID_PARAMS, "unknown sessionId"))
        }
    }

    async fn prompt<W>(
        &mut self,
        writer: &mut W,
        id: &Value,
        params: &Value,
    ) -> Result<(), ServerError>
    where
        W: AsyncWrite + Unpin,
    {
        let Some(session_id) = params.get("sessionId").and_then(Value::as_str) else {
            return self
                .respond(
                    writer,
                    id,
                    Err(AcpError::new(wire::INVALID_PARAMS, "missing sessionId")),
                )
                .await;
        };
        let Some(key) = self
            .sessions
            .get(session_id)
            .map(|session| session.key.clone())
        else {
            return self
                .respond(
                    writer,
                    id,
                    Err(AcpError::new(wire::INVALID_PARAMS, "unknown sessionId")),
                )
                .await;
        };
        let text = params
            .get("prompt")
            .and_then(Value::as_array)
            .and_then(|blocks| {
                blocks
                    .iter()
                    .find(|block| block.get("type").and_then(Value::as_str) == Some("text"))
            })
            .and_then(|block| block.get("text").and_then(Value::as_str))
            .unwrap_or_default();
        let outcome: Result<String, String> = match commands::parse(text) {
            Some(invocation) => tools::invoke(
                self.router.bus().as_ref(),
                &invocation,
                spool::now_secs(),
                spool::OWNER_STALE_SECS,
            )
            .map_err(|error| error.to_string()),
            None => self
                .router
                .prompt(&key, text)
                .await
                .map_err(|error| error.to_string()),
        };
        let version = self.version();
        let message_id = self.identifier("m");
        let (body, stop_reason) = match outcome {
            Ok(text) => (text, "end_turn"),
            Err(error) => (format!("error: {error}"), "error"),
        };
        if !body.is_empty() && !is_stop_reason(&body) {
            let mut update = json!({
                "sessionUpdate": "agent_message_chunk",
                "content": {"type": "text", "text": body}
            });
            if version == 2 {
                update["messageId"] = json!(message_id);
            }
            self.session_update(writer, session_id, update).await?;
        }
        let result = if version == 1 {
            json!({"stopReason": "end_turn"})
        } else {
            json!({"messageId": message_id})
        };
        self.respond(writer, id, Ok(result)).await?;
        if version == 2 {
            self.session_update(
                writer,
                session_id,
                json!({"sessionUpdate": "state_update", "state": "idle", "stopReason": stop_reason}),
            )
            .await?;
        }
        Ok(())
    }

    fn close_session(&mut self, params: &Value) -> Result<Value, AcpError> {
        if let Some(session_id) = params.get("sessionId").and_then(Value::as_str)
            && let Some(session) = self.sessions.remove(session_id)
        {
            session.pump.abort();
            self.router.unregister(&session.key);
        }
        Ok(json!({}))
    }

    async fn session_update<W>(
        &self,
        writer: &mut W,
        session_id: &str,
        update: Value,
    ) -> Result<(), ServerError>
    where
        W: AsyncWrite + Unpin,
    {
        send(
            writer,
            wire::notification(
                SESSION_UPDATE,
                json!({"sessionId": session_id, "update": update}),
            ),
        )
        .await
    }
}

async fn send<W>(writer: &mut W, message: Value) -> Result<(), ServerError>
where
    W: AsyncWrite + Unpin,
{
    let mut line = serde_json::to_vec(&message)?;
    line.push(b'\n');
    writer.write_all(&line).await?;
    writer.flush().await?;
    Ok(())
}

async fn pump(
    mut subscriber: mpsc::UnboundedReceiver<Value>,
    out_tx: mpsc::UnboundedSender<Value>,
    session_id: String,
) {
    while let Some(message) = subscriber.recv().await {
        let message = match message.get("method") {
            Some(_) => message,
            None => {
                let mut params = message;
                params["sessionId"] = json!(session_id);
                json!({
                    "jsonrpc": wire::JSONRPC,
                    "method": SESSION_UPDATE,
                    "params": params,
                })
            }
        };
        if out_tx.send(message).is_err() {
            break;
        }
    }
}

fn command_input(command: &Command) -> Option<&'static str> {
    match command.name {
        "/peer_send" => Some("<peer> <text>"),
        "/peer_broadcast" => Some("[same_dir] <text>"),
        _ => None,
    }
}

fn v1_commands() -> Vec<Value> {
    commands::PEER_COMMANDS
        .iter()
        .map(|command| {
            let mut value = json!({"name": command.name, "description": command.description});
            if let Some(hint) = command_input(command) {
                value["input"] = json!({"hint": hint});
            }
            value
        })
        .collect()
}

fn v2_commands() -> Vec<Value> {
    commands::PEER_COMMANDS
        .iter()
        .map(|command| {
            let mut value = json!({
                "type": "command",
                "name": command.name,
                "description": command.description
            });
            if let Some(hint) = command_input(command) {
                value["input"] = json!({"type": "text", "hint": hint});
            }
            value
        })
        .collect()
}

async fn serve_io<R, W>(
    reader: R,
    writer: W,
    router: Arc<dyn Router>,
    cwd: Option<PathBuf>,
) -> Result<(), ServerError>
where
    R: AsyncRead + Unpin + Send + 'static,
    W: AsyncWrite + Unpin,
{
    let mut incoming = wire::spawn_reader(reader);
    let (out_tx, mut out_rx) = mpsc::unbounded_channel::<Value>();
    let mut state = State::new(router, cwd, out_tx);
    let mut writer = writer;
    loop {
        tokio::select! {
            line = incoming.recv() => match line {
                Some(line) => match wire::parse_envelope(&line) {
                    Ok(envelope) => state.handle(envelope, &mut writer).await?,
                    Err(error) => {
                        let code = match error {
                            wire::WireError::Json(_) => wire::PARSE_ERROR,
                            wire::WireError::Io(_) => wire::INTERNAL_ERROR,
                        };
                        let message = match error {
                            wire::WireError::Json(_) => "Parse error",
                            wire::WireError::Io(_) => "read error",
                        };
                        send(&mut writer, wire::response(Value::Null, Err(AcpError::new(code, message)))).await?;
                    }
                },
                None => break,
            },
            Some(update) = out_rx.recv() => send(&mut writer, update).await?,
        }
    }
    while let Ok(update) = out_rx.try_recv() {
        send(&mut writer, update).await?;
    }
    Ok(())
}

struct BlockingReader<R>(R);

impl<R: Read + Unpin> AsyncRead for BlockingReader<R> {
    fn poll_read(
        self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let mut chunk = vec![0; buf.remaining().min(8192)];
        match self.get_mut().0.read(&mut chunk) {
            Ok(0) => Poll::Ready(Ok(())),
            Ok(count) => {
                buf.put_slice(&chunk[..count]);
                Poll::Ready(Ok(()))
            }
            Err(error) => Poll::Ready(Err(error)),
        }
    }
}

struct BlockingWriter<W>(W);

impl<W: Write + Unpin> AsyncWrite for BlockingWriter<W> {
    fn poll_write(
        self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Poll::Ready(self.get_mut().0.write(buf))
    }

    fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(self.get_mut().0.flush())
    }

    fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(self.get_mut().0.flush())
    }
}

pub async fn serve(router: Arc<dyn Router>, cwd: Option<PathBuf>) -> Result<(), ServerError> {
    serve_io(
        BlockingReader(io::stdin()),
        BlockingWriter(io::stdout()),
        router,
        cwd,
    )
    .await
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use futures::future::BoxFuture;
    use serde_json::{Value, json};
    use tokio::io::{
        AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader, DuplexStream, ReadHalf, WriteHalf,
        duplex, split,
    };
    use tokio::task::JoinHandle;

    use super::{SESSION_UPDATE, serve_io};
    use crate::acp::commands;
    use crate::acp::wire;
    use crate::hub::{HubSnapshot, PeerBus, Router, RouterError, SessionKey};
    use crate::peer::ResolveError;
    use crate::spool::Owner;

    struct FakeBus;

    impl PeerBus for FakeBus {
        fn self_id(&self) -> &str {
            "self"
        }

        fn list(&self) -> Vec<Owner> {
            Vec::new()
        }

        fn cwd_map(&self) -> Value {
            json!({})
        }

        fn find(&self, query: &str) -> Result<Owner, ResolveError> {
            Err(ResolveError::NotFound {
                query: query.to_owned(),
            })
        }

        fn send(
            &self,
            _to: &str,
            _body: &str,
            _topic: Option<&str>,
            _wake: bool,
        ) -> Result<(), RouterError> {
            Ok(())
        }

        fn broadcast(
            &self,
            _body: &str,
            _topic: Option<&str>,
            _same_dir_only: bool,
            _wake: bool,
        ) -> Result<usize, RouterError> {
            Ok(0)
        }
    }

    struct FakeRouter;

    impl Router for FakeRouter {
        fn bus(&self) -> Arc<dyn PeerBus> {
            Arc::new(FakeBus)
        }

        fn subscribe(
            &self,
            _key: &SessionKey,
        ) -> Option<tokio::sync::mpsc::UnboundedReceiver<Value>> {
            let (_tx, rx) = tokio::sync::mpsc::unbounded_channel();
            Some(rx)
        }

        fn register(
            &self,
            _key: SessionKey,
            _cwd: Option<String>,
            _updates: tokio::sync::mpsc::UnboundedSender<Value>,
        ) {
        }

        fn unregister(&self, _key: &SessionKey) {}

        fn prompt(
            &self,
            _key: &SessionKey,
            text: &str,
        ) -> BoxFuture<'_, Result<String, RouterError>> {
            let text = text.to_owned();
            Box::pin(async move { Ok(format!("echo:{text}")) })
        }

        fn snapshot(&self) -> HubSnapshot {
            HubSnapshot {
                peer_id: "self".into(),
                owners: Vec::new(),
                sessions: Vec::new(),
            }
        }
    }

    struct Peer {
        writer: WriteHalf<DuplexStream>,
        reader: BufReader<ReadHalf<DuplexStream>>,
        task: JoinHandle<Result<(), super::ServerError>>,
    }

    impl Peer {
        async fn connect() -> Self {
            let (client, server) = duplex(64 * 1024);
            let (reader, writer) = split(server);
            let task = tokio::spawn(serve_io(reader, writer, Arc::new(FakeRouter), None));
            let (client_reader, client_writer) = split(client);
            Self {
                writer: client_writer,
                reader: BufReader::new(client_reader),
                task,
            }
        }

        async fn request(&mut self, request: Value) -> Vec<Value> {
            self.writer
                .write_all(format!("{request}\n").as_bytes())
                .await
                .unwrap();
            self.writer.flush().await.unwrap();
            let mut messages = Vec::new();
            loop {
                let mut line = String::new();
                assert!(
                    self.reader.read_line(&mut line).await.unwrap() > 0,
                    "server closed"
                );
                let message: Value = serde_json::from_str(line.trim()).unwrap();
                let done = message.get("id") == request.get("id");
                messages.push(message);
                if done {
                    return messages;
                }
            }
        }

        async fn drain(mut self, messages: &mut Vec<Value>) {
            self.writer.shutdown().await.unwrap();
            self.task.await.unwrap().unwrap();
            let mut rest = String::new();
            self.reader.read_to_string(&mut rest).await.unwrap();
            messages.extend(rest.lines().map(|line| serde_json::from_str(line).unwrap()));
        }
    }

    fn initialize(version: u16) -> Value {
        json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {"protocolVersion": version}
        })
    }

    fn new_session(id: i64) -> Value {
        json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": "session/new",
            "params": {"cwd": "/tmp"}
        })
    }

    #[tokio::test]
    async fn negotiates_v1_and_v2() {
        let mut peer = Peer::connect().await;
        let mut messages = peer.request(initialize(2)).await;
        assert_eq!(
            messages[0]["result"],
            json!({
                "protocolVersion": 2,
                "info": {"name": "acp-router", "version": "0.1.0"},
                "capabilities": {"session": {"prompt": {}, "mcp": {}}},
                "authMethods": []
            })
        );
        messages.extend(peer.request(initialize(1)).await);
        assert_eq!(
            messages[1]["result"],
            json!({
                "protocolVersion": 1,
                "agentCapabilities": {
                    "loadSession": false,
                    "promptCapabilities": {"image": false, "embeddedContext": false},
                    "mcpCapabilities": {"http": false, "sse": false},
                    "sessionCapabilities": {"list": {}, "close": {}},
                    "mcp": {"acp": false}
                },
                "authMethods": [],
                "agentInfo": {"name": "acp-router", "version": "0.1.0"}
            })
        );
        peer.drain(&mut messages).await;
    }

    #[tokio::test]
    async fn rejects_unsupported_version() {
        let mut peer = Peer::connect().await;
        let mut messages = peer.request(initialize(0)).await;
        assert_eq!(
            messages[0]["error"],
            json!({
                "code": -32022,
                "message": "unsupported protocol version",
                "data": {"requested": 0, "supported": [1, 2]}
            })
        );
        peer.drain(&mut messages).await;
    }

    #[tokio::test]
    async fn session_new_advertises_commands() {
        let mut peer = Peer::connect().await;
        let mut messages = peer.request(initialize(1)).await;
        messages.extend(peer.request(new_session(2)).await);
        peer.drain(&mut messages).await;
        let response = messages
            .iter()
            .find(|message| message.get("id") == Some(&json!(2)))
            .unwrap();
        let session_id = response["result"]["sessionId"].as_str().unwrap().to_owned();
        assert!(!session_id.is_empty());
        let update = messages
            .iter()
            .find(|message| {
                message["method"] == SESSION_UPDATE
                    && message["params"]["update"]["sessionUpdate"] == "available_commands_update"
            })
            .unwrap();
        assert_eq!(update["params"]["sessionId"], json!(session_id));
        let names: Vec<&str> = update["params"]["update"]["availableCommands"]
            .as_array()
            .unwrap()
            .iter()
            .map(|command| command["name"].as_str().unwrap())
            .collect();
        assert_eq!(
            names,
            commands::PEER_COMMANDS
                .iter()
                .map(|command| command.name)
                .collect::<Vec<_>>()
        );
    }

    #[tokio::test]
    async fn v2_session_new_wraps_commands() {
        let mut peer = Peer::connect().await;
        let mut messages = peer.request(initialize(2)).await;
        messages.extend(peer.request(new_session(2)).await);
        peer.drain(&mut messages).await;
        let response = messages
            .iter()
            .find(|message| message.get("id") == Some(&json!(2)))
            .unwrap();
        let command = &response["result"]["availableCommands"][0];
        assert_eq!(command["type"], "command");
        assert_eq!(command["name"], commands::PEER_COMMANDS[0].name);
        let update = messages
            .iter()
            .find(|message| {
                message["params"]["update"]["sessionUpdate"] == "available_commands_update"
            })
            .unwrap();
        let command = &update["params"]["update"]["availableCommands"][2];
        assert_eq!(command["type"], "command");
        assert_eq!(command["input"]["type"], "text");
        assert!(!command["input"]["hint"].as_str().unwrap().is_empty());
    }

    #[tokio::test]
    async fn peer_prompt_returns_tool_result() {
        let mut peer = Peer::connect().await;
        let mut messages = peer.request(initialize(1)).await;
        messages.extend(peer.request(new_session(2)).await);
        let session_id = messages
            .iter()
            .find(|message| message.get("id") == Some(&json!(2)))
            .unwrap()["result"]["sessionId"]
            .as_str()
            .unwrap()
            .to_owned();
        messages.extend(
            peer.request(json!({
                "jsonrpc": "2.0",
                "id": 3,
                "method": "session/prompt",
                "params": {
                    "sessionId": session_id,
                    "prompt": [{"type": "text", "text": "/peer"}]
                }
            }))
            .await,
        );
        peer.drain(&mut messages).await;
        let chunk = messages
            .iter()
            .find(|message| message["params"]["update"]["sessionUpdate"] == "agent_message_chunk")
            .unwrap();
        assert_eq!(
            chunk["params"]["update"]["content"]["text"],
            "no live peers"
        );
        let response = messages
            .iter()
            .find(|message| message.get("id") == Some(&json!(3)))
            .unwrap();
        assert_eq!(response["result"], json!({"stopReason": "end_turn"}));
    }

    #[tokio::test]
    async fn unknown_method_returns_error() {
        let mut peer = Peer::connect().await;
        let mut messages = peer
            .request(json!({"jsonrpc": "2.0", "id": 7, "method": "nope", "params": {}}))
            .await;
        assert_eq!(
            messages[0]["error"],
            json!({"code": wire::METHOD_NOT_FOUND, "message": "method not found"})
        );
        peer.drain(&mut messages).await;
    }
}
