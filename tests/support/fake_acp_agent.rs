// Deterministic fake ACP agent that speaks NDJSON on stdin and stdout.
//
// It never calls a model and never touches the network. There are two ways
// to use it:
//
// * Standalone. Build it with the already compiled `serde_json` rlib. With a
//   normal cargo target directory:
//   `rustc --edition 2024 -L dependency=target/debug/deps \
//     --extern serde_json=$(ls target/debug/deps/libserde_json-*.rlib | head -1) \
//     tests/support/fake_acp_agent.rs -o /tmp/fake-acp-agent`
//   A custom target directory needs its own `-L dependency` paths. Then pipe
//   NDJSON requests into it. `FAKE_ACP_VERSION=2` selects the v2 shape.
// * As a test helper. Include it inside a module:
//   `mod fake { include!("support/fake_acp_agent.rs"); }`
//   The `main` function is excluded when `cfg(test)` is set, so the test
//   harness owns the entry point.

use std::env;
use std::io::{self, BufRead, Write};

use serde_json::{Value, json};

pub const DEFAULT_VERSION: u16 = 1;
pub const AGENT_NAME: &str = "fake-acp-agent";
pub const AGENT_VERSION: &str = "0.1.0";
pub const SESSION_ID: &str = "fake-session";
pub const MESSAGE_ID: &str = "m1";
pub const MESSAGE_TEXT: &str = "pong";
pub const FAKE_VERSION_ENV: &str = "FAKE_ACP_VERSION";

const INVALID_REQUEST: i32 = -32600;
const METHOD_NOT_FOUND: i32 = -32601;
const UNSUPPORTED_VERSION: i32 = -32022;

/// One fake agent. The only mutable state is whether a session exists, so two
/// runs with the same requests produce the same lines in the same order.
pub struct FakeAgent {
    pub version: u16,
    session_open: bool,
}

impl FakeAgent {
    pub fn new(version: u16) -> Self {
        Self {
            version,
            session_open: false,
        }
    }

    pub fn from_env() -> Self {
        let version = env::var(FAKE_VERSION_ENV)
            .ok()
            .and_then(|text| text.parse::<u16>().ok())
            .filter(|value| *value == 1 || *value == 2)
            .unwrap_or(DEFAULT_VERSION);
        Self::new(version)
    }

    /// Returns the NDJSON lines to write for one incoming line. Requests get
    /// one response. `session/prompt` emits its updates before the response.
    pub fn handle_line(&mut self, line: &str) -> Vec<String> {
        let Ok(value) = serde_json::from_str::<Value>(line) else {
            return vec![error(Value::Null, INVALID_REQUEST, "invalid JSON")];
        };
        let id = value.get("id").cloned();
        let Some(method) = value.get("method").and_then(Value::as_str) else {
            return vec![error(
                id.unwrap_or(Value::Null),
                INVALID_REQUEST,
                "envelope has no method",
            )];
        };
        let params = value.get("params").cloned().unwrap_or_else(|| json!({}));
        match method {
            "initialize" => vec![self.initialize(id, &params)],
            "session/new" => vec![self.session_new(id)],
            "session/prompt" => self.session_prompt(id, &params),
            "session/list" => vec![self.session_list(id)],
            "session/close" => {
                self.session_open = false;
                match id {
                    Some(id) => vec![success(id, json!({}))],
                    None => Vec::new(),
                }
            }
            "mcp/message" => vec![self.mcp_message(id, &params)],
            "notifications/cancelled" => Vec::new(),
            _ => match id {
                Some(id) => vec![error(id, METHOD_NOT_FOUND, "method not found")],
                None => Vec::new(),
            },
        }
    }

    fn initialize(&mut self, id: Option<Value>, params: &Value) -> String {
        let Some(id) = id else {
            return error(Value::Null, INVALID_REQUEST, "initialize needs an id");
        };
        let requested = params
            .get("protocolVersion")
            .and_then(Value::as_u64)
            .unwrap_or(self.version as u64);
        if requested > self.version as u64 {
            return error(id, UNSUPPORTED_VERSION, "unsupported protocol version");
        }
        let agent_info = json!({"name": AGENT_NAME, "version": AGENT_VERSION});
        let result = if requested == 2 {
            json!({
                "protocolVersion": 2,
                "agentInfo": agent_info,
                "capabilities": {"session": {"mcp": {"acp": true}}}
            })
        } else {
            json!({
                "protocolVersion": 1,
                "agentInfo": agent_info,
                "agentCapabilities": {"mcpCapabilities": {"acp": true}},
                "authMethods": []
            })
        };
        success(id, result)
    }

    fn session_new(&mut self, id: Option<Value>) -> String {
        self.session_open = true;
        match id {
            Some(id) => success(id, json!({"sessionId": SESSION_ID})),
            None => error(Value::Null, INVALID_REQUEST, "session/new needs an id"),
        }
    }

    fn session_prompt(&self, id: Option<Value>, params: &Value) -> Vec<String> {
        let session = params
            .get("sessionId")
            .and_then(Value::as_str)
            .unwrap_or(SESSION_ID);
        let Some(id) = id else {
            return vec![error(
                Value::Null,
                INVALID_REQUEST,
                "session/prompt needs an id",
            )];
        };
        if self.version == 2 {
            vec![
                notification(
                    "session/update",
                    json!({
                        "sessionId": session,
                        "update": {
                            "sessionUpdate": "agent_message_chunk",
                            "messageId": MESSAGE_ID,
                            "content": {"type": "text", "text": MESSAGE_TEXT}
                        }
                    }),
                ),
                notification(
                    "session/update",
                    json!({
                        "sessionId": session,
                        "update": {
                            "sessionUpdate": "state_update",
                            "state": "idle",
                            "messageId": MESSAGE_ID
                        }
                    }),
                ),
                success(id, json!({"messageId": MESSAGE_ID})),
            ]
        } else {
            vec![
                notification(
                    "session/update",
                    json!({
                        "sessionId": session,
                        "update": {
                            "sessionUpdate": "agent_message_chunk",
                            "content": {"type": "text", "text": MESSAGE_TEXT}
                        }
                    }),
                ),
                success(id, json!({"stopReason": "end_turn"})),
            ]
        }
    }

    fn session_list(&self, id: Option<Value>) -> String {
        let Some(id) = id else {
            return error(Value::Null, INVALID_REQUEST, "session/list needs an id");
        };
        let sessions = if self.session_open {
            json!([{"sessionId": SESSION_ID, "cwd": "/tmp"}])
        } else {
            json!([])
        };
        success(id, json!({"sessions": sessions}))
    }

    fn mcp_message(&self, id: Option<Value>, params: &Value) -> String {
        let Some(id) = id else {
            return error(Value::Null, INVALID_REQUEST, "mcp/message needs an id");
        };
        let tools = if params.to_string().contains("tools/list") {
            vec![
                "peer_list",
                "peer_cwd",
                "peer_send",
                "peer_broadcast",
            ]
        } else {
            Vec::new()
        };
        let tools: Vec<Value> = tools
            .into_iter()
            .map(|name| json!({"name": name, "description": "peer tool"}))
            .collect();
        success(id, json!({"tools": tools}))
    }
}

fn success(id: Value, result: Value) -> String {
    json!({"jsonrpc": "2.0", "id": id, "result": result}).to_string()
}

fn error(id: Value, code: i32, message: &str) -> String {
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "error": {"code": code, "message": message}
    })
    .to_string()
}

fn notification(method: &str, params: Value) -> String {
    json!({"jsonrpc": "2.0", "method": method, "params": params}).to_string()
}

/// Reads NDJSON until stdin closes and writes one reply line per parsed line.
pub fn run() {
    let mut agent = FakeAgent::from_env();
    let stdin = io::stdin();
    let stdout = io::stdout();
    let mut out = stdout.lock();
    for line in stdin.lock().lines() {
        let Ok(line) = line else {
            break;
        };
        if line.trim().is_empty() {
            continue;
        }
        for reply in agent.handle_line(&line) {
            let _ = writeln!(out, "{reply}");
        }
        let _ = out.flush();
    }
}

#[cfg(not(test))]
fn main() {
    run();
}
