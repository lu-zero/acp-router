//! Peer tools, shared by slash commands and the MCP-over-ACP tool surface.

use serde_json::{Value, json};

use crate::acp::commands::Invocation;
use crate::hub::{PeerBus, RouterError};
use crate::peer::{format_cwd_map, format_peer_lines};

pub fn tool_descriptors() -> Vec<Value> {
    vec![
        tool(
            "peer_list",
            "List live peers with id, name, status, model and working directory",
            json!({"type": "object", "properties": {}, "additionalProperties": false}),
        ),
        tool(
            "peer_cwd",
            "Return a JSON object mapping peer ids to their working directories",
            json!({"type": "object", "properties": {}, "additionalProperties": false}),
        ),
        tool(
            "peer_send",
            "Send a note to one live peer. Use peer_list first to find an id.",
            json!({
                "type": "object",
                "properties": {
                    "to": {"type": "string", "description": "peer id or unique prefix"},
                    "body": {"type": "string", "description": "observation text"},
                    "topic": {"type": "string", "description": "optional short topic"}
                },
                "required": ["to", "body"],
                "additionalProperties": false
            }),
        ),
        tool(
            "peer_broadcast",
            "Send a note to every other live peer, optionally only those in this directory",
            json!({
                "type": "object",
                "properties": {
                    "body": {"type": "string", "description": "observation text"},
                    "topic": {"type": "string", "description": "optional short topic"},
                    "same_dir_only": {"type": "boolean", "description": "limit to peers with the same cwd"}
                },
                "required": ["body"],
                "additionalProperties": false
            }),
        ),
    ]
}

fn tool(name: &str, description: &str, schema: Value) -> Value {
    json!({
        "name": name,
        "description": description,
        "inputSchema": schema
    })
}

pub fn invoke(
    bus: &dyn PeerBus,
    invocation: &Invocation,
    now: f64,
    stale: f64,
) -> Result<String, RouterError> {
    match invocation {
        Invocation::List | Invocation::Help => {
            Ok(format_peer_lines(&bus.list(), bus.self_id(), now, stale))
        }
        Invocation::Cwd => Ok(format_cwd_map(&bus.list(), bus.self_id(), now, stale).to_string()),
        Invocation::Send { target, body } => {
            bus.send(target, body, None, true)?;
            Ok(format!("sent to {target}"))
        }
        Invocation::Broadcast {
            same_dir_only,
            body,
        } => {
            let count = bus.broadcast(body, None, *same_dir_only, true)?;
            Ok(format!("sent to {count} peers"))
        }
    }
}

pub fn call(bus: &dyn PeerBus, name: &str, arguments: &Value) -> Result<String, RouterError> {
    let text = arguments
        .get("body")
        .and_then(Value::as_str)
        .unwrap_or_default();
    let topic = arguments
        .get("topic")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty());
    match name {
        "peer_list" | "peer_cwd" => {
            let invocation = if name == "peer_list" {
                Invocation::List
            } else {
                Invocation::Cwd
            };
            invoke(
                bus,
                &invocation,
                crate::spool::now_secs(),
                crate::spool::OWNER_STALE_SECS,
            )
        }
        "peer_send" => {
            let target = arguments
                .get("to")
                .and_then(Value::as_str)
                .unwrap_or_default();
            bus.send(target, text, topic, true)?;
            Ok(format!("sent to {target}"))
        }
        "peer_broadcast" => {
            let same_dir_only = arguments
                .get("same_dir_only")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            let count = bus.broadcast(text, topic, same_dir_only, true)?;
            Ok(format!("sent to {count} peers"))
        }
        other => Err(RouterError::Other(format!("unknown tool {other}"))),
    }
}
