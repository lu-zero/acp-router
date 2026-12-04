use std::io;

use serde::Serialize;
use serde_json::{Value, json};
use tokio::io::{AsyncRead, BufReader};
use tokio::sync::mpsc;

pub const JSONRPC: &str = "2.0";

pub const PARSE_ERROR: i32 = -32700;
pub const INVALID_REQUEST: i32 = -32600;
pub const METHOD_NOT_FOUND: i32 = -32601;
pub const INVALID_PARAMS: i32 = -32602;
pub const INTERNAL_ERROR: i32 = -32603;
pub const UNSUPPORTED_VERSION: i32 = -32022;

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct AcpError {
    pub code: i32,
    pub message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub data: Option<Value>,
}

impl AcpError {
    pub fn new(code: i32, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            data: None,
        }
    }

    pub fn with_data(code: i32, message: impl Into<String>, data: Value) -> Self {
        Self {
            code,
            message: message.into(),
            data: Some(data),
        }
    }
}

#[derive(Debug)]
pub enum Envelope {
    Request {
        id: Value,
        method: String,
        params: Value,
    },
    Notification {
        method: String,
        params: Value,
    },
    Response {
        id: Value,
        result: Option<Value>,
        error: Option<AcpError>,
    },
    Invalid,
}

#[derive(Debug, thiserror::Error)]
pub enum WireError {
    #[error("invalid JSON: {0}")]
    Json(#[from] serde_json::Error),
    #[error("io error: {0}")]
    Io(#[from] io::Error),
}

pub fn parse_envelope(line: &str) -> Result<Envelope, WireError> {
    let value: Value = serde_json::from_str(line)?;
    let Some(object) = value.as_object() else {
        return Ok(Envelope::Invalid);
    };
    if object
        .get("jsonrpc")
        .is_some_and(|version| version.as_str() != Some(JSONRPC))
    {
        return Ok(Envelope::Invalid);
    }
    if object.get("id").is_some_and(Value::is_null) {
        return Ok(Envelope::Invalid);
    }
    let method = object.get("method").and_then(Value::as_str);
    let has_result = object.contains_key("result");
    let has_error = object.contains_key("error");
    match (method, has_result, has_error, object.get("id")) {
        (Some(method), false, false, Some(id)) => Ok(Envelope::Request {
            id: id.clone(),
            method: method.to_owned(),
            params: object.get("params").cloned().unwrap_or(Value::Null),
        }),
        (Some(method), false, false, None) => Ok(Envelope::Notification {
            method: method.to_owned(),
            params: object.get("params").cloned().unwrap_or(Value::Null),
        }),
        (None, true, false, Some(id)) => Ok(Envelope::Response {
            id: id.clone(),
            result: object.get("result").cloned(),
            error: None,
        }),
        (None, false, true, Some(id)) => Ok(Envelope::Response {
            id: id.clone(),
            result: None,
            error: parse_error(object.get("error")),
        }),
        _ => Ok(Envelope::Invalid),
    }
}

fn parse_error(value: Option<&Value>) -> Option<AcpError> {
    let object = value?.as_object()?;
    Some(AcpError {
        code: object.get("code")?.as_i64()?.try_into().ok()?,
        message: object.get("message")?.as_str()?.to_owned(),
        data: object.get("data").cloned(),
    })
}

pub fn response(id: Value, result: Result<Value, AcpError>) -> Value {
    match result {
        Ok(value) => json!({"jsonrpc": JSONRPC, "id": id, "result": value}),
        Err(error) => json!({"jsonrpc": JSONRPC, "id": id, "error": error}),
    }
}

pub fn notification(method: &str, params: Value) -> Value {
    json!({"jsonrpc": JSONRPC, "method": method, "params": params})
}

pub fn spawn_reader<R>(reader: R) -> mpsc::UnboundedReceiver<String>
where
    R: AsyncRead + Unpin + Send + 'static,
{
    let (tx, rx) = mpsc::unbounded_channel();
    tokio::spawn(async move {
        use tokio::io::AsyncBufReadExt;
        let mut lines = BufReader::new(reader).lines();
        while let Ok(Some(line)) = lines.next_line().await {
            if tx.send(line).is_err() {
                break;
            }
        }
    });
    rx
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_request_notification_and_response() {
        let request =
            parse_envelope(r#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}"#)
                .unwrap();
        assert!(matches!(
            request,
            Envelope::Request { id, method, params }
                if id == json!(1) && method == "initialize" && params == json!({})
        ));

        let notification =
            parse_envelope(r#"{"jsonrpc":"2.0","method":"session/cancel","params":{}}"#).unwrap();
        assert!(matches!(
            notification,
            Envelope::Notification { method, .. } if method == "session/cancel"
        ));

        let response =
            parse_envelope(r#"{"jsonrpc":"2.0","id":"a","result":{"ok":true}}"#).unwrap();
        assert!(matches!(
            response,
            Envelope::Response { id, result: Some(_), error: None } if id == json!("a")
        ));
    }

    #[test]
    fn rejects_batches_and_null_ids() {
        for line in [
            r#"[{"jsonrpc":"2.0","id":1,"method":"initialize"}]"#,
            r#"{"jsonrpc":"2.0","id":null,"method":"initialize"}"#,
            r#"{"jsonrpc":"2.0","id":null,"result":{}}"#,
            r#"{"jsonrpc":"1.0","id":1,"method":"initialize"}"#,
        ] {
            assert!(
                matches!(parse_envelope(line), Ok(Envelope::Invalid)),
                "{line}"
            );
        }
    }

    #[test]
    fn builds_wire_shapes() {
        assert_eq!(
            response(json!(2), Ok(json!({"ok": true}))),
            json!({"jsonrpc": "2.0", "id": 2, "result": {"ok": true}})
        );
        assert_eq!(
            response(json!(2), Err(AcpError::new(METHOD_NOT_FOUND, "no"))),
            json!({"jsonrpc": "2.0", "id": 2, "error": {"code": -32601, "message": "no"}})
        );
        assert_eq!(
            notification("session/update", json!({"sessionId": "s"})),
            json!({"jsonrpc": "2.0", "method": "session/update", "params": {"sessionId": "s"}})
        );
    }
}
