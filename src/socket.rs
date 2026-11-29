use std::os::unix::fs::{FileTypeExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{UnixListener, UnixStream};

use crate::hub::{HubSnapshot, Router, RouterError};

#[derive(Debug, thiserror::Error)]
pub enum SocketError {
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
    #[error("json error: {0}")]
    Json(#[from] serde_json::Error),
    #[error("{0}")]
    Other(String),
}

pub async fn serve(
    path: PathBuf,
    router: Arc<dyn Router>,
    snapshot: Arc<dyn Fn() -> HubSnapshot + Send + Sync>,
) -> Result<(), SocketError> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    match std::fs::symlink_metadata(&path) {
        Ok(metadata) if metadata.file_type().is_socket() => std::fs::remove_file(&path)?,
        Ok(_) => {
            return Err(SocketError::Other(format!(
                "{} exists and is not a socket",
                path.display()
            )));
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(error.into()),
    }
    let listener = UnixListener::bind(&path)?;
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600))?;
    loop {
        let (stream, _) = listener.accept().await?;
        let router = router.clone();
        let snapshot = snapshot.clone();
        tokio::spawn(async move {
            if let Err(error) = handle(stream, router.as_ref(), snapshot.as_ref()).await {
                tracing::warn!(%error, "control socket connection failed");
            }
        });
    }
}

async fn handle(
    stream: UnixStream,
    router: &dyn Router,
    snapshot: &(dyn Fn() -> HubSnapshot + Send + Sync),
) -> Result<(), SocketError> {
    let (reader, mut writer) = stream.into_split();
    let mut lines = BufReader::new(reader).lines();
    while let Some(line) = lines.next_line().await? {
        if line.trim().is_empty() {
            continue;
        }
        let response = match serde_json::from_str::<Value>(&line) {
            Ok(request) => dispatch(&request, router, snapshot),
            Err(error) => error_value(Value::Null, -32600, format!("invalid request: {error}")),
        };
        writer.write_all(response.to_string().as_bytes()).await?;
        writer.write_all(b"\n").await?;
        writer.flush().await?;
    }
    Ok(())
}

fn dispatch(
    request: &Value,
    router: &dyn Router,
    snapshot: &(dyn Fn() -> HubSnapshot + Send + Sync),
) -> Value {
    let id = request.get("id").cloned().unwrap_or(Value::Null);
    let Some(method) = request.get("method").and_then(Value::as_str) else {
        return error_value(id, -32600, "missing method".to_owned());
    };
    let params = request.get("params").cloned().unwrap_or_else(|| json!({}));
    let result: Result<Value, (i32, String)> = match method {
        "list" => Ok(json!({ "peers": router.bus().list() })),
        "cwd" => Ok(router.bus().cwd_map()),
        "status" => Ok(json!(snapshot())),
        "send" => match string_param(&params, "to").and_then(|to| {
            let body = string_param(&params, "body")?;
            let topic = optional_string(&params, "topic");
            let wake = params
                .get("wake")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            Some((to, body, topic, wake))
        }) {
            Some((to, body, topic, wake)) => router
                .bus()
                .send(&to, &body, topic.as_deref(), wake)
                .map(|_| json!({ "sent": 1 }))
                .map_err(error_code),
            None => Err((-32602, "send requires string to and body".to_owned())),
        },
        "broadcast" => match string_param(&params, "body") {
            Some(body) => {
                let topic = optional_string(&params, "topic");
                let same_dir_only = params
                    .get("same_dir_only")
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                let wake = params
                    .get("wake")
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                router
                    .bus()
                    .broadcast(&body, topic.as_deref(), same_dir_only, wake)
                    .map(|sent| json!({ "sent": sent }))
                    .map_err(error_code)
            }
            None => Err((-32602, "broadcast requires a string body".to_owned())),
        },
        _ => Err((-32601, format!("unknown method {method}"))),
    };
    match result {
        Ok(result) => json!({ "jsonrpc": "2.0", "id": id, "result": result }),
        Err((code, message)) => error_value(id, code, message),
    }
}

fn string_param(params: &Value, key: &str) -> Option<String> {
    let value = params.get(key)?.as_str()?;
    (!value.is_empty()).then(|| value.to_owned())
}

fn optional_string(params: &Value, key: &str) -> Option<String> {
    params
        .get(key)
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty())
        .map(str::to_owned)
}

fn error_code(error: RouterError) -> (i32, String) {
    let code = match error {
        RouterError::Peer(_) | RouterError::NoSession(_) | RouterError::NoHarness(_) => -32602,
        _ => -32603,
    };
    (code, error.to_string())
}

fn error_value(id: Value, code: i32, message: String) -> Value {
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "error": { "code": code, "message": message }
    })
}

pub async fn call(path: &Path, method: &str, params: Value) -> Result<Value, SocketError> {
    let mut stream = UnixStream::connect(path).await?;
    let request = json!({ "id": 1, "method": method, "params": params });
    stream.write_all(request.to_string().as_bytes()).await?;
    stream.write_all(b"\n").await?;
    stream.flush().await?;
    let mut line = String::new();
    if BufReader::new(stream).read_line(&mut line).await? == 0 {
        return Err(SocketError::Other(
            "control socket closed without a response".to_owned(),
        ));
    }
    let response: Value = serde_json::from_str(&line)?;
    if let Some(error) = response.get("error") {
        return Err(SocketError::Other(format!(
            "{} (code {})",
            error
                .get("message")
                .and_then(Value::as_str)
                .unwrap_or("unknown error"),
            error.get("code").and_then(Value::as_i64).unwrap_or(-1)
        )));
    }
    Ok(response.get("result").cloned().unwrap_or(Value::Null))
}

#[cfg(test)]
mod tests {
    use std::os::unix::fs::PermissionsExt;

    use tempfile::tempdir;

    use super::*;
    use crate::config::Config;
    use crate::hub::{Hub, SessionKey};
    use crate::spool::{Origin, Owner, Spool};

    async fn serve_hub(path: PathBuf, hub: Arc<Hub>) -> tokio::task::JoinHandle<()> {
        let router: Arc<dyn Router> = hub.clone();
        let snapshot: Arc<dyn Fn() -> HubSnapshot + Send + Sync> =
            Arc::new(move || hub.snapshot());
        let served = path.clone();
        let task = tokio::spawn(async move {
            let _ = serve(served, router, snapshot).await;
        });
        for _ in 0..100 {
            if path.exists() {
                return task;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        panic!("control socket was not created");
    }

    #[tokio::test]
    async fn list_status_and_cwd_round_trip() {
        let temp = tempdir().unwrap();
        let path = temp.path().join("runtime").join("router.sock");
        let hub = Hub::new(Config {
            spool: Some(temp.path().join("spool")),
            ..Config::default()
        })
        .unwrap();
        let (updates, _rx) = tokio::sync::mpsc::unbounded_channel();
        hub.register(
            SessionKey {
                harness: "client".to_owned(),
                session: "s1".to_owned(),
            },
            Some("/tmp".to_owned()),
            updates,
        );
        hub.refresh_owners().unwrap();
        let task = serve_hub(path.clone(), hub.clone()).await;
        let mode = std::fs::metadata(&path).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600);
        let list = call(&path, "list", json!({})).await.unwrap();
        assert_eq!(list["peers"].as_array().unwrap().len(), 1);
        let status = call(&path, "status", json!({})).await.unwrap();
        assert_eq!(status["peer_id"], hub.snapshot().peer_id);
        assert_eq!(status["sessions"].as_array().unwrap().len(), 1);
        let cwd = call(&path, "cwd", json!({})).await.unwrap();
        assert!(cwd.is_object());
        task.abort();
    }

    #[tokio::test]
    async fn send_and_broadcast_round_trip() {
        let temp = tempdir().unwrap();
        let path = temp.path().join("router.sock");
        let hub = Hub::new(Config {
            spool: Some(temp.path().join("spool")),
            ..Config::default()
        })
        .unwrap();
        let spool = Spool::new(temp.path().join("spool"));
        spool
            .write_owner(&Owner {
                protocol: 1,
                id: "peer-one".to_owned(),
                name: "peer-one".to_owned(),
                started: crate::spool::now_secs(),
                last_seen: crate::spool::now_secs(),
                status: "idle".to_owned(),
                model: None,
                cwd: None,
                title: None,
                instance: None,
                session_id: None,
                origin: Some(Origin {
                    host: "maki".to_owned(),
                }),
            })
            .unwrap();
        let task = serve_hub(path.clone(), hub).await;
        let sent = call(
            &path,
            "send",
            json!({ "to": "peer-one", "body": "hi", "wake": true }),
        )
        .await
        .unwrap();
        assert_eq!(sent, json!({ "sent": 1 }));
        assert_eq!(spool.messages("peer-one").len(), 1);
        let sent = call(&path, "broadcast", json!({ "body": "all" }))
            .await
            .unwrap();
        assert_eq!(sent, json!({ "sent": 1 }));
        assert_eq!(spool.messages("peer-one").len(), 2);
        let error = call(&path, "send", json!({ "to": "peer-one" }))
            .await
            .unwrap_err();
        assert!(error.to_string().contains("code -32602"));
        let error = call(&path, "unknown", json!({})).await.unwrap_err();
        assert!(error.to_string().contains("code -32601"));
        task.abort();
    }
}
