use std::path::{Path, PathBuf};
use std::sync::Arc;

use acp_router::acp::server;
use acp_router::config::Config;
use acp_router::hub::{Hub, HubSnapshot, Router};
use acp_router::{socket, spool};
use serde_json::json;

#[tokio::main(flavor = "multi_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut config_path: Option<String> = None;
    let mut rest = Vec::new();
    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        if arg == "--config" {
            config_path = Some(
                args.next()
                    .ok_or("--config requires a path")?,
            );
        } else if let Some(path) = arg.strip_prefix("--config=") {
            config_path = Some(path.to_owned());
        } else {
            rest.push(arg);
        }
    }
    let config = match config_path.as_deref() {
        Some(path) => Config::from_path(Path::new(path))?,
        None => Config::default(),
    };
    let command = rest
        .first()
        .ok_or("expected a command: serve, status, list, cwd, send or broadcast")?;
    match command.as_str() {
        "serve" => serve(config).await,
        _ => cli(&config, &rest).await,
    }
}

async fn serve(config: Config) -> Result<(), Box<dyn std::error::Error>> {
    let path = control_socket_path(&config);
    let hub = Hub::new(config)?;
    let mut runner = tokio::spawn({
        let hub = hub.clone();
        async move { hub.run().await }
    });
    let router: Arc<dyn Router> = hub.clone();
    let snapshot: Arc<dyn Fn() -> HubSnapshot + Send + Sync> = {
        let hub = hub.clone();
        Arc::new(move || hub.snapshot())
    };
    let mut socket_task = tokio::spawn(socket::serve(path, router, snapshot));
    let agent = server::serve(hub.clone(), std::env::current_dir().ok());
    tokio::pin!(agent);

    tokio::select! {
        result = &mut agent => { result?; }
        result = &mut runner => { result??; }
        result = &mut socket_task => { result??; }
        _ = tokio::signal::ctrl_c() => {}
    }

    hub.shutdown().await;
    socket_task.abort();
    let _ = runner.await;
    Ok(())
}

async fn cli(config: &Config, args: &[String]) -> Result<(), Box<dyn std::error::Error>> {
    let (method, params) = match args[0].as_str() {
        "status" => ("status", json!({})),
        "list" => ("list", json!({})),
        "cwd" => ("cwd", json!({})),
        "send" => {
            let target = args
                .get(1)
                .ok_or("send requires a target: send TO BODY")?;
            let body = args.get(2).ok_or("send requires a body: send TO BODY")?;
            (
                "send",
                json!({ "to": target, "body": body, "wake": true }),
            )
        }
        "broadcast" => {
            let body = args
                .get(1)
                .ok_or("broadcast requires a body: broadcast BODY")?;
            ("broadcast", json!({ "body": body, "wake": true }))
        }
        other => {
            return Err(
                format!("unknown command {other}: expected serve, status, list, cwd, send or broadcast").into(),
            );
        }
    };
    let result = socket::call(&control_socket_path(config), method, params).await?;
    println!("{}", serde_json::to_string_pretty(&result)?);
    Ok(())
}

fn control_socket_path(config: &Config) -> PathBuf {
    if let Some(path) = &config.socket {
        return path.clone();
    }
    if let Ok(runtime) = std::env::var("XDG_RUNTIME_DIR")
        && !runtime.is_empty()
    {
        return PathBuf::from(runtime).join("acp-router.sock");
    }
    let root = config.spool.clone().unwrap_or_else(spool::resolve_spool_root);
    root.parent()
        .unwrap_or(&root)
        .join("acp-router.sock")
}
