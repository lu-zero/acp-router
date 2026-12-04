//! Tests for the static config parser.

use std::io::Write as _;

use acp_router::config::{Config, WakePolicy};
use tempfile::TempDir;

fn write_config(dir: &TempDir, text: &str) -> std::path::PathBuf {
    let path = dir.path().join("router.toml");
    let mut file = std::fs::File::create(&path).unwrap();
    file.write_all(text.as_bytes()).unwrap();
    path
}

#[test]
fn from_path_parses_router_and_harness_sections() {
    let dir = TempDir::new().unwrap();
    let path = write_config(
        &dir,
        r#"
[router]
spool = "/tmp/acp-spool"
socket = "/tmp/acp-router.sock"
poll_ms = 250

[harness.opencode]
command = "opencode"
args = ["acp", "--stdio"]
env = { API_KEY: "value", MODE: "fast" }
wake = "defer"
prefix = "oc-"
enabled = true
"#,
    );

    let config = Config::from_path(&path).unwrap();
    assert_eq!(
        config.spool.as_deref(),
        Some(std::path::Path::new("/tmp/acp-spool"))
    );
    assert_eq!(
        config.socket.as_deref(),
        Some(std::path::Path::new("/tmp/acp-router.sock"))
    );
    assert_eq!(config.poll_ms, 250);
    assert_eq!(config.harnesses.len(), 1);

    let harness = config.harness("opencode").unwrap();
    assert_eq!(harness.name, "opencode");
    assert_eq!(harness.command, "opencode");
    assert_eq!(harness.args, vec!["acp", "--stdio"]);
    assert_eq!(
        harness.env.get("API_KEY").map(String::as_str),
        Some("value")
    );
    assert_eq!(harness.env.get("MODE").map(String::as_str), Some("fast"));
    assert_eq!(harness.wake, WakePolicy::Defer);
    assert_eq!(harness.prefix.as_deref(), Some("oc-"));
    assert!(harness.enabled);
}

#[test]
fn defaults_and_disabled_harnesses() {
    let dir = TempDir::new().unwrap();
    let path = write_config(
        &dir,
        r#"
[harness.opencode]
command = "opencode"

[harness.grok]
command = "grok acp"
wake = "off"
enabled = false
"#,
    );
    let config = Config::from_path(&path).unwrap();
    assert!(config.spool.is_none());
    assert!(config.socket.is_none());
    assert_eq!(config.poll_ms, 500);

    let opencode = config.harness("opencode").unwrap();
    assert!(opencode.args.is_empty());
    assert!(opencode.env.is_empty());
    assert_eq!(opencode.wake, WakePolicy::Inject);
    assert_eq!(opencode.prefix, None);
    assert!(opencode.enabled);

    assert_eq!(config.harnesses.len(), 2);
    assert!(config.harness("grok").is_none());
    assert!(config.harness("missing").is_none());
    let grok = config.harnesses.iter().find(|h| h.name == "grok").unwrap();
    assert_eq!(grok.wake, WakePolicy::Off);
}

#[test]
fn unknown_wake_policy_falls_back_to_inject() {
    let dir = TempDir::new().unwrap();
    let path = write_config(
        &dir,
        r#"
[harness.vibe]
command = "vibe"
wake = "sometimes"
"#,
    );
    let config = Config::from_path(&path).unwrap();
    assert_eq!(config.harness("vibe").unwrap().wake, WakePolicy::Inject);
}

#[test]
fn malformed_config_is_reported() {
    let dir = TempDir::new().unwrap();
    let path = write_config(&dir, "[harness.opencode]\ncommand\n");
    let error = Config::from_path(&path).unwrap_err();
    assert!(error.to_string().contains("expected key = value"));

    let missing = dir.path().join("missing.toml");
    let error = Config::from_path(&missing).unwrap_err();
    assert!(error.to_string().contains("could not read"));
}
