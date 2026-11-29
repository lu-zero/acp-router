//! End-to-end NDJSON session against the fake ACP agent.
//!
//! The fake agent is a module compiled into this test binary. Each test spawns
//! a second copy of that binary with `--exact fake_agent_process` and a mode
//! environment variable, so no extra Cargo target or external program is
//! needed. The child speaks only NDJSON on piped stdio.

mod fake_acp_agent {
    #![allow(dead_code)]
    include!("support/fake_acp_agent.rs");
}

use std::io::{BufRead, BufReader, Write as _};
use std::process::{Child, ChildStdin, ChildStdout, Command, ExitStatus, Stdio};

use serde_json::{Value, json};

const MODE_ENV: &str = "ACP_ROUTER_FAKE_AGENT_MODE";

struct ChildGuard(Child);

impl ChildGuard {
    fn wait(&mut self) -> ExitStatus {
        self.0.wait().unwrap()
    }
}

impl Drop for ChildGuard {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn is_child() -> bool {
    std::env::var_os(MODE_ENV).is_some()
}

/// The entry point the parent selects with `--exact fake_agent_process`.
#[test]
fn fake_agent_process() {
    if !is_child() {
        return;
    }
    fake_acp_agent::run();
}

fn spawn(version: u16) -> (ChildGuard, ChildStdin, BufReader<ChildStdout>) {
    let executable = std::env::current_exe().unwrap();
    let mut child = Command::new(executable)
        .arg("--exact")
        .arg("fake_agent_process")
        .env(MODE_ENV, "1")
        .env(fake_acp_agent::FAKE_VERSION_ENV, version.to_string())
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()
        .unwrap();
    let stdin = child.stdin.take().unwrap();
    let stdout = BufReader::new(child.stdout.take().unwrap());
    (ChildGuard(child), stdin, stdout)
}

fn request(stdin: &mut ChildStdin, id: u64, method: &str, params: Value) {
    let line = json!({
        "jsonrpc": "2.0",
        "id": id,
        "method": method,
        "params": params
    })
    .to_string();
    writeln!(stdin, "{line}").unwrap();
    stdin.flush().unwrap();
}

fn reply(stdout: &mut BufReader<ChildStdout>) -> Value {
    loop {
        let mut line = String::new();
        assert!(stdout.read_line(&mut line).unwrap() > 0, "agent closed stdout");
        let text = line.trim();
        // The child is a test binary, so its harness writes banners on stdout
        // before the fake agent writes its NDJSON.
        if !text.starts_with('{') {
            continue;
        }
        return serde_json::from_str(text).unwrap();
    }
}

#[test]
fn v1_initialize_new_prompt_update_and_close() {
    if is_child() {
        return;
    }
    let (mut child, mut stdin, mut stdout) = spawn(1);

    request(
        &mut stdin,
        1,
        "initialize",
        json!({"protocolVersion": 1, "clientInfo": {"name": "test"}}),
    );
    let initialized = reply(&mut stdout);
    assert_eq!(initialized["jsonrpc"], json!("2.0"));
    assert_eq!(initialized["id"], json!(1));
    assert_eq!(initialized["result"]["protocolVersion"], json!(1));
    assert_eq!(
        initialized["result"]["agentInfo"]["name"],
        json!("fake-acp-agent")
    );
    assert_eq!(
        initialized["result"]["agentCapabilities"]["mcpCapabilities"]["acp"],
        json!(true)
    );

    request(
        &mut stdin,
        2,
        "session/new",
        json!({"cwd": "/tmp", "mcpServers": []}),
    );
    let created = reply(&mut stdout);
    assert_eq!(created["id"], json!(2));
    assert_eq!(created["result"]["sessionId"], json!("fake-session"));

    request(
        &mut stdin,
        3,
        "session/prompt",
        json!({
            "sessionId": "fake-session",
            "prompt": [{"type": "text", "text": "hello"}]
        }),
    );
    let update = reply(&mut stdout);
    assert_eq!(update["method"], json!("session/update"));
    assert_eq!(update["params"]["sessionId"], json!("fake-session"));
    assert_eq!(
        update["params"]["update"]["sessionUpdate"],
        json!("agent_message_chunk")
    );
    assert_eq!(update["params"]["update"]["content"]["text"], json!("pong"));
    let prompted = reply(&mut stdout);
    assert_eq!(prompted["id"], json!(3));
    assert_eq!(prompted["result"]["stopReason"], json!("end_turn"));

    request(&mut stdin, 4, "session/list", json!({}));
    let listed = reply(&mut stdout);
    assert_eq!(
        listed["result"]["sessions"][0]["sessionId"],
        json!("fake-session")
    );

    request(
        &mut stdin,
        5,
        "session/close",
        json!({"sessionId": "fake-session"}),
    );
    let closed = reply(&mut stdout);
    assert_eq!(closed["id"], json!(5));
    assert_eq!(closed["result"], json!({}));

    request(&mut stdin, 6, "session/list", json!({}));
    let listed = reply(&mut stdout);
    assert_eq!(listed["result"]["sessions"], json!([]));

    drop(stdin);
    assert!(child.wait().success());
}

#[test]
fn v2_uses_message_id_and_idle_state_update() {
    if is_child() {
        return;
    }
    let (mut child, mut stdin, mut stdout) = spawn(2);

    request(
        &mut stdin,
        1,
        "initialize",
        json!({"protocolVersion": 2}),
    );
    let initialized = reply(&mut stdout);
    assert_eq!(initialized["result"]["protocolVersion"], json!(2));
    assert_eq!(
        initialized["result"]["capabilities"]["session"]["mcp"]["acp"],
        json!(true)
    );

    request(&mut stdin, 2, "session/new", json!({"cwd": "/tmp"}));
    assert_eq!(reply(&mut stdout)["result"]["sessionId"], json!("fake-session"));

    request(
        &mut stdin,
        3,
        "session/prompt",
        json!({"sessionId": "fake-session", "prompt": []}),
    );
    let chunk = reply(&mut stdout);
    assert_eq!(chunk["method"], json!("session/update"));
    assert_eq!(
        chunk["params"]["update"]["sessionUpdate"],
        json!("agent_message_chunk")
    );
    assert_eq!(chunk["params"]["update"]["messageId"], json!("m1"));
    let state = reply(&mut stdout);
    assert_eq!(
        state["params"]["update"]["sessionUpdate"],
        json!("state_update")
    );
    assert_eq!(state["params"]["update"]["state"], json!("idle"));
    let prompted = reply(&mut stdout);
    assert_eq!(prompted["result"]["messageId"], json!("m1"));

    request(
        &mut stdin,
        4,
        "mcp/message",
        json!({"method": "tools/list", "params": {}}),
    );
    let tools = reply(&mut stdout);
    assert_eq!(tools["result"]["tools"][0]["name"], json!("peer_list"));
    assert_eq!(tools["result"]["tools"][3]["name"], json!("peer_broadcast"));

    request(
        &mut stdin,
        5,
        "session/close",
        json!({"sessionId": "fake-session"}),
    );
    assert_eq!(reply(&mut stdout)["result"], json!({}));

    drop(stdin);
    assert!(child.wait().success());
}

#[test]
fn v1_agent_rejects_v2_initialize() {
    if is_child() {
        return;
    }
    let (mut child, mut stdin, mut stdout) = spawn(1);
    request(&mut stdin, 1, "initialize", json!({"protocolVersion": 2}));
    let rejected = reply(&mut stdout);
    assert_eq!(rejected["error"]["code"], json!(-32022));
    drop(stdin);
    assert!(child.wait().success());
}
