//! Integration tests for the maki-peer wire compatible spool.
//!
//! Every test builds a `Spool` from a temp directory directly. Only
//! `spool_root_override_via_env` touches the process environment, and no other
//! test in this binary reads it. That keeps the suite safe under plain
//! `cargo test` as well as under `cargo nextest`.

use std::env;
use std::fs::File;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

use acp_router::spool::{
    CLAIM_TIMEOUT_SECS, Kind, Owner, PeerMessage, SPOOL_ENV, Spool, Status, parse_message,
    parse_owner, sanitize,
};
use serde::Deserialize;
use serde_json::json;
use tempfile::TempDir;

fn owner(id: &str, name: &str) -> Owner {
    Owner {
        protocol: 1,
        id: id.to_owned(),
        name: name.to_owned(),
        started: 1_000.0,
        last_seen: 1_010.0,
        status: Status::Working.as_str().to_owned(),
        model: Some("model-x".to_owned()),
        cwd: Some("/work/repo".to_owned()),
        title: Some("a title".to_owned()),
        instance: Some("instance-1".to_owned()),
        session_id: Some("session-1".to_owned()),
        origin: Some(acp_router::spool::Origin {
            host: "opencode".to_owned(),
        }),
    }
}

fn message(to: &str, id: &str) -> PeerMessage {
    PeerMessage {
        protocol: 1,
        id: id.to_owned(),
        from: "oc-abc12345".to_owned(),
        from_name: "opencode-abc1".to_owned(),
        to: to.to_owned(),
        kind: Kind::Observation,
        body: "hello from another session".to_owned(),
        topic: Some("findings".to_owned()),
        session: None,
        wake: Some(true),
        origin: Some(acp_router::spool::Origin {
            host: "opencode".to_owned(),
        }),
        created: 1_020.0,
        expires: 1_320.0,
    }
}

#[test]
fn owner_record_uses_maki_peer_field_names() {
    let temp = TempDir::new().unwrap();
    let spool = Spool::new(temp.path().to_path_buf());
    let record = owner("acp-abc12345", "acp-abc1");
    spool.write_owner(&record).unwrap();

    let text = std::fs::read_to_string(spool.owner_path(&record.id)).unwrap();
    let value: serde_json::Value = serde_json::from_str(&text).unwrap();
    for field in [
        "protocol",
        "id",
        "name",
        "started",
        "last_seen",
        "status",
        "model",
        "cwd",
        "title",
        "instance",
        "session_id",
        "origin",
    ] {
        assert!(value.get(field).is_some(), "missing owner field {field}");
    }
    assert_eq!(value["last_seen"], json!(1_010.0));
    assert_eq!(value["session_id"], json!("session-1"));
    assert_eq!(value["origin"]["host"], json!("opencode"));

    let owners = spool.owners();
    assert_eq!(owners, vec![record]);
}

#[test]
fn message_record_uses_maki_peer_field_names() {
    let temp = TempDir::new().unwrap();
    let spool = Spool::new(temp.path().to_path_buf());
    let record = message("acp-def67890", "msg-0001");
    spool.write_message(&record).unwrap();

    let path = spool
        .inbox_dir("acp-def67890")
        .join("msg-0001.json");
    let text = std::fs::read_to_string(path).unwrap();
    let value: serde_json::Value = serde_json::from_str(&text).unwrap();
    for field in [
        "protocol",
        "id",
        "from",
        "from_name",
        "to",
        "kind",
        "body",
        "topic",
        "wake",
        "origin",
        "created",
        "expires",
    ] {
        assert!(value.get(field).is_some(), "missing message field {field}");
    }
    assert_eq!(value["from_name"], json!("opencode-abc1"));
    assert_eq!(value["created"], json!(1_020.0));
    assert_eq!(value["expires"], json!(1_320.0));
    assert_eq!(value["origin"]["host"], json!("opencode"));

    let read = spool.messages("acp-def67890");
    assert_eq!(read.len(), 1);
    assert_eq!(read[0].1, record);
    assert!(read[0].1.wakes());
    assert!(spool.messages("acp-other").is_empty());
}

#[test]
fn spool_root_override_via_env() {
    let temp = TempDir::new().unwrap();
    let root: PathBuf = temp.path().join("custom-spool");
    // SAFETY: this is the only test in the binary that mutates the process
    // environment, and no other test in this binary reads SPOOL_ENV.
    unsafe {
        env::set_var(SPOOL_ENV, &root);
    }
    assert_eq!(Spool::from_env().root(), root.as_path());
    // SAFETY: paired with the set above, before this test returns.
    unsafe {
        env::remove_var(SPOOL_ENV);
    }
}

#[test]
fn claim_release_and_recover() {
    let temp = TempDir::new().unwrap();
    let spool = Spool::new(temp.path().to_path_buf());
    let first = message("acp-def67890", "msg-0001");
    spool.write_message(&first).unwrap();
    let (path, _) = &spool.messages("acp-def67890")[0];

    let claim = spool.claim(path, "worker").unwrap();
    assert_eq!(claim.owner, "worker");
    assert_eq!(claim.original, *path);
    assert!(claim
        .path
        .file_name()
        .unwrap()
        .to_string_lossy()
        .ends_with(".worker.claim"));
    assert!(spool.messages("acp-def67890").is_empty());

    spool.remove(&claim).unwrap();
    assert!(spool.messages("acp-def67890").is_empty());

    spool.write_message(&first).unwrap();
    let (path, _) = &spool.messages("acp-def67890")[0];
    let released = spool.claim(path, "worker").unwrap();
    spool.release(&released).unwrap();
    assert_eq!(spool.messages("acp-def67890").len(), 1);

    let (path, _) = &spool.messages("acp-def67890")[0];
    let stale = spool.claim(path, "worker").unwrap();
    age_file(&stale.path, CLAIM_TIMEOUT_SECS + 30.0);
    spool.recover("acp-def67890", "worker");
    assert_eq!(spool.messages("acp-def67890").len(), 1);

    let (path, _) = &spool.messages("acp-def67890")[0];
    let fresh = spool.claim(path, "worker").unwrap();
    // Rename keeps the mtime of the aged file, so refresh it the way a real
    // claimant does before checking that recovery leaves a fresh claim alone.
    age_file(&fresh.path, 0.0);
    spool.recover("acp-def67890", "worker");
    assert!(spool.messages("acp-def67890").is_empty());
    spool.release(&fresh).unwrap();
}

fn age_file(path: &Path, seconds: f64) {
    let older = SystemTime::now() - Duration::from_secs_f64(seconds);
    File::open(path).unwrap().set_modified(older).unwrap();
}

#[derive(Debug, Deserialize)]
struct Fixture {
    cases: Vec<Case>,
}

#[derive(Debug, Deserialize)]
struct Case {
    name: String,
    input: String,
    expected: Option<String>,
}

#[test]
fn sanitize_matches_maki_peer_parity_fixture() {
    let local = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../maki-peer/parity/sanitising.json");
    let text = std::fs::read_to_string(&local)
        .or_else(|_| {
            std::fs::read_to_string("/home/lu_zero/Sources/maki-peer/parity/sanitising.json")
        })
        .expect("maki-peer sanitising fixture is missing");
    let fixture: Fixture = serde_json::from_str(&text).unwrap();
    assert!(!fixture.cases.is_empty());
    for case in fixture.cases {
        assert_eq!(
            sanitize(&case.input, 48),
            case.expected,
            "parity mismatch in case {:?}",
            case.name
        );
    }
}

#[test]
fn sanitize_controls_whitespace_and_rune_cap() {
    assert_eq!(sanitize("a\u{0007}b   c", 10).as_deref(), Some("a b c"));
    assert_eq!(sanitize("\u{00a0}\n\t ", 10), None);
    assert_eq!(sanitize("", 10), None);
    assert_eq!(sanitize("ééééé", 3).as_deref(), Some("ééé"));
    assert_eq!(sanitize("abcd efgh", 4).as_deref(), Some("abcd"));
    assert_eq!(sanitize("abcdefghij", 4).as_deref(), Some("abcd"));
}

#[test]
fn parse_message_rejects_wrong_to_and_protocol() {
    let mut value = json!({
        "protocol": 1,
        "id": "msg-0001",
        "from": "oc-abc12345",
        "from_name": "opencode-abc1",
        "to": "acp-def67890",
        "kind": "observation",
        "body": "hello",
        "created": 1_020.0,
        "expires": 1_320.0
    });
    let parsed = parse_message(&value, "acp-def67890").unwrap();
    assert_eq!(parsed.from_name, "opencode-abc1");
    assert_eq!(parsed.body, "hello");
    assert_eq!(parsed.kind, Kind::Observation);
    assert!(parse_message(&value, "acp-other").is_none());

    value["protocol"] = json!(2);
    assert!(parse_message(&value, "acp-def67890").is_none());

    value["protocol"] = json!(1);
    value["to"] = json!(17);
    assert!(parse_message(&value, "acp-def67890").is_none());
}

#[test]
fn parse_owner_rejects_bad_protocol_and_normalises_status() {
    let mut value = json!({
        "protocol": 1,
        "id": "acp-abc12345",
        "name": "acp-abc1",
        "started": 1_000.0,
        "last_seen": 1_010.0,
        "status": "bogus"
    });
    let parsed = parse_owner(&value).unwrap();
    assert_eq!(parsed.status, "idle");

    value["protocol"] = json!(2);
    assert!(parse_owner(&value).is_none());

    value["protocol"] = json!(1);
    value["last_seen"] = json!("not a number");
    assert!(parse_owner(&value).is_none());
}

#[test]
fn spool_prepare_creates_owners_and_inboxes() {
    let temp = TempDir::new().unwrap();
    let spool = Spool::new(temp.path().to_path_buf());
    spool.prepare().unwrap();
    assert!(temp.path().join("owners").is_dir());
    assert!(temp.path().join("inboxes").is_dir());
    assert!(spool.owners().is_empty());
}
