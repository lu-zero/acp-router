//! Wire-compatible subset of the maki-peer spool.
//!
//! Presence and mail are plain JSON files under one per-user directory. The
//! router writes exactly the records the five existing hosts understand, so a
//! message sent from an ACP session can land in a Maki, OpenCode, Grok, Vibe or
//! Claude Code session and the other way around.

use std::collections::BTreeMap;
use std::env;
use std::fs;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use serde_json::Value;

pub const PROTOCOL_VERSION: u8 = 1;
pub const OWNER_STALE_SECS: f64 = 15.0;
pub const MESSAGE_TTL_SECS: f64 = 300.0;
pub const CLAIM_TIMEOUT_SECS: f64 = 60.0;
pub const OWNER_REFRESH_SECS: f64 = 2.0;
pub const MAX_BODY_BYTES: usize = 262_144;
pub const MAX_RECORD_BYTES: usize = MAX_BODY_BYTES + 4096;
pub const MAX_INBOX: usize = 100;
pub const MAX_TOPIC_RUNES: usize = 48;
pub const MAX_TITLE_RUNES: usize = 64;
pub const SPOOL_ENV: &str = "MAKI_PEER_SPOOL";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Status {
    #[default]
    Idle,
    Working,
    NeedsInput,
}

impl Status {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Idle => "idle",
            Self::Working => "working",
            Self::NeedsInput => "needs_input",
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Origin {
    pub host: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Owner {
    pub protocol: u8,
    pub id: String,
    pub name: String,
    pub started: f64,
    pub last_seen: f64,
    pub status: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cwd: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub instance: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub session_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub origin: Option<Origin>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Kind {
    #[default]
    Observation,
    Status,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PeerMessage {
    pub protocol: u8,
    pub id: String,
    pub from: String,
    pub from_name: String,
    pub to: String,
    pub kind: Kind,
    pub body: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub topic: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub session: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub wake: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub origin: Option<Origin>,
    pub created: f64,
    pub expires: f64,
}

impl PeerMessage {
    pub fn wakes(&self) -> bool {
        self.wake == Some(true)
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct Claim {
    pub path: PathBuf,
    pub original: PathBuf,
    pub owner: String,
    pub claimed_at: f64,
}

/// Resolves the spool root with the same precedence as every maki-peer host.
pub fn resolve_spool_root() -> PathBuf {
    if let Ok(override_path) = env::var(SPOOL_ENV)
        && !override_path.is_empty()
    {
        return PathBuf::from(override_path);
    }
    let home = env::var_os("HOME").map(PathBuf::from);
    if let Some(ref home) = home
        && home.join(".maki").is_dir()
    {
        return home.join(".maki").join("peers");
    }
    if let Ok(state) = env::var("XDG_STATE_HOME")
        && !state.is_empty()
    {
        return PathBuf::from(state).join("maki").join("peers");
    }
    home.unwrap_or_else(|| PathBuf::from("."))
        .join(".local")
        .join("state")
        .join("maki")
        .join("peers")
}

#[derive(Debug, Clone)]
pub struct Spool {
    root: PathBuf,
}

impl Spool {
    pub fn new(root: PathBuf) -> Self {
        Self { root }
    }

    pub fn from_env() -> Self {
        Self::new(resolve_spool_root())
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    pub fn prepare(&self) -> std::io::Result<()> {
        fs::create_dir_all(self.root.join("owners"))?;
        fs::create_dir_all(self.root.join("inboxes"))
    }

    pub fn owner_path(&self, id: &str) -> PathBuf {
        self.root.join("owners").join(format!("{id}.json"))
    }

    pub fn inbox_dir(&self, id: &str) -> PathBuf {
        self.root.join("inboxes").join(id)
    }

    pub fn write_owner(&self, owner: &Owner) -> std::io::Result<()> {
        self.prepare()?;
        write_atomic(&self.owner_path(&owner.id), owner)
    }

    pub fn write_message(&self, message: &PeerMessage) -> std::io::Result<()> {
        self.prepare()?;
        let dir = self.inbox_dir(&message.to);
        fs::create_dir_all(&dir)?;
        let path = dir.join(format!("{}.json", message.id));
        write_atomic(&path, message)
    }

    pub fn owners(&self) -> Vec<Owner> {
        let mut out = Vec::new();
        let Ok(entries) = fs::read_dir(self.root.join("owners")) else {
            return out;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.extension().and_then(|s| s.to_str()) != Some("json") {
                continue;
            }
            let Ok(text) = fs::read_to_string(&path) else {
                continue;
            };
            let Ok(value) = serde_json::from_str::<Value>(&text) else {
                continue;
            };
            if let Some(owner) = parse_owner(&value) {
                out.push(owner);
            }
        }
        out
    }

    pub fn messages(&self, id: &str) -> Vec<(PathBuf, PeerMessage)> {
        let mut out = Vec::new();
        let Ok(entries) = fs::read_dir(self.inbox_dir(id)) else {
            return out;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            let name = path
                .file_name()
                .and_then(|s| s.to_str())
                .unwrap_or_default();
            if !name.ends_with(".json") {
                continue;
            }
            let Ok(text) = fs::read_to_string(&path) else {
                continue;
            };
            let Ok(value) = serde_json::from_str::<Value>(&text) else {
                continue;
            };
            if let Some(message) = parse_message(&value, id) {
                out.push((path, message));
            }
        }
        out.sort_by(|a, b| a.1.created.total_cmp(&b.1.created));
        out.truncate(MAX_INBOX);
        out
    }

    /// Claim a message by rename. A crash leaves the claim behind, which is
    /// returned to the queue once `CLAIM_TIMEOUT_SECS` have passed.
    pub fn claim(&self, path: &Path, claimant: &str) -> std::io::Result<Claim> {
        let name = path
            .file_name()
            .and_then(|s| s.to_str())
            .unwrap_or_default();
        let claim_path = path.with_file_name(format!("{name}.{claimant}.claim"));
        fs::rename(path, &claim_path)?;
        // Rename preserves the source mtime. Recovery must age the claim from
        // when it was taken, not from when the message arrived.
        std::fs::File::options()
            .write(true)
            .open(&claim_path)?
            .set_modified(SystemTime::now())?;
        Ok(Claim {
            path: claim_path,
            original: path.to_path_buf(),
            owner: claimant.to_owned(),
            claimed_at: now_secs(),
        })
    }

    pub fn release(&self, claim: &Claim) -> std::io::Result<()> {
        fs::rename(&claim.path, &claim.original)
    }

    pub fn remove(&self, claim: &Claim) -> std::io::Result<()> {
        fs::remove_file(&claim.path)
    }

    pub fn recover(&self, id: &str, claimant: &str) {
        let now = now_secs();
        let dir = self.inbox_dir(id);
        let Ok(entries) = fs::read_dir(&dir) else {
            return;
        };
        let suffix = format!(".{claimant}.claim");
        for entry in entries.flatten() {
            let path = entry.path();
            let name = path
                .file_name()
                .and_then(|s| s.to_str())
                .unwrap_or_default();
            let Some(base) = name.strip_suffix(&suffix) else {
                continue;
            };
            let age = now - metadata_mtime(&path).unwrap_or(now);
            if age > CLAIM_TIMEOUT_SECS {
                let _ = fs::rename(&path, dir.join(base));
            }
        }
    }
}

fn metadata_mtime(path: &Path) -> Option<f64> {
    let modified = fs::metadata(path).ok()?.modified().ok()?;
    Some(modified.duration_since(UNIX_EPOCH).ok()?.as_secs_f64())
}

fn write_atomic<T: Serialize>(path: &Path, value: &T) -> std::io::Result<()> {
    let json = serde_json::to_vec(value).map_err(std::io::Error::other)?;
    if json.len() > MAX_RECORD_BYTES {
        return Err(std::io::Error::other("record is too large"));
    }
    let mut temp = path.as_os_str().to_os_string();
    temp.push(".tmp");
    let temp = PathBuf::from(temp);
    fs::write(&temp, json)?;
    fs::rename(temp, path)
}

pub fn now_secs() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs_f64()
}

fn valid_id(value: &Value) -> Option<&str> {
    let id = value.as_str()?;
    let valid = !id.is_empty()
        && id.len() <= 128
        && id
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-');
    valid.then_some(id)
}

fn text_field(value: &Value, key: &str, cap: usize) -> Option<String> {
    sanitize(value.get(key)?.as_str()?, cap)
}

/// Matches the maki-peer sanitising fixture: control characters become spaces,
/// whitespace runs collapse, and the cap counts Unicode scalars.
pub fn sanitize(input: &str, cap: usize) -> Option<String> {
    let flat: String = input
        .chars()
        .map(|c| if invisible(c) { ' ' } else { c })
        .collect();
    let collapsed = flat.split_whitespace().collect::<Vec<_>>().join(" ");
    if collapsed.is_empty() {
        return None;
    }
    let out: String = collapsed.chars().take(cap).collect();
    (!out.is_empty()).then_some(out)
}

fn invisible(c: char) -> bool {
    let code = c as u32;
    c.is_control()
        || c.is_whitespace()
        || matches!(code, 0x200b..=0x200f | 0x202a..=0x202e | 0x2060..=0x206f | 0xfeff)
}

fn number_field(value: &Value, key: &str) -> Option<f64> {
    let number = value.get(key)?.as_f64()?;
    number.is_finite().then_some(number)
}

fn origin_field(value: &Value) -> Option<Origin> {
    let host = value.get("origin")?.get("host")?.as_str()?;
    (!host.is_empty()).then(|| Origin {
        host: host.to_owned(),
    })
}

pub fn parse_owner(value: &Value) -> Option<Owner> {
    if value.get("protocol")?.as_u64()? != PROTOCOL_VERSION as u64 {
        return None;
    }
    let id = valid_id(value.get("id")?)?.to_owned();
    let name = value.get("name")?.as_str()?.to_owned();
    let started = number_field(value, "started")?;
    let last_seen = number_field(value, "last_seen")?;
    let status = value
        .get("status")
        .and_then(Value::as_str)
        .filter(|s| matches!(*s, "idle" | "working" | "needs_input"))
        .unwrap_or("idle")
        .to_owned();
    Some(Owner {
        protocol: PROTOCOL_VERSION,
        id,
        name,
        started,
        last_seen,
        status,
        model: text_field(value, "model", MAX_TITLE_RUNES),
        cwd: value
            .get("cwd")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .map(str::to_owned),
        title: text_field(value, "title", MAX_TITLE_RUNES),
        instance: value
            .get("instance")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .map(str::to_owned),
        session_id: value
            .get("session_id")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .map(str::to_owned),
        origin: origin_field(value),
    })
}

pub fn parse_message(value: &Value, to: &str) -> Option<PeerMessage> {
    if value.get("protocol")?.as_u64()? != PROTOCOL_VERSION as u64 {
        return None;
    }
    if value.get("to")?.as_str()? != to {
        return None;
    }
    let id = valid_id(value.get("id")?)?.to_owned();
    let from = valid_id(value.get("from")?)?.to_owned();
    let body = value.get("body")?.as_str()?.to_owned();
    if body.len() > MAX_BODY_BYTES {
        return None;
    }
    let kind = match value.get("kind").and_then(Value::as_str) {
        None | Some("") | Some("observation") => Kind::Observation,
        Some("status") => Kind::Status,
        _ => return None,
    };
    let optional_text = |key: &str| -> Option<String> {
        match value.get(key) {
            None | Some(Value::Null) => None,
            Some(Value::String(s)) => Some(s.clone()),
            Some(_) => None,
        }
    };
    let wake = match value.get("wake") {
        None | Some(Value::Null) => None,
        Some(Value::Bool(b)) => Some(*b),
        Some(_) => return None,
    };
    Some(PeerMessage {
        protocol: PROTOCOL_VERSION,
        id,
        from,
        from_name: optional_text("from_name")
            .unwrap_or_else(|| value["from"].as_str().unwrap().to_owned()),
        to: to.to_owned(),
        kind,
        body,
        topic: optional_text("topic"),
        session: optional_text("session"),
        wake,
        origin: origin_field(value),
        created: number_field(value, "created")?,
        expires: number_field(value, "expires")?,
    })
}

pub fn status_counts(owners: &[Owner]) -> BTreeMap<String, usize> {
    let mut counts = BTreeMap::new();
    for owner in owners {
        *counts.entry(owner.status.clone()).or_default() += 1;
    }
    counts
}
