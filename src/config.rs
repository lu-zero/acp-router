//! Static configuration: which harness agents the client face may spawn, how
//! their peer ids look, and how observations wake them.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

/// `inject` sends a fresh `session/prompt` to a harness session so an idle
/// agent starts a turn. `defer` queues the note until the next real prompt and
/// sends it as a session update. `off` writes the note to the spool only.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WakePolicy {
    #[default]
    Inject,
    Defer,
    Off,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HarnessConfig {
    pub name: String,
    pub command: String,
    #[serde(default)]
    pub args: Vec<String>,
    #[serde(default)]
    pub env: BTreeMap<String, String>,
    /// Peer id prefix. Defaults to `acp-`; use an existing maki-peer prefix
    /// only when this router replaces that host's plugin.
    #[serde(default)]
    pub prefix: Option<String>,
    #[serde(default)]
    pub wake: WakePolicy,
    #[serde(default = "default_enabled")]
    pub enabled: bool,
}

fn default_enabled() -> bool {
    true
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Config {
    #[serde(default)]
    pub harnesses: Vec<HarnessConfig>,
    /// Overrides the resolved maki-peer spool root.
    #[serde(default)]
    pub spool: Option<PathBuf>,
    /// Unix socket for the local control API. Disabled when `None`.
    #[serde(default)]
    pub socket: Option<PathBuf>,
    #[serde(default = "default_poll_ms")]
    pub poll_ms: u64,
}

fn default_poll_ms() -> u64 {
    500
}

impl Config {
    pub fn from_path(path: &Path) -> Result<Self, ConfigError> {
        let text = std::fs::read_to_string(path).map_err(|source| ConfigError::Read {
            path: path.to_path_buf(),
            source,
        })?;
        let config: Self = toml_like::from_str(&text)?;
        Ok(config)
    }

    pub fn harness(&self, name: &str) -> Option<&HarnessConfig> {
        self.harnesses
            .iter()
            .find(|harness| harness.enabled && harness.name == name)
    }
}

#[derive(Debug, thiserror::Error)]
pub enum ConfigError {
    #[error("could not read {path}: {source}")]
    Read {
        path: PathBuf,
        source: std::io::Error,
    },
    #[error("invalid config: {0}")]
    Parse(String),
}

/// The config file is a small TOML subset: tables, strings, booleans, integers
/// and string arrays. Keeping the parser local avoids a formatting dependency
/// and makes malformed keys fail loudly.
mod toml_like {
    use std::collections::BTreeMap;

    use super::{Config, ConfigError, HarnessConfig, WakePolicy};

    pub fn from_str(text: &str) -> Result<Config, ConfigError> {
        let mut sections: BTreeMap<String, BTreeMap<String, Value>> = BTreeMap::new();
        let mut current = String::new();
        for (index, raw) in text.lines().enumerate() {
            let line = raw.trim();
            if line.is_empty() || line.starts_with('#') {
                continue;
            }
            if let Some(header) = line.strip_prefix('[').and_then(|s| s.strip_suffix(']')) {
                current = header.trim().to_owned();
                sections.entry(current.clone()).or_default();
                continue;
            }
            let (key, value) = line.split_once('=').ok_or_else(|| {
                ConfigError::Parse(format!("line {}: expected key = value", index + 1))
            })?;
            let value = parse_value(value.trim())
                .ok_or_else(|| ConfigError::Parse(format!("line {}: bad value", index + 1)))?;
            sections
                .entry(current.clone())
                .or_default()
                .insert(key.trim().to_owned(), value);
        }
        let mut config = Config {
            poll_ms: 500,
            ..Config::default()
        };
        if let Some(root) = sections.get("router") {
            config.spool = get_string(root, "spool").map(std::path::PathBuf::from);
            config.socket = get_string(root, "socket").map(std::path::PathBuf::from);
            if let Some(Value::Int(ms)) = root.get("poll_ms") {
                config.poll_ms = *ms as u64;
            }
        }
        for (name, fields) in &sections {
            let Some(harness_name) = name.strip_prefix("harness.") else {
                continue;
            };
            let command = get_string(fields, "command").ok_or_else(|| {
                ConfigError::Parse(format!("harness.{harness_name} has no command"))
            })?;
            config.harnesses.push(HarnessConfig {
                name: harness_name.to_owned(),
                command,
                args: match fields.get("args") {
                    Some(Value::Array(items)) => items.clone(),
                    _ => Vec::new(),
                },
                env: match fields.get("env") {
                    Some(Value::Table(table)) => table
                        .iter()
                        .filter_map(|(k, v)| match v {
                            Value::String(s) => Some((k.clone(), s.clone())),
                            _ => None,
                        })
                        .collect(),
                    _ => BTreeMap::new(),
                },
                prefix: get_string(fields, "prefix"),
                wake: match get_string(fields, "wake").as_deref() {
                    Some("defer") => WakePolicy::Defer,
                    Some("off") => WakePolicy::Off,
                    _ => WakePolicy::Inject,
                },
                enabled: !matches!(fields.get("enabled"), Some(Value::Bool(false))),
            });
        }
        Ok(config)
    }

    fn get_string(fields: &BTreeMap<String, Value>, key: &str) -> Option<String> {
        match fields.get(key) {
            Some(Value::String(s)) => Some(s.clone()),
            _ => None,
        }
    }

    #[derive(Clone)]
    enum Value {
        String(String),
        Bool(bool),
        Int(i64),
        Array(Vec<String>),
        Table(BTreeMap<String, Value>),
    }

    fn parse_value(text: &str) -> Option<Value> {
        if text == "true" {
            return Some(Value::Bool(true));
        }
        if text == "false" {
            return Some(Value::Bool(false));
        }
        if let Ok(number) = text.parse::<i64>() {
            return Some(Value::Int(number));
        }
        if let Some(inner) = text.strip_prefix('[').and_then(|s| s.strip_suffix(']')) {
            let items = inner
                .split(',')
                .filter_map(|item| parse_string(item.trim()))
                .collect();
            return Some(Value::Array(items));
        }
        if let Some(inner) = text.strip_prefix('{').and_then(|s| s.strip_suffix('}')) {
            let mut table = BTreeMap::new();
            for entry in inner.split(',') {
                let (key, value) = entry.split_once(':')?;
                table.insert(
                    key.trim().trim_matches('"').to_owned(),
                    parse_value(value.trim())?,
                );
            }
            return Some(Value::Table(table));
        }
        parse_string(text).map(Value::String)
    }

    fn parse_string(text: &str) -> Option<String> {
        let trimmed = text.trim();
        if trimmed.len() < 2 {
            return None;
        }
        let quote = trimmed.chars().next()?;
        if quote != '"' && quote != '\'' {
            return None;
        }
        let inner = trimmed.strip_prefix(quote)?.strip_suffix(quote)?;
        Some(inner.replace("\\\"", "\"").replace("\\\\", "\\"))
    }
}
