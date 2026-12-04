use std::collections::HashMap;
use std::path::Path;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};
use std::time::Duration;

use futures::future::BoxFuture;
use serde::Serialize;
use serde_json::{Value, json};
use tokio::sync::{mpsc, oneshot};

use crate::acp::client::HarnessClient;
use crate::acp::{commands, tools};
use crate::config::{Config, HarnessConfig, WakePolicy};
use crate::peer::{self, ResolveError};
use crate::spool::{self, Kind, Origin, Owner, PeerMessage, Spool};

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize)]
pub struct SessionKey {
    pub harness: String,
    pub session: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct HubSnapshot {
    pub peer_id: String,
    pub owners: Vec<Owner>,
    pub sessions: Vec<SessionKey>,
}

#[derive(Debug, thiserror::Error)]
pub enum RouterError {
    #[error("no live harness connection for {0}")]
    NoHarness(String),
    #[error("no session {0}")]
    NoSession(String),
    #[error("peer error: {0}")]
    Peer(#[from] ResolveError),
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
    #[error("json error: {0}")]
    Json(#[from] serde_json::Error),
    #[error("{0}")]
    Other(String),
}

pub trait PeerBus: Send + Sync {
    fn self_id(&self) -> &str;
    fn list(&self) -> Vec<Owner>;
    fn cwd_map(&self) -> Value;
    fn find(&self, query: &str) -> Result<Owner, ResolveError>;
    fn send(
        &self,
        to: &str,
        body: &str,
        topic: Option<&str>,
        wake: bool,
    ) -> Result<(), RouterError>;
    fn broadcast(
        &self,
        body: &str,
        topic: Option<&str>,
        same_dir_only: bool,
        wake: bool,
    ) -> Result<usize, RouterError>;
}

pub trait Router: Send + Sync {
    fn bus(&self) -> Arc<dyn PeerBus>;
    fn subscribe(&self, key: &SessionKey) -> Option<mpsc::UnboundedReceiver<Value>>;
    fn register(&self, key: SessionKey, cwd: Option<String>, updates: mpsc::UnboundedSender<Value>);
    fn unregister(&self, key: &SessionKey);
    fn prompt(&self, key: &SessionKey, text: &str) -> BoxFuture<'_, Result<String, RouterError>>;
    fn snapshot(&self) -> HubSnapshot;
}

#[derive(Debug)]
struct SessionState {
    cwd: Option<String>,
    updates: Option<mpsc::UnboundedSender<Value>>,
    subscribers: Vec<mpsc::UnboundedSender<Value>>,
    started: f64,
    active: bool,
}

#[derive(Default)]
struct State {
    sessions: HashMap<SessionKey, SessionState>,
}

struct Shared {
    config: Config,
    spool: Spool,
    self_id: String,
    default_prefix: String,
    state: RwLock<State>,
    /// Harness session peer id -> (client session that owns it, harness session id).
    harness_sessions: RwLock<HashMap<String, (SessionKey, String)>>,
    sequence: AtomicU64,
}

impl Shared {
    fn prefix_for(&self, harness: &str) -> &str {
        self.config
            .harnesses
            .iter()
            .find(|entry| entry.name == harness)
            .and_then(|entry| entry.prefix.as_deref())
            .unwrap_or(&self.default_prefix)
    }

    fn our_ids(&self) -> Vec<String> {
        let mut ids: Vec<String> = self
            .state
            .read()
            .expect("hub state lock poisoned")
            .sessions
            .keys()
            .map(|key| peer::peer_id_for(&key.session, self.prefix_for(&key.harness)))
            .collect();
        ids.extend(
            self.harness_sessions
                .read()
                .expect("hub state lock poisoned")
                .keys()
                .cloned(),
        );
        ids
    }

    fn session_for_id(&self, id: &str) -> Option<SessionKey> {
        self.state
            .read()
            .expect("hub state lock poisoned")
            .sessions
            .keys()
            .find(|key| peer::peer_id_for(&key.session, self.prefix_for(&key.harness)) == id)
            .cloned()
            .or_else(|| {
                self.harness_sessions
                    .read()
                    .expect("hub state lock poisoned")
                    .get(id)
                    .map(|(key, _)| key.clone())
            })
    }

    fn remember_harness_session(&self, id: String, key: SessionKey, harness_session: String) {
        self.harness_sessions
            .write()
            .expect("hub state lock poisoned")
            .insert(id, (key, harness_session));
    }
}

struct Bus {
    shared: Arc<Shared>,
}

impl Bus {
    fn send_to(
        &self,
        target: &Owner,
        body: &str,
        topic: Option<&str>,
        wake: bool,
    ) -> Result<(), RouterError> {
        if body.is_empty() || body.len() > spool::MAX_BODY_BYTES {
            return Err(RouterError::Other(format!(
                "body must be between 1 and {} bytes",
                spool::MAX_BODY_BYTES
            )));
        }
        let now = spool::now_secs();
        let sequence = self.shared.sequence.fetch_add(1, Ordering::Relaxed) + 1;
        let message = PeerMessage {
            protocol: spool::PROTOCOL_VERSION,
            id: format!(
                "{}-{:x}-{:x}",
                self.shared.self_id,
                (now * 1000.0) as u64,
                sequence
            ),
            from: self.shared.self_id.clone(),
            from_name: peer::name_from_peer_id(&self.shared.self_id),
            to: target.id.clone(),
            kind: Kind::Observation,
            body: body.to_owned(),
            topic: topic.and_then(|topic| spool::sanitize(topic, spool::MAX_TOPIC_RUNES)),
            session: target
                .origin
                .as_ref()
                .filter(|origin| origin.host == "acp")
                .and_then(|_| target.session_id.clone()),
            wake: Some(wake),
            origin: Some(Origin {
                host: "acp".to_owned(),
            }),
            created: now,
            expires: now + spool::MESSAGE_TTL_SECS,
        };
        self.shared.spool.write_message(&message)?;
        Ok(())
    }
}

impl PeerBus for Bus {
    fn self_id(&self) -> &str {
        &self.shared.self_id
    }

    fn list(&self) -> Vec<Owner> {
        self.shared.spool.owners()
    }

    fn cwd_map(&self) -> Value {
        let owners = self.shared.spool.owners();
        peer::format_cwd_map(
            &owners,
            &self.shared.self_id,
            spool::now_secs(),
            spool::OWNER_STALE_SECS,
        )
    }

    fn find(&self, query: &str) -> Result<Owner, ResolveError> {
        let owners = self.shared.spool.owners();
        let ours = self.shared.our_ids();
        let others: Vec<Owner> = owners
            .into_iter()
            .filter(|owner| !ours.contains(&owner.id))
            .collect();
        peer::resolve_target(
            query,
            &others,
            &self.shared.self_id,
            spool::now_secs(),
            spool::OWNER_STALE_SECS,
        )
        .cloned()
    }

    fn send(
        &self,
        to: &str,
        body: &str,
        topic: Option<&str>,
        wake: bool,
    ) -> Result<(), RouterError> {
        let target = self.find(to)?;
        self.send_to(&target, body, topic, wake)
    }

    fn broadcast(
        &self,
        body: &str,
        topic: Option<&str>,
        same_dir_only: bool,
        wake: bool,
    ) -> Result<usize, RouterError> {
        if body.is_empty() || body.len() > spool::MAX_BODY_BYTES {
            return Err(RouterError::Other(format!(
                "body must be between 1 and {} bytes",
                spool::MAX_BODY_BYTES
            )));
        }
        let now = spool::now_secs();
        let owners = self.shared.spool.owners();
        let ours = self.shared.our_ids();
        let our_cwd = self
            .shared
            .state
            .read()
            .expect("hub state lock poisoned")
            .sessions
            .values()
            .find_map(|session| session.cwd.clone());
        let mut sent = 0;
        for owner in peer::live(&owners, now, spool::OWNER_STALE_SECS) {
            if ours.contains(&owner.id) {
                continue;
            }
            if same_dir_only && !peer::same_dir(owner.cwd.as_deref(), our_cwd.as_deref()) {
                continue;
            }
            match self.send_to(owner, body, topic, wake) {
                Ok(()) => sent += 1,
                Err(error) => {
                    tracing::warn!(peer = %owner.id, %error, "could not deliver broadcast")
                }
            }
        }
        Ok(sent)
    }
}

enum ClientCommand {
    Prompt {
        key: SessionKey,
        cwd: Option<String>,
        text: String,
        updates: mpsc::UnboundedSender<Value>,
        reply: oneshot::Sender<Result<String, RouterError>>,
    },
    Shutdown {
        reply: oneshot::Sender<()>,
    },
}

pub struct Hub {
    shared: Arc<Shared>,
    bus: Arc<Bus>,
    commands: mpsc::UnboundedSender<ClientCommand>,
    inbox: Mutex<Option<mpsc::UnboundedReceiver<ClientCommand>>>,
}

impl Hub {
    pub fn new(config: Config) -> Result<Arc<Self>, RouterError> {
        let root = config
            .spool
            .clone()
            .unwrap_or_else(spool::resolve_spool_root);
        let spool = Spool::new(root);
        spool.prepare()?;
        let default_prefix = config
            .harnesses
            .iter()
            .find_map(|harness| harness.prefix.clone())
            .unwrap_or_else(|| peer::DEFAULT_PREFIX.to_owned());
        let shared = Arc::new(Shared {
            self_id: peer::peer_id_for("acp-router", &default_prefix),
            config,
            spool,
            default_prefix,
            state: RwLock::new(State::default()),
            harness_sessions: RwLock::new(HashMap::new()),
            sequence: AtomicU64::new(0),
        });
        let bus = Arc::new(Bus {
            shared: shared.clone(),
        });
        let (commands, inbox) = mpsc::unbounded_channel();
        Ok(Arc::new(Self {
            shared,
            bus,
            commands,
            inbox: Mutex::new(Some(inbox)),
        }))
    }

    /// Stops the event loop and shuts down every harness client.
    pub async fn shutdown(&self) {
        let (reply, wait) = oneshot::channel();
        if self
            .commands
            .send(ClientCommand::Shutdown { reply })
            .is_ok()
        {
            let _ = wait.await;
        }
    }

    pub async fn run(self: Arc<Self>) -> Result<(), RouterError> {
        let mut inbox = self
            .inbox
            .lock()
            .expect("hub inbox lock poisoned")
            .take()
            .ok_or_else(|| RouterError::Other("hub is already running".to_owned()))?;
        let mut clients: HashMap<String, HarnessClient> = HashMap::new();
        let mut sessions: HashMap<SessionKey, String> = HashMap::new();
        let mut owner_tick = tokio::time::interval(Duration::from_secs(2));
        let mut poll_tick =
            tokio::time::interval(Duration::from_millis(self.shared.config.poll_ms.max(1)));
        owner_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        poll_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

        let outcome = loop {
            tokio::select! {
                _ = owner_tick.tick() => {
                    if let Err(error) = self.refresh_owners() {
                        tracing::warn!(%error, "could not refresh owner records");
                    }
                    if let Err(error) = self.refresh_harness_owners() {
                        tracing::warn!(%error, "could not refresh harness owner records");
                    }
                }
                _ = poll_tick.tick() => {
                    self.poll(&mut clients, &mut sessions).await;
                }
                command = inbox.recv() => {
                    match command {
                        Some(ClientCommand::Prompt { key, cwd, text, updates, reply }) => {
                            let result = self
                                .prompt_harness(&key, cwd, text, updates, &mut clients, &mut sessions)
                                .await;
                            let _ = reply.send(result);
                        }
                        Some(ClientCommand::Shutdown { reply }) => {
                            let _ = reply.send(());
                            break Ok(());
                        }
                        None => break Ok(()),
                    }
                }
            }
        };

        for (name, client) in &mut clients {
            if let Err(error) = client.shutdown().await {
                tracing::warn!(harness = %name, %error, "harness shutdown failed");
            }
        }
        outcome
    }

    pub fn refresh_owners(&self) -> Result<(), RouterError> {
        let now = spool::now_secs();
        let entries: Vec<(SessionKey, Option<String>, bool, f64)> = self
            .shared
            .state
            .read()
            .expect("hub state lock poisoned")
            .sessions
            .iter()
            .map(|(key, session)| {
                (
                    key.clone(),
                    session.cwd.clone(),
                    session.active,
                    session.started,
                )
            })
            .collect();
        for (key, cwd, active, started) in entries {
            let id = peer::peer_id_for(&key.session, self.shared.prefix_for(&key.harness));
            let owner = Owner {
                protocol: spool::PROTOCOL_VERSION,
                id: id.clone(),
                name: peer::name_from_peer_id(&id),
                started,
                last_seen: now,
                status: if active { "working" } else { "idle" }.to_owned(),
                model: None,
                cwd,
                title: Some(key.harness.clone()),
                instance: None,
                session_id: Some(key.session.clone()),
                origin: Some(Origin {
                    host: "acp".to_owned(),
                }),
            };
            self.shared.spool.write_owner(&owner)?;
        }
        Ok(())
    }

    /// Harness sessions are peers too: another host can address them through
    /// the spool and have the note delivered back into this ACP session.
    pub fn refresh_harness_owners(&self) -> Result<(), RouterError> {
        let now = spool::now_secs();
        let entries: Vec<(String, SessionKey, String, Option<String>, bool, f64)> = {
            let harness = self
                .shared
                .harness_sessions
                .read()
                .expect("hub state lock poisoned");
            let state = self.shared.state.read().expect("hub state lock poisoned");
            harness
                .iter()
                .map(|(id, (owner_key, harness_session))| {
                    let session = state.sessions.get(owner_key);
                    (
                        id.clone(),
                        owner_key.clone(),
                        harness_session.clone(),
                        session.and_then(|entry| entry.cwd.clone()),
                        session.is_some_and(|entry| entry.active),
                        session.map_or(now, |entry| entry.started),
                    )
                })
                .collect()
        };
        for (id, key, harness_session, cwd, active, started) in entries {
            let owner = Owner {
                protocol: spool::PROTOCOL_VERSION,
                id: id.clone(),
                name: peer::name_from_peer_id(&id),
                started,
                last_seen: now,
                status: if active { "working" } else { "idle" }.to_owned(),
                model: None,
                cwd,
                title: Some(format!("acp {}", key.harness)),
                instance: None,
                session_id: Some(harness_session),
                origin: Some(Origin {
                    host: "acp".to_owned(),
                }),
            };
            self.shared.spool.write_owner(&owner)?;
        }
        Ok(())
    }

    fn harness_for(&self, key: &SessionKey) -> Option<HarnessConfig> {
        if key.harness == "client" {
            self.shared
                .config
                .harnesses
                .iter()
                .find(|harness| harness.enabled)
                .cloned()
        } else {
            self.shared.config.harness(&key.harness).cloned()
        }
    }

    fn set_active(&self, key: &SessionKey, active: bool) {
        if let Some(session) = self
            .shared
            .state
            .write()
            .expect("hub state lock poisoned")
            .sessions
            .get_mut(key)
        {
            session.active = active;
        }
    }

    fn emit(&self, key: &SessionKey, value: Value, primary: Option<&mpsc::UnboundedSender<Value>>) {
        let (registered, subscribers) = {
            let guard = self.shared.state.read().expect("hub state lock poisoned");
            let Some(session) = guard.sessions.get(key) else {
                return;
            };
            (session.updates.clone(), session.subscribers.clone())
        };
        match primary {
            Some(updates) => {
                let _ = updates.send(value.clone());
            }
            None => {
                if let Some(updates) = registered {
                    let _ = updates.send(value.clone());
                }
            }
        }
        for subscriber in subscribers {
            let _ = subscriber.send(value.clone());
        }
    }

    fn notify(&self, key: &SessionKey, message: &PeerMessage) -> bool {
        let session_id = {
            let guard = self.shared.state.read().expect("hub state lock poisoned");
            guard
                .sessions
                .contains_key(key)
                .then(|| key.session.clone())
        };
        let Some(session_id) = session_id else {
            return false;
        };
        self.emit(
            key,
            json!({
                "jsonrpc": "2.0",
                "method": "session/update",
                "params": {
                    "sessionId": session_id,
                    "update": {
                        "sessionUpdate": "agent_message_chunk",
                        "content": { "type": "text", "text": peer::delivery_text(message) }
                    }
                }
            }),
            None,
        );
        true
    }

    async fn inject(
        self: &Arc<Self>,
        key: &SessionKey,
        message: &PeerMessage,
        clients: &mut HashMap<String, HarnessClient>,
        sessions: &mut HashMap<SessionKey, String>,
    ) -> Result<(), RouterError> {
        let updates = {
            let guard = self.shared.state.read().expect("hub state lock poisoned");
            guard
                .sessions
                .get(key)
                .and_then(|session| session.updates.clone())
                .ok_or_else(|| RouterError::NoSession(format!("{}/{}", key.harness, key.session)))?
        };
        let cwd = {
            let guard = self.shared.state.read().expect("hub state lock poisoned");
            guard
                .sessions
                .get(key)
                .and_then(|session| session.cwd.clone())
        };
        self.prompt_harness(
            key,
            cwd,
            peer::observation_prompt(message),
            updates,
            clients,
            sessions,
        )
        .await
        .map(|_| ())
    }

    async fn poll(
        self: &Arc<Self>,
        clients: &mut HashMap<String, HarnessClient>,
        sessions: &mut HashMap<SessionKey, String>,
    ) {
        let ids = self.shared.our_ids();
        for id in ids {
            self.shared.spool.recover(&id, &self.shared.self_id);
            let messages = self.shared.spool.messages(&id);
            for (path, message) in messages {
                let Ok(claim) = self.shared.spool.claim(&path, &self.shared.self_id) else {
                    continue;
                };
                if spool::now_secs() > message.expires {
                    let _ = self.shared.spool.remove(&claim);
                    continue;
                }
                let Some(key) = self.shared.session_for_id(&id) else {
                    let _ = self.shared.spool.release(&claim);
                    continue;
                };
                let policy = self
                    .harness_for(&key)
                    .map(|harness| harness.wake)
                    .unwrap_or_default();
                let delivered = match policy {
                    WakePolicy::Off => {
                        tracing::info!(id = %message.id, to = %id, "dropping wakeless observation");
                        true
                    }
                    WakePolicy::Inject if message.wakes() => {
                        match self.inject(&key, &message, clients, sessions).await {
                            Ok(()) => true,
                            Err(error) => {
                                tracing::warn!(%error, "could not inject peer observation");
                                false
                            }
                        }
                    }
                    _ => self.notify(&key, &message),
                };
                if delivered {
                    let _ = self.shared.spool.remove(&claim);
                } else if let Err(error) = self.shared.spool.release(&claim) {
                    tracing::warn!(%error, "could not release claimed message");
                }
            }
        }
    }

    async fn prompt_harness(
        self: &Arc<Self>,
        key: &SessionKey,
        cwd: Option<String>,
        text: String,
        updates: mpsc::UnboundedSender<Value>,
        clients: &mut HashMap<String, HarnessClient>,
        sessions: &mut HashMap<SessionKey, String>,
    ) -> Result<String, RouterError> {
        let harness = self
            .harness_for(key)
            .ok_or_else(|| RouterError::NoHarness(key.harness.clone()))?;
        let name = harness.name.clone();
        self.set_active(key, true);
        let outcome = async {
            if let std::collections::hash_map::Entry::Vacant(entry) = clients.entry(name.clone()) {
                let mut client = HarnessClient::connect(&harness)
                    .await
                    .map_err(|error| RouterError::Other(error.to_string()))?;
                client.set_bus(self.bus.clone());
                entry.insert(client);
            }
            let client = clients
                .get_mut(&name)
                .ok_or_else(|| RouterError::NoHarness(name.clone()))?;
            if !sessions.contains_key(key) {
                let directory = Path::new(cwd.as_deref().unwrap_or("."));
                let session_id = client
                    .new_session(directory)
                    .await
                    .map_err(|error| RouterError::Other(error.to_string()))?;
                sessions.insert(key.clone(), session_id.clone());
                let peer_id = peer::peer_id_for(&session_id, self.shared.prefix_for(&key.harness));
                self.shared
                    .remember_harness_session(peer_id, key.clone(), session_id.clone());
                let _ = self.refresh_harness_owners();
            }
            let session_id = sessions
                .get(key)
                .ok_or_else(|| RouterError::NoSession(key.session.clone()))?
                .clone();
            let (relay_tx, mut relay_rx) = mpsc::unbounded_channel::<Value>();
            let hub = self.clone();
            let relay_key = key.clone();
            tokio::spawn(async move {
                while let Some(value) = relay_rx.recv().await {
                    hub.emit(&relay_key, value, Some(&updates));
                }
            });
            client
                .prompt(&session_id, &text, relay_tx)
                .await
                .map_err(|error| RouterError::Other(error.to_string()))
        }
        .await;
        self.set_active(key, false);
        outcome
    }
}

impl Router for Hub {
    fn bus(&self) -> Arc<dyn PeerBus> {
        self.bus.clone()
    }

    fn subscribe(&self, key: &SessionKey) -> Option<mpsc::UnboundedReceiver<Value>> {
        let (tx, rx) = mpsc::unbounded_channel();
        let mut guard = self.shared.state.write().expect("hub state lock poisoned");
        let session = guard.sessions.get_mut(key)?;
        session.subscribers.push(tx);
        Some(rx)
    }

    fn register(
        &self,
        key: SessionKey,
        cwd: Option<String>,
        updates: mpsc::UnboundedSender<Value>,
    ) {
        let mut guard = self.shared.state.write().expect("hub state lock poisoned");
        let session = guard.sessions.entry(key).or_insert_with(|| SessionState {
            cwd: None,
            updates: None,
            subscribers: Vec::new(),
            started: spool::now_secs(),
            active: false,
        });
        session.cwd = cwd;
        session.updates = Some(updates);
    }

    fn unregister(&self, key: &SessionKey) {
        let mut guard = self.shared.state.write().expect("hub state lock poisoned");
        guard.sessions.remove(key);
    }

    fn prompt(&self, key: &SessionKey, text: &str) -> BoxFuture<'_, Result<String, RouterError>> {
        let key = key.clone();
        let text = text.to_owned();
        let bus = self.bus.clone();
        let commands_tx = self.commands.clone();
        let has_harness = self.harness_for(&key).is_some();
        let session = {
            let guard = self.shared.state.read().expect("hub state lock poisoned");
            guard
                .sessions
                .get(&key)
                .map(|session| (session.cwd.clone(), session.updates.clone()))
        };
        futures::future::FutureExt::boxed(async move {
            if let Some(invocation) = commands::parse(&text) {
                return tools::invoke(
                    bus.as_ref(),
                    &invocation,
                    spool::now_secs(),
                    spool::OWNER_STALE_SECS,
                );
            }
            if !has_harness {
                return Err(RouterError::NoHarness(key.harness.clone()));
            }
            let missing = || RouterError::NoSession(format!("{}/{}", key.harness, key.session));
            let (cwd, updates) = session.ok_or_else(missing)?;
            let updates = updates.ok_or_else(missing)?;
            let (reply, wait) = oneshot::channel();
            commands_tx
                .send(ClientCommand::Prompt {
                    key: key.clone(),
                    cwd,
                    text,
                    updates,
                    reply,
                })
                .map_err(|_| RouterError::Other("hub is not running".to_owned()))?;
            wait.await
                .map_err(|_| RouterError::Other("hub stopped before replying".to_owned()))?
        })
    }

    fn snapshot(&self) -> HubSnapshot {
        HubSnapshot {
            peer_id: self.shared.self_id.clone(),
            owners: self.shared.spool.owners(),
            sessions: self
                .shared
                .state
                .read()
                .expect("hub state lock poisoned")
                .sessions
                .keys()
                .cloned()
                .collect(),
        }
    }
}

#[cfg(test)]
mod tests {
    use tempfile::tempdir;

    use super::*;

    fn test_hub(root: &Path) -> Arc<Hub> {
        Hub::new(Config {
            spool: Some(root.join("spool")),
            ..Config::default()
        })
        .expect("hub")
    }

    fn owner(id: &str, cwd: Option<&str>, origin: &str, session_id: Option<&str>) -> Owner {
        Owner {
            protocol: spool::PROTOCOL_VERSION,
            id: id.to_owned(),
            name: format!("peer-{id}"),
            started: spool::now_secs() - 10.0,
            last_seen: spool::now_secs(),
            status: "idle".to_owned(),
            model: None,
            cwd: cwd.map(str::to_owned),
            title: None,
            instance: None,
            session_id: session_id.map(str::to_owned),
            origin: Some(Origin {
                host: origin.to_owned(),
            }),
        }
    }

    #[test]
    fn registers_refreshes_and_lists_sessions() {
        let temp = tempdir().unwrap();
        let hub = test_hub(temp.path());
        let key = SessionKey {
            harness: "client".to_owned(),
            session: "session-1".to_owned(),
        };
        let (updates, _rx) = mpsc::unbounded_channel();
        hub.register(key.clone(), Some("/work".to_owned()), updates);
        hub.refresh_owners().unwrap();
        let snapshot = hub.snapshot();
        assert_eq!(snapshot.sessions, vec![key.clone()]);
        assert_eq!(snapshot.owners.len(), 1);
        let id = peer::peer_id_for("session-1", peer::DEFAULT_PREFIX);
        assert_eq!(snapshot.owners[0].id, id);
        assert_eq!(snapshot.owners[0].origin.as_ref().unwrap().host, "acp");
        assert_eq!(snapshot.owners[0].session_id.as_deref(), Some("session-1"));
        assert!(snapshot.owners[0].last_seen >= snapshot.owners[0].started);
        hub.unregister(&key);
        assert!(hub.snapshot().sessions.is_empty());
    }

    #[test]
    fn send_writes_a_wire_compatible_message() {
        let temp = tempdir().unwrap();
        let hub = test_hub(temp.path());
        let bus = hub.bus();
        let spool = Spool::new(temp.path().join("spool"));
        spool
            .write_owner(&owner("remote-1", Some("/work"), "maki", None))
            .unwrap();
        bus.send("remote-1", "hello peers", Some(" topic "), true)
            .unwrap();
        let messages = spool.messages("remote-1");
        assert_eq!(messages.len(), 1);
        let message = &messages[0].1;
        assert_eq!(message.protocol, 1);
        assert_eq!(message.to, "remote-1");
        assert_eq!(message.body, "hello peers");
        assert_eq!(message.topic.as_deref(), Some("topic"));
        assert_eq!(message.wake, Some(true));
        assert_eq!(message.origin.as_ref().unwrap().host, "acp");
        assert_eq!(message.session, None);
        assert!(message.expires > message.created);
        assert!(message.id.starts_with(bus.self_id()));
    }

    #[test]
    fn send_adds_session_only_for_acp_targets() {
        let temp = tempdir().unwrap();
        let hub = test_hub(temp.path());
        let spool = Spool::new(temp.path().join("spool"));
        spool
            .write_owner(&owner("remote-acp", None, "acp", Some("upstream-9")))
            .unwrap();
        hub.bus().send("remote-acp", "hello", None, false).unwrap();
        let messages = spool.messages("remote-acp");
        assert_eq!(messages[0].1.session.as_deref(), Some("upstream-9"));
        assert_eq!(messages[0].1.wake, Some(false));
    }

    #[test]
    fn find_hides_our_own_sessions() {
        let temp = tempdir().unwrap();
        let hub = test_hub(temp.path());
        let (updates, _rx) = mpsc::unbounded_channel();
        hub.register(
            SessionKey {
                harness: "client".to_owned(),
                session: "mine".to_owned(),
            },
            None,
            updates,
        );
        hub.refresh_owners().unwrap();
        assert!(matches!(hub.bus().find("mine"), Err(ResolveError::NoPeers)));
        let spool = Spool::new(temp.path().join("spool"));
        spool
            .write_owner(&owner("foreign", None, "maki", None))
            .unwrap();
        assert_eq!(hub.bus().find("for").unwrap().id, "foreign");
    }

    #[test]
    fn broadcast_filters_same_dir_and_self() {
        let temp = tempdir().unwrap();
        let hub = test_hub(temp.path());
        let (updates, _rx) = mpsc::unbounded_channel();
        hub.register(
            SessionKey {
                harness: "client".to_owned(),
                session: "mine".to_owned(),
            },
            Some("/work".to_owned()),
            updates,
        );
        hub.refresh_owners().unwrap();
        let spool = Spool::new(temp.path().join("spool"));
        spool
            .write_owner(&owner("near", Some("/work/"), "maki", None))
            .unwrap();
        spool
            .write_owner(&owner("far", Some("/elsewhere"), "maki", None))
            .unwrap();
        assert_eq!(hub.bus().broadcast("hi", None, false, true).unwrap(), 2);
        assert_eq!(hub.bus().broadcast("hi", None, true, true).unwrap(), 1);
        assert_eq!(spool.messages("near").len(), 2);
        assert_eq!(spool.messages("far").len(), 1);
        assert!(
            !spool
                .messages(&peer::peer_id_for("mine", peer::DEFAULT_PREFIX))
                .iter()
                .any(|(_, message)| message.body == "hi")
        );
    }

    #[test]
    fn prompt_local_commands_do_not_need_a_harness() {
        let temp = tempdir().unwrap();
        let hub = test_hub(temp.path());
        let spool = Spool::new(temp.path().join("spool"));
        spool
            .write_owner(&owner("remote", None, "maki", None))
            .unwrap();
        let key = SessionKey {
            harness: "client".to_owned(),
            session: "s".to_owned(),
        };
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let answer = runtime
            .block_on(hub.prompt(&key, "/peer_send remote note"))
            .unwrap();
        assert_eq!(answer, "sent to remote");
        assert_eq!(spool.messages("remote").len(), 1);
    }

    #[test]
    fn prompt_without_a_harness_is_an_error() {
        let temp = tempdir().unwrap();
        let hub = test_hub(temp.path());
        let key = SessionKey {
            harness: "client".to_owned(),
            session: "s".to_owned(),
        };
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let error = runtime.block_on(hub.prompt(&key, "hello")).unwrap_err();
        assert_eq!(error.to_string(), "no live harness connection for client");
    }
}
