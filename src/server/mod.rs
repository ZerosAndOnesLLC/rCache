pub(crate) mod aof_log;
pub(crate) mod blocking;
pub(crate) mod clients;
mod connection;
mod info;
pub(crate) mod migrate;
pub(crate) mod monitor;
mod resp3;

use bytes::Bytes;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;
use tokio::net::TcpListener;
use tokio::sync::Mutex;

use crate::command::CommandRegistry;
use crate::config::Config;
use crate::persistence::aof::{AofWriter, FsyncMode};
use crate::protocol::RespValue;
use crate::scripting_engine::{FunctionLibrary, ScriptCache};
use crate::storage::ExpirationManager;
use crate::storage::Store;

// MaybeTls is used internally by the server module for TLS support.

pub struct PubSubManager {
    /// channel -> set of client IDs subscribed to it
    pub channels: HashMap<Bytes, HashSet<u64>>,
    /// pattern -> set of client IDs subscribed to it
    pub patterns: HashMap<Bytes, HashSet<u64>>,
    /// client ID -> sender for pushing messages
    pub subscribers: HashMap<u64, tokio::sync::mpsc::UnboundedSender<RespValue>>,
}

impl PubSubManager {
    pub fn new() -> Self {
        Self {
            channels: HashMap::new(),
            patterns: HashMap::new(),
            subscribers: HashMap::new(),
        }
    }

    pub fn subscribe(
        &mut self,
        client_id: u64,
        channel: Bytes,
        sender: tokio::sync::mpsc::UnboundedSender<RespValue>,
    ) {
        self.channels.entry(channel).or_default().insert(client_id);
        self.subscribers.entry(client_id).or_insert(sender);
    }

    pub fn unsubscribe(&mut self, client_id: u64, channel: &Bytes) {
        if let Some(subs) = self.channels.get_mut(channel) {
            subs.remove(&client_id);
            if subs.is_empty() {
                self.channels.remove(channel);
            }
        }
    }

    pub fn psubscribe(
        &mut self,
        client_id: u64,
        pattern: Bytes,
        sender: tokio::sync::mpsc::UnboundedSender<RespValue>,
    ) {
        self.patterns.entry(pattern).or_default().insert(client_id);
        self.subscribers.entry(client_id).or_insert(sender);
    }

    pub fn punsubscribe(&mut self, client_id: u64, pattern: &Bytes) {
        if let Some(subs) = self.patterns.get_mut(pattern) {
            subs.remove(&client_id);
            if subs.is_empty() {
                self.patterns.remove(pattern);
            }
        }
    }

    /// Publish to channel + matching patterns. Returns the number of clients
    /// that received the message. Also opportunistically prunes subscribers
    /// whose receiver has been dropped (abrupt disconnect path).
    pub fn publish(&mut self, channel: &Bytes, message: &Bytes) -> i64 {
        let mut count = 0i64;
        let mut dead: Vec<u64> = Vec::new();

        if let Some(subs) = self.channels.get(channel) {
            for client_id in subs {
                if let Some(sender) = self.subscribers.get(client_id) {
                    let msg = RespValue::array(vec![
                        RespValue::bulk_string(Bytes::from("message")),
                        RespValue::bulk_string(channel.clone()),
                        RespValue::bulk_string(message.clone()),
                    ]);
                    if sender.send(msg).is_ok() {
                        count += 1;
                    } else {
                        dead.push(*client_id);
                    }
                }
            }
        }

        let channel_str = String::from_utf8_lossy(channel);
        for (pattern, subs) in &self.patterns {
            let pattern_str = String::from_utf8_lossy(pattern);
            if crate::storage::db::glob_match(&pattern_str, &channel_str) {
                for client_id in subs {
                    if let Some(sender) = self.subscribers.get(client_id) {
                        let msg = RespValue::array(vec![
                            RespValue::bulk_string(Bytes::from("pmessage")),
                            RespValue::bulk_string(pattern.clone()),
                            RespValue::bulk_string(channel.clone()),
                            RespValue::bulk_string(message.clone()),
                        ]);
                        if sender.send(msg).is_ok() {
                            count += 1;
                        } else {
                            dead.push(*client_id);
                        }
                    }
                }
            }
        }

        for client_id in dead {
            self.remove_client(client_id);
        }

        count
    }

    pub fn remove_client(&mut self, client_id: u64) {
        self.subscribers.remove(&client_id);
        self.channels.retain(|_, subs| {
            subs.remove(&client_id);
            !subs.is_empty()
        });
        self.patterns.retain(|_, subs| {
            subs.remove(&client_id);
            !subs.is_empty()
        });
    }

    pub fn client_channel_count(&self, client_id: u64) -> usize {
        self.channels
            .values()
            .filter(|subs| subs.contains(&client_id))
            .count()
    }

    pub fn client_pattern_count(&self, client_id: u64) -> usize {
        self.patterns
            .values()
            .filter(|subs| subs.contains(&client_id))
            .count()
    }
}

/// Per-command latency tracking.
#[derive(Debug, Clone, Default)]
pub struct LatencyStats {
    pub count: u64,
    pub total_us: u64,
    pub min_us: u64,
    pub max_us: u64,
    /// Calls that returned an error (INFO commandstats failed_calls).
    pub failed: u64,
    /// Calls refused before running (INFO commandstats rejected_calls).
    pub rejected: u64,
}

/// A slow log entry.
#[derive(Debug, Clone)]
#[allow(dead_code)]
pub struct SlowLogEntry {
    pub id: u64,
    pub timestamp: u64,
    pub duration_us: u64,
    pub args: Vec<String>,
    pub client_addr: String,
    pub client_name: String,
}

/// A named namespace containing its own store.
#[derive(Debug)]
#[allow(dead_code)]
pub struct NamespaceInfo {
    pub name: String,
    pub store: Store,
}

#[allow(dead_code)]
pub struct SharedState {
    pub store: Mutex<Store>,
    pub config: Config,
    pub registry: CommandRegistry,
    pub start_time: Instant,
    /// Synchronous: also used by command handlers (PUBLISH from scripts).
    /// Never held across an await.
    pub pubsub: Arc<std::sync::Mutex<PubSubManager>>,
    pub next_client_id: AtomicU64,
    pub aof_writer: Mutex<Option<AofWriter>>,
    /// True when an AOF writer is open (fixed at startup).
    pub aof_active: bool,
    /// Total commands processed (all connections).
    pub commands_processed: AtomicU64,
    /// Total connections accepted since startup.
    pub connections_total: AtomicU64,
    /// Number of keyspace hits (successful key lookups).
    pub keyspace_hits: AtomicU64,
    /// Number of keyspace misses (failed key lookups).
    pub keyspace_misses: AtomicU64,
    /// Currently connected client count.
    pub connected_clients: AtomicU64,
    /// Lua script cache.
    pub script_cache: ScriptCache,
    /// Function library.
    pub function_library: FunctionLibrary,
    /// Per-command latency statistics.
    pub latency_stats: Mutex<HashMap<String, LatencyStats>>,
    /// Slow log entries.
    pub slowlog: Mutex<Vec<SlowLogEntry>>,
    /// Next slow log entry ID.
    pub slowlog_next_id: AtomicU64,
    /// Named namespaces (multi-tenancy).
    pub namespaces: Mutex<HashMap<String, Store>>,
    /// Per-IP AUTH failure tracking for brute-force backoff that survives
    /// reconnects: maps a peer IP to (consecutive failures, last-failure time).
    pub auth_failures: Mutex<HashMap<std::net::IpAddr, (u32, Instant)>>,
    /// Client tracking state. A single mutex protects the forward index
    /// (client_id -> keys it tracks), the senders, and the reverse index
    /// (key -> client_ids interested in it). Consolidating into one mutex
    /// eliminates lock-ordering hazards and lets writes consult the reverse
    /// index in O(1) instead of iterating every tracked client.
    pub tracking: Mutex<TrackingState>,
    /// Clients in MONITOR mode.
    pub monitors: monitor::MonitorRegistry,
    /// Clients blocked in BLPOP, XREAD BLOCK, etc.
    pub blocking: blocking::BlockingRegistry,
    /// Connected clients (CLIENT LIST / KILL, INFO clients).
    pub clients: clients::ClientRegistry,
    /// Error replies by prefix (INFO errorstats) and their total.
    pub error_stats: std::sync::Mutex<HashMap<String, u64>>,
    pub total_error_replies: AtomicU64,
    /// CLIENT PAUSE: deadline and whether all commands (vs writes) pause.
    pause: std::sync::Mutex<Option<(Instant, bool)>>,
    pause_notify: tokio::sync::Notify,
    /// Random 40-hex-digit server run id (INFO run_id).
    pub run_id: String,
}

impl SharedState {
    /// Lock the pub/sub registry (briefly; never across an await).
    pub fn pubsub(&self) -> std::sync::MutexGuard<'_, PubSubManager> {
        self.pubsub.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// CLIENT PAUSE: keep the most restrictive mode and the later deadline of
    /// an existing pause, as Redis does.
    pub fn pause(&self, until: Instant, all: bool) {
        if let Ok(mut p) = self.pause.lock() {
            let merged = match *p {
                Some((old_until, old_all)) if old_until > Instant::now() => {
                    (old_until.max(until), old_all || all)
                }
                _ => (until, all),
            };
            *p = Some(merged);
            crate::storage::pause::pause_expiry_until(crate::storage::clock::instant_to_unix_ms(
                merged.0,
            ));
        }
    }

    pub fn unpause(&self) {
        if let Ok(mut p) = self.pause.lock() {
            *p = None;
        }
        crate::storage::pause::resume_expiry();
        self.pause_notify.notify_waiters();
    }

    /// The active pause, if any: (deadline, pauses all commands).
    pub fn active_pause(&self) -> Option<(Instant, bool)> {
        let p = self.pause.lock().ok()?;
        p.filter(|(until, _)| *until > Instant::now())
    }

    pub async fn pause_changed(&self) {
        self.pause_notify.notified().await;
    }

    /// CONFIG RESETSTAT: reset INFO statistics (not the slowlog).
    pub async fn reset_stats(&self) {
        self.latency_stats.lock().await.clear();
        if let Ok(mut e) = self.error_stats.lock() {
            e.clear();
        }
        self.total_error_replies.store(0, Ordering::Relaxed);
        self.commands_processed.store(0, Ordering::Relaxed);
        self.connections_total.store(0, Ordering::Relaxed);
        self.store.lock().await.reset_stats();
    }

    /// Count an error reply under its prefix (`ERR`, `WRONGTYPE`, ...).
    pub fn record_error(&self, msg: &str) {
        self.total_error_replies.fetch_add(1, Ordering::Relaxed);
        let prefix = msg.split(' ').next().unwrap_or("ERR").to_string();
        if let Ok(mut stats) = self.error_stats.lock() {
            *stats.entry(prefix).or_default() += 1;
        }
    }
}

#[derive(Default)]
pub struct TrackingState {
    /// client_id -> keys it tracks.
    pub clients: HashMap<u64, HashSet<Bytes>>,
    /// client_id -> invalidation sender.
    pub senders: HashMap<u64, tokio::sync::mpsc::UnboundedSender<RespValue>>,
    /// key -> client_ids tracking this key (reverse index).
    pub keys: HashMap<Bytes, HashSet<u64>>,
}

impl TrackingState {
    pub fn track(&mut self, client_id: u64, key: Bytes) {
        self.clients
            .entry(client_id)
            .or_default()
            .insert(key.clone());
        self.keys.entry(key).or_default().insert(client_id);
    }

    pub fn enable(
        &mut self,
        client_id: u64,
        sender: tokio::sync::mpsc::UnboundedSender<RespValue>,
    ) {
        self.clients.entry(client_id).or_default();
        self.senders.insert(client_id, sender);
    }

    pub fn remove_client(&mut self, client_id: u64) {
        self.senders.remove(&client_id);
        if let Some(keys) = self.clients.remove(&client_id) {
            for key in keys {
                if let Some(set) = self.keys.get_mut(&key) {
                    set.remove(&client_id);
                    if set.is_empty() {
                        self.keys.remove(&key);
                    }
                }
            }
        }
    }

    /// Iterate clients interested in a mutated key, skipping `exclude`.
    /// Returns owned senders to avoid holding an iterator across `.send()`.
    pub fn invalidation_targets(
        &self,
        key: &Bytes,
        exclude: u64,
    ) -> Vec<tokio::sync::mpsc::UnboundedSender<RespValue>> {
        match self.keys.get(key) {
            Some(set) => set
                .iter()
                .filter(|&&id| id != exclude)
                .filter_map(|id| self.senders.get(id).cloned())
                .collect(),
            None => Vec::new(),
        }
    }
}

pub struct Server {
    config: Config,
    store: Store,
}

impl Server {
    pub fn new(config: Config, store: Store) -> Self {
        Self { config, store }
    }

    pub async fn run(self) -> Result<(), Box<dyn std::error::Error>> {
        let addr = format!("{}:{}", self.config.bind, self.config.port);
        let listener = TcpListener::bind(&addr).await?;
        tracing::info!("Listening on {}", addr);

        let aof_writer = if self.config.aof_enabled {
            let path = std::path::Path::new(&self.config.aof_filename);
            let fsync = FsyncMode::from(self.config.appendfsync.as_str());
            match AofWriter::open(path, fsync) {
                Ok(writer) => {
                    tracing::info!("AOF enabled: {}", self.config.aof_filename);
                    Some(writer)
                }
                Err(e) => {
                    tracing::error!("Failed to open AOF file: {}", e);
                    None
                }
            }
        } else {
            None
        };

        // Apply requirepass to the shared ACL registry (the single source of
        // truth read by both the RESP and HTTP enforcement paths).
        crate::command::acl::init_default_password(self.config.requirepass.as_deref());

        // Expired/evicted keys are propagated to the AOF as DELs.
        let aof_active = aof_writer.is_some();
        let mut store = self.store;
        store.set_log_removals(aof_active);
        let pubsub = Arc::new(std::sync::Mutex::new(PubSubManager::new()));
        let for_handlers = Arc::clone(&pubsub);
        store.set_publisher(Arc::new(move |channel: &Bytes, message: &Bytes| {
            for_handlers
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .publish(channel, message)
        }));

        let state = Arc::new(SharedState {
            store: Mutex::new(store),
            config: self.config.clone(),
            registry: CommandRegistry::new(),
            start_time: Instant::now(),
            pubsub,
            next_client_id: AtomicU64::new(1),
            aof_active,
            aof_writer: Mutex::new(aof_writer),
            commands_processed: AtomicU64::new(0),
            connections_total: AtomicU64::new(0),
            keyspace_hits: AtomicU64::new(0),
            keyspace_misses: AtomicU64::new(0),
            connected_clients: AtomicU64::new(0),
            script_cache: ScriptCache::new(),
            function_library: FunctionLibrary::new(),
            latency_stats: Mutex::new(HashMap::new()),
            slowlog: Mutex::new(Vec::new()),
            slowlog_next_id: AtomicU64::new(0),
            namespaces: Mutex::new(HashMap::new()),
            tracking: Mutex::new(TrackingState::default()),
            monitors: monitor::MonitorRegistry::default(),
            blocking: blocking::BlockingRegistry::default(),
            clients: clients::ClientRegistry::default(),
            error_stats: std::sync::Mutex::new(HashMap::new()),
            total_error_replies: AtomicU64::new(0),
            pause: std::sync::Mutex::new(None),
            pause_notify: tokio::sync::Notify::new(),
            run_id: {
                use rand::RngExt;
                let mut rng = rand::rng();
                (0..40)
                    .map(|_| char::from_digit(rng.random_range(0..16), 16).unwrap_or('0'))
                    .collect()
            },
            auth_failures: Mutex::new(HashMap::new()),
        });

        // Start HTTP/REST API server if configured
        if let Some(http_port) = self.config.http_port {
            let http_state = Arc::clone(&state);
            tokio::spawn(async move {
                if let Err(e) = crate::http::run_http_server(http_state, http_port).await {
                    tracing::error!("HTTP server error: {}", e);
                }
            });
        }

        // appendfsync everysec: fsync pending AOF data once per second even
        // when no further writes arrive (append only fsyncs opportunistically),
        // which also wakes WAITAOF waiters.
        if aof_active {
            let fsync_state = Arc::clone(&state);
            tokio::spawn(async move {
                let mut tick = tokio::time::interval(std::time::Duration::from_secs(1));
                tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                loop {
                    tick.tick().await;
                    let mut aof = fsync_state.aof_writer.lock().await;
                    if let Some(writer) = aof.as_mut()
                        && writer.fsync_mode() == FsyncMode::Everysec
                        && writer.has_unsynced()
                        && let Err(e) = writer.fsync_now()
                    {
                        tracing::error!("AOF background fsync error: {}", e);
                    }
                }
            });
        }

        // Start active expiration task
        let expire_state = Arc::clone(&state);
        tokio::spawn(async move {
            let manager = ExpirationManager::new(20);
            loop {
                // CONFIG SET hz takes effect on the next cycle.
                let hz = crate::runtime_config::get().int("hz").clamp(1, 500) as u64;
                tokio::time::sleep(std::time::Duration::from_millis(1000 / hz)).await;
                let mut store = expire_state.store.lock().await;
                manager.run_cycle(&mut store);
                crate::notification::flush(&expire_state, &mut store).await;
                if expire_state.aof_active {
                    let removed = aof_log::drain_removed(&mut store);
                    aof_log::append(&expire_state, &removed, false).await;
                }
            }
        });

        let semaphore = Arc::new(tokio::sync::Semaphore::new(self.config.maxclients));

        // Start TLS listener if configured
        if let Some(tls_port) = self.config.tls_port {
            let cert_file = self
                .config
                .tls_cert_file
                .as_ref()
                .expect("--tls-cert-file required when --tls-port is set");
            let key_file = self
                .config
                .tls_key_file
                .as_ref()
                .expect("--tls-key-file required when --tls-port is set");

            let tls_acceptor = build_tls_acceptor(cert_file, key_file)?;
            let tls_addr = format!("{}:{}", self.config.bind, tls_port);
            let tls_listener = TcpListener::bind(&tls_addr).await?;
            tracing::info!("TLS listening on {}", tls_addr);

            let tls_state = Arc::clone(&state);
            let tls_semaphore = Arc::clone(&semaphore);
            tokio::spawn(async move {
                loop {
                    let (socket, addr) = match tls_listener.accept().await {
                        Ok(v) => v,
                        Err(e) => {
                            tracing::error!("TLS accept error: {}", e);
                            continue;
                        }
                    };
                    let local = connection::LocalEnd::of(&socket);

                    let state = Arc::clone(&tls_state);

                    // Protected mode: refuse non-loopback clients when no auth is set.
                    if protected_mode_reject(addr.ip()) {
                        tracing::warn!("Protected mode: rejecting TLS connection from {}", addr);
                        continue;
                    }

                    let permit = match tls_semaphore.clone().try_acquire_owned() {
                        Ok(p) => p,
                        Err(_) => {
                            tracing::warn!("Max clients reached, rejecting TLS {}", addr);
                            continue;
                        }
                    };

                    let acceptor = tls_acceptor.clone();
                    let client_id = state.next_client_id.fetch_add(1, Ordering::Relaxed);
                    state.connections_total.fetch_add(1, Ordering::Relaxed);
                    state.connected_clients.fetch_add(1, Ordering::Relaxed);

                    tokio::spawn(async move {
                        // Bound the TLS handshake so a client that completes TCP
                        // but stalls the handshake can't hold a client slot open.
                        let handshake = tokio::time::timeout(
                            std::time::Duration::from_secs(10),
                            acceptor.accept(socket),
                        )
                        .await;
                        match handshake {
                            Ok(Ok(tls_stream)) => {
                                tracing::debug!(
                                    "New TLS connection from {} (client_id={})",
                                    addr,
                                    client_id
                                );
                                let stream = connection::MaybeTls::Tls(Box::new(tls_stream));
                                let mut conn = connection::Connection::new(
                                    stream,
                                    state.clone(),
                                    client_id,
                                    Some(addr),
                                    local,
                                );
                                if let Err(e) = conn.handle().await {
                                    tracing::debug!("TLS connection {} error: {}", addr, e);
                                }
                            }
                            Ok(Err(e)) => {
                                tracing::debug!("TLS handshake failed from {}: {}", addr, e);
                            }
                            Err(_) => {
                                tracing::debug!("TLS handshake timed out from {}", addr);
                            }
                        }
                        state.connected_clients.fetch_sub(1, Ordering::Relaxed);
                        drop(permit);
                        tracing::debug!("TLS connection {} closed", addr);
                    });
                }
            });
        }

        loop {
            let (socket, addr) = listener.accept().await?;
            let state = Arc::clone(&state);

            // Protected mode: refuse non-loopback clients when no auth is set.
            if protected_mode_reject(addr.ip()) {
                tracing::warn!("Protected mode: rejecting connection from {}", addr);
                let mut socket = socket;
                tokio::spawn(async move {
                    use tokio::io::AsyncWriteExt;
                    let _ = socket.write_all(PROTECTED_MODE_ERROR).await;
                    let _ = socket.shutdown().await;
                });
                continue;
            }

            let permit = match semaphore.clone().try_acquire_owned() {
                Ok(p) => p,
                Err(_) => {
                    tracing::warn!("Max clients reached, rejecting {}", addr);
                    continue;
                }
            };

            let client_id = state.next_client_id.fetch_add(1, Ordering::Relaxed);
            state.connections_total.fetch_add(1, Ordering::Relaxed);
            state.connected_clients.fetch_add(1, Ordering::Relaxed);

            tokio::spawn(async move {
                tracing::debug!("New connection from {} (client_id={})", addr, client_id);
                let local = connection::LocalEnd::of(&socket);
                let stream = connection::MaybeTls::Plain(socket);
                let mut conn = connection::Connection::new(
                    stream,
                    state.clone(),
                    client_id,
                    Some(addr),
                    local,
                );
                if let Err(e) = conn.handle().await {
                    tracing::debug!("Connection {} error: {}", addr, e);
                }
                state.connected_clients.fetch_sub(1, Ordering::Relaxed);
                drop(permit);
                tracing::debug!("Connection {} closed", addr);
            });
        }
    }
}

/// RESP error sent to a client rejected by protected mode.
const PROTECTED_MODE_ERROR: &[u8] =
    b"-DENIED rCache is running in protected mode because protected mode is enabled \
and no authentication is configured. Connect from the loopback interface, set a \
password (requirepass / ACL), or disable protected mode with '--protected-mode no'.\r\n";

/// Whether a peer should be refused under protected mode: it is enabled, no
/// authentication is configured, and the peer is not on the loopback interface.
fn protected_mode_reject(ip: std::net::IpAddr) -> bool {
    let rc = crate::runtime_config::get();
    rc.protected_mode()
        && rc.requirepass().is_none()
        && !crate::command::acl::any_password_required()
        && !ip.is_loopback()
}

/// Build a TLS acceptor from PEM cert and key files.
fn build_tls_acceptor(
    cert_path: &str,
    key_path: &str,
) -> Result<tokio_rustls::TlsAcceptor, Box<dyn std::error::Error>> {
    use rustls::pki_types::pem::PemObject;
    use rustls::pki_types::{CertificateDer, PrivateKeyDer};

    let certs: Vec<CertificateDer> = CertificateDer::pem_file_iter(cert_path)
        .map_err(|e| format!("Failed to open TLS cert file '{}': {}", cert_path, e))?
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| format!("Failed to parse TLS certs: {}", e))?;

    if certs.is_empty() {
        return Err("No certificates found in TLS cert file".into());
    }

    let key = PrivateKeyDer::from_pem_file(key_path)
        .map_err(|e| format!("Failed to load TLS key from '{}': {}", key_path, e))?;

    // Build a server config restricted to TLS 1.2 and 1.3. rustls 0.23's default
    // crypto provider already excludes weak ciphers; pinning protocol versions
    // guards against downgrade-style misconfiguration if defaults change.
    let config = rustls::ServerConfig::builder_with_protocol_versions(&[
        &rustls::version::TLS13,
        &rustls::version::TLS12,
    ])
    .with_no_client_auth()
    .with_single_cert(certs, key)
    .map_err(|e| format!("Failed to build TLS config: {}", e))?;

    Ok(tokio_rustls::TlsAcceptor::from(Arc::new(config)))
}
