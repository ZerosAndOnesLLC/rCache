mod acl_clients;
pub(crate) mod admission;
pub(crate) mod aof_log;
mod background_save;
pub(crate) mod blocking;
mod client_filter;
pub(crate) mod clients;
mod command_stats;
pub(crate) mod connection;
pub(crate) mod eventloop;
pub(crate) mod info;
mod latency_hist;
pub(crate) mod listener;
pub(crate) mod migrate;
pub(crate) mod monitor;
pub(crate) mod outbox;
pub(crate) mod pubsub;
mod resp3;
mod shutdown;
pub(crate) mod tracking;

use bytes::Bytes;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;
use tokio::net::TcpListener;
use tokio::sync::Mutex;

use crate::command::CommandRegistry;
use crate::config::Config;
use crate::persistence::aof::{AofWriter, FsyncMode};
use crate::scripting_engine::{FunctionLibrary, ScriptCache};
use crate::storage::ExpirationManager;
use crate::storage::Store;

pub use pubsub::PubSubManager;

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
    /// Latency distribution (INFO latencystats), while latency-tracking is on.
    pub histogram: latency_hist::Histogram,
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
    pub store: Arc<crate::storage::StoreLock>,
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
    pub latency_stats: command_stats::CommandStats,
    /// Named namespaces (multi-tenancy).
    pub namespaces: Mutex<HashMap<String, Store>>,
    /// Per-IP AUTH failure tracking for brute-force backoff that survives
    /// reconnects: maps a peer IP to (consecutive failures, last-failure time).
    pub auth_failures: Mutex<HashMap<std::net::IpAddr, (u32, Instant)>>,
    /// Client-side caching state (CLIENT TRACKING). Synchronous and never
    /// held across an await; when both are needed, the store lock is taken
    /// first.
    tracking: std::sync::Mutex<tracking::TrackingState>,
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
    /// A pause was set and not lifted (it may have expired): `pause` must
    /// be looked at. Every command checks this.
    pause_set: std::sync::atomic::AtomicBool,
    pause_notify: tokio::sync::Notify,
    /// Random 40-hex-digit server run id (INFO run_id).
    pub run_id: String,
}

impl SharedState {
    /// Lock the pub/sub registry (briefly; never across an await).
    pub fn pubsub(&self) -> std::sync::MutexGuard<'_, PubSubManager> {
        self.pubsub.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Lock the client-side caching state (briefly; never across an await).
    pub fn tracking(&self) -> std::sync::MutexGuard<'_, tracking::TrackingState> {
        self.tracking.lock().unwrap_or_else(|e| e.into_inner())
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
            self.pause_set.store(true, Ordering::SeqCst);
            crate::storage::pause::pause_expiry_until(crate::storage::clock::instant_to_unix_ms(
                merged.0,
            ));
        }
    }

    pub fn unpause(&self) {
        if let Ok(mut p) = self.pause.lock() {
            *p = None;
            self.pause_set.store(false, Ordering::SeqCst);
        }
        crate::storage::pause::resume_expiry();
        self.pause_notify.notify_waiters();
    }

    /// The active pause, if any: (deadline, pauses all commands).
    pub fn active_pause(&self) -> Option<(Instant, bool)> {
        if !self.pause_set.load(Ordering::SeqCst) {
            return None;
        }
        let p = self.pause.lock().ok()?;
        p.filter(|(until, _)| *until > Instant::now())
    }

    pub async fn pause_changed(&self) {
        self.pause_notify.notified().await;
    }

    /// CONFIG RESETSTAT: reset INFO statistics (not the slowlog).
    pub async fn reset_stats(&self) {
        self.latency_stats.clear();
        if let Ok(mut e) = self.error_stats.lock() {
            e.clear();
        }
        self.total_error_replies.store(0, Ordering::Relaxed);
        self.commands_processed.store(0, Ordering::Relaxed);
        self.connections_total.store(0, Ordering::Relaxed);
        crate::command::acl::reset_counts();
        for counter in [
            &admission::REJECTED,
            &admission::REJECTED_PRIORITY,
            &clients::NET_INPUT_BYTES,
            &clients::NET_OUTPUT_BYTES,
            &clients::EVICTED_CLIENTS,
            &clients::OBUF_DISCONNECTIONS,
            &clients::QBUF_LIMIT_DISCONNECTIONS,
        ] {
            counter.store(0, Ordering::Relaxed);
        }
        eventloop::reset();
        crate::scripting_engine::eval::reset_stats();
        self.store.lock().await.reset_stats();
    }

    /// Count an error reply under its prefix (`ERR`, `WRONGTYPE`, ...).
    pub fn record_error(&self, msg: &str) {
        self.record_error_from(msg, false);
    }

    /// Count an error reply; `custom` marks an error a script made up
    /// (`server.error_reply`), whose codes are arbitrary: once 128 codes are
    /// tracked, new custom ones are counted as `ERRORSTATS_OVERFLOW` so the
    /// table can't grow without bound (as in Valkey).
    pub fn record_error_from(&self, msg: &str, custom: bool) {
        const ERRORSTATS_LIMIT: usize = 128;
        self.total_error_replies.fetch_add(1, Ordering::Relaxed);
        // The code is the first word (at most 32 bytes), else ERR.
        let head = &msg[..msg.len().min(32)];
        let prefix = head.split_once(' ').map_or("ERR", |(code, _)| code);
        if let Ok(mut stats) = self.error_stats.lock() {
            let key = if custom && stats.len() >= ERRORSTATS_LIMIT && !stats.contains_key(prefix) {
                "ERRORSTATS_OVERFLOW"
            } else {
                prefix
            };
            match stats.get_mut(key) {
                Some(n) => *n += 1,
                None => {
                    stats.insert(key.to_string(), 1);
                }
            }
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
        let listeners = listener::bind_all(&self.config.bind, self.config.port)?;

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

        // Expired/evicted keys are propagated to the AOF as DELs.
        let aof_active = aof_writer.is_some();
        let mut store = self.store;
        store.set_log_removals(aof_active);
        let pubsub = Arc::new(std::sync::Mutex::new(PubSubManager::new()));
        let for_handlers = Arc::clone(&pubsub);
        store.set_publisher(Arc::new(
            move |channel: &Bytes, message: &Bytes, shard: bool| {
                let mut pubsub = for_handlers.lock().unwrap_or_else(|e| e.into_inner());
                if shard {
                    pubsub.spublish(channel, message)
                } else {
                    pubsub.publish(channel, message)
                }
            },
        ));

        let state = Arc::new(SharedState {
            store: Arc::new(crate::storage::StoreLock::new(store)),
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
            latency_stats: command_stats::CommandStats::default(),
            namespaces: Mutex::new(HashMap::new()),
            tracking: std::sync::Mutex::new(tracking::TrackingState::default()),
            monitors: monitor::MonitorRegistry::default(),
            blocking: blocking::BlockingRegistry::default(),
            clients: clients::ClientRegistry::default(),
            error_stats: std::sync::Mutex::new(HashMap::new()),
            total_error_replies: AtomicU64::new(0),
            pause: std::sync::Mutex::new(None),
            pause_set: std::sync::atomic::AtomicBool::new(false),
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

        // ACL changes (DELUSER, LOAD, revoked channels) disconnect clients.
        let control: std::sync::Weak<dyn crate::command::acl::ClientControl> =
            Arc::downgrade(&state) as _;
        crate::command::acl::register_client_control(control);

        // BGSAVE writes its snapshot from a background task.
        background_save::install(&state);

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
                // maxmemory-scripts lowered (or maxmemory changed) at runtime.
                crate::scripting_engine::eval::evict_over_memory_limit();
                let mut store = expire_state.store.lock().await;
                let tick = Instant::now();
                manager.run_cycle(&mut store);
                // Evict in the background too, so memory goes back under
                // maxmemory without waiting for a command (e.g. after a
                // CLIENT PAUSE, during which nothing is evicted).
                let rc = crate::runtime_config::get();
                if rc.maxmemory() > 0 && expire_state.active_pause().is_none() {
                    let _ = store.check_memory_limit(
                        rc.maxmemory(),
                        rc.maxmemory_policy_name(),
                        rc.maxmemory_samples(),
                        rc.lfu_log_factor(),
                        rc.lfu_decay_time(),
                    );
                }
                crate::notification::flush(&expire_state, &mut store).await;
                tracking::process(&expire_state, &mut store, None);
                if expire_state.aof_active {
                    let removed = aof_log::drain_removed(&mut store);
                    aof_log::append(&expire_state, &removed, false).await;
                }
                eventloop::cron(tick);
            }
        });

        // SIGTERM / SIGINT shut down gracefully (shutdown-on-sigterm/-sigint).
        #[cfg(unix)]
        tokio::spawn(shutdown::handle_signals(Arc::clone(&state)));

        // Clients cron: memory accounting / eviction and soft output-buffer
        // limits of clients whose output is stuck.
        let cron_state = Arc::clone(&state);
        tokio::spawn(async move {
            let mut tick = tokio::time::interval(std::time::Duration::from_millis(100));
            loop {
                tick.tick().await;
                let start = Instant::now();
                cron_state.clients.cron();
                eventloop::cron(start);
                eventloop::sample(
                    cron_state.commands_processed.load(Ordering::Relaxed),
                    clients::NET_INPUT_BYTES.load(Ordering::Relaxed),
                    clients::NET_OUTPUT_BYTES.load(Ordering::Relaxed),
                );
            }
        });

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
            tokio::spawn(async move {
                loop {
                    let (socket, addr) = match tls_listener.accept().await {
                        Ok(v) => v,
                        Err(e) => {
                            tracing::error!("TLS accept error: {}", e);
                            continue;
                        }
                    };
                    // Replies go out immediately (no Nagle delay), as in Valkey.
                    let _ = socket.set_nodelay(true);
                    let local = connection::LocalEnd::of(&socket);

                    let state = Arc::clone(&tls_state);

                    // Protected mode: refuse non-loopback clients when no auth is set.
                    if protected_mode_reject(addr.ip()) {
                        tracing::warn!("Protected mode: rejecting TLS connection from {}", addr);
                        continue;
                    }

                    // Refused before the handshake: the client just sees
                    // the connection drop (as with Valkey over TLS).
                    let Some(slot) = admission::admit(&state, addr.ip()) else {
                        tracing::warn!("Max clients reached, rejecting TLS {}", addr);
                        continue;
                    };

                    let acceptor = tls_acceptor.clone();
                    let client_id = state.next_client_id.fetch_add(1, Ordering::Relaxed);
                    state.connections_total.fetch_add(1, Ordering::Relaxed);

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
                                conn.set_priority(slot.priority);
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
                        drop(slot);
                        tracing::debug!("TLS connection {} closed", addr);
                    });
                }
            });
        }

        // Client listeners; CONFIG SET port/bind replaces them at runtime.
        let listeners = listener::Listeners::start(&state, listeners)?;
        crate::runtime_config::set_listen_hook(Box::new(move |bind: &str, port: u16| {
            listeners.rebind(bind, port).map_err(|e| {
                tracing::warn!("CONFIG SET could not listen on {}:{}: {}", bind, port, e);
            })
        }));
        std::future::pending::<()>().await;
        Ok(())
    }
}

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
