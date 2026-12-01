use bytes::{Bytes, BytesMut};
use std::collections::HashSet;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::task::{Context, Poll};
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf};
use tokio::net::TcpStream;
use tokio::sync::mpsc;

use super::SharedState;
use super::pubsub::SubKind;
use super::tracking::{TrackingOptions, TrackingPush};
use crate::command::CommandContext;
use crate::protocol::RespValue;

/// Maximum size of a connection's unprocessed query buffer. A single bulk
/// argument may be up to 512 MB (the parser's `MAX_BULK_LEN`), so this ceiling
/// sits above that to allow one max-size argument while still bounding an
/// attacker who streams a partial/incomplete frame forever. Mirrors Redis's
/// client query-buffer cap.
const MAX_QUERY_BUFFER: usize = 1024 * 1024 * 1024;

/// Idle read timeout. When it fires, a connection that is mid-command (has a
/// partial request buffered) or not yet authenticated is dropped — the
/// slow-loris shapes. A fully idle, authenticated client with an empty buffer
/// (a normal pooled connection) is left alone.
const READ_IDLE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);
/// Query buffer: initial/basic size and the size above which it is shrunk
/// back once drained (Redis PROTO_IOBUF_LEN / PROTO_RESIZE_THRESHOLD).
const QUERY_BUF_BASE: usize = 16 * 1024;
const QUERY_BUF_RESIZE_THRESHOLD: usize = 32 * 1024;
/// An empty query buffer is released after this much idle time.
const QUERY_BUF_IDLE_RELEASE: std::time::Duration = std::time::Duration::from_secs(2);
/// Shortest wait between two idle checks of a connection.
const IDLE_CHECK_MIN: std::time::Duration = std::time::Duration::from_millis(100);
/// Replies of pipelined commands are batched and written together (like
/// Valkey's per-event-loop write); a batch is written early once it holds
/// this much.
const OUT_FLUSH_THRESHOLD: usize = 1024 * 1024;
/// Replies at least this big are kept as their own chunk instead of being
/// copied into the batch.
const OUT_CHUNK_MIN: usize = 16 * 1024;
/// Commands a pipeline batch runs under one store-lock acquisition before
/// letting other clients in.
const BATCH_MAX_COMMANDS: u32 = 256;
/// Memory accounted per watched key or subscription besides its name.
const CLIENT_ENTRY_OVERHEAD: usize = 64;

/// A stream that may or may not be TLS-wrapped.
pub enum MaybeTls {
    Plain(TcpStream),
    Tls(Box<tokio_rustls::server::TlsStream<TcpStream>>),
}

impl AsyncRead for MaybeTls {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        match self.get_mut() {
            MaybeTls::Plain(s) => Pin::new(s).poll_read(cx, buf),
            MaybeTls::Tls(s) => Pin::new(s).poll_read(cx, buf),
        }
    }
}

impl AsyncWrite for MaybeTls {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        match self.get_mut() {
            MaybeTls::Plain(s) => Pin::new(s).poll_write(cx, buf),
            MaybeTls::Tls(s) => Pin::new(s).poll_write(cx, buf),
        }
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        match self.get_mut() {
            MaybeTls::Plain(s) => Pin::new(s).poll_flush(cx),
            MaybeTls::Tls(s) => Pin::new(s).poll_flush(cx),
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        match self.get_mut() {
            MaybeTls::Plain(s) => Pin::new(s).poll_shutdown(cx),
            MaybeTls::Tls(s) => Pin::new(s).poll_shutdown(cx),
        }
    }
}

pub struct Connection {
    stream: MaybeTls,
    state: Arc<SharedState>,
    client_id: u64,
    db_index: usize,
    authenticated: bool,
    /// Authenticated at some point (Valkey's ever_authenticated): until
    /// then, replies are limited to UNAUTHENTICATED_REPLY_LIMIT bytes.
    ever_authenticated: bool,
    auth_username: String,
    /// The ACL definition of `auth_username`, refreshed when users change.
    acl_user: crate::command::acl::UserHandle,
    buffer: BytesMut,
    // RESP protocol version (2 or 3)
    resp_version: u8,
    // Pub/Sub state
    subscribed_channels: HashSet<Bytes>,
    subscribed_patterns: HashSet<Bytes>,
    /// Shard channels (SSUBSCRIBE); counted separately from the others.
    subscribed_shard: HashSet<Bytes>,
    pubsub_rx: Option<mpsc::UnboundedReceiver<RespValue>>,
    pubsub_tx: Option<super::outbox::Outbox>,
    // Transaction state
    in_multi: bool,
    tx_queue: Vec<Vec<Bytes>>,
    /// Bytes of the queued commands' arguments (CLIENT LIST multi-mem).
    tx_mem: usize,
    /// Memory of the watched keys and of the subscriptions.
    watch_mem: usize,
    sub_mem: usize,
    /// The database queued commands will run in, following queued SELECTs
    /// (Valkey's transaction_db_id): database permissions are checked
    /// against it at queue time.
    tx_db: usize,
    tx_error: bool,
    /// WATCHed (db, key)s and their versions when first watched.
    watch_keys: std::collections::HashMap<(usize, Bytes), Option<u64>>,
    /// Keeps key versions recorded while this client watches keys.
    version_tracking: Option<crate::storage::VersionTracking>,
    // Client-side caching: options while tracking is on, the CLIENT CACHING
    // flag for the next command or transaction, and the message channel
    // (also used by clients redirecting to this one).
    tracking: Option<TrackingOptions>,
    tracking_caching: bool,
    tracking_tx: mpsc::UnboundedSender<TrackingPush>,
    tracking_rx: mpsc::UnboundedReceiver<TrackingPush>,
    // Tracking messages for this client produced by its own command, written
    // before (eviction ahead of the command) and after the reply.
    pushes_before: Vec<RespValue>,
    pushes_after: Vec<RespValue>,
    // Multi-tenancy namespace
    namespace: Option<String>,
    // Peer IP, used for per-IP AUTH brute-force backoff that survives reconnects.
    peer_ip: Option<std::net::IpAddr>,
    // "ip:port" shown in MONITOR output.
    peer_addr: String,
    // MONITOR mode: command lines arrive on the pubsub channel.
    monitoring: bool,
    // AOF offset just past this client's last logged write (for WAITAOF).
    last_aof_offset: u64,
    // Set by QUIT (and CLIENT KILL of this client): close after the reply.
    close_after_reply: bool,
    // This client's entry in the shared client registry.
    handle: Arc<super::clients::ClientHandle>,
    // CLIENT REPLY ON|OFF|SKIP.
    reply_mode: ReplyMode,
    // Suppress the reply of the command being processed (CLIENT REPLY OFF/SKIP).
    suppress_reply: bool,
    /// The current command was refused before running (rejected_calls).
    rejected: bool,
    /// The current command does not exist (no INFO commandstats entry).
    unknown_cmd: bool,
    /// The current command was queued in a transaction.
    queued_cmd: bool,
    /// Commands EXEC ran: (full name, µs, failed), for INFO commandstats.
    exec_stats: Vec<(String, u64, bool)>,
    /// Statistics from commands the current command's scripts ran.
    script_stats: Vec<(
        crate::scripting_engine::stats::ScriptStats,
        std::collections::HashMap<String, u64>,
    )>,
    // Execution time of the last run of the current command, excluding time
    // spent blocked (set by run_command).
    last_exec_us: Option<u64>,
    // The query buffer was trimmed while idle; skip bulk pre-sizing until
    // more data is read.
    qbuf_trimmed: bool,
    /// The query buffer held an incomplete command since it was last
    /// released (it is reported in CLIENT LIST until then).
    qbuf_private: bool,
    /// Replies not yet written: large ones as their own chunks, small ones
    /// gathered in `out_tail`; `out_len` bytes in all.
    out_chunks: Vec<Bytes>,
    out_tail: BytesMut,
    out_len: usize,
    /// The store lock, kept between the commands of a pipeline batch so
    /// they run under one acquisition (like Valkey running a client's whole
    /// query buffer in one go). Released when the batch ends, before any
    /// wait, and before commands handled outside the registry.
    held_store: Option<crate::storage::OwnedStoreGuard>,
    /// The command running may keep the store lock for the next one.
    keep_store: bool,
    /// Commands run under `held_store` so far.
    held_cmds: u32,
    /// The arguments run_command executed, handed back so the caller
    /// needs no copy of them (command log).
    returned_args: Option<Vec<Bytes>>,
    /// The CLIENT LIST `cmd` label last published, when static.
    published_label: Option<&'static str>,
    /// The registry entry was synced at least once.
    handle_synced: bool,
}

/// CLIENT REPLY state.
#[derive(Clone, Copy, PartialEq, Eq)]
enum ReplyMode {
    On,
    Off,
    /// Suppress the next reply only.
    Skip,
}

/// Commands a CLIENT PAUSE WRITE holds back: writes and anything that may
/// propagate (PUBLISH, PFCOUNT, scripts not flagged `no-writes`).
/// Output a client that never authenticated may have pending (Valkey's
/// REPLY_BUFFER_SIZE_UNAUTHENTICATED_CLIENT).
const UNAUTHENTICATED_REPLY_LIMIT: usize = 1024;
/// Size Valkey accounts for a reply placed in its reply list.
const REPLY_LIST_BLOCK: usize = 16 * 1024;
/// DEBUG CLIENT-ENFORCE-REPLY-LIST: account every reply as a reply-list
/// block, as Valkey does when it forces replies into the list.
static ENFORCE_REPLY_LIST: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

pub(crate) fn set_enforce_reply_list(on: bool) {
    ENFORCE_REPLY_LIST.store(on, Ordering::Relaxed);
}

fn pausable_on_write_pause(cmd: &str, args: &[Bytes]) -> bool {
    match cmd {
        "PFCOUNT" | "PUBLISH" | "SPUBLISH" => true,
        "EVAL" => !script_is_read_only(args.get(1).map(|b| &b[..]).unwrap_or_default()),
        "EVALSHA" => args
            .get(1)
            .and_then(|sha| {
                crate::scripting_engine::eval::cached_script_read_only(&String::from_utf8_lossy(
                    sha,
                ))
            })
            .is_none_or(|read_only| !read_only),
        "FCALL" => args
            .get(1)
            .and_then(|f| {
                crate::scripting_engine::functions::function_read_only(&String::from_utf8_lossy(f))
            })
            .is_none_or(|read_only| !read_only),
        "EVAL_RO" | "EVALSHA_RO" | "FCALL_RO" => false,
        _ => crate::persistence::propagate::is_write_command(cmd),
    }
}

/// For a partially received command whose last bulk header (`$N\r\n`)
/// announces more data than is buffered, the number of bytes still missing.
fn pending_bulk_bytes(buf: &[u8]) -> Option<usize> {
    const MAX_PREALLOC: usize = 512 * 1024 * 1024;
    let header_start = buf.iter().rposition(|&b| b == b'$')?;
    let rest = &buf[header_start + 1..];
    let line_end = rest.windows(2).position(|w| w == b"\r\n")?;
    let len: usize = std::str::from_utf8(&rest[..line_end]).ok()?.parse().ok()?;
    let have = rest.len() - (line_end + 2);
    (len <= MAX_PREALLOC && have < len + 2).then(|| len + 2 - have)
}

/// A script whose `#!lua` shebang declares `flags=no-writes`.
fn script_is_read_only(body: &[u8]) -> bool {
    let first_line = body.split(|&b| b == b'\n').next().unwrap_or_default();
    first_line.starts_with(b"#!")
        && String::from_utf8_lossy(first_line)
            .split_whitespace()
            .any(|tok| {
                tok.strip_prefix("flags=")
                    .is_some_and(|f| f.split(',').any(|x| x == "no-writes"))
            })
}

const INVALID_CLIENT_NAME: &str =
    "ERR Client names cannot contain spaces, newlines or special characters.";

/// Redis allows printable ASCII without spaces in client names and library info.
fn valid_client_name(name: &str) -> bool {
    name.bytes().all(|b| (b'!'..=b'~').contains(&b))
}

/// The command name as Valkey shows it in CLIENT LIST `cmd=` and INFO
/// commandstats: lowercase, with the subcommand for container commands
/// (`client|list`).
fn command_label(args: &[Bytes]) -> String {
    crate::command::command_info::full_name(args)
}

/// Local socket address and descriptor of an accepted connection, for
/// CLIENT LIST (`laddr`, `fd`).
pub struct LocalEnd {
    addr: String,
    fd: i64,
}

impl LocalEnd {
    pub fn of(socket: &TcpStream) -> Self {
        Self {
            addr: socket
                .local_addr()
                .map(|a| a.to_string())
                .unwrap_or_default(),
            fd: raw_fd(socket),
        }
    }
}

#[cfg(unix)]
fn raw_fd(socket: &TcpStream) -> i64 {
    use std::os::fd::AsRawFd;
    socket.as_raw_fd() as i64
}

#[cfg(not(unix))]
fn raw_fd(_socket: &TcpStream) -> i64 {
    -1
}

impl Drop for Connection {
    fn drop(&mut self) {
        // Also covers connections ending on an I/O error.
        if self.tracking.is_some() {
            self.state.tracking().disable(self.client_id);
        }
        self.state.clients.unregister(self.client_id);
    }
}

impl Connection {
    pub fn new(
        stream: MaybeTls,
        state: Arc<SharedState>,
        client_id: u64,
        peer_addr: Option<std::net::SocketAddr>,
        local: LocalEnd,
    ) -> Self {
        // Like Redis, a new client is authenticated as the default user when
        // that user is enabled and needs no password.
        let authenticated = crate::command::acl::default_user_open();
        let (tracking_tx, tracking_rx) = mpsc::unbounded_channel();
        let handle = Arc::new(
            super::clients::ClientHandle::new(
                client_id,
                peer_addr.map(|a| a.to_string()).unwrap_or_default(),
                local.addr,
                local.fd,
            )
            .with_push_sender(tracking_tx.clone()),
        );
        state.clients.register(Arc::clone(&handle));
        let (tx, rx) = mpsc::unbounded_channel();
        let tx = super::outbox::Outbox::new(tx, Some(Arc::clone(&handle)));
        Self {
            stream,
            state,
            client_id,
            db_index: 0,
            authenticated,
            auth_username: "default".to_string(),
            acl_user: crate::command::acl::UserHandle::new("default"),
            buffer: BytesMut::with_capacity(QUERY_BUF_BASE),
            resp_version: 2,
            subscribed_channels: HashSet::new(),
            subscribed_patterns: HashSet::new(),
            subscribed_shard: HashSet::new(),
            pubsub_rx: Some(rx),
            pubsub_tx: Some(tx),
            in_multi: false,
            tx_queue: Vec::new(),
            tx_mem: 0,
            watch_mem: 0,
            sub_mem: 0,
            tx_db: 0,
            tx_error: false,
            watch_keys: std::collections::HashMap::new(),
            version_tracking: None,
            tracking: None,
            tracking_caching: false,
            tracking_tx,
            tracking_rx,
            pushes_before: Vec::new(),
            pushes_after: Vec::new(),
            namespace: None,
            peer_ip: peer_addr.map(|a| a.ip()),
            peer_addr: peer_addr.map(|a| a.to_string()).unwrap_or_default(),
            monitoring: false,
            last_aof_offset: 0,
            close_after_reply: false,
            ever_authenticated: authenticated,
            handle,
            reply_mode: ReplyMode::On,
            suppress_reply: false,
            rejected: false,
            unknown_cmd: false,
            queued_cmd: false,
            exec_stats: Vec::new(),
            script_stats: Vec::new(),
            last_exec_us: None,
            qbuf_trimmed: false,
            qbuf_private: false,
            out_chunks: Vec::new(),
            out_tail: BytesMut::new(),
            out_len: 0,
            held_store: None,
            keep_store: false,
            held_cmds: 0,
            returned_args: None,
            published_label: None,
            handle_synced: false,
        }
    }

    /// Mark the client as admitted from a priority subnet (CLIENT LIST `H`).
    pub fn set_priority(&self, priority: bool) {
        self.handle
            .set_flag(super::clients::flag::PRIORITY, priority);
    }

    pub async fn handle(&mut self) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        // One timer for the idle checks (query buffer release, idle
        // timeout), re-armed only when it fires: arming timers around every
        // read cost more than the read itself (the timer wheel is shared).
        // Idle time is measured on the cron-refreshed clock from
        // `idle_since` (the last read, or the last idle check that acted).
        let mut idle_timer = Box::pin(tokio::time::sleep(QUERY_BUF_IDLE_RELEASE));
        let mut idle_since = crate::storage::clock::lru_clock_ms();
        loop {
            let in_pubsub = self.monitoring || self.in_pubsub_mode();

            if in_pubsub {
                // In pub/sub mode: select between incoming commands and pub/sub messages
                let mut pubsub_rx = self.pubsub_rx.take().unwrap();

                tokio::select! {
                    _ = self.handle.killed() => {
                        self.pubsub_rx = Some(pubsub_rx);
                        self.cleanup_pubsub().await;
                        return Ok(());
                    }
                    result = self.stream.read_buf(&mut self.buffer) => {
                        self.pubsub_rx = Some(pubsub_rx);
                        let n = result?;
                        if n == 0 {
                            self.cleanup_pubsub().await;
                            return Ok(());
                        }
                        self.count_input(n);
                        if self.query_buffer_too_big().await {
                            self.cleanup_pubsub().await;
                            return Ok(());
                        }
                        if !self.process_buffered().await? {
                            self.cleanup_pubsub().await;
                            return Ok(());
                        }
                    }
                    Some(push) = self.tracking_rx.recv() => {
                        self.pubsub_rx = Some(pubsub_rx);
                        self.write_tracking_push(push).await?;
                    }
                    Some(msg) = pubsub_rx.recv() => {
                        self.pubsub_rx = Some(pubsub_rx);
                        self.handle.obuf_sub(msg.size_hint());
                        let msg = if self.resp_version == 3 {
                            // Convert pub/sub Array messages to Push type
                            match msg {
                                RespValue::Array(items) => RespValue::Push(items),
                                other => other,
                            }
                        } else {
                            msg
                        };
                        if !self.write_out(&msg.serialize()).await? {
                            self.cleanup_pubsub().await;
                            return Ok(());
                        }
                    }
                }
            } else {
                // Normal mode: process commands from buffer first
                if !self.process_buffered().await? {
                    self.cleanup_pubsub().await;
                    return Ok(());
                }

                // A command just processed (e.g. SUBSCRIBE) may have put us into
                // pub/sub mode. Re-enter the loop so the next iteration waits on
                // the pub/sub channel via select!, rather than blocking on the
                // socket read below — otherwise a published message sits unread
                // in pubsub_rx until the client happens to send more data.
                if self.monitoring || self.in_pubsub_mode() {
                    continue;
                }

                // Read more data from the socket, bounded by an idle timeout.
                // An incomplete command keeps the buffer as the client's own.
                if !self.buffer.is_empty() {
                    self.qbuf_private = true;
                }
                self.manage_query_buffer();
                self.report_query_buffer();
                let can_release = (self.buffer.is_empty() && self.buffer.capacity() > 0)
                    || self.buffer.capacity() - self.buffer.len() > QUERY_BUF_BASE;
                let read = tokio::select! {
                    r = self.stream.read_buf(&mut self.buffer) => r,
                    _ = self.handle.killed() => {
                        // CLIENT KILL from another connection.
                        self.cleanup_pubsub().await;
                        return Ok(());
                    }
                    // Client-side caching message (invalidation, possibly
                    // redirected here by another client).
                    Some(push) = self.tracking_rx.recv() => {
                        self.write_tracking_push(push).await?;
                        idle_since = crate::storage::clock::lru_clock_ms();
                        continue;
                    }
                    _ = &mut idle_timer => {
                        let idle = Duration::from_millis(
                            (crate::storage::clock::lru_clock_ms() - idle_since).max(0) as u64,
                        );
                        if can_release && idle >= QUERY_BUF_IDLE_RELEASE {
                            // Idle with an empty buffer: release it (like
                            // Redis's clientsCron), then keep waiting.
                            idle_timer.as_mut().reset(tokio::time::Instant::now() + QUERY_BUF_IDLE_RELEASE);
                            if super::clients::CRON_PAUSED.load(Ordering::Relaxed) {
                                // DEBUG PAUSE-CRON: try again later.
                                continue;
                            }
                            idle_since = crate::storage::clock::lru_clock_ms();
                            if self.buffer.is_empty() {
                                self.buffer = BytesMut::new();
                                self.qbuf_private = false;
                            } else {
                                // Partial command: keep only what is buffered.
                                let mut trimmed = BytesMut::with_capacity(self.buffer.len());
                                trimmed.extend_from_slice(&self.buffer);
                                self.buffer = trimmed;
                                // Don't pre-size again until more data arrives.
                                self.qbuf_trimmed = true;
                            }
                            self.report_query_buffer();
                            continue;
                        }
                        if idle >= READ_IDLE_TIMEOUT {
                            // Idle timeout: reap slow/partial or pre-auth
                            // connections, but let an authenticated client
                            // with no pending data keep its connection open.
                            if self.buffer.is_empty() && self.authenticated {
                                idle_since = crate::storage::clock::lru_clock_ms();
                                idle_timer.as_mut().reset(tokio::time::Instant::now() + QUERY_BUF_IDLE_RELEASE);
                                continue;
                            }
                            self.cleanup_pubsub().await;
                            return Ok(());
                        }
                        // Not idle long enough yet: check again when the
                        // next limit could be reached.
                        let next = if can_release { QUERY_BUF_IDLE_RELEASE } else { READ_IDLE_TIMEOUT };
                        let wait = next.saturating_sub(idle).max(IDLE_CHECK_MIN);
                        idle_timer.as_mut().reset(tokio::time::Instant::now() + wait);
                        continue;
                    }
                };
                self.qbuf_trimmed = false;
                idle_since = crate::storage::clock::lru_clock_ms();
                let n = read?;
                if n == 0 {
                    self.cleanup_pubsub().await;
                    return Ok(());
                }
                self.count_input(n);
                if self.query_buffer_too_big().await {
                    self.cleanup_pubsub().await;
                    return Ok(());
                }
            }
        }
    }

    /// Count bytes read from the client (CLIENT LIST tot-net-in, INFO).
    fn count_input(&self, n: usize) {
        self.handle.net_in.fetch_add(n as u64, Ordering::Relaxed);
        super::clients::NET_INPUT_BYTES.fetch_add(n as u64, Ordering::Relaxed);
    }

    /// The query buffer is over client-query-buffer-limit: the client is
    /// told and must be closed (Valkey's "closing client that reached max
    /// query buffer length").
    async fn query_buffer_too_big(&mut self) -> bool {
        let limit = crate::runtime_config::get()
            .client_query_buffer_limit()
            .min(MAX_QUERY_BUFFER);
        if self.buffer.len() <= limit {
            return false;
        }
        tracing::warn!(
            "Closing client id={} addr={} that reached max query buffer length (qbuf={})",
            self.client_id,
            self.peer_addr,
            self.buffer.len()
        );
        super::clients::QBUF_LIMIT_DISCONNECTIONS.fetch_add(1, Ordering::Relaxed);
        let err = RespValue::error("ERR Protocol error: unbalanced/too-large query buffer");
        let _ = self.stream.write_all(&err.serialize()).await;
        true
    }

    /// Run every complete command in the query buffer, batching their
    /// replies, then write them. `Ok(false)`: the connection must close
    /// (QUIT, CLIENT KILL, output-buffer limit).
    async fn process_buffered(&mut self) -> Result<bool, Box<dyn std::error::Error + Send + Sync>> {
        let start = std::time::Instant::now();
        let mut commands = 0;
        let result = self.process_batch(&mut commands).await;
        if commands > 0 {
            super::eventloop::batch(start, commands);
        }
        result
    }

    async fn process_batch(
        &mut self,
        commands: &mut u64,
    ) -> Result<bool, Box<dyn std::error::Error + Send + Sync>> {
        while self.try_process_command().await? {
            *commands += 1;
            if self.held_store.is_some() {
                self.held_cmds += 1;
                if self.held_cmds >= BATCH_MAX_COMMANDS || self.buffer.is_empty() {
                    self.release_store();
                }
            }
            if self.handle.is_killed() {
                // Killed for its output-buffer limit: nothing more is
                // written. Otherwise (CLIENT KILL, ACL DELUSER of its user)
                // the replies so far still go out, as in Valkey.
                if !self.handle.output_dropped() {
                    let _ = self.flush_out().await;
                }
                return Ok(false);
            }
            if self.close_after_reply {
                self.flush_out().await?;
                return Ok(false);
            }
            if self.out_len >= OUT_FLUSH_THRESHOLD && !self.flush_out().await? {
                return Ok(false);
            }
        }
        self.release_store();
        Ok(self.flush_out().await?)
    }

    /// Let other clients use the store (end of a pipeline batch).
    fn release_store(&mut self) {
        self.held_store = None;
        self.held_cmds = 0;
    }

    /// The store: the lock kept from the previous command of the batch, or
    /// a fresh acquisition.
    async fn lock_store(&mut self) -> crate::storage::OwnedStoreGuard {
        match self.held_store.take() {
            Some(guard) => guard,
            None => self.state.store.lock_owned().await,
        }
    }

    /// Add output to the pending batch.
    fn out_push(&mut self, data: Bytes) {
        self.out_len += data.len();
        if data.len() >= OUT_CHUNK_MIN {
            if !self.out_tail.is_empty() {
                self.out_chunks.push(self.out_tail.split().freeze());
            }
            self.out_chunks.push(data);
        } else {
            self.out_tail.extend_from_slice(&data);
        }
    }

    /// Queue the tracking messages produced for this client ahead of the
    /// command (evictions), then the reply, serialized straight into the
    /// pending output. Returns the output size before this command and the
    /// reply's position and length in `out_tail` (see `finish_reply`).
    fn queue_reply(&mut self, reply: Option<&RespValue>) -> (usize, usize, usize) {
        let before = self.out_len;
        for push in std::mem::take(&mut self.pushes_before) {
            self.out_push(push.serialize());
        }
        let mark = self.out_tail.len();
        if let Some(reply) = reply {
            reply.write_to(&mut self.out_tail);
        }
        let len = self.out_tail.len() - mark;
        self.out_len += len;
        (before, mark, len)
    }

    /// Drop a reply queued by `queue_reply` (a client refused output).
    fn unqueue_reply(&mut self, mark: usize, len: usize) {
        self.out_tail.truncate(mark);
        self.out_len -= len;
    }

    /// Queue the tracking messages produced after the command, and count
    /// the command's output against the client's output-buffer limit.
    fn finish_reply(&mut self, before: usize) {
        for push in std::mem::take(&mut self.pushes_after) {
            self.out_push(push.serialize());
        }
        let added = self.out_len - before;
        if added > 0 {
            self.handle.obuf_add(added);
        }
    }

    /// Write the pending batch. `Ok(false)` when the client was killed
    /// while the write was stuck.
    async fn flush_out(&mut self) -> std::io::Result<bool> {
        // Never wait on the socket while holding the store.
        self.release_store();
        if self.out_len == 0 {
            return Ok(true);
        }
        if !self.out_tail.is_empty() {
            self.out_chunks.push(self.out_tail.split().freeze());
        }
        let chunks = std::mem::take(&mut self.out_chunks);
        let total = std::mem::replace(&mut self.out_len, 0);
        for chunk in chunks {
            if !self.write_raw(&chunk).await? {
                return Ok(false);
            }
        }
        self.handle.obuf_sub(total);
        Ok(true)
    }

    /// Write `data` now (after any pending batch). `Ok(false)` when the
    /// client was killed while the write was stuck.
    async fn write_out(&mut self, data: &[u8]) -> std::io::Result<bool> {
        if !self.flush_out().await? {
            return Ok(false);
        }
        self.write_raw(data).await
    }

    /// Write to the socket, giving up if the client is killed meanwhile (a
    /// client that doesn't read must not hold its connection open).
    async fn write_raw(&mut self, data: &[u8]) -> std::io::Result<bool> {
        let handle = Arc::clone(&self.handle);
        tokio::select! {
            // A write that can complete goes out even to a killed client
            // (e.g. its last reply); one stuck on a full socket is abandoned.
            biased;
            r = self.stream.write_all(data) => {
                r?;
                handle.net_out.fetch_add(data.len() as u64, Ordering::Relaxed);
                super::clients::NET_OUTPUT_BYTES.fetch_add(data.len() as u64, Ordering::Relaxed);
                Ok(true)
            }
            _ = handle.killed() => Ok(false),
        }
    }

    async fn cleanup_pubsub(&mut self) {
        if self.monitoring {
            self.state.monitors.remove(self.client_id);
        }
        self.state.pubsub().remove_client(self.client_id);
        self.disable_tracking();
        // No longer a redirect target: clients redirecting here learn the
        // redirect is broken at their next invalidation.
        self.state.clients.unregister(self.client_id);
    }

    /// Write a tracking message from the channel, shaped for this client's
    /// protocol (some messages are not deliverable in RESP2).
    async fn write_tracking_push(&mut self, push: TrackingPush) -> std::io::Result<()> {
        if let Some(frame) = push.render(self.resp_version, self.in_pubsub_mode()) {
            self.write_out(&frame.serialize()).await?;
        }
        Ok(())
    }

    /// Subscribed to any channel or pattern.
    fn in_pubsub_mode(&self) -> bool {
        !self.subscribed_channels.is_empty()
            || !self.subscribed_patterns.is_empty()
            || !self.subscribed_shard.is_empty()
    }

    /// Reads of the next command are remembered for this client: tracking
    /// in default mode, unless OPTIN without CLIENT CACHING YES or OPTOUT
    /// with CLIENT CACHING NO.
    fn tracks_reads(&self) -> bool {
        self.tracking.as_ref().is_some_and(|t| {
            !t.bcast && !(t.optin && !self.tracking_caching) && !(t.optout && self.tracking_caching)
        })
    }

    /// Turn what the command just did into tracking messages (see
    /// `tracking::process`); this client's own are kept to be written with
    /// the reply: after it, or before it when produced ahead of the command
    /// (`executed` false).
    fn process_tracking(&mut self, store: &mut crate::storage::Store, executed: bool) {
        if !crate::storage::tracking_log::active() {
            return;
        }
        let own = super::tracking::process(&self.state, store, Some(self.client_id));
        for push in own {
            if let Some(frame) = push.render(self.resp_version, self.in_pubsub_mode()) {
                if executed {
                    self.pushes_after.push(frame);
                } else {
                    self.pushes_before.push(frame);
                }
            }
        }
    }

    /// Parse and run the next complete command in the buffer, queuing its
    /// reply (unless CLIENT REPLY OFF / SKIP suppresses it).
    ///
    /// Returns `Ok(false)` when no complete command is buffered.
    async fn try_process_command(
        &mut self,
    ) -> Result<bool, Box<dyn std::error::Error + Send + Sync>> {
        if self.buffer.is_empty() {
            return Ok(false);
        }

        loop {
            let (args, consumed) =
                match crate::protocol::request::parse_client(&self.buffer, self.authenticated) {
                    crate::protocol::request::Request::Incomplete => return Ok(false),
                    crate::protocol::request::Request::Empty(n) => {
                        // Empty line or zero-length multibulk: nothing to run.
                        let _ = self.buffer.split_to(n);
                        if self.buffer.is_empty() {
                            return Ok(false);
                        }
                        continue;
                    }
                    crate::protocol::request::Request::Error(msg) => {
                        // Redis replies and closes the connection: after a
                        // protocol error the stream can't be resynchronised.
                        self.buffer.clear();
                        self.close_after_reply = true;
                        let error = RespValue::error(format!("ERR Protocol error: {}", msg));
                        let (before, _, _) = self.queue_reply(Some(&error));
                        self.finish_reply(before);
                        return Ok(true);
                    }
                    crate::protocol::request::Request::Command(args, n) => (args, n),
                };
            {
                // While the command runs, the query buffer holds only what
                // follows it (CLIENT LIST qbuf).
                let _ = self.buffer.split_to(consumed);
                self.report_query_buffer();

                // Known commands by their canonical name (no allocation).
                let cmd_name: std::borrow::Cow<'static, str> =
                    match args.first().map(|b| (self.state.registry.canonical(b), b)) {
                        Some((Some(name), _)) => std::borrow::Cow::Borrowed(name),
                        Some((None, b)) => String::from_utf8_lossy(b).to_uppercase().into(),
                        None => "UNKNOWN".into(),
                    };
                let label = self.state.registry.label(&args);
                let static_label = match &label {
                    std::borrow::Cow::Borrowed(l) => Some(*l),
                    std::borrow::Cow::Owned(_) => None,
                };
                if static_label.is_none()
                    || !std::ptr::eq(
                        static_label.unwrap_or_default(),
                        self.published_label.unwrap_or_default(),
                    )
                {
                    super::clients::ClientHandle::set_text(&self.handle.cmd, &label);
                    self.published_label = static_label;
                }
                self.handle.touch();

                self.suppress_reply = false;
                self.rejected = false;
                self.unknown_cmd = false;
                self.queued_cmd = false;
                self.last_exec_us = None;
                // A plain command reaches run_command, which times it and
                // hands its arguments back; the others keep a copy.
                let plain = !self.in_multi && !handled_by_connection(&cmd_name);
                let kept_args = (!plain).then(|| args.clone());
                let start = (!plain).then(std::time::Instant::now);
                self.returned_args = None;
                let response = self.execute_command(args, &cmd_name).await;
                let args = kept_args
                    .or_else(|| self.returned_args.take())
                    .unwrap_or_default();
                // CLIENT CACHING applies to the next command or transaction.
                if self.tracking_caching && !self.in_multi && cmd_name != "CLIENT" {
                    self.tracking_caching = false;
                }
                // Blocking commands report only their final, non-blocked run.
                let elapsed_us = self
                    .last_exec_us
                    .unwrap_or_else(|| start.map_or(0, |start| start.elapsed().as_micros() as u64));
                super::eventloop::command(elapsed_us);
                let response = self.convert_to_resp3(response);
                // (Un)subscribe confirmations are push messages, even in RESP2.
                let pubsub_push = matches!(
                    &*cmd_name,
                    "SUBSCRIBE"
                        | "PSUBSCRIBE"
                        | "SSUBSCRIBE"
                        | "UNSUBSCRIBE"
                        | "PUNSUBSCRIBE"
                        | "SUNSUBSCRIBE"
                ) && matches!(response, RespValue::Array(_));
                let response = if pubsub_push {
                    self.pubsub_frame(response)
                } else {
                    response
                };
                // Plain commands don't change what the registry entry shows.
                if !plain || !self.handle_synced {
                    self.sync_handle();
                    self.handle_synced = true;
                }
                if matches!(
                    &*cmd_name,
                    "WATCH"
                        | "UNWATCH"
                        | "MULTI"
                        | "EXEC"
                        | "DISCARD"
                        | "RESET"
                        | "SUBSCRIBE"
                        | "PSUBSCRIBE"
                        | "SSUBSCRIBE"
                        | "UNSUBSCRIBE"
                        | "PUNSUBSCRIBE"
                        | "SUNSUBSCRIBE"
                        | "CLIENT"
                ) {
                    self.update_client_mem();
                    if self.watch_keys.is_empty() {
                        self.version_tracking = None;
                    }
                }
                // maxmemory-clients: the command may have grown the client.
                self.state.clients.account(&self.handle);

                // Record latency stats. Skip on auth-related rejections so an
                // unauthenticated probe can't populate command-name histograms
                // visible via INFO commandstats / LATENCY HISTORY.
                let auth_rejected = matches!(
                    &response,
                    RespValue::Error(e) if e.starts_with("NOAUTH") || e.starts_with("WRONGPASS")
                );
                // Errors from commands run by scripts are counted where they
                // happened; a script reply carrying one is not counted again.
                let mut counted_errors: Vec<String> = Vec::new();
                let script_stats = std::mem::take(&mut self.script_stats);
                let exec_stats = std::mem::take(&mut self.exec_stats);
                if !auth_rejected {
                    let histograms = crate::runtime_config::get().latency_tracking();
                    let (unknown, queued, rejected) =
                        (self.unknown_cmd, self.queued_cmd, self.rejected);
                    self.state.latency_stats.with(|stats| {
                        for (run, _) in &script_stats {
                            for (name, c) in &run.commands {
                                let entry = stats.entry(name.to_lowercase()).or_default();
                                entry.count += c.calls;
                                entry.failed += c.failed;
                                entry.rejected += c.rejected;
                                entry.total_us += c.usec;
                            }
                        }
                        // Commands EXEC ran count individually.
                        for (name, us, failed) in exec_stats {
                            stats
                                .entry(name)
                                .or_default()
                                .record_call(us, failed, histograms);
                        }
                        // Unknown commands only count as errors.
                        if !unknown && !queued {
                            let entry = match stats.get_mut(&*label) {
                            Some(e) => e,
                            None => stats.entry(label.into_owned()).or_default(),
                        };
                            let unblocked =
                                matches!(&response, RespValue::Error(e) if e.starts_with("UNBLOCKED"));
                            if rejected {
                                entry.rejected += 1;
                            } else if unblocked {
                                // CLIENT UNBLOCK ... ERROR: the call is refused
                                // after it was made.
                                entry.count += 1;
                                entry.rejected += 1;
                            } else {
                                let failed = matches!(response, RespValue::Error(_));
                                entry.record_call(elapsed_us, failed, histograms);
                            }
                        }
                    });
                }
                let script_calls: u64 = script_stats
                    .iter()
                    .flat_map(|(run, _)| run.commands.values())
                    .map(|c| c.calls)
                    .sum();
                self.handle
                    .cmds
                    .fetch_add(1 + script_calls, Ordering::Relaxed);
                let mut script_slow_calls = Vec::new();
                for (mut run, overflow) in script_stats {
                    script_slow_calls.append(&mut run.slow_calls);
                    for e in &run.errors {
                        self.state.record_error(e);
                    }
                    for (code, n) in overflow {
                        for _ in 0..n {
                            self.state.record_error(&code);
                        }
                    }
                    counted_errors.extend(run.errors);
                }
                if let RespValue::Error(e) = &response
                    && !counted_errors.iter().any(|c| e.starts_with(c.as_str()))
                {
                    // A script's own error reply has an arbitrary code.
                    self.state
                        .record_error_from(e, is_script_command(&cmd_name));
                }

                let reply = self.apply_reply_mode(response, pubsub_push);
                let (out_before, reply_at, reply_len) = self.queue_reply(reply.as_ref());

                // Commands scripts ran are logged before the script command.
                for (call_args, usec) in script_slow_calls {
                    self.commandlog_record(&call_args, usec, 0, 0);
                }
                // AUTH and HELLO are never logged (they carry credentials).
                if !matches!(&*cmd_name, "AUTH" | "HELLO") && !auth_rejected {
                    self.commandlog_record(&args, elapsed_us, consumed as u64, reply_len as u64);
                }

                self.state
                    .commands_processed
                    .fetch_add(1, Ordering::Relaxed);
                if !self.authenticated && !self.ever_authenticated {
                    // A client that never authenticated may not make the
                    // server hold more than a little output for it.
                    let size = if ENFORCE_REPLY_LIST.load(Ordering::Relaxed) {
                        reply_len.max(REPLY_LIST_BLOCK)
                    } else {
                        reply_len
                    };
                    if size > UNAUTHENTICATED_REPLY_LIMIT {
                        self.unqueue_reply(reply_at, reply_len);
                        self.handle.kill();
                    }
                }
                self.finish_reply(out_before);
                return Ok(true);
            }
        }
    }

    /// Query buffer sizing between reads, following Redis:
    /// * drained and larger than the resize threshold: back to the base size;
    /// * drained and smaller than the base (its front was consumed): reclaim;
    /// * a partial command announcing a large bulk argument: reserve room for
    ///   it up front instead of growing repeatedly.
    fn manage_query_buffer(&mut self) {
        let cap = self.buffer.capacity();
        if self.buffer.is_empty() {
            if cap > QUERY_BUF_RESIZE_THRESHOLD {
                self.buffer = BytesMut::with_capacity(QUERY_BUF_BASE);
            } else if cap > 0 && cap < QUERY_BUF_BASE {
                self.buffer.reserve(QUERY_BUF_BASE);
            }
            return;
        }
        if !self.qbuf_trimmed
            && let Some(missing) = pending_bulk_bytes(&self.buffer)
            && missing > cap - self.buffer.len()
        {
            self.buffer.reserve(missing);
        }
    }

    /// Publish the query buffer's used/free sizes (CLIENT LIST qbuf/qbuf-free)
    /// and the client's memory (maxmemory-clients).
    ///
    /// Like Valkey, whose clients read into a shared buffer and only keep a
    /// buffer of their own once a command arrives incomplete, a client
    /// whose buffer was never needed for that reports none (complete
    /// commands passing through it are not the client's memory).
    fn report_query_buffer(&self) {
        let (used, free) = if !self.qbuf_private {
            (0, 0)
        } else {
            (
                self.buffer.len(),
                self.buffer.capacity() - self.buffer.len(),
            )
        };
        self.handle.qbuf.store(used, Ordering::Relaxed);
        self.handle.qbuf_free.store(free, Ordering::Relaxed);
        self.state.clients.account(&self.handle);
    }

    /// Copy connection state into this client's registry entry.
    fn sync_handle(&self) {
        use super::clients::{ClientHandle, flag};
        let h = &self.handle;
        h.db.store(self.db_index, Ordering::Relaxed);
        h.sub
            .store(self.subscribed_channels.len(), Ordering::Relaxed);
        h.psub
            .store(self.subscribed_patterns.len(), Ordering::Relaxed);
        h.ssub.store(self.subscribed_shard.len(), Ordering::Relaxed);
        h.set_flag(flag::PUBSUB, self.in_pubsub_mode());
        h.set_flag(flag::MULTI, self.in_multi);
        h.multi.store(
            if self.in_multi {
                self.tx_queue.len() as i64
            } else {
                -1
            },
            Ordering::Relaxed,
        );
        h.set_flag(flag::MONITOR, self.monitoring);
        h.set_flag(flag::TRACKING, self.tracking.is_some());
        h.redir.store(
            self.tracking.as_ref().map_or(-1, |t| t.redirect as i64),
            Ordering::Relaxed,
        );
        h.resp.store(self.resp_version, Ordering::Relaxed);
        h.multi_mem.store(
            if self.tx_queue.is_empty() {
                0
            } else {
                self.tx_mem
            },
            Ordering::Relaxed,
        );
        if !ClientHandle::text_is(&h.user, &self.auth_username) {
            ClientHandle::set_text(&h.user, &self.auth_username);
        }
    }

    /// A command refused by the registry's checks without running: unknown
    /// commands get no commandstats entry, others count as rejected.
    fn note_rejection(&mut self, cmd_name: &str) {
        if self.state.registry.arity(cmd_name).is_none() {
            self.unknown_cmd = true;
        } else {
            self.rejected = true;
        }
    }

    /// Publish the watched-key count and the memory of watched keys and
    /// subscriptions (CLIENT LIST watch / tot-mem); called after commands
    /// that change them. O(1): the sizes are kept as they change.
    fn update_client_mem(&mut self) {
        if self.watch_keys.is_empty() {
            self.watch_mem = 0;
        }
        if !self.in_pubsub_mode() {
            self.sub_mem = 0;
        }
        self.handle
            .watch
            .store(self.watch_keys.len(), Ordering::Relaxed);
        // Broadcast-tracking prefixes (CLIENT TRACKING ... PREFIX).
        let prefixes: usize = self.tracking.as_ref().map_or(0, |t| {
            t.prefixes
                .iter()
                .map(|p| p.len() + CLIENT_ENTRY_OVERHEAD)
                .sum()
        });
        self.handle
            .extra_mem
            .store(self.watch_mem + self.sub_mem + prefixes, Ordering::Relaxed);
    }

    /// RESP3 sends (un)subscribe confirmations as push messages.
    fn pubsub_frame(&self, v: RespValue) -> RespValue {
        match v {
            RespValue::Array(items) if self.resp_version >= 3 => RespValue::Push(items),
            other => other,
        }
    }

    /// CLIENT REPLY: decide whether this reply is sent. Push messages
    /// (including (un)subscribe confirmations in RESP2, as in Redis 7.2) are
    /// not replies: CLIENT REPLY OFF / SKIP doesn't silence them.
    fn apply_reply_mode(&mut self, response: RespValue, pubsub_push: bool) -> Option<RespValue> {
        let push = pubsub_push || matches!(response, RespValue::Push(_));
        if self.suppress_reply {
            // CLIENT REPLY OFF / SKIP: no reply for the command itself.
            return push.then_some(response);
        }
        let send = match self.reply_mode {
            ReplyMode::On => true,
            ReplyMode::Off => false,
            ReplyMode::Skip => {
                self.reply_mode = ReplyMode::On;
                false
            }
        };
        (send || push).then_some(response)
    }

    /// Add the command to the command logs whose thresholds its execution
    /// time or request / reply size reach.
    fn commandlog_record(&self, args: &[Bytes], duration_us: u64, req: u64, reply: u64) {
        use crate::command::commandlog::{self, Caller};
        use crate::runtime_config::LogType;
        if args.is_empty()
            || !(commandlog::wanted(LogType::Slow, duration_us)
                || commandlog::wanted(LogType::LargeRequest, req)
                || commandlog::wanted(LogType::LargeReply, reply))
        {
            return;
        }
        let cmd = String::from_utf8_lossy(&args[0]).to_uppercase();
        let redacted = super::monitor::redacted_indices(&cmd, args);
        let name = self.handle.name();
        let caller = Caller {
            peer: &self.peer_addr,
            name: &name,
        };
        commandlog::record(args, &redacted, &caller, duration_us, req, reply);
    }

    async fn execute_command(&mut self, args: Vec<Bytes>, cmd_name: &str) -> RespValue {
        if args.is_empty() {
            return RespValue::error("ERR empty command");
        }

        // Only commands run by run_command keep the store lock of a batch;
        // the others may wait or take the lock themselves.
        self.keep_store = false;
        if self.held_store.is_some()
            && (handled_by_connection(cmd_name) || self.state.blocking.serving())
        {
            self.release_store();
        }

        // Clients woken by the previous command are served first.
        self.state.blocking.wait_for_served().await;

        // Handle QUIT
        if cmd_name == "QUIT" {
            // Reply, then close; commands pipelined after QUIT are not run.
            self.close_after_reply = true;
            return RespValue::ok();
        }

        // Handle AUTH
        // Inside MULTI an authenticated client's AUTH is queued and runs in
        // EXEC (as in Valkey).
        if cmd_name == "AUTH" && !(self.in_multi && self.authenticated) {
            // Fed (with the password redacted) whether or not it succeeds, as in Redis.
            self.feed_monitors(cmd_name, &args);
            return self.handle_auth(&args).await;
        }

        // Check authentication: only AUTH, HELLO, QUIT and RESET (Redis's
        // no-auth commands) run before it.
        if !self.authenticated && !matches!(cmd_name, "HELLO" | "RESET") {
            return RespValue::error("NOAUTH Authentication required.");
        }

        // ACL check: the user's current rules (ACL SETUSER changes apply to
        // connected clients immediately).
        if let Err(msg) = self.acl_check(cmd_name, &args) {
            return self.reject(cmd_name, msg);
        }

        // Feed MONITOR clients (only commands that passed auth and ACL checks).
        // Like Valkey, a transaction shows as MULTI, its commands when EXEC
        // runs them, then EXEC: queued commands and EXEC are fed later.
        let queued = self.in_multi && !matches!(cmd_name, "DISCARD" | "QUIT" | "RESET");
        if cmd_name != "EXEC" && !queued {
            self.feed_monitors(cmd_name, &args);
        }

        // A script running past busy-reply-threshold: only ALLOW_BUSY
        // commands are served; everything else gets BUSY.
        if let Some(reply) = self.busy_reply(cmd_name, &args) {
            return match reply {
                RespValue::Error(e) => self.reject(cmd_name, e.to_string()),
                other => other,
            };
        }

        // min-replicas-to-write: write commands are refused (scripts check
        // their own flags and calls).
        if crate::runtime_config::too_few_replicas()
            && crate::persistence::propagate::is_write_command(cmd_name)
            && !matches!(
                cmd_name,
                "EVAL" | "EVALSHA" | "FCALL" | "FUNCTION" | "EVAL_RO" | "EVALSHA_RO" | "FCALL_RO"
            )
        {
            return self.reject(cmd_name, crate::runtime_config::NOREPLICAS.to_string());
        }

        // Over maxmemory (after evicting what the policy allows): refuse
        // DENYOOM commands, and anything but EXEC/DISCARD/QUIT/RESET while
        // queuing a transaction, as Redis does.
        if let Some(e) = self.oom_refusal(cmd_name, &args).await {
            return self.reject(cmd_name, e);
        }

        // CLIENT PAUSE: like Redis, every command (ALL) or every write
        // (WRITE) is held back until the pause ends — after argument checks,
        // so malformed commands still get their error immediately.
        if self.state.active_pause().is_some() {
            if let Err(e) = self.state.registry.validate(&args) {
                self.tx_error |= self.in_multi;
                self.note_rejection(cmd_name);
                return e;
            }
            self.wait_if_paused(cmd_name, &args).await;
        }

        // Inside MULTI only transaction control runs immediately; everything
        // else is validated (existence, arity) and queued. A queue-time error
        // makes EXEC fail with EXECABORT, as in Redis.
        if self.in_multi {
            match cmd_name {
                "EXEC" | "DISCARD" | "QUIT" | "RESET" => {}
                _ if let Some(full) = crate::command::command_info::no_multi_name(&args) => {
                    // Commands flagged NO_MULTI (MULTI, WATCH, SAVE, ...)
                    // abort the transaction, after the arity check.
                    if let Err(e) = self.state.registry.validate(&args) {
                        self.tx_error = true;
                        return e;
                    }
                    return self.reject(
                        cmd_name,
                        format!("ERR Command '{}' not allowed inside a transaction", full),
                    );
                }
                _ => {
                    if let Err(e) = self.state.registry.validate(&args) {
                        self.tx_error = true;
                        self.note_rejection(cmd_name);
                        return e;
                    }
                    if self.tx_queue.is_empty() {
                        self.tx_mem = 0;
                    }
                    self.tx_mem += args.iter().map(|a| a.len()).sum::<usize>();
                    if cmd_name == "SELECT"
                        && let Some(db) = std::str::from_utf8(&args[1])
                            .ok()
                            .and_then(|s| s.parse::<usize>().ok())
                            .filter(|&db| {
                                db < crate::runtime_config::get().int("databases") as usize
                            })
                    {
                        self.tx_db = db;
                    }
                    self.tx_queue.push(args);
                    // Counted in INFO commandstats when EXEC runs it.
                    self.queued_cmd = true;
                    return RespValue::simple_string("QUEUED");
                }
            }
        }

        if cmd_name == "CLIENT" {
            return self.handle_client(&args).await;
        }

        // Returns only if the server does not shut down.
        if cmd_name == "SHUTDOWN" {
            return super::shutdown::shutdown(&self.state, &args).await;
        }

        if cmd_name == "INFO" {
            return self.handle_info(&args).await;
        }

        if is_memory_stats(cmd_name, &args) {
            let store = self.state.store.lock().await;
            return super::info::memory_stats(&store, self.state.clients.total_memory() as u64);
        }

        if cmd_name == "COMMAND" {
            return crate::command::command_info::command(&args, self.state.registry.arities());
        }

        if cmd_name == "CONFIG" && args.len() == 2 && args[1].eq_ignore_ascii_case(b"RESETSTAT") {
            self.state.reset_stats().await;
            return RespValue::ok();
        }

        // Handle NAMESPACE commands
        if cmd_name == "NAMESPACE" {
            return self.handle_namespace(&args).await;
        }

        // Handle connection-level commands that need special handling

        // Pub/Sub commands handled in connection layer
        if let Some((kind, subscribe)) = subscription_command(cmd_name) {
            return self.handle_subscription(kind, subscribe, &args).await;
        }
        if cmd_name == "PUBSUB" {
            return self.handle_pubsub_cmd(&args).await;
        }

        let subscribed = self.in_pubsub_mode();

        // RESP2 clients in subscribed mode get PING as a pub/sub-style reply.
        if subscribed && cmd_name == "PING" && self.resp_version < 3 && args.len() <= 2 {
            return RespValue::array(vec![
                RespValue::bulk_string(Bytes::from_static(b"pong")),
                RespValue::bulk_string(args.get(1).cloned().unwrap_or_default()),
            ]);
        }

        // RESP2 clients in pub/sub mode may only (un)subscribe, PING, QUIT and
        // RESET; RESP3 clients can run any command (pushes are distinguishable).
        if subscribed && self.resp_version < 3 && cmd_name != "PING" && cmd_name != "RESET" {
            return RespValue::error(format!(
                "ERR Can't execute '{}': only (P|S)SUBSCRIBE / (P|S)UNSUBSCRIBE / PING / QUIT / RESET are allowed in this context",
                cmd_name.to_lowercase()
            ));
        }

        // Transaction commands
        if cmd_name == "MULTI" {
            return self.handle_multi();
        }
        if cmd_name == "EXEC" {
            let reply = self.handle_exec(&args).await;
            self.feed_monitors(cmd_name, &args);
            return reply;
        }
        if cmd_name == "DISCARD" {
            return self.handle_discard();
        }
        if cmd_name == "WATCH" {
            return self.handle_watch(&args).await;
        }
        if cmd_name == "UNWATCH" {
            return self.handle_unwatch();
        }

        if cmd_name == "MIGRATE" {
            return self.handle_migrate(&args).await;
        }

        if cmd_name == "BGREWRITEAOF" {
            // Synchronous: the rewrite runs under the store lock, then the
            // writer reopens the new file. During a background save it is
            // scheduled for when the save ends, as in Valkey.
            let store = self.state.store.lock().await;
            let mut aof = self.state.aof_writer.lock().await;
            return match aof.as_mut() {
                None => RespValue::error("ERR AOF is not enabled (start with --appendonly yes)"),
                Some(_) if crate::persistence::bgsave::schedule_aof_rewrite_if_saving() => {
                    RespValue::simple_string("Background append only file rewriting scheduled")
                }
                Some(writer) => match writer.rewrite(&store) {
                    Ok(()) => {
                        self.last_aof_offset = writer.write_offset();
                        RespValue::simple_string("Background append only file rewriting started")
                    }
                    Err(e) => RespValue::error(format!("ERR AOF rewrite failed: {}", e)),
                },
            };
        }

        if cmd_name == "WAITAOF" {
            return self.handle_waitaof(&args).await;
        }

        if cmd_name == "MONITOR" {
            if let Some(tx) = self.pubsub_tx.clone() {
                self.state.monitors.add(self.client_id, tx);
                self.monitoring = true;
            }
            return RespValue::ok();
        }

        // READONLY / READWRITE: the connection's `r` flag.
        if cmd_name == "READONLY" || cmd_name == "READWRITE" {
            self.handle
                .set_flag(super::clients::flag::READONLY, cmd_name == "READONLY");
        }

        // Handle SELECT specially (modifies connection state)
        if cmd_name == "SELECT" {
            if args.len() != 2 {
                return RespValue::wrong_arity("select");
            }
            let index: usize = match String::from_utf8_lossy(&args[1]).parse() {
                Ok(v) => v,
                Err(_) => return RespValue::error("ERR value is not an integer or out of range"),
            };
            let store = self.state.store.lock().await;
            if index >= store.db_count() {
                return RespValue::error("ERR DB index is out of range");
            }
            drop(store);
            self.db_index = index;
            return RespValue::ok();
        }

        // Handle HELLO (needs connection-level access for protocol negotiation)
        if cmd_name == "HELLO" {
            // Parse requested protocol version
            let proto = if args.len() >= 2 {
                match String::from_utf8_lossy(&args[1]).parse::<u8>() {
                    Ok(2) => 2u8,
                    Ok(3) => 3u8,
                    Ok(_) => return RespValue::error("NOPROTO unsupported protocol version"),
                    Err(_) => {
                        return RespValue::error(
                            "ERR Protocol version is not an integer or out of range",
                        );
                    }
                }
            } else {
                self.resp_version
            };

            // Parse every option first; the last AUTH and SETNAME win, and
            // the name is only set once authenticated.
            let mut auth: Option<(Bytes, Bytes)> = None;
            let mut setname: Option<String> = None;
            let mut i = 2;
            while i < args.len() {
                let more = args.len() - 1 - i;
                let opt = String::from_utf8_lossy(&args[i]).to_uppercase();
                match opt.as_str() {
                    "AUTH" if more >= 2 => {
                        auth = Some((args[i + 1].clone(), args[i + 2].clone()));
                        i += 3;
                    }
                    "SETNAME" if more >= 1 => {
                        let name = String::from_utf8_lossy(&args[i + 1]).to_string();
                        if !valid_client_name(&name) {
                            return RespValue::error(INVALID_CLIENT_NAME);
                        }
                        setname = Some(name);
                        i += 2;
                    }
                    _ => {
                        return RespValue::error(format!(
                            "ERR Syntax error in HELLO option '{}'",
                            String::from_utf8_lossy(&args[i])
                        ));
                    }
                }
            }
            if let Some((user, pass)) = auth {
                let name = String::from_utf8_lossy(&user).into_owned();
                match crate::command::acl::authenticate(&name, &pass) {
                    crate::command::acl::AuthOutcome::Ok => self.auth_success(name),
                    crate::command::acl::AuthOutcome::Denied => {
                        return self.auth_failed(&user, &args[0]).await;
                    }
                }
            }
            if !self.authenticated {
                return RespValue::error(
                    "NOAUTH HELLO must be called with the client already authenticated, otherwise the HELLO <proto> AUTH <user> <pass> option can be used to authenticate the client and select the RESP protocol version at the same time",
                );
            }
            if let Some(name) = setname {
                super::clients::ClientHandle::set_text(&self.handle.name, &name);
            }

            self.resp_version = proto;

            // Build HELLO response
            return self.build_hello_response(proto);
        }

        // Handle RESET
        if cmd_name == "RESET" {
            // Back to the default user, authenticated only if it needs no
            // password (Redis's clientSetDefaultAuth).
            self.authenticated = crate::command::acl::default_user_open();
            self.ever_authenticated |= self.authenticated;
            self.acl_user.set("default");
            self.auth_username = "default".to_string();
            self.in_multi = false;
            self.tx_queue.clear();
            self.tx_error = false;
            self.watch_keys.clear();
            self.db_index = 0;
            self.resp_version = 2;
            self.handle
                .set_flag(super::clients::flag::IMPORT_SOURCE, false);
            self.disable_tracking();
            if self.monitoring {
                self.state.monitors.remove(self.client_id);
                self.monitoring = false;
            }
            // Drop every channel, pattern and shard-channel subscription.
            if self.in_pubsub_mode() {
                self.state.pubsub().remove_client(self.client_id);
                self.subscribed_channels.clear();
                self.subscribed_patterns.clear();
                self.subscribed_shard.clear();
            }
            return RespValue::simple_string("RESET");
        }

        if super::blocking::is_blocking(cmd_name) {
            return self.handle_blocking(cmd_name, args).await;
        }
        self.keep_store = true;
        self.run_command(cmd_name, args).await
    }

    /// Execute one command through the registry under the store lock, with
    /// eviction, AOF logging, blocked-client wake-ups, client-side caching and
    /// RESP3 shaping.
    async fn run_command(&mut self, cmd_name: &str, args: Vec<Bytes>) -> RespValue {
        // Only clone args for the AOF when it is on and this is a write.
        let is_write = crate::persistence::propagate::is_write_command(cmd_name);
        let args_for_aof: Vec<Bytes> = if is_write && self.state.aof_active {
            args.clone()
        } else {
            Vec::new()
        };

        // Execute command with store lock. A long-running script holds the
        // lock; once it passes busy-reply-threshold, reply BUSY instead of
        // waiting (as Redis does).
        let mut store = match self.held_store.take() {
            Some(guard) => guard,
            None => match self.state.store.try_lock_owned() {
                Some(guard) => guard,
                None => loop {
                    tokio::select! {
                        guard = self.state.store.lock_owned() => break guard,
                        _ = tokio::time::sleep(std::time::Duration::from_millis(50)) => {
                            if let Some(reply) = self.busy_reply(cmd_name, &args) {
                                return reply;
                            }
                        }
                    }
                },
            },
        };

        // Evict before every command while maxmemory is set (as Redis does);
        // refuse writes if still over the limit. Scripts are not refused
        // here: they check OOM against their flags and each command they call.
        let cfg = crate::runtime_config::get();
        if (is_write || cfg.maxmemory() > 0) && self.state.active_pause().is_none() {
            let over = store
                .check_memory_limit(
                    cfg.maxmemory(),
                    cfg.maxmemory_policy_name(),
                    cfg.maxmemory_samples(),
                    cfg.lfu_log_factor(),
                    cfg.lfu_decay_time(),
                )
                .is_err();
            // Keys evicted ahead of the command are invalidated before its
            // reply. Refusing DENYOOM commands happens in execute_command;
            // this covers commands that ran out of memory since then.
            self.process_tracking(&mut store, false);
            if over && crate::command::command_info::is_denyoom(&args) {
                self.rejected = true;
                return RespValue::error(OOM_ERROR);
            }
        }

        // RESP3 reply shape depends on the command and its options.
        let resp3_hint = (self.resp_version == 3).then(|| super::resp3::Hint::new(cmd_name, &args));

        let mut ctx = CommandContext {
            store: &mut store,
            db_index: self.db_index,
            args,
            start_time: self.state.start_time,
        };

        let exec_db = self.db_index;
        crate::command::acl::set_current(&self.auth_username, Some(&self.handle));
        let exec_start = std::time::Instant::now();
        let is_script = is_script_command(cmd_name);
        if is_script {
            crate::scripting_engine::stats::set_monitoring(self.state.monitors.is_active());
        }
        let track_reads = self.tracks_reads();
        if track_reads {
            ctx.store.set_track_reads(true);
        }
        if crate::command::hotkeys::enabled() {
            crate::command::hotkeys::record(ctx.db_index, &ctx.args);
        }
        let import_source = crate::storage::pause::ImportSourceGuard::new(
            self.handle.has_flag(super::clients::flag::IMPORT_SOURCE),
        );
        let result = execute_maybe_long(&self.state.registry, cmd_name, &mut ctx);
        drop(import_source);
        match crate::command::CommandRegistry::take_rejection() {
            Some(true) => self.unknown_cmd = true,
            Some(false) => self.rejected = true,
            None => {}
        }
        if crate::command::hotkeys::enabled() && !matches!(result, RespValue::Error(_)) {
            match cmd_name {
                "FLUSHALL" => crate::command::hotkeys::purge(None),
                "FLUSHDB" => crate::command::hotkeys::purge(Some(exec_db)),
                _ => {}
            }
        }
        if track_reads {
            ctx.store.set_track_reads(false);
        }
        if is_script {
            let drained = crate::scripting_engine::stats::drain();
            for line in &drained.0.monitor_lines {
                self.state.monitors.broadcast(line.clone());
            }
            self.script_stats.push(drained);
        }
        self.last_exec_us = Some(exec_start.elapsed().as_micros() as u64);
        if is_write {
            crate::memory::used(); // record the peak
        }

        // Update db_index in case SELECT was called via some path
        self.db_index = ctx.db_index;
        self.returned_args = Some(std::mem::take(&mut ctx.args));

        super::blocking::signal_ready(&self.state, &mut store);
        crate::notification::flush(&self.state, &mut store).await;
        self.process_tracking(&mut store, true);

        // Log to the AOF while still holding the store lock so AOF order
        // matches execution order across connections. Reads are included:
        // they can lazily expire keys, which must be logged as DELs.
        if self.state.aof_active {
            let entries = super::aof_log::command_entries(
                &mut store,
                exec_db,
                cmd_name,
                &args_for_aof,
                &result,
            );
            if let Some(off) = super::aof_log::append(&self.state, &entries, false).await
                && is_write
            {
                self.last_aof_offset = off;
            }
        }

        // Keep the lock for the next command of a pipeline batch, unless
        // this one woke blocked clients: they are served first.
        if self.keep_store && !self.state.blocking.serving() {
            self.held_store = Some(store);
        } else {
            drop(store);
        }

        match resp3_hint {
            Some(hint) => hint.apply(result),
            None => result,
        }
    }

    /// MIGRATE: dump under the store lock, transfer without holding it, then
    /// delete transferred keys that were not modified in the meantime.
    async fn handle_migrate(&mut self, args: &[Bytes]) -> RespValue {
        use super::migrate::{self, DumpedKey};

        let req = match migrate::parse(args) {
            Ok(r) => r,
            Err(e) => return e,
        };
        // Transferred keys modified meanwhile are not deleted: that needs
        // their versions.
        let _versions = crate::storage::VersionTracking::start();

        let items: Vec<DumpedKey> = {
            let mut store = self.state.store.lock().await;
            let db = store.db_mut(self.db_index);
            let mut items = Vec::with_capacity(req.keys.len());
            for key in &req.keys {
                let Some(value) = db.get(key) else { continue };
                let payload = match crate::persistence::dump::serialize(value) {
                    Ok(p) => Bytes::from(p),
                    Err(e) => return RespValue::error(format!("ERR DUMP failed: {}", e)),
                };
                let ttl_ms = match db.ttl_ms(key) {
                    Some(ms) if ms > 0 => ms as u64,
                    _ => 0,
                };
                let version = compute_key_version(db, key);
                items.push(DumpedKey {
                    key: key.clone(),
                    payload,
                    ttl_ms,
                    version,
                });
            }
            items
        };

        if items.is_empty() {
            return RespValue::simple_string("NOKEY");
        }

        let outcome = migrate::transfer(&req, &items).await;

        if !req.copy {
            let mut deleted = Vec::new();
            {
                let state = Arc::clone(&self.state);
                let mut store = state.store.lock().await;
                let db = store.db_mut(self.db_index);
                for (item, ok) in items.iter().zip(&outcome.restored) {
                    if *ok
                        && compute_key_version(db, &item.key) == item.version
                        && db.remove(&item.key).is_some()
                    {
                        db.notify(crate::notification::GENERIC, "del", &item.key);
                        deleted.push(item.key.clone());
                    }
                }
                crate::notification::flush(&self.state, &mut store).await;
                self.process_tracking(&mut store, true);
                if self.state.aof_active {
                    let mut entries = super::aof_log::drain_removed(&mut store);
                    if !deleted.is_empty() {
                        let mut del = vec![Bytes::from_static(b"DEL")];
                        del.extend(deleted.iter().cloned());
                        entries.push((self.db_index, del));
                    }
                    if let Some(off) = super::aof_log::append(&self.state, &entries, false).await
                        && !deleted.is_empty()
                    {
                        self.last_aof_offset = off;
                    }
                }
            }
        }

        match outcome.error {
            Some(e) => RespValue::error(e),
            None => RespValue::ok(),
        }
    }

    /// Run a blocking command: retry its non-blocking form whenever one of its
    /// keys is modified, until it yields data, times out, is released by
    /// CLIENT UNBLOCK, or the client disconnects.
    async fn handle_blocking(&mut self, cmd_name: &str, mut args: Vec<Bytes>) -> RespValue {
        use super::blocking::{self, Unblock};

        let spec = match blocking::parse(cmd_name, &args) {
            Ok(Some(spec)) => spec,
            Ok(None) => return self.run_command(cmd_name, args).await,
            Err(e) => return e,
        };
        let deadline = spec.timeout.map(|t| tokio::time::Instant::now() + t);
        let db = self.db_index;
        // Replies of earlier pipelined commands go out before this one may
        // block.
        let _ = self.flush_out().await;
        // What follows the command waits in the client's own buffer.
        if !self.buffer.is_empty() {
            self.qbuf_private = true;
            self.report_query_buffer();
        }

        // Register before the first attempt so no write can slip between the
        // attempt and the wait.
        {
            let mut store = self.state.store.lock().await;
            if cmd_name == "XREAD" {
                blocking::pin_xread_ids(&mut args, &store, db);
            }
            let database = store.db_mut(db);
            for key in &spec.keys {
                database.watch_blocking(key);
            }
        }
        let waiter =
            self.state
                .blocking
                .register(self.client_id, db, &spec.keys, cmd_name == "XREADGROUP");

        let mut first_attempt = true;
        let reply = loop {
            // A client woken up runs the command again, so its permissions
            // are checked again (they may have changed while it was blocked).
            if !first_attempt && let Err(msg) = self.acl_check(cmd_name, &args) {
                self.state.blocking.pass_on(self.client_id, db, &spec.keys);
                break self.reject(cmd_name, msg);
            }
            let result = self.run_command(cmd_name, args.clone()).await;
            // On a wake-up, a key that changed to another type does not
            // release the client (Redis serves only keys of the right type);
            // XREADGROUP is the exception and reports the error.
            let mut wrong_type_on_retry = !first_attempt
                && cmd_name != "XREADGROUP"
                && matches!(&result, RespValue::Error(e) if e.starts_with("WRONGTYPE"));
            // BLMOVE / BRPOPLPUSH: only the source decides; a list source with
            // a wrong-type destination reports the error.
            if wrong_type_on_retry && matches!(cmd_name, "BLMOVE" | "BRPOPLPUSH") {
                let store = self.state.store.lock().await;
                if matches!(
                    store.db(db).peek(&args[1]),
                    Some(crate::storage::RedisObject::List(_))
                ) {
                    wrong_type_on_retry = false;
                }
            }
            if !first_attempt {
                // Our turn is over: let the next client in line try.
                self.state.blocking.pass_on(self.client_id, db, &spec.keys);
            }
            first_attempt = false;
            if !blocking::is_empty_reply(&result) && !wrong_type_on_retry {
                break result;
            }

            // Only now is the client blocked (INFO blocked_clients, CLIENT
            // LIST 'b'): flagging it before the first attempt ran let callers
            // see it as blocked while its command could still take data
            // meant for clients blocked earlier.
            self.handle.set_flag(super::clients::flag::BLOCKED, true);

            // Wait for a wake-up, the deadline, or the client going away.
            // Pipelined input arriving meanwhile is buffered for later.
            let woke = loop {
                let sleep = async {
                    match deadline {
                        Some(d) => tokio::time::sleep_until(d).await,
                        None => std::future::pending::<()>().await,
                    }
                };
                tokio::select! {
                    // Only a wake-up with a turn (or CLIENT UNBLOCK) retries.
                    _ = waiter.notified() => {
                        if waiter.unblock_reason() != Unblock::None
                            || self.state.blocking.has_turn(self.client_id)
                        {
                            break true;
                        }
                    }
                    _ = sleep => break false,
                    // CLIENT KILL: give up; the reply is never delivered.
                    _ = self.handle.killed() => break false,
                    read = self.stream.read_buf(&mut self.buffer) => {
                        if !matches!(read, Ok(n) if n > 0) {
                            break false; // disconnected: reply is never delivered
                        }
                    }
                }
            };
            match (woke, waiter.unblock_reason()) {
                (true, Unblock::None) => continue,
                (true, Unblock::Error) => {
                    break RespValue::error("UNBLOCKED client unblocked via CLIENT UNBLOCK");
                }
                _ => break spec.timeout_reply.clone(),
            }
        };

        self.handle.set_flag(super::clients::flag::BLOCKED, false);
        self.state
            .blocking
            .unregister(self.client_id, db, &spec.keys);
        let mut store = self.state.store.lock().await;
        let database = store.db_mut(db);
        for key in &spec.keys {
            database.unwatch_blocking(key);
        }
        drop(store);
        reply
    }

    /// CLIENT subcommands that need connection or server state.
    async fn handle_client(&mut self, args: &[Bytes]) -> RespValue {
        use super::clients::{ClientHandle, flag};
        if args.len() < 2 {
            return RespValue::wrong_arity("client");
        }
        let sub = String::from_utf8_lossy(&args[1]).to_ascii_uppercase();
        let arity = |n: usize| args.len() == n;
        let bad_arity = || RespValue::wrong_arity(&format!("client|{}", sub.to_lowercase()));
        match sub.as_str() {
            "ID" if arity(2) => RespValue::integer(self.client_id as i64),
            "GETNAME" if arity(2) => match self.handle.name() {
                n if n.is_empty() => RespValue::Null,
                n => RespValue::bulk_string(Bytes::from(n)),
            },
            "SETNAME" if arity(3) => {
                let name = String::from_utf8_lossy(&args[2]).to_string();
                if !valid_client_name(&name) {
                    return RespValue::error(INVALID_CLIENT_NAME);
                }
                ClientHandle::set_text(&self.handle.name, &name);
                RespValue::ok()
            }
            "SETINFO" if arity(4) => {
                let attr = String::from_utf8_lossy(&args[2]).to_ascii_uppercase();
                let value = String::from_utf8_lossy(&args[3]).to_string();
                let field = match attr.as_str() {
                    "LIB-NAME" => &self.handle.lib_name,
                    "LIB-VER" => &self.handle.lib_ver,
                    _ => {
                        return RespValue::error(format!(
                            "ERR Unrecognized option '{}'",
                            String::from_utf8_lossy(&args[2])
                        ));
                    }
                };
                if !valid_client_name(&value) {
                    return RespValue::error(format!(
                        "ERR {} cannot contain spaces, newlines or special characters.",
                        attr
                    ));
                }
                ClientHandle::set_text(field, &value);
                RespValue::ok()
            }
            "INFO" if arity(2) => self.text_reply(format!("{}\n", self.handle.info_line())),
            "LIST" => {
                let filter = match args.len() {
                    2 => None,
                    3 => return RespValue::error("ERR syntax error"),
                    _ => match super::client_filter::ClientFilter::parse(
                        args,
                        2,
                        false,
                        self.state.config.databases,
                    ) {
                        Ok(f) => Some(f),
                        Err(e) => return e,
                    },
                };
                let mut out = String::new();
                for h in self.state.clients.all() {
                    if filter
                        .as_ref()
                        .is_some_and(|f| !f.matches(&h, self.client_id))
                    {
                        continue;
                    }
                    out.push_str(&h.info_line());
                    out.push('\n');
                }
                self.text_reply(out)
            }
            "CAPA" if args.len() >= 3 => {
                if args[2..]
                    .iter()
                    .any(|a| a.eq_ignore_ascii_case(b"redirect"))
                {
                    self.handle
                        .capa
                        .fetch_or(super::clients::capa::REDIRECT, Ordering::Relaxed);
                }
                RespValue::ok()
            }
            "KILL" => self.client_kill(args),
            "REPLY" if arity(3) => match String::from_utf8_lossy(&args[2])
                .to_ascii_uppercase()
                .as_str()
            {
                "ON" => {
                    self.reply_mode = ReplyMode::On;
                    RespValue::ok()
                }
                "OFF" => {
                    self.reply_mode = ReplyMode::Off;
                    self.suppress_reply = true;
                    RespValue::ok()
                }
                "SKIP" => {
                    if self.reply_mode != ReplyMode::Off {
                        self.reply_mode = ReplyMode::Skip;
                    }
                    self.suppress_reply = true;
                    RespValue::ok()
                }
                _ => RespValue::error("ERR syntax error"),
            },
            "NO-EVICT" | "NO-TOUCH" if arity(3) => {
                let bit = if sub == "NO-EVICT" {
                    flag::NO_EVICT
                } else {
                    flag::NO_TOUCH
                };
                match String::from_utf8_lossy(&args[2])
                    .to_ascii_uppercase()
                    .as_str()
                {
                    "ON" => self.handle.set_flag(bit, true),
                    "OFF" => self.handle.set_flag(bit, false),
                    _ => return RespValue::error("ERR syntax error"),
                }
                RespValue::ok()
            }
            // Valkey's import mode: an import-source client sees expired
            // keys and its writes are not subject to expiry.
            "IMPORT-SOURCE" if arity(3) => {
                match String::from_utf8_lossy(&args[2])
                    .to_ascii_uppercase()
                    .as_str()
                {
                    "ON" if !crate::storage::pause::import_mode() => {
                        RespValue::error("ERR Server is not in import mode")
                    }
                    "ON" => {
                        self.handle.set_flag(flag::IMPORT_SOURCE, true);
                        RespValue::ok()
                    }
                    "OFF" => {
                        self.handle.set_flag(flag::IMPORT_SOURCE, false);
                        RespValue::ok()
                    }
                    _ => RespValue::error("ERR syntax error"),
                }
            }
            "UNBLOCK" if args.len() == 3 || args.len() == 4 => {
                let Some(id) = std::str::from_utf8(&args[2])
                    .ok()
                    .and_then(|s| s.parse::<u64>().ok())
                else {
                    return RespValue::error("ERR value is not an integer or out of range");
                };
                let Some(reason) = super::blocking::parse_unblock_reason(args.get(3)) else {
                    return RespValue::error(
                        "ERR CLIENT UNBLOCK reason should be TIMEOUT or ERROR",
                    );
                };
                RespValue::integer(i64::from(self.state.blocking.unblock(id, reason)))
            }
            "PAUSE" => self.client_pause(args),
            "UNPAUSE" if arity(2) => {
                self.state.unpause();
                RespValue::ok()
            }
            "TRACKING" | "CACHING" | "GETREDIR" | "TRACKINGINFO" => self.client_tracking(args),
            "HELP" => RespValue::array(
                [
                    "CLIENT <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
                    "CACHING (YES|NO)",
                    "CAPA <option> [options...]",
                    "GETNAME",
                    "GETREDIR",
                    "ID",
                    "INFO",
                    "KILL <ip:port>",
                    "KILL <option> <value> [<option> <value> [...]]",
                    "LIST [options ...]",
                    "UNPAUSE",
                    "PAUSE <timeout> [WRITE|ALL]",
                    "REPLY (ON|OFF|SKIP)",
                    "SETINFO <option> <value>",
                    "SETNAME <name>",
                    "TRACKING (ON|OFF) [options]",
                    "TRACKINGINFO",
                    "UNBLOCK <clientid> [TIMEOUT|ERROR]",
                    "NO-EVICT (ON|OFF)",
                    "NO-TOUCH (ON|OFF)",
                    "IMPORT-SOURCE (ON|OFF)",
                    "HELP",
                ]
                .iter()
                .map(|s| RespValue::simple_string(*s))
                .collect(),
            ),
            "ID" | "GETNAME" | "SETNAME" | "SETINFO" | "INFO" | "REPLY" | "NO-EVICT"
            | "NO-TOUCH" | "IMPORT-SOURCE" | "UNBLOCK" | "UNPAUSE" | "CAPA" => bad_arity(),
            _ => RespValue::error(format!(
                "ERR unknown subcommand or wrong number of arguments for 'client|{}' command",
                sub.to_lowercase()
            )),
        }
    }

    /// INFO [section ...]
    async fn handle_info(&self, args: &[Bytes]) -> RespValue {
        let state = Arc::clone(&self.state);
        let store = state.store.lock().await;
        self.info_with_store(&store, args).await
    }

    /// INFO using an already-held store lock (also used inside EXEC, which
    /// must not release the lock mid-transaction).
    async fn info_with_store(&self, store: &crate::storage::Store, args: &[Bytes]) -> RespValue {
        let sections: Vec<String> = args[1..]
            .iter()
            .map(|a| String::from_utf8_lossy(a).to_string())
            .collect();
        let (pubsub_channels, pubsub_patterns, pubsubshard_channels) = {
            let pubsub = self.state.pubsub();
            (
                pubsub.channel_count(SubKind::Channel),
                pubsub.channel_count(SubKind::Pattern),
                pubsub.channel_count(SubKind::Shard),
            )
        };
        let extra = super::info::Extra {
            pubsub_channels,
            pubsub_patterns,
            pubsubshard_channels,
            tcp_port: crate::runtime_config::get().int("port") as u16,
        };
        self.text_reply(super::info::build(&self.state, store, &sections, &extra))
    }

    /// While a script has run past busy-reply-threshold, Redis serves only
    /// commands flagged ALLOW_BUSY. Returns the reply for this command in that
    /// state, or `None` to process it normally.
    fn busy_reply(&self, cmd_name: &str, args: &[Bytes]) -> Option<RespValue> {
        use crate::scripting_engine::{functions, run};
        if !run::script_running() {
            return None;
        }
        let threshold_ms = crate::runtime_config::get().lua_time_limit_ms();
        let is_eval = run::busy_script(std::time::Duration::from_millis(threshold_ms))?;
        let sub = args
            .get(1)
            .map(|a| String::from_utf8_lossy(a).to_ascii_uppercase());
        match (cmd_name, sub.as_deref()) {
            ("SCRIPT", Some("KILL")) => Some(run::kill(true)),
            ("FUNCTION", Some("KILL")) => Some(run::kill(false)),
            ("FUNCTION", Some("STATS")) => Some(functions::busy_stats()),
            // The script holds the dataset, so only SHUTDOWN NOSAVE works:
            // the server exits at once, the hard way Valkey's UNKILLABLE
            // reply suggests.
            ("SHUTDOWN", _) if args[1..].iter().any(|a| a.eq_ignore_ascii_case(b"NOSAVE")) => {
                tracing::warn!("SHUTDOWN NOSAVE while a script is busy: exiting now");
                std::process::exit(0);
            }
            (
                "AUTH" | "HELLO" | "MULTI" | "DISCARD" | "WATCH" | "UNWATCH" | "QUIT" | "RESET"
                | "REPLCONF",
                _,
            ) => None,
            _ => Some(RespValue::error(if is_eval {
                "BUSY Valkey is busy running a script. You can only call SCRIPT KILL or SHUTDOWN NOSAVE."
            } else {
                "BUSY Valkey is busy running a script. You can only call FUNCTION KILL or SHUTDOWN NOSAVE."
            })),
        }
    }

    /// Plain text reply: verbatim string in RESP3, bulk string in RESP2.
    fn text_reply(&self, text: String) -> RespValue {
        if self.resp_version >= 3 {
            RespValue::VerbatimString(Bytes::from(format!("txt:{}", text)))
        } else {
            RespValue::bulk_string(Bytes::from(text))
        }
    }

    /// CLIENT PAUSE timeout [WRITE|ALL]
    fn client_pause(&mut self, args: &[Bytes]) -> RespValue {
        if args.len() != 3 && args.len() != 4 {
            return RespValue::wrong_arity("client|pause");
        }
        let ms = match std::str::from_utf8(&args[2])
            .ok()
            .and_then(|s| s.parse::<i64>().ok())
        {
            Some(v) if v >= 0 => v as u64,
            Some(_) => return RespValue::error("ERR timeout is negative"),
            None => return RespValue::error("ERR timeout is not an integer or out of range"),
        };
        let all = match args
            .get(3)
            .map(|a| String::from_utf8_lossy(a).to_ascii_uppercase())
        {
            None => true,
            Some(m) if m == "ALL" => true,
            Some(m) if m == "WRITE" => false,
            Some(_) => return RespValue::error("ERR syntax error"),
        };
        self.state.pause(
            std::time::Instant::now() + std::time::Duration::from_millis(ms),
            all,
        );
        RespValue::ok()
    }

    /// Wait while a CLIENT PAUSE applies to this command. Paused clients
    /// count as blocked (INFO blocked_clients).
    async fn wait_if_paused(&mut self, cmd_name: &str, args: &[Bytes]) {
        use super::clients::flag;
        while let Some((until, all)) = self.state.active_pause() {
            if !all && !pausable_on_write_pause(cmd_name, args) {
                break;
            }
            self.release_store();
            // Earlier pipelined replies go out before waiting.
            let _ = self.flush_out().await;
            self.handle.set_flag(flag::BLOCKED, true);
            let deadline = tokio::time::Instant::from_std(until);
            tokio::select! {
                _ = tokio::time::sleep_until(deadline) => {}
                _ = self.state.pause_changed() => {}
                _ = self.handle.killed() => {}
            }
            self.handle.set_flag(flag::BLOCKED, false);
            if self.handle.is_killed() {
                break;
            }
        }
    }

    /// CLIENT TRACKING / CACHING / GETREDIR / TRACKINGINFO.
    fn client_tracking(&mut self, args: &[Bytes]) -> RespValue {
        let sub = String::from_utf8_lossy(&args[1]).to_ascii_uppercase();
        match sub.as_str() {
            "TRACKING" if args.len() >= 3 => self.client_tracking_on_off(args),
            "CACHING" if args.len() == 3 => {
                let Some(t) = &self.tracking else {
                    return RespValue::error(
                        "ERR CLIENT CACHING can be called only when the client is in tracking mode with OPTIN or OPTOUT mode enabled",
                    );
                };
                let (optin, optout) = (t.optin, t.optout);
                match String::from_utf8_lossy(&args[2])
                    .to_ascii_uppercase()
                    .as_str()
                {
                    "YES" if optin => self.tracking_caching = true,
                    "YES" => {
                        return RespValue::error(
                            "ERR CLIENT CACHING YES is only valid when tracking is enabled in OPTIN mode.",
                        );
                    }
                    "NO" if optout => self.tracking_caching = true,
                    "NO" => {
                        return RespValue::error(
                            "ERR CLIENT CACHING NO is only valid when tracking is enabled in OPTOUT mode.",
                        );
                    }
                    _ => return RespValue::error("ERR syntax error"),
                }
                RespValue::ok()
            }
            "GETREDIR" if args.len() == 2 => {
                RespValue::integer(self.tracking.as_ref().map_or(-1, |t| t.redirect as i64))
            }
            "TRACKINGINFO" if args.len() == 2 => self.client_trackinginfo(),
            _ => RespValue::wrong_arity(&format!("client|{}", sub.to_lowercase())),
        }
    }

    /// CLIENT TRACKING ON|OFF [REDIRECT id] [BCAST] [PREFIX p ...] [OPTIN]
    /// [OPTOUT] [NOLOOP]
    fn client_tracking_on_off(&mut self, args: &[Bytes]) -> RespValue {
        let mut opts = TrackingOptions::default();
        let mut i = 3;
        while i < args.len() {
            let opt = String::from_utf8_lossy(&args[i]).to_ascii_uppercase();
            let more = i + 1 < args.len();
            match opt.as_str() {
                "REDIRECT" if more => {
                    i += 1;
                    if opts.redirect != 0 {
                        return RespValue::error(
                            "ERR A client can only redirect to a single other client",
                        );
                    }
                    let Some(id) = std::str::from_utf8(&args[i])
                        .ok()
                        .and_then(|s| s.parse::<i64>().ok())
                    else {
                        return RespValue::error("ERR value is not an integer or out of range");
                    };
                    // The target must exist now (it may disconnect later).
                    if id <= 0 || !self.state.clients.exists(id as u64) {
                        return RespValue::error(
                            "ERR The client ID you want redirect to does not exist",
                        );
                    }
                    opts.redirect = id as u64;
                }
                "BCAST" => opts.bcast = true,
                "OPTIN" => opts.optin = true,
                "OPTOUT" => opts.optout = true,
                "NOLOOP" => opts.noloop = true,
                "PREFIX" if more => {
                    i += 1;
                    opts.prefixes.push(args[i].clone());
                }
                _ => return RespValue::error("ERR syntax error"),
            }
            i += 1;
        }

        match String::from_utf8_lossy(&args[2])
            .to_ascii_uppercase()
            .as_str()
        {
            "ON" => {
                if !opts.bcast && !opts.prefixes.is_empty() {
                    return RespValue::error("ERR PREFIX option requires BCAST mode to be enabled");
                }
                if self
                    .tracking
                    .as_ref()
                    .is_some_and(|cur| cur.bcast != opts.bcast)
                {
                    return RespValue::error(
                        "ERR You can't switch BCAST mode on/off before disabling tracking for this client, and then re-enabling it with a different mode.",
                    );
                }
                if opts.bcast && (opts.optin || opts.optout) {
                    return RespValue::error("ERR OPTIN and OPTOUT are not compatible with BCAST");
                }
                if opts.optin && opts.optout {
                    return RespValue::error(
                        "ERR You can't specify both OPTIN mode and OPTOUT mode",
                    );
                }
                if let Some(cur) = &self.tracking
                    && ((opts.optin && cur.optout) || (opts.optout && cur.optin))
                {
                    return RespValue::error(
                        "ERR You can't switch OPTIN/OPTOUT mode before disabling tracking for this client, and then re-enabling it with a different mode.",
                    );
                }
                {
                    let mut tracking = self.state.tracking();
                    if opts.bcast
                        && let Err(e) = tracking.check_prefixes(self.client_id, &opts.prefixes)
                    {
                        return RespValue::error(e);
                    }
                    tracking.enable(self.client_id, &opts, self.tracking_tx.clone());
                }
                if self.tracking.is_none() {
                    self.tracking_caching = false;
                }
                opts.prefixes.clear();
                self.tracking = Some(opts);
            }
            "OFF" => self.disable_tracking(),
            _ => return RespValue::error("ERR syntax error"),
        }
        self.sync_handle();
        RespValue::ok()
    }

    /// Turn tracking off for this client (CLIENT TRACKING OFF, RESET).
    fn disable_tracking(&mut self) {
        if self.tracking.take().is_some() {
            self.state.tracking().disable(self.client_id);
        }
        self.tracking_caching = false;
    }

    /// CLIENT TRACKINGINFO: flags, redirect and BCAST prefixes.
    fn client_trackinginfo(&self) -> RespValue {
        let bulk = |s: &'static str| RespValue::bulk_string(Bytes::from_static(s.as_bytes()));
        let mut flags = Vec::new();
        let mut prefixes = Vec::new();
        let redirect = match &self.tracking {
            None => {
                flags.push(bulk("off"));
                -1
            }
            Some(t) => {
                let (broken, pfx) = self
                    .state
                    .tracking()
                    .client_info(self.client_id)
                    .unwrap_or_default();
                flags.push(bulk("on"));
                if t.bcast {
                    flags.push(bulk("bcast"));
                }
                if t.optin {
                    flags.push(bulk("optin"));
                    if self.tracking_caching {
                        flags.push(bulk("caching-yes"));
                    }
                }
                if t.optout {
                    flags.push(bulk("optout"));
                    if self.tracking_caching {
                        flags.push(bulk("caching-no"));
                    }
                }
                if t.noloop {
                    flags.push(bulk("noloop"));
                }
                if broken {
                    flags.push(bulk("broken_redirect"));
                }
                prefixes = pfx.into_iter().map(RespValue::bulk_string).collect();
                t.redirect as i64
            }
        };
        RespValue::Map(vec![
            (bulk("flags"), RespValue::RespSet(flags)),
            (bulk("redirect"), RespValue::integer(redirect)),
            (bulk("prefixes"), RespValue::array(prefixes)),
        ])
    }

    /// CLIENT KILL ip:port | CLIENT KILL <filter> <value> [...]
    fn client_kill(&mut self, args: &[Bytes]) -> RespValue {
        use super::client_filter::ClientFilter;
        let old_form = args.len() == 3;
        let filter = match args.len() {
            0..=2 => return RespValue::wrong_arity("client|kill"),
            // Old form: CLIENT KILL addr (which may be this client).
            3 => ClientFilter::by_addr(String::from_utf8_lossy(&args[2]).into_owned()),
            _ => match ClientFilter::parse(args, 2, true, self.state.config.databases) {
                Ok(f) => f,
                Err(e) => return e,
            },
        };
        let mut killed = 0;
        for h in self.state.clients.all() {
            if !filter.matches(&h, self.client_id) {
                continue;
            }
            if h.id == self.client_id {
                self.close_after_reply = true;
            } else {
                h.kill();
            }
            killed += 1;
        }
        if !old_form {
            RespValue::integer(killed)
        } else if killed == 0 {
            RespValue::error("ERR No such client")
        } else {
            RespValue::ok()
        }
    }

    /// WAITAOF numlocal numreplicas timeout
    ///
    /// Blocks until this client's previous writes are fsynced to the local AOF
    /// (when numlocal > 0) and acknowledged by numreplicas replicas, or until
    /// timeout ms elapse (0 = forever). Replies `[local_acks, replica_acks]`.
    /// rCache has no replication yet, so replica_acks is always 0.
    async fn handle_waitaof(&mut self, args: &[Bytes]) -> RespValue {
        if args.len() != 4 {
            return RespValue::wrong_arity("waitaof");
        }
        let parse = |b: &Bytes| -> Option<i64> { std::str::from_utf8(b).ok()?.parse().ok() };
        let (Some(numlocal), Some(numreplicas)) = (parse(&args[1]), parse(&args[2])) else {
            return RespValue::error("ERR value is not an integer or out of range");
        };
        if numlocal < 0 || numreplicas < 0 {
            return RespValue::error("ERR value is out of range, must be positive");
        }
        let timeout_ms = match parse(&args[3]) {
            Some(t) if t >= 0 => t as u64,
            Some(_) => return RespValue::error("ERR timeout is negative"),
            None => return RespValue::error("ERR timeout is not an integer or out of range"),
        };
        let deadline = (timeout_ms > 0)
            .then(|| tokio::time::Instant::now() + std::time::Duration::from_millis(timeout_ms));

        let target = self.last_aof_offset;
        let fsynced_rx = {
            let mut aof = self.state.aof_writer.lock().await;
            match aof.as_mut() {
                None if numlocal > 0 => {
                    return RespValue::error(
                        "ERR WAITAOF cannot be used when numlocal is set but appendonly is disabled.",
                    );
                }
                None => None,
                Some(writer) => {
                    // appendfsync no never fsyncs on its own; do it on demand.
                    if numlocal > 0
                        && writer.fsync_mode() == crate::persistence::aof::FsyncMode::No
                        && writer.has_unsynced()
                        && let Err(e) = writer.fsync_now()
                    {
                        tracing::error!("AOF fsync error: {}", e);
                    }
                    Some(writer.subscribe_fsynced())
                }
            }
        };

        let local_acks = match fsynced_rx {
            None => 0,
            // Not waiting on the local AOF: report its current state.
            Some(rx) if numlocal == 0 => i64::from(*rx.borrow() >= target),
            Some(mut rx) => {
                let wait = rx.wait_for(|off| *off >= target);
                let synced = match deadline {
                    Some(d) => matches!(tokio::time::timeout_at(d, wait).await, Ok(Ok(_))),
                    None => wait.await.is_ok(),
                };
                i64::from(synced)
            }
        };

        // No replicas can ever acknowledge: honor the timeout like Redis does
        // when too few replicas are connected.
        if numreplicas > 0 && (numlocal == 0 || local_acks > 0) {
            match deadline {
                Some(d) => tokio::time::sleep_until(d).await,
                None => std::future::pending::<()>().await,
            }
        }

        RespValue::array(vec![RespValue::integer(local_acks), RespValue::integer(0)])
    }

    /// Send this command to MONITOR clients, if any are connected.
    fn feed_monitors(&self, cmd_name: &str, args: &[Bytes]) {
        // Like Redis, unknown commands and arity errors are never shown.
        if self.state.monitors.is_active()
            && self.state.registry.validate(args).is_ok()
            && let Some(line) =
                super::monitor::format_line(cmd_name, self.db_index, &self.peer_addr, args)
        {
            self.state.monitors.broadcast(line);
        }
    }

    /// Build the HELLO response, using Map for RESP3 and flat Array for RESP2.
    fn build_hello_response(&self, proto: u8) -> RespValue {
        let (server_name, version) = super::info::wire_identity();
        let entries = vec![
            // Valkey's name and the Valkey release rCache follows: clients
            // (valkey-cli among them) decide on features from them.
            (
                RespValue::bulk_string(Bytes::from("server")),
                RespValue::bulk_string(Bytes::from(server_name)),
            ),
            (
                RespValue::bulk_string(Bytes::from("version")),
                RespValue::bulk_string(Bytes::from(version)),
            ),
            (
                RespValue::bulk_string(Bytes::from("proto")),
                RespValue::integer(proto as i64),
            ),
            (
                RespValue::bulk_string(Bytes::from("id")),
                RespValue::integer(self.client_id as i64),
            ),
            (
                RespValue::bulk_string(Bytes::from("mode")),
                RespValue::bulk_string(Bytes::from("standalone")),
            ),
            (
                RespValue::bulk_string(Bytes::from("role")),
                RespValue::bulk_string(Bytes::from("master")),
            ),
            (
                RespValue::bulk_string(Bytes::from("modules")),
                RespValue::array(vec![]),
            ),
        ];
        let mut entries = entries;
        let zone = crate::runtime_config::get()
            .value("availability-zone")
            .unwrap_or_default();
        if !zone.is_empty() {
            entries.push((
                RespValue::bulk_string(Bytes::from("availability_zone")),
                RespValue::bulk_string(Bytes::from(zone)),
            ));
        }

        if proto == 3 {
            RespValue::Map(entries)
        } else {
            // RESP2: flat array of key, value, key, value, ...
            let mut flat = Vec::with_capacity(entries.len() * 2);
            for (k, v) in entries {
                flat.push(k);
                flat.push(v);
            }
            RespValue::array(flat)
        }
    }

    /// Convert RESP2 nulls to the RESP3 null at any depth for RESP3 clients.
    /// Command-specific reshaping (maps, doubles, ...) happens in
    /// `resp3::Hint::apply`.
    fn convert_to_resp3(&self, value: RespValue) -> RespValue {
        if self.resp_version < 3 {
            // RESP2 clients can't parse RESP3 types: downgrade them.
            return super::resp3::to_resp2(value);
        }
        super::resp3::nulls_to_resp3(value)
    }

    async fn handle_namespace(&mut self, args: &[Bytes]) -> RespValue {
        if args.len() < 2 {
            return RespValue::error("ERR wrong number of arguments for 'namespace' command");
        }
        let subcmd = String::from_utf8_lossy(&args[1]).to_uppercase();
        match subcmd.as_str() {
            "CREATE" => {
                if args.len() < 3 {
                    return RespValue::wrong_arity("namespace|create");
                }
                let name = String::from_utf8_lossy(&args[2]).to_string();
                let mut namespaces = self.state.namespaces.lock().await;
                if namespaces.contains_key(&name) {
                    return RespValue::error(format!("ERR namespace '{}' already exists", name));
                }
                let databases = self.state.config.databases;
                namespaces.insert(name, crate::storage::Store::new(databases));
                RespValue::ok()
            }
            "SELECT" => {
                if args.len() < 3 {
                    return RespValue::wrong_arity("namespace|select");
                }
                let name = String::from_utf8_lossy(&args[2]).to_string();
                if name == "default" || name.is_empty() {
                    self.namespace = None;
                    return RespValue::ok();
                }
                let namespaces = self.state.namespaces.lock().await;
                if namespaces.contains_key(&name) {
                    drop(namespaces);
                    self.namespace = Some(name);
                    self.db_index = 0;
                    RespValue::ok()
                } else {
                    RespValue::error(format!("ERR namespace '{}' does not exist", name))
                }
            }
            "LIST" => {
                let namespaces = self.state.namespaces.lock().await;
                let mut names: Vec<RespValue> =
                    vec![RespValue::bulk_string(Bytes::from("default"))];
                for name in namespaces.keys() {
                    names.push(RespValue::bulk_string(Bytes::from(name.clone())));
                }
                RespValue::array(names)
            }
            "DELETE" => {
                if args.len() < 3 {
                    return RespValue::wrong_arity("namespace|delete");
                }
                let name = String::from_utf8_lossy(&args[2]).to_string();
                if name == "default" {
                    return RespValue::error("ERR cannot delete the default namespace");
                }
                let mut namespaces = self.state.namespaces.lock().await;
                if namespaces.remove(&name).is_some() {
                    // If current connection was using this namespace, reset to default
                    if self.namespace.as_deref() == Some(&name) {
                        self.namespace = None;
                        self.db_index = 0;
                    }
                    RespValue::ok()
                } else {
                    RespValue::error(format!("ERR namespace '{}' does not exist", name))
                }
            }
            "INFO" => {
                if args.len() < 3 {
                    // Info about current namespace
                    let name = self
                        .namespace
                        .clone()
                        .unwrap_or_else(|| "default".to_string());
                    return RespValue::array(vec![
                        RespValue::bulk_string(Bytes::from("name")),
                        RespValue::bulk_string(Bytes::from(name)),
                    ]);
                }
                let name = String::from_utf8_lossy(&args[2]).to_string();
                if name == "default" {
                    let store = self.state.store.lock().await;
                    let total_keys: usize = (0..store.db_count()).map(|i| store.db(i).len()).sum();
                    RespValue::array(vec![
                        RespValue::bulk_string(Bytes::from("name")),
                        RespValue::bulk_string(Bytes::from("default")),
                        RespValue::bulk_string(Bytes::from("keys")),
                        RespValue::integer(total_keys as i64),
                    ])
                } else {
                    let namespaces = self.state.namespaces.lock().await;
                    if let Some(ns_store) = namespaces.get(&name) {
                        let total_keys: usize =
                            (0..ns_store.db_count()).map(|i| ns_store.db(i).len()).sum();
                        RespValue::array(vec![
                            RespValue::bulk_string(Bytes::from("name")),
                            RespValue::bulk_string(Bytes::from(name)),
                            RespValue::bulk_string(Bytes::from("keys")),
                            RespValue::integer(total_keys as i64),
                        ])
                    } else {
                        RespValue::error(format!("ERR namespace '{}' does not exist", name))
                    }
                }
            }
            _ => RespValue::error(format!(
                "ERR unknown subcommand or wrong number of arguments for 'namespace|{}'",
                subcmd.to_lowercase()
            )),
        }
    }

    /// Record a failed AUTH/HELLO attempt keyed by peer IP and, once more than
    /// `BACKOFF_AFTER` failures have accumulated for that IP, sleep with
    /// exponential backoff before returning the failure. Tracking per IP (rather
    /// than per connection) means an attacker cannot reset the delay by opening
    /// a new connection for each guess. The counter decays after an idle window.
    async fn auth_backoff(&mut self) {
        const BACKOFF_AFTER: u32 = 5;
        const MAX_BACKOFF: std::time::Duration = std::time::Duration::from_secs(5);
        const DECAY: std::time::Duration = std::time::Duration::from_secs(60);

        let ip = match self.peer_ip {
            Some(ip) => ip,
            None => return,
        };

        let failures = {
            let now = std::time::Instant::now();
            let mut map = self.state.auth_failures.lock().await;
            let entry = map.entry(ip).or_insert((0, now));
            // Reset the counter if the last failure was long enough ago.
            if now.duration_since(entry.1) > DECAY {
                entry.0 = 0;
            }
            entry.0 = entry.0.saturating_add(1);
            entry.1 = now;
            entry.0
        };

        if failures <= BACKOFF_AFTER {
            return;
        }
        let over = failures - BACKOFF_AFTER;
        let ms: u64 = 100u64.saturating_mul(1u64 << over.min(10));
        let delay = std::time::Duration::from_millis(ms).min(MAX_BACKOFF);
        tokio::time::sleep(delay).await;
    }

    fn auth_success(&mut self, username: String) {
        self.authenticated = true;
        self.ever_authenticated = true;
        self.acl_user.set(&username);
        super::clients::ClientHandle::set_text(&self.handle.user, &username);
        self.auth_username = username;
        // Clear this IP's accumulated failures on a successful auth.
        if let Some(ip) = self.peer_ip
            && let Ok(mut map) = self.state.auth_failures.try_lock()
        {
            map.remove(&ip);
        }
    }

    /// ACL check of a command about to run (or be queued). Refusals are
    /// logged; `Err` is the NOPERM reply.
    fn acl_check(&mut self, cmd_name: &str, args: &[Bytes]) -> Result<(), String> {
        use crate::command::acl;
        // Fast path (e.g. the default user): one atomic load and a flag.
        if self.acl_user.get().is_some_and(|u| u.unrestricted()) {
            return Ok(());
        }
        let user = self.acl_user.get().cloned();
        // Unknown commands and wrong arity are reported as such (Redis
        // checks them before the ACL).
        if self.state.registry.validate(args).is_err() {
            return Ok(());
        }
        // Queued commands are checked against the database they will run
        // in; EXEC itself against the current one.
        let db = if self.in_multi && cmd_name != "EXEC" {
            self.tx_db
        } else {
            self.db_index
        };
        let result = match &user {
            Some(u) => acl::check(u, cmd_name, args, db),
            None => Err(acl::Refusal::command(cmd_name)),
        };
        result.map_err(|r| {
            let ctx = if self.in_multi {
                acl::Context::Multi
            } else {
                acl::Context::Toplevel
            };
            r.log(&self.auth_username, ctx, self.handle.info_line());
            format!("NOPERM {}", r.message(&self.auth_username, false))
        })
    }

    /// EXEC-time ACL check of a queued command. `Err` is the reason text.
    fn acl_check_exec(&mut self, cmd_name: &str, args: &[Bytes]) -> Result<(), &'static str> {
        use crate::command::acl;
        let user = self.acl_user.get().cloned();
        let result = match &user {
            Some(u) => acl::check(u, cmd_name, args, self.db_index),
            None => Err(acl::Refusal::command(cmd_name)),
        };
        result.map_err(|r| {
            r.log(
                &self.auth_username,
                acl::Context::Multi,
                self.handle.info_line(),
            );
            r.exec_reason()
        })
    }

    /// A failed AUTH / HELLO AUTH: log it (ACL LOG, INFO) and slow down
    /// brute-force attempts.
    async fn auth_failed(&mut self, username: &[u8], command: &[u8]) -> RespValue {
        let ctx = if self.in_multi {
            crate::command::acl::Context::Multi
        } else {
            crate::command::acl::Context::Toplevel
        };
        crate::command::acl::log_auth_failure(
            &String::from_utf8_lossy(username),
            command,
            ctx,
            self.handle.info_line(),
        );
        self.auth_backoff().await;
        RespValue::error("WRONGPASS invalid username-password pair or user is disabled.")
    }

    async fn handle_auth(&mut self, args: &[Bytes]) -> RespValue {
        if args.len() < 2 {
            return RespValue::wrong_arity("auth");
        }
        if args.len() > 3 {
            return RespValue::error("ERR syntax error");
        }
        let (username, password) = if args.len() == 3 {
            (args[1].clone(), &args[2])
        } else {
            // The one-argument form authenticates the default user, and is
            // an error when that user has no password.
            if crate::command::acl::default_user_nopass() {
                return RespValue::error(
                    "ERR AUTH <password> called without any password configured for the default user. Are you sure your configuration is correct?",
                );
            }
            (Bytes::from_static(b"default"), &args[1])
        };
        let name = String::from_utf8_lossy(&username).into_owned();
        match crate::command::acl::authenticate(&name, password) {
            crate::command::acl::AuthOutcome::Ok => {
                self.auth_success(name);
                RespValue::ok()
            }
            crate::command::acl::AuthOutcome::Denied => self.auth_failed(&username, &args[0]).await,
        }
    }

    // === Pub/Sub handlers ===

    fn subscription_set(&mut self, kind: SubKind) -> &mut HashSet<Bytes> {
        match kind {
            SubKind::Channel => &mut self.subscribed_channels,
            SubKind::Pattern => &mut self.subscribed_patterns,
            SubKind::Shard => &mut self.subscribed_shard,
        }
    }

    /// The count Redis reports in (un)subscribe replies: channels plus
    /// patterns, or shard channels for the shard commands.
    fn subscription_count(&self, kind: SubKind) -> usize {
        match kind {
            SubKind::Shard => self.subscribed_shard.len(),
            _ => self.subscribed_channels.len() + self.subscribed_patterns.len(),
        }
    }

    /// (P|S)SUBSCRIBE and (P|S)UNSUBSCRIBE: one reply per name; without
    /// names, UNSUBSCRIBE forms drop every subscription of their kind.
    async fn handle_subscription(
        &mut self,
        kind: SubKind,
        subscribe: bool,
        args: &[Bytes],
    ) -> RespValue {
        let verb = kind.verb(subscribe);
        if subscribe && args.len() < 2 {
            return RespValue::wrong_arity(verb);
        }
        let names: Vec<Bytes> = if args.len() > 1 {
            args[1..].to_vec()
        } else {
            self.subscription_set(kind).iter().cloned().collect()
        };
        if names.is_empty() {
            return RespValue::array(vec![
                RespValue::bulk_string(Bytes::from_static(verb.as_bytes())),
                RespValue::Null,
                RespValue::integer(0),
            ]);
        }

        let mut responses = Vec::with_capacity(names.len());
        {
            let state = Arc::clone(&self.state);
            let mut pubsub = state.pubsub();
            for name in names {
                if subscribe {
                    let tx = self.pubsub_tx.clone().expect("pub/sub sender is set");
                    pubsub.subscribe(kind, self.client_id, name.clone(), &tx);
                    if self.subscription_set(kind).insert(name.clone()) {
                        self.sub_mem += name.len() + CLIENT_ENTRY_OVERHEAD;
                    }
                } else {
                    pubsub.unsubscribe(kind, self.client_id, &name);
                    if self.subscription_set(kind).remove(&name) {
                        self.sub_mem = self
                            .sub_mem
                            .saturating_sub(name.len() + CLIENT_ENTRY_OVERHEAD);
                    }
                }
                responses.push(RespValue::array(vec![
                    RespValue::bulk_string(Bytes::from_static(verb.as_bytes())),
                    RespValue::bulk_string(name),
                    RespValue::integer(self.subscription_count(kind) as i64),
                ]));
            }
        }

        // Every reply but the last is written here; the last is returned.
        let last = responses.pop().expect("at least one name");
        for resp in responses {
            let data = self.pubsub_frame(resp).serialize();
            self.out_push(data);
        }
        last
    }

    async fn handle_pubsub_cmd(&self, args: &[Bytes]) -> RespValue {
        if args.len() < 2 {
            return RespValue::wrong_arity("pubsub");
        }

        let subcmd = String::from_utf8_lossy(&args[1]).to_uppercase();
        if subcmd == "HELP" && args.len() == 2 {
            return crate::command::parse::help_reply(
                "PUBSUB",
                &[
                    "CHANNELS [<pattern>]",
                    "    Return the currently active channels matching a <pattern> (default: '*').",
                    "NUMPAT",
                    "    Return number of subscriptions to patterns.",
                    "NUMSUB [<channel> ...]",
                    "    Return the number of subscribers for the specified channels, excluding",
                    "    pattern subscriptions(default: no channels).",
                    "SHARDCHANNELS [<pattern>]",
                    "    Return the currently active shard level channels matching a <pattern> (default: '*').",
                    "SHARDNUMSUB [<shardchannel> ...]",
                    "    Return the number of subscribers for the specified shard level channel(s)",
                ],
            );
        }
        let bad_arity = || {
            RespValue::error(format!(
                "ERR unknown subcommand or wrong number of arguments for 'pubsub|{}'",
                subcmd.to_lowercase()
            ))
        };
        let pubsub = self.state.pubsub();
        let channels = |kind: SubKind| {
            let pattern = args.get(2).map(|p| String::from_utf8_lossy(p).into_owned());
            RespValue::array(
                pubsub
                    .active(kind, pattern.as_deref())
                    .into_iter()
                    .map(RespValue::bulk_string)
                    .collect(),
            )
        };
        let numsub = |kind: SubKind| {
            let mut out = Vec::with_capacity((args.len() - 2) * 2);
            for name in &args[2..] {
                out.push(RespValue::bulk_string(name.clone()));
                out.push(RespValue::integer(pubsub.subscribers(kind, name) as i64));
            }
            RespValue::array(out)
        };
        match subcmd.as_str() {
            "CHANNELS" if args.len() <= 3 => channels(SubKind::Channel),
            "SHARDCHANNELS" if args.len() <= 3 => channels(SubKind::Shard),
            "NUMSUB" => numsub(SubKind::Channel),
            "SHARDNUMSUB" => numsub(SubKind::Shard),
            // Unique patterns, however many clients share each.
            "NUMPAT" if args.len() == 2 => RespValue::integer(pubsub.pattern_count() as i64),
            _ => bad_arity(),
        }
    }

    /// The OOM error if `args` must be refused for lack of memory.
    async fn oom_refusal(&mut self, cmd_name: &str, args: &[Bytes]) -> Option<String> {
        let cfg = crate::runtime_config::get();
        let max = cfg.maxmemory();
        // While clients are paused nothing is evicted, and nothing is
        // refused for memory either (as in Valkey).
        if max == 0 || crate::memory::used() <= max || self.state.active_pause().is_some() {
            return None;
        }
        let refused = if cmd_name == "EXEC" {
            self.in_multi
                && self
                    .tx_queue
                    .iter()
                    .any(|q| crate::command::command_info::is_denyoom(q))
        } else if self.in_multi {
            !matches!(cmd_name, "DISCARD" | "QUIT" | "RESET")
        } else {
            crate::command::command_info::is_denyoom(args)
        };
        if !refused {
            return None;
        }
        // Give the eviction policy a chance first.
        let mut store = self.lock_store().await;
        let over = store
            .check_memory_limit(
                max,
                cfg.maxmemory_policy_name(),
                cfg.maxmemory_samples(),
                cfg.lfu_log_factor(),
                cfg.lfu_decay_time(),
            )
            .is_err();
        self.process_tracking(&mut store, false);
        over.then(|| OOM_ERROR.to_string())
    }

    // === Transaction handlers ===

    /// A command refused before running (Redis's rejectCommand): it flags an
    /// open transaction, and a refused EXEC discards the transaction instead.
    fn reject(&mut self, cmd_name: &str, error: String) -> RespValue {
        if self.in_multi && cmd_name == "EXEC" {
            self.in_multi = false;
            self.tx_queue.clear();
            self.tx_error = false;
            self.watch_keys.clear();
            return RespValue::error(format!(
                "EXECABORT Transaction discarded because of: {}",
                error.strip_prefix('-').unwrap_or(&error)
            ));
        }
        self.tx_error |= self.in_multi;
        self.rejected = true;
        RespValue::error(error)
    }

    fn handle_multi(&mut self) -> RespValue {
        if self.in_multi {
            return RespValue::error("ERR MULTI calls can not be nested");
        }
        self.in_multi = true;
        self.tx_db = self.db_index;
        self.tx_queue.clear();
        self.tx_error = false;
        RespValue::ok()
    }

    async fn handle_exec(&mut self, exec_args: &[Bytes]) -> RespValue {
        if !self.in_multi {
            return RespValue::error("ERR EXEC without MULTI");
        }

        self.in_multi = false;

        if self.tx_error {
            self.tx_queue.clear();
            self.tx_error = false;
            self.watch_keys.clear();
            return RespValue::error("EXECABORT Transaction discarded because of previous errors.");
        }

        crate::command::acl::set_current(&self.auth_username, Some(&self.handle));

        // A transaction containing writes waits for CLIENT PAUSE WRITE.
        let pausable = self
            .tx_queue
            .iter()
            .find(|a| pausable_on_write_pause(&String::from_utf8_lossy(&a[0]).to_uppercase(), a));
        if let Some(args) = pausable.cloned() {
            let name = String::from_utf8_lossy(&args[0]).to_uppercase();
            self.wait_if_paused(&name, &args).await;
        } else if self.state.active_pause().is_some_and(|(_, all)| all) {
            self.wait_if_paused("EXEC", &[]).await;
        }

        // Acquire store lock ONCE for the entire transaction (WATCH check + all
        // commands). Locked through a cloned Arc so connection-level commands
        // queued in the transaction (CLIENT ...) can run in between.
        let state = Arc::clone(&self.state);
        let mut store = state.store.lock().await;

        // Check WATCH keys under the same lock
        if !self.watch_keys.is_empty() {
            for ((db_index, key), version) in &self.watch_keys {
                let current_version = compute_key_version(store.db_mut(*db_index), key);
                if *version != current_version {
                    self.tx_queue.clear();
                    self.watch_keys.clear();
                    return RespValue::NullArray;
                }
            }
        }
        self.watch_keys.clear();

        // EXEC conditions (IFEQ / IFNE / NX / XX): the transaction runs only
        // if all of them hold in the current database.
        match crate::command::transaction::exec_conditions_hold(
            store.db_mut(self.db_index),
            &exec_args[1..],
        ) {
            Ok(true) => {}
            Ok(false) => {
                self.tx_queue.clear();
                return RespValue::NullArray;
            }
            Err(e) => {
                self.tx_queue.clear();
                return RespValue::error(format!(
                    "EXECABORT Transaction discarded because of: {}",
                    e
                ));
            }
        }

        // Execute all queued commands atomically under the same lock
        let queued = std::mem::take(&mut self.tx_queue);
        let mut results = Vec::with_capacity(queued.len());
        // Keys touched by successful writes (WAITAOF waits for their offset).
        let mut written_keys: Vec<Bytes> = Vec::new();
        let mut aof_entries: Vec<super::aof_log::Entry> = Vec::new();

        // BGSAVE inside the transaction is scheduled for after it.
        store.set_in_exec(true);
        for args in queued {
            let name = String::from_utf8_lossy(&args[0]).to_uppercase();
            let is_write = crate::persistence::propagate::is_write_command(&name);
            let logged = (is_write || self.state.aof_active).then(|| args.clone());
            let resp3_hint =
                (self.resp_version == 3).then(|| super::resp3::Hint::new(&name, &args));
            let exec_db = self.db_index;
            let started = std::time::Instant::now();
            let (result, args) = if let Err(reason) = self.acl_check_exec(&name, &args) {
                let e = RespValue::error(format!(
                    "NOPERM ACLs rules changed between the moment the transaction was accumulated and the EXEC call. This command is no longer allowed for the following reason: {}",
                    reason
                ));
                (e, args)
            } else if name == "AUTH" {
                (self.handle_auth(&args).await, args)
            } else if name == "CLIENT" {
                (self.handle_client(&args).await, args)
            } else if name == "INFO" {
                (self.info_with_store(&store, &args).await, args)
            } else if is_memory_stats(&name, &args) {
                let clients = self.state.clients.total_memory() as u64;
                (super::info::memory_stats(&store, clients), args)
            } else if name == "SSUBSCRIBE" {
                // Redis denies it to clients that expect one reply per command.
                let e = RespValue::error("ERR SSUBSCRIBE isn't allowed for a DENY BLOCKING client");
                (e, args)
            } else if let Some((kind, subscribe)) = subscription_command(&name) {
                (self.handle_subscription(kind, subscribe, &args).await, args)
            } else {
                let mut ctx = CommandContext {
                    store: &mut store,
                    db_index: self.db_index,
                    args,
                    start_time: self.state.start_time,
                };
                let is_script = is_script_command(&name);
                if is_script {
                    crate::scripting_engine::stats::set_monitoring(self.state.monitors.is_active());
                }
                let track_reads = self.tracks_reads();
                if track_reads {
                    ctx.store.set_track_reads(true);
                }
                if crate::command::hotkeys::enabled() {
                    crate::command::hotkeys::record(ctx.db_index, &ctx.args);
                }
                let import_source = crate::storage::pause::ImportSourceGuard::new(
                    self.handle.has_flag(super::clients::flag::IMPORT_SOURCE),
                );
                let result = execute_maybe_long(&self.state.registry, &name, &mut ctx);
                drop(import_source);
                if crate::command::hotkeys::enabled() {
                    match name.as_str() {
                        "FLUSHALL" => crate::command::hotkeys::purge(None),
                        "FLUSHDB" => crate::command::hotkeys::purge(Some(ctx.db_index)),
                        _ => {}
                    }
                }
                if track_reads {
                    ctx.store.set_track_reads(false);
                }
                if is_script {
                    let mut drained = crate::scripting_engine::stats::drain();
                    for line in &drained.0.monitor_lines {
                        self.state.monitors.broadcast(line.clone());
                    }
                    for (call_args, usec) in std::mem::take(&mut drained.0.slow_calls) {
                        self.commandlog_record(&call_args, usec, 0, 0);
                    }
                    self.script_stats.push(drained);
                }
                self.db_index = ctx.db_index;
                (result, std::mem::take(&mut ctx.args))
            };
            let inner_us = started.elapsed().as_micros() as u64;
            self.commandlog_record(&args, inner_us, 0, 0);
            self.feed_monitors(&name, &args);
            if let RespValue::Error(e) = &result {
                self.state.record_error(e);
            }
            self.exec_stats.push((
                command_label(&args),
                inner_us,
                matches!(result, RespValue::Error(_)),
            ));
            if let Some(args) = logged {
                if self.state.aof_active {
                    aof_entries.extend(super::aof_log::command_entries(
                        &mut store, exec_db, &name, &args, &result,
                    ));
                }
                if is_write
                    && !matches!(result, RespValue::Error(_))
                    && let Some(key) = args.get(1)
                {
                    written_keys.push(key.clone());
                }
            }
            results.push(match resp3_hint {
                Some(hint) => hint.apply(result),
                None => result,
            });
        }
        store.set_in_exec(false);

        super::blocking::signal_ready(&self.state, &mut store);
        crate::notification::flush(&self.state, &mut store).await;
        self.process_tracking(&mut store, true);

        // Appended as MULTI ... EXEC while the store lock is held, so replay
        // applies the transaction atomically and in execution order.
        if let Some(off) = super::aof_log::append(&self.state, &aof_entries, true).await
            && !written_keys.is_empty()
        {
            self.last_aof_offset = off;
        }
        drop(store);

        RespValue::array(results)
    }

    fn handle_discard(&mut self) -> RespValue {
        if !self.in_multi {
            return RespValue::error("ERR DISCARD without MULTI");
        }
        self.in_multi = false;
        self.tx_queue.clear();
        self.tx_error = false;
        self.watch_keys.clear();
        RespValue::ok()
    }

    async fn handle_watch(&mut self, args: &[Bytes]) -> RespValue {
        if self.in_multi {
            return RespValue::error("ERR WATCH inside MULTI is not allowed");
        }

        let keys: Vec<Bytes> = args[1..].to_vec();
        // Versions are recorded from now on (before the lock, so every
        // write after this snapshot is versioned).
        if self.version_tracking.is_none() {
            self.version_tracking = Some(crate::storage::VersionTracking::start());
        }
        let mut store = self.state.store.lock().await;
        let db = store.db_mut(self.db_index);

        for key in keys {
            // Watching a key again keeps its first version (as in Valkey).
            if let std::collections::hash_map::Entry::Vacant(e) =
                self.watch_keys.entry((self.db_index, key))
            {
                let version = compute_key_version(db, &e.key().1);
                self.watch_mem += e.key().1.len() + CLIENT_ENTRY_OVERHEAD;
                e.insert(version);
            }
        }

        RespValue::ok()
    }

    fn handle_unwatch(&mut self) -> RespValue {
        self.watch_keys.clear();
        RespValue::ok()
    }
}

/// Compute a simple version/fingerprint of a key's value for WATCH.
/// Returns None if the key doesn't exist.
///
/// Fast path: every Database mutation bumps `db.key_version(key)`, so for any
/// existing key we just return that counter — O(1) regardless of value size.
/// We keep the content-hashing fallback below for keys that pre-date the
/// version counter (e.g., freshly loaded RDB) where the version is unset.
fn compute_key_version(db: &mut crate::storage::Database, key: &Bytes) -> Option<u64> {
    use std::collections::hash_map::DefaultHasher;
    use std::hash::{Hash, Hasher};

    if let Some(v) = db.key_version(key)
        && v != 0
    {
        return Some(v);
    }

    let obj = db.get(key)?;
    let mut hasher = DefaultHasher::new();

    match obj {
        crate::storage::RedisObject::String(b) => {
            0u8.hash(&mut hasher);
            b.hash(&mut hasher);
        }
        crate::storage::RedisObject::List(l) => {
            1u8.hash(&mut hasher);
            l.len().hash(&mut hasher);
            for item in l {
                item.hash(&mut hasher);
            }
        }
        crate::storage::RedisObject::Set(s) => {
            2u8.hash(&mut hasher);
            s.len().hash(&mut hasher);
            // Sort for deterministic hashing
            let mut items: Vec<&Bytes> = s.iter().collect();
            items.sort();
            for item in items {
                item.hash(&mut hasher);
            }
        }
        crate::storage::RedisObject::Hash(h) => {
            3u8.hash(&mut hasher);
            h.len().hash(&mut hasher);
            let mut entries: Vec<(&Bytes, &Bytes)> = h.iter().collect();
            entries.sort_by_key(|(k, _)| *k);
            for (k, v) in entries {
                k.hash(&mut hasher);
                v.hash(&mut hasher);
            }
        }
        crate::storage::RedisObject::SortedSet(z) => {
            4u8.hash(&mut hasher);
            z.len().hash(&mut hasher);
            for (member, score) in &z.members {
                member.hash(&mut hasher);
                score.to_bits().hash(&mut hasher);
            }
        }
        crate::storage::RedisObject::Stream(s) => {
            5u8.hash(&mut hasher);
            s.entries.len().hash(&mut hasher);
            s.last_id.ms.hash(&mut hasher);
            s.last_id.seq.hash(&mut hasher);
        }
        crate::storage::RedisObject::Json(v) => {
            6u8.hash(&mut hasher);
            let s = serde_json::to_string(v).unwrap_or_default();
            s.hash(&mut hasher);
        }
        crate::storage::RedisObject::PathHash(tree) => {
            7u8.hash(&mut hasher);
            tree.path_count().hash(&mut hasher);
            for (path, payload) in tree.iter() {
                path.hash(&mut hasher);
                let mut entries: Vec<(&Bytes, &Bytes)> = payload.iter().collect();
                entries.sort_by_key(|(k, _)| *k);
                for (k, v) in entries {
                    k.hash(&mut hasher);
                    v.hash(&mut hasher);
                }
            }
        }
    }

    Some(hasher.finish())
}

/// Run a command through the registry. Scripts can run for a long time
/// (until SCRIPT KILL), so they run in a way that keeps the other clients
/// of this runtime worker served (see `run::run_script_command`).
fn execute_maybe_long(
    registry: &crate::command::CommandRegistry,
    cmd_name: &str,
    ctx: &mut CommandContext,
) -> RespValue {
    if is_script_command(cmd_name) {
        let id = ctx.args.get(1).cloned().unwrap_or_default();
        crate::scripting_engine::run::run_script_command(&id, || registry.execute(ctx))
    } else {
        registry.execute(ctx)
    }
}

/// MEMORY STATS, which the connection answers (it knows the clients'
/// memory).
fn is_memory_stats(cmd_name: &str, args: &[Bytes]) -> bool {
    cmd_name == "MEMORY" && args.len() == 2 && args[1].eq_ignore_ascii_case(b"STATS")
}

/// Commands that run Lua scripts or functions.
fn is_script_command(cmd_name: &str) -> bool {
    matches!(
        cmd_name,
        "EVAL" | "EVALSHA" | "EVAL_RO" | "EVALSHA_RO" | "FCALL" | "FCALL_RO"
    )
}

/// Commands execute_command handles itself (or that may wait, like the
/// blocking ones) rather than passing them to run_command: they don't run
/// under the store lock kept by a pipeline batch.
fn handled_by_connection(cmd: &str) -> bool {
    matches!(
        cmd,
        "QUIT"
            | "AUTH"
            | "HELLO"
            | "RESET"
            | "CLIENT"
            | "SHUTDOWN"
            | "INFO"
            | "MEMORY"
            | "COMMAND"
            | "CONFIG"
            | "NAMESPACE"
            | "PUBSUB"
            | "MULTI"
            | "EXEC"
            | "DISCARD"
            | "WATCH"
            | "UNWATCH"
            | "MIGRATE"
            | "BGREWRITEAOF"
            | "WAITAOF"
            | "MONITOR"
            | "SELECT"
    ) || subscription_command(cmd).is_some()
        || super::blocking::is_blocking(cmd)
}

/// The pub/sub (un)subscribe commands: their namespace and whether they
/// subscribe.
fn subscription_command(cmd: &str) -> Option<(SubKind, bool)> {
    Some(match cmd {
        "SUBSCRIBE" => (SubKind::Channel, true),
        "UNSUBSCRIBE" => (SubKind::Channel, false),
        "PSUBSCRIBE" => (SubKind::Pattern, true),
        "PUNSUBSCRIBE" => (SubKind::Pattern, false),
        "SSUBSCRIBE" => (SubKind::Shard, true),
        "SUNSUBSCRIBE" => (SubKind::Shard, false),
        _ => return None,
    })
}

const OOM_ERROR: &str = "OOM command not allowed when used memory > 'maxmemory'.";
