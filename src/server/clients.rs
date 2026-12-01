//! Registry of connected clients for CLIENT LIST / INFO / KILL and the
//! `INFO clients` section.
//!
//! Each connection registers a [`ClientHandle`] and keeps its fields current
//! (atomics, so readers never block the connection). CLIENT KILL marks a
//! handle killed and notifies it; the connection closes at its next wait.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU8, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use tokio::sync::Notify;
use tokio::sync::mpsc::UnboundedSender;

use super::tracking::TrackingPush;

/// Client flag bits, rendered as Valkey's CLIENT LIST letters.
pub mod flag {
    pub const MONITOR: u32 = 1 << 0; // O
    pub const PUBSUB: u32 = 1 << 1; // P
    pub const MULTI: u32 = 1 << 2; // x
    pub const BLOCKED: u32 = 1 << 3; // b
    pub const TRACKING: u32 = 1 << 4; // t
    pub const DIRTY_CAS: u32 = 1 << 5; // d
    pub const NO_EVICT: u32 = 1 << 6; // e
    pub const NO_TOUCH: u32 = 1 << 7; // T
    pub const READONLY: u32 = 1 << 8; // r
    pub const TRACKING_BCAST: u32 = 1 << 9; // B
    pub const CLOSE_AFTER_REPLY: u32 = 1 << 10; // c
    pub const PRIORITY: u32 = 1 << 11; // H
    pub const IMPORT_SOURCE: u32 = 1 << 12; // I
}

/// Flags in CLIENT LIST order.
const FLAG_LETTERS: &[(u32, char)] = &[
    (flag::MONITOR, 'O'),
    (flag::PUBSUB, 'P'),
    (flag::MULTI, 'x'),
    (flag::BLOCKED, 'b'),
    (flag::TRACKING, 't'),
    (flag::TRACKING_BCAST, 'B'),
    (flag::DIRTY_CAS, 'd'),
    (flag::CLOSE_AFTER_REPLY, 'c'),
    (flag::READONLY, 'r'),
    (flag::NO_EVICT, 'e'),
    (flag::NO_TOUCH, 'T'),
    (flag::IMPORT_SOURCE, 'I'),
    (flag::PRIORITY, 'H'),
];

/// Client capabilities (CLIENT CAPA).
pub mod capa {
    /// Understands -REDIRECT replies (`r`).
    pub const REDIRECT: u8 = 1;
}

/// Base memory accounted to every client (Valkey reports its client struct
/// and static reply buffer); the rest of tot-mem is what the client uses.
const CLIENT_BASE_MEM: usize = 1024;

/// Client type, for TYPE filters and output-buffer limit classes.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum ClientType {
    Normal,
    Replica,
    Pubsub,
    Primary,
}

impl ClientType {
    pub fn by_name(name: &str) -> Option<Self> {
        match name.to_ascii_lowercase().as_str() {
            "normal" => Some(Self::Normal),
            "replica" | "slave" => Some(Self::Replica),
            "pubsub" => Some(Self::Pubsub),
            "master" | "primary" => Some(Self::Primary),
            _ => None,
        }
    }
}

pub struct ClientHandle {
    pub id: u64,
    pub addr: String,
    pub laddr: String,
    pub fd: i64,
    created: Instant,
    /// When the last command arrived (Unix ms, from the coarse clock the
    /// cron refreshes, like Valkey's `lastinteraction`).
    last_interaction_ms: AtomicU64,
    pub flags: AtomicU64,
    pub db: AtomicUsize,
    pub sub: AtomicUsize,
    pub psub: AtomicUsize,
    pub ssub: AtomicUsize,
    /// Queued commands inside MULTI, or -1.
    pub multi: AtomicI64,
    /// Bytes in the query buffer (while a command runs: including it).
    pub qbuf: AtomicUsize,
    /// Unused capacity of the query buffer.
    pub qbuf_free: AtomicUsize,
    pub resp: AtomicU8,
    pub redir: AtomicI64,
    pub name: Mutex<String>,
    pub lib_name: Mutex<String>,
    pub lib_ver: Mutex<String>,
    pub user: Mutex<String>,
    /// Last command, e.g. `client|list`.
    pub cmd: Mutex<String>,
    /// CLIENT CAPA bits.
    pub capa: AtomicU8,
    /// Watched keys.
    pub watch: AtomicUsize,
    /// Memory of watched keys and subscriptions.
    pub extra_mem: AtomicUsize,
    /// Memory of the commands queued in MULTI.
    pub multi_mem: AtomicUsize,
    /// Bytes read from / written to the client and commands it ran.
    pub net_in: AtomicU64,
    pub net_out: AtomicU64,
    pub cmds: AtomicU64,
    /// Output not yet written to the socket: replies batched for a
    /// pipeline plus queued pub/sub and MONITOR messages.
    pub obuf: AtomicUsize,
    /// When the output first went over the soft limit (ms since
    /// `created`, plus one), or 0.
    obuf_soft_since: AtomicU64,
    /// `total_memory()` as last added to the registry's total.
    mem_reported: AtomicUsize,
    killed: AtomicBool,
    /// Killed for its output-buffer limit: pending output is dropped.
    output_dropped: AtomicBool,
    kill_notify: Notify,
    /// Channel for client-side caching messages to this connection (it may
    /// be the redirect target of other clients).
    push_tx: Option<UnboundedSender<TrackingPush>>,
}

impl ClientHandle {
    pub fn new(id: u64, addr: String, laddr: String, fd: i64) -> Self {
        Self {
            id,
            addr,
            laddr,
            fd,
            created: Instant::now(),
            last_interaction_ms: AtomicU64::new(crate::storage::clock::now_unix_ms().max(0) as u64),
            flags: AtomicU64::new(0),
            db: AtomicUsize::new(0),
            sub: AtomicUsize::new(0),
            psub: AtomicUsize::new(0),
            ssub: AtomicUsize::new(0),
            multi: AtomicI64::new(-1),
            qbuf: AtomicUsize::new(0),
            qbuf_free: AtomicUsize::new(0),
            resp: AtomicU8::new(2),
            redir: AtomicI64::new(-1),
            name: Mutex::new(String::new()),
            lib_name: Mutex::new(String::new()),
            lib_ver: Mutex::new(String::new()),
            user: Mutex::new("default".to_string()),
            cmd: Mutex::new("NULL".to_string()),
            capa: AtomicU8::new(0),
            watch: AtomicUsize::new(0),
            extra_mem: AtomicUsize::new(0),
            multi_mem: AtomicUsize::new(0),
            net_in: AtomicU64::new(0),
            net_out: AtomicU64::new(0),
            cmds: AtomicU64::new(0),
            obuf: AtomicUsize::new(0),
            obuf_soft_since: AtomicU64::new(0),
            mem_reported: AtomicUsize::new(0),
            killed: AtomicBool::new(false),
            output_dropped: AtomicBool::new(false),
            kill_notify: Notify::new(),
            push_tx: None,
        }
    }

    /// Attach the connection's client-side caching message channel.
    pub fn with_push_sender(mut self, tx: UnboundedSender<TrackingPush>) -> Self {
        self.push_tx = Some(tx);
        self
    }

    pub fn touch(&self) {
        self.last_interaction_ms.store(
            crate::storage::clock::lru_clock_ms().max(0) as u64,
            Ordering::Relaxed,
        );
    }

    pub fn set_flag(&self, bit: u32, on: bool) {
        if on {
            self.flags.fetch_or(bit as u64, Ordering::Relaxed);
        } else {
            self.flags.fetch_and(!(bit as u64), Ordering::Relaxed);
        }
    }

    pub fn has_flag(&self, bit: u32) -> bool {
        self.flags.load(Ordering::Relaxed) & bit as u64 != 0
    }

    pub fn set_text(field: &Mutex<String>, value: &str) {
        if let Ok(mut f) = field.lock() {
            value.clone_into(&mut f);
        }
    }

    /// Whether a text field holds `value` (without copying it out).
    pub fn text_is(field: &Mutex<String>, value: &str) -> bool {
        field.lock().is_ok_and(|f| *f == value)
    }

    fn text(field: &Mutex<String>) -> String {
        field.lock().map(|f| f.clone()).unwrap_or_default()
    }

    pub fn name(&self) -> String {
        Self::text(&self.name)
    }

    pub fn user(&self) -> String {
        Self::text(&self.user)
    }

    pub fn lib_name(&self) -> String {
        Self::text(&self.lib_name)
    }

    pub fn lib_ver(&self) -> String {
        Self::text(&self.lib_ver)
    }

    pub fn age_secs(&self) -> u64 {
        self.created.elapsed().as_secs()
    }

    pub fn idle_secs(&self) -> u64 {
        let now = crate::storage::clock::now_unix_ms().max(0) as u64;
        now.saturating_sub(self.last_interaction_ms.load(Ordering::Relaxed)) / 1000
    }

    /// The client's type (MONITOR clients count as normal, as in Valkey).
    pub fn client_type(&self) -> ClientType {
        if self.is_pubsub() {
            ClientType::Pubsub
        } else {
            ClientType::Normal
        }
    }

    /// The `flags=` letters of CLIENT LIST.
    pub fn flag_letters(&self) -> String {
        let f = self.flags.load(Ordering::Relaxed);
        let mut out: String = FLAG_LETTERS
            .iter()
            .filter(|(bit, _)| f & *bit as u64 != 0)
            .map(|(_, c)| *c)
            .collect();
        if out.is_empty() {
            out.push('N');
        }
        out
    }

    /// The `capa=` letters of CLIENT LIST.
    pub fn capa_letters(&self) -> &'static str {
        if self.capa.load(Ordering::Relaxed) & capa::REDIRECT != 0 {
            "r"
        } else {
            ""
        }
    }

    /// Memory used by the client (CLIENT LIST tot-mem, client eviction).
    pub fn total_memory(&self) -> usize {
        CLIENT_BASE_MEM
            + self.qbuf.load(Ordering::Relaxed)
            + self.qbuf_free.load(Ordering::Relaxed)
            + self.obuf.load(Ordering::Relaxed)
            + self.extra_mem.load(Ordering::Relaxed)
            + self.multi_mem.load(Ordering::Relaxed)
    }

    /// Account `bytes` of output queued for this client and enforce
    /// client-output-buffer-limit for its class: past the hard limit, or
    /// past the soft limit for longer than its seconds, the client is
    /// killed. Returns false when the client is (now) killed, so the
    /// output can be dropped. O(1).
    pub fn obuf_add(&self, bytes: usize) -> bool {
        let pending = self.obuf.fetch_add(bytes, Ordering::Relaxed) + bytes;
        self.check_obuf_limit(pending)
    }

    /// Output written to the socket (or dropped).
    pub fn obuf_sub(&self, bytes: usize) {
        let _ = self
            .obuf
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |v| {
                Some(v.saturating_sub(bytes))
            });
    }

    /// Check the output-buffer limits against `pending` bytes.
    pub fn check_obuf_limit(&self, pending: usize) -> bool {
        use crate::runtime_config::ClientClass;
        if self.is_killed() {
            return false;
        }
        let class = match self.client_type() {
            ClientType::Pubsub => ClientClass::Pubsub,
            ClientType::Replica => ClientClass::Replica,
            _ => ClientClass::Normal,
        };
        let limit = crate::runtime_config::get().obuf_limit(class);
        let pending = pending as u64;
        let mut over = limit.hard > 0 && pending >= limit.hard;
        if !over && limit.soft > 0 {
            if pending >= limit.soft {
                let now = self.created.elapsed().as_millis() as u64 + 1;
                let since = self.obuf_soft_since.load(Ordering::Relaxed);
                if since == 0 {
                    self.obuf_soft_since.store(now, Ordering::Relaxed);
                    over = limit.soft_seconds == 0;
                } else {
                    over = now - since >= limit.soft_seconds * 1000;
                }
            } else {
                self.obuf_soft_since.store(0, Ordering::Relaxed);
            }
        }
        if over {
            OBUF_DISCONNECTIONS.fetch_add(1, Ordering::Relaxed);
            tracing::warn!(
                "Client id={} addr={} scheduled to be closed ASAP for overcoming of output buffer limits.",
                self.id,
                self.addr
            );
            self.output_dropped.store(true, Ordering::Relaxed);
            self.kill();
            return false;
        }
        true
    }

    /// The client was killed for its output-buffer limit (its pending
    /// output must not be written).
    pub fn output_dropped(&self) -> bool {
        self.output_dropped.load(Ordering::Relaxed)
    }

    /// Re-check the soft limit of a client whose output is stuck (no new
    /// output arrives to trigger the check).
    pub fn recheck_obuf_limit(&self) {
        let pending = self.obuf.load(Ordering::Relaxed);
        if pending > 0 {
            self.check_obuf_limit(pending);
        }
    }

    /// Ask this client's connection to close.
    pub fn kill(&self) {
        self.killed.store(true, Ordering::Release);
        self.kill_notify.notify_one();
    }

    pub fn is_killed(&self) -> bool {
        self.killed.load(Ordering::Acquire)
    }

    /// Resolves when the client is killed (immediately if already killed).
    pub async fn killed(&self) {
        if self.is_killed() {
            return;
        }
        self.kill_notify.notified().await;
    }

    pub fn is_pubsub(&self) -> bool {
        self.has_flag(flag::PUBSUB)
    }

    /// One CLIENT LIST / CLIENT INFO line (without trailing newline).
    pub fn info_line(&self) -> String {
        let qbuf = self.qbuf.load(Ordering::Relaxed);
        let omem = self.obuf.load(Ordering::Relaxed);
        format!(
            "id={} addr={} laddr={} fd={} name={} age={} idle={} flags={} capa={} db={} sub={} \
             psub={} ssub={} multi={} watch={} qbuf={} qbuf-free={} argv-mem=0 multi-mem={} \
             rbs=1024 rbp=0 obl=0 oll={} omem={} tot-mem={} events=r cmd={} user={} redir={} \
             resp={} lib-name={} lib-ver={} tot-net-in={} tot-net-out={} tot-cmds={}",
            self.id,
            self.addr,
            self.laddr,
            self.fd,
            self.name(),
            self.age_secs(),
            self.idle_secs(),
            self.flag_letters(),
            self.capa_letters(),
            self.db.load(Ordering::Relaxed),
            self.sub.load(Ordering::Relaxed),
            self.psub.load(Ordering::Relaxed),
            self.ssub.load(Ordering::Relaxed),
            self.multi.load(Ordering::Relaxed),
            self.watch.load(Ordering::Relaxed),
            qbuf,
            self.qbuf_free.load(Ordering::Relaxed),
            self.multi_mem.load(Ordering::Relaxed),
            usize::from(omem > 0),
            omem,
            self.total_memory(),
            Self::text(&self.cmd),
            self.user(),
            self.redir.load(Ordering::Relaxed),
            self.resp.load(Ordering::Relaxed),
            self.lib_name(),
            self.lib_ver(),
            self.net_in.load(Ordering::Relaxed),
            self.net_out.load(Ordering::Relaxed),
            self.cmds.load(Ordering::Relaxed),
        )
    }
}

/// Clients disconnected for exceeding client-output-buffer-limit (INFO
/// stats `client_output_buffer_limit_disconnections`).
pub static OBUF_DISCONNECTIONS: AtomicU64 = AtomicU64::new(0);

/// DEBUG PAUSE-CRON: the clients cron (and idle query-buffer release) is
/// paused.
pub static CRON_PAUSED: AtomicBool = AtomicBool::new(false);

/// Bytes read from / written to clients (INFO stats total_net_*_bytes).
pub static NET_INPUT_BYTES: AtomicU64 = AtomicU64::new(0);
pub static NET_OUTPUT_BYTES: AtomicU64 = AtomicU64::new(0);
/// Clients closed for exceeding client-query-buffer-limit.
pub static QBUF_LIMIT_DISCONNECTIONS: AtomicU64 = AtomicU64::new(0);

/// Clients evicted by maxmemory-clients (INFO stats `evicted_clients`).
pub static EVICTED_CLIENTS: AtomicU64 = AtomicU64::new(0);

#[derive(Default)]
pub struct ClientRegistry {
    clients: Mutex<HashMap<u64, Arc<ClientHandle>>>,
    /// Sum of the clients' reported memory (maxmemory-clients).
    mem_total: AtomicUsize,
}

impl ClientRegistry {
    pub fn register(&self, handle: Arc<ClientHandle>) {
        if let Ok(mut c) = self.clients.lock() {
            c.insert(handle.id, handle);
        }
    }

    pub fn unregister(&self, id: u64) {
        if let Ok(mut c) = self.clients.lock()
            && let Some(h) = c.remove(&id)
        {
            let gone = h.mem_reported.swap(0, Ordering::Relaxed);
            self.mem_total.fetch_sub(gone, Ordering::Relaxed);
        }
    }

    /// Memory used by all clients.
    pub fn total_memory(&self) -> usize {
        self.mem_total.load(Ordering::Relaxed)
    }

    /// Bring the registry's memory total up to date with `h`'s memory and
    /// evict clients if maxmemory-clients is exceeded. O(1) unless clients
    /// must be evicted.
    pub fn account(&self, h: &ClientHandle) {
        if h.is_killed() {
            return;
        }
        let now = h.total_memory();
        let before = h.mem_reported.swap(now, Ordering::Relaxed);
        if now >= before {
            self.mem_total.fetch_add(now - before, Ordering::Relaxed);
        } else {
            self.mem_total.fetch_sub(before - now, Ordering::Relaxed);
        }
        self.evict_if_needed();
    }

    /// maxmemory-clients: while clients use more than the limit, disconnect
    /// the largest ones (never those with CLIENT NO-EVICT on).
    pub fn evict_if_needed(&self) {
        let limit = crate::runtime_config::get().maxmemory_clients() as usize;
        if limit == 0 || self.mem_total.load(Ordering::Relaxed) <= limit {
            return;
        }
        let mut candidates: Vec<Arc<ClientHandle>> = self
            .all()
            .into_iter()
            .filter(|h| !h.has_flag(flag::NO_EVICT))
            .collect();
        candidates.sort_by_key(|h| std::cmp::Reverse(h.mem_reported.load(Ordering::Relaxed)));
        for h in candidates {
            if self.mem_total.load(Ordering::Relaxed) <= limit {
                break;
            }
            let mem = h.mem_reported.swap(0, Ordering::Relaxed);
            self.mem_total.fetch_sub(mem, Ordering::Relaxed);
            EVICTED_CLIENTS.fetch_add(1, Ordering::Relaxed);
            tracing::info!(
                "Evicting client: id={} addr={} tot-mem={}",
                h.id,
                h.addr,
                mem
            );
            h.kill();
        }
    }

    /// Periodic work (Valkey's clientsCron): re-account every client's
    /// memory and enforce soft output-buffer limits of clients whose output
    /// is stuck.
    pub fn cron(&self) {
        if CRON_PAUSED.load(Ordering::Relaxed) {
            return;
        }
        for h in self.all() {
            h.recheck_obuf_limit();
            if !h.is_killed() {
                let now = h.total_memory();
                let before = h.mem_reported.swap(now, Ordering::Relaxed);
                if now >= before {
                    self.mem_total.fetch_add(now - before, Ordering::Relaxed);
                } else {
                    self.mem_total.fetch_sub(before - now, Ordering::Relaxed);
                }
            }
        }
        self.evict_if_needed();
    }

    /// Snapshot of all clients, ordered by id. Killed clients are already
    /// gone as far as CLIENT LIST is concerned (Redis frees them at once).
    pub fn all(&self) -> Vec<Arc<ClientHandle>> {
        let mut v: Vec<Arc<ClientHandle>> = self
            .clients
            .lock()
            .map(|c| c.values().filter(|h| !h.is_killed()).cloned().collect())
            .unwrap_or_default();
        v.sort_by_key(|h| h.id);
        v
    }

    /// The client-side caching channel of a connected client.
    pub fn push_sender(&self, id: u64) -> Option<UnboundedSender<TrackingPush>> {
        self.clients
            .lock()
            .ok()
            .and_then(|c| c.get(&id).and_then(|h| h.push_tx.clone()))
    }

    /// Whether a client with this id is connected.
    pub fn exists(&self, id: u64) -> bool {
        self.clients.lock().is_ok_and(|c| c.contains_key(&id))
    }

    pub fn count_flag(&self, bit: u32) -> usize {
        self.clients
            .lock()
            .map(|c| c.values().filter(|h| h.has_flag(bit)).count())
            .unwrap_or(0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn info_line_has_redis_fields() {
        let h = ClientHandle::new(7, "127.0.0.1:5000".into(), "127.0.0.1:6379".into(), 9);
        h.qbuf.store(26, Ordering::Relaxed);
        ClientHandle::set_text(&h.cmd, "client|list");
        let line = h.info_line();
        assert!(line.starts_with("id=7 addr=127.0.0.1:5000 laddr=127.0.0.1:6379 fd=9 name= age="));
        assert!(line.contains(" flags=N capa= db=0 sub=0 psub=0 ssub=0 multi=-1 watch=0 qbuf=26 "));
        assert!(line.ends_with(" tot-net-in=0 tot-net-out=0 tot-cmds=0"));
        assert!(line.contains(" cmd=client|list user=default redir=-1 resp=2"));
    }

    #[test]
    fn registry_and_kill() {
        let reg = ClientRegistry::default();
        let h = Arc::new(ClientHandle::new(1, "a:1".into(), "b:2".into(), 3));
        reg.register(Arc::clone(&h));
        assert_eq!(reg.all().len(), 1);
        reg.all()[0].kill();
        assert!(h.is_killed());
        reg.unregister(1);
        assert_eq!(reg.all().len(), 0);
    }
}
