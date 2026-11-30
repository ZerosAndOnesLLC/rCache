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

/// Client flag bits, rendered as Redis's CLIENT LIST letters.
pub mod flag {
    pub const MONITOR: u32 = 1 << 0; // O
    pub const PUBSUB: u32 = 1 << 1; // P
    pub const MULTI: u32 = 1 << 2; // x
    pub const BLOCKED: u32 = 1 << 3; // b
    pub const TRACKING: u32 = 1 << 4; // t
    pub const DIRTY_CAS: u32 = 1 << 5; // d
    pub const NO_EVICT: u32 = 1 << 6; // e
    pub const NO_TOUCH: u32 = 1 << 7; // T
    pub const IMPORT_SOURCE: u32 = 1 << 8; // I
}

pub struct ClientHandle {
    pub id: u64,
    pub addr: String,
    pub laddr: String,
    pub fd: i64,
    created: Instant,
    /// Milliseconds since `created` of the last command.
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
    killed: AtomicBool,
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
            last_interaction_ms: AtomicU64::new(0),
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
            killed: AtomicBool::new(false),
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
        self.last_interaction_ms
            .store(self.created.elapsed().as_millis() as u64, Ordering::Relaxed);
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

    fn text(field: &Mutex<String>) -> String {
        field.lock().map(|f| f.clone()).unwrap_or_default()
    }

    pub fn name(&self) -> String {
        Self::text(&self.name)
    }

    pub fn user(&self) -> String {
        Self::text(&self.user)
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
        let f = self.flags.load(Ordering::Relaxed);
        let mut flags = String::new();
        for (bit, ch) in [
            (flag::MONITOR, 'O'),
            (flag::PUBSUB, 'P'),
            (flag::MULTI, 'x'),
            (flag::BLOCKED, 'b'),
            (flag::TRACKING, 't'),
            (flag::DIRTY_CAS, 'd'),
            (flag::NO_EVICT, 'e'),
            (flag::NO_TOUCH, 'T'),
            (flag::IMPORT_SOURCE, 'I'),
        ] {
            if f & bit as u64 != 0 {
                flags.push(ch);
            }
        }
        if flags.is_empty() {
            flags.push('N');
        }
        let age = self.created.elapsed().as_secs();
        let idle = self
            .created
            .elapsed()
            .as_millis()
            .saturating_sub(self.last_interaction_ms.load(Ordering::Relaxed) as u128)
            / 1000;
        let qbuf = self.qbuf.load(Ordering::Relaxed);
        format!(
            "id={} addr={} laddr={} fd={} name={} age={} idle={} flags={} db={} sub={} psub={} ssub={} \
             multi={} qbuf={} qbuf-free={} argv-mem=0 multi-mem=0 rbs=1024 rbp=0 obl=0 oll=0 omem=0 \
             tot-mem={} events=r cmd={} user={} redir={} resp={} lib-name={} lib-ver={}",
            self.id,
            self.addr,
            self.laddr,
            self.fd,
            self.name(),
            age,
            idle,
            flags,
            self.db.load(Ordering::Relaxed),
            self.sub.load(Ordering::Relaxed),
            self.psub.load(Ordering::Relaxed),
            self.ssub.load(Ordering::Relaxed),
            self.multi.load(Ordering::Relaxed),
            qbuf,
            self.qbuf_free.load(Ordering::Relaxed),
            qbuf + 1024,
            Self::text(&self.cmd),
            self.user(),
            self.redir.load(Ordering::Relaxed),
            self.resp.load(Ordering::Relaxed),
            Self::text(&self.lib_name),
            Self::text(&self.lib_ver),
        )
    }
}

#[derive(Default)]
pub struct ClientRegistry {
    clients: Mutex<HashMap<u64, Arc<ClientHandle>>>,
}

impl ClientRegistry {
    pub fn register(&self, handle: Arc<ClientHandle>) {
        if let Ok(mut c) = self.clients.lock() {
            c.insert(handle.id, handle);
        }
    }

    pub fn unregister(&self, id: u64) {
        if let Ok(mut c) = self.clients.lock() {
            c.remove(&id);
        }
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

    pub fn count(&self) -> usize {
        self.clients.lock().map(|c| c.len()).unwrap_or(0)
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
        assert!(line.contains(" flags=N db=0 sub=0 psub=0 ssub=0 multi=-1 qbuf=26 "));
        assert!(line.contains(" cmd=client|list user=default redir=-1 resp=2"));
    }

    #[test]
    fn registry_and_kill() {
        let reg = ClientRegistry::default();
        let h = Arc::new(ClientHandle::new(1, "a:1".into(), "b:2".into(), 3));
        reg.register(Arc::clone(&h));
        assert_eq!(reg.count(), 1);
        reg.all()[0].kill();
        assert!(h.is_killed());
        reg.unregister(1);
        assert_eq!(reg.count(), 0);
    }
}
