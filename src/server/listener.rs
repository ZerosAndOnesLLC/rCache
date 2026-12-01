//! TCP listeners for client connections, which `CONFIG SET port` / `bind`
//! can replace at runtime (as Redis's `changeListener` does). Each listening
//! socket has its own accept task; replacing the listeners bumps a
//! generation number and the old tasks stop accepting. Existing
//! connections are not affected.

use std::collections::HashMap;
use std::net::{SocketAddr, TcpListener as StdListener};
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex, Weak};

use tokio::net::TcpListener;
use tokio::sync::watch;

use super::{SharedState, connection, protected_mode_reject};

/// RESP error sent to a client rejected by protected mode.
const PROTECTED_MODE_ERROR: &[u8] =
    b"-DENIED rCache is running in protected mode because protected mode is enabled \
and no authentication is configured. Connect from the loopback interface, set a \
password (requirepass / ACL), or disable protected mode with '--protected-mode no'.\r\n";

/// Bind every address of a Redis-style `bind` list (space separated; a
/// leading `-` marks an address that may be unavailable) on `port`. Port 0
/// means no TCP listener, as in Redis.
pub fn bind_all(bind: &str, port: u16) -> std::io::Result<Vec<StdListener>> {
    bind_reusing(bind, port, &HashMap::new())
}

/// Like [`bind_all`], reusing (a duplicate of) a listener in `existing` for
/// an address already listened on, so re-binding the same address works.
fn bind_reusing(
    bind: &str,
    port: u16,
    existing: &HashMap<SocketAddr, StdListener>,
) -> std::io::Result<Vec<StdListener>> {
    // Port 0 or an empty bind list: no TCP listener (as in Valkey).
    if port == 0 || bind.trim().is_empty() {
        return Ok(Vec::new());
    }
    let mut out = Vec::new();
    for entry in bind.split_whitespace() {
        let (optional, host) = match entry.strip_prefix('-') {
            Some(h) => (true, h),
            None => (false, entry),
        };
        // `*` is every IPv4 address, `::*` every IPv6 address.
        let host = match host {
            "*" => "0.0.0.0",
            "::*" => "::",
            other => other,
        };
        let addr: SocketAddr = match host.parse::<std::net::IpAddr>() {
            Ok(ip) => SocketAddr::new(ip, port),
            Err(_) => {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    format!("invalid bind address '{host}'"),
                ));
            }
        };
        if let Some(l) = existing.get(&addr) {
            out.push(l.try_clone()?);
            continue;
        }
        match StdListener::bind(addr) {
            Ok(l) => {
                l.set_nonblocking(true)?;
                out.push(l);
            }
            Err(e) if optional && e.kind() == std::io::ErrorKind::AddrNotAvailable => {
                tracing::warn!("Skipping unavailable optional bind address {}", addr);
            }
            Err(e) => return Err(e),
        }
    }
    if out.is_empty() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::AddrNotAvailable,
            "no bind address could be used",
        ));
    }
    Ok(out)
}

/// The running set of client listeners.
pub struct Listeners {
    state: Weak<SharedState>,
    generation: watch::Sender<u64>,
    /// Duplicates of the sockets currently listened on, by address.
    bound: Mutex<HashMap<SocketAddr, StdListener>>,
}

impl Listeners {
    /// Start accepting on `listeners` (bound with [`bind_all`]).
    pub fn start(
        state: &Arc<SharedState>,
        listeners: Vec<StdListener>,
    ) -> std::io::Result<Arc<Self>> {
        let this = Arc::new(Self {
            state: Arc::downgrade(state),
            generation: watch::Sender::new(0),
            bound: Mutex::new(HashMap::new()),
        });
        this.spawn(listeners, 0)?;
        Ok(this)
    }

    fn spawn(&self, listeners: Vec<StdListener>, generation: u64) -> std::io::Result<()> {
        let Some(state) = self.state.upgrade() else {
            return Ok(());
        };
        let mut bound = HashMap::new();
        for l in &listeners {
            if let Ok(addr) = l.local_addr() {
                bound.insert(addr, l.try_clone()?);
            }
        }
        if let Ok(mut b) = self.bound.lock() {
            *b = bound;
        }
        for l in listeners {
            let listener = TcpListener::from_std(l)?;
            if let Ok(addr) = listener.local_addr() {
                tracing::info!("Listening on {}", addr);
            }
            tokio::spawn(accept_loop(
                listener,
                Arc::clone(&state),
                self.generation.subscribe(),
                generation,
            ));
        }
        Ok(())
    }

    /// Replace the listeners with ones on `bind` / `port`. On error the old
    /// listeners keep running and nothing changes.
    pub fn rebind(&self, bind: &str, port: u16) -> std::io::Result<()> {
        let fresh = match self.bound.lock() {
            Ok(bound) => bind_reusing(bind, port, &bound)?,
            Err(_) => bind_all(bind, port)?,
        };
        let next = *self.generation.borrow() + 1;
        // Retire the old accept tasks, then start the new ones.
        self.generation.send_replace(next);
        self.spawn(fresh, next)
    }
}

async fn accept_loop(
    listener: TcpListener,
    state: Arc<SharedState>,
    mut generation: watch::Receiver<u64>,
    mine: u64,
) {
    loop {
        let accepted = tokio::select! {
            r = listener.accept() => r,
            changed = generation.changed() => {
                if changed.is_err() || *generation.borrow() != mine {
                    return; // replaced by CONFIG SET port/bind
                }
                continue;
            }
        };
        let (socket, addr) = match accepted {
            Ok(v) => v,
            Err(e) => {
                // e.g. out of file descriptors: back off instead of spinning.
                tracing::error!("Accept error: {}", e);
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                continue;
            }
        };

        // Replies go out immediately: with Nagle's algorithm a reply split
        // over two writes (a pipeline arriving in several reads) waits for
        // the client's delayed ACK, ~40 ms. Valkey sets TCP_NODELAY too.
        let _ = socket.set_nodelay(true);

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

        // maxclients / maxclients-reserved admission control.
        let Some(slot) = super::admission::admit(&state, addr.ip()) else {
            tracing::warn!("Max clients reached, rejecting {}", addr);
            let mut socket = socket;
            tokio::spawn(async move {
                use tokio::io::AsyncWriteExt;
                let _ = socket.write_all(super::admission::MAXCLIENTS_ERROR).await;
                let _ = socket.shutdown().await;
            });
            continue;
        };

        let state = Arc::clone(&state);
        let client_id = state.next_client_id.fetch_add(1, Ordering::Relaxed);
        state.connections_total.fetch_add(1, Ordering::Relaxed);

        tokio::spawn(async move {
            tracing::debug!("New connection from {} (client_id={})", addr, client_id);
            let local = connection::LocalEnd::of(&socket);
            let stream = connection::MaybeTls::Plain(socket);
            let mut conn =
                connection::Connection::new(stream, state.clone(), client_id, Some(addr), local);
            conn.set_priority(slot.priority);
            if let Err(e) = conn.handle().await {
                tracing::debug!("Connection {} error: {}", addr, e);
            }
            drop(conn);
            drop(slot);
            tracing::debug!("Connection {} closed", addr);
        });
    }
}
