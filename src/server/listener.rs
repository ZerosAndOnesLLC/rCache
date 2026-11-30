//! TCP listeners for client connections, which `CONFIG SET port` / `bind`
//! can replace at runtime (as Redis's `changeListener` does). Each listening
//! socket has its own accept task; replacing the listeners bumps a
//! generation number and the old tasks stop accepting. Existing
//! connections are not affected.

use std::net::{SocketAddr, TcpListener as StdListener};
use std::sync::atomic::Ordering;
use std::sync::{Arc, Weak};

use tokio::net::TcpListener;
use tokio::sync::{Semaphore, watch};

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
    if port == 0 {
        return Ok(Vec::new());
    }
    let mut out = Vec::new();
    for entry in bind.split_whitespace() {
        let (optional, host) = match entry.strip_prefix('-') {
            Some(h) => (true, h),
            None => (false, entry),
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
    semaphore: Arc<Semaphore>,
    generation: watch::Sender<u64>,
}

impl Listeners {
    /// Start accepting on `listeners` (bound with [`bind_all`]).
    pub fn start(
        state: &Arc<SharedState>,
        semaphore: Arc<Semaphore>,
        listeners: Vec<StdListener>,
    ) -> std::io::Result<Arc<Self>> {
        let this = Arc::new(Self {
            state: Arc::downgrade(state),
            semaphore,
            generation: watch::Sender::new(0),
        });
        this.spawn(listeners, 0)?;
        Ok(this)
    }

    fn spawn(&self, listeners: Vec<StdListener>, generation: u64) -> std::io::Result<()> {
        let Some(state) = self.state.upgrade() else {
            return Ok(());
        };
        for l in listeners {
            let listener = TcpListener::from_std(l)?;
            if let Ok(addr) = listener.local_addr() {
                tracing::info!("Listening on {}", addr);
            }
            tokio::spawn(accept_loop(
                listener,
                Arc::clone(&state),
                Arc::clone(&self.semaphore),
                self.generation.subscribe(),
                generation,
            ));
        }
        Ok(())
    }

    /// Replace the listeners with ones on `bind` / `port`. On error the old
    /// listeners keep running and nothing changes.
    pub fn rebind(&self, bind: &str, port: u16) -> std::io::Result<()> {
        let fresh = bind_all(bind, port)?;
        let next = *self.generation.borrow() + 1;
        // Retire the old accept tasks, then start the new ones.
        self.generation.send_replace(next);
        self.spawn(fresh, next)
    }
}

async fn accept_loop(
    listener: TcpListener,
    state: Arc<SharedState>,
    semaphore: Arc<Semaphore>,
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

        let permit = match Arc::clone(&semaphore).try_acquire_owned() {
            Ok(p) => p,
            Err(_) => {
                tracing::warn!("Max clients reached, rejecting {}", addr);
                continue;
            }
        };

        let state = Arc::clone(&state);
        let client_id = state.next_client_id.fetch_add(1, Ordering::Relaxed);
        state.connections_total.fetch_add(1, Ordering::Relaxed);
        state.connected_clients.fetch_add(1, Ordering::Relaxed);

        tokio::spawn(async move {
            tracing::debug!("New connection from {} (client_id={})", addr, client_id);
            let local = connection::LocalEnd::of(&socket);
            let stream = connection::MaybeTls::Plain(socket);
            let mut conn =
                connection::Connection::new(stream, state.clone(), client_id, Some(addr), local);
            if let Err(e) = conn.handle().await {
                tracing::debug!("Connection {} error: {}", addr, e);
            }
            state.connected_clients.fetch_sub(1, Ordering::Relaxed);
            drop(permit);
            tracing::debug!("Connection {} closed", addr);
        });
    }
}
