//! Connection admission control (Valkey 9.2 QoS): `maxclients` caps all
//! connections; with `maxclients-reserved` and `priority-subnets` set,
//! `maxclients-reserved` slots are kept for clients connecting from the
//! priority subnets, so normal clients are capped at
//! `maxclients - maxclients-reserved`. Rejected clients get
//! `-ERR max number of clients reached`.

use std::net::IpAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};

use super::SharedState;

/// Reply sent to a connection refused for maxclients.
pub const MAXCLIENTS_ERROR: &[u8] = b"-ERR max number of clients reached\r\n";

/// One `priority-subnets` entry: an address and prefix length.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Subnet {
    net: IpAddr,
    prefix: u8,
}

impl Subnet {
    fn contains(&self, ip: IpAddr) -> bool {
        let ip = match (self.net, ip) {
            // An IPv4 client on a dual-stack socket shows as IPv4-mapped.
            (IpAddr::V4(_), IpAddr::V6(v6)) => v6.to_ipv4_mapped().map_or(ip, IpAddr::V4),
            _ => ip,
        };
        match (self.net, ip) {
            (IpAddr::V4(n), IpAddr::V4(a)) => {
                let mask = u32::MAX
                    .checked_shl(32 - u32::from(self.prefix))
                    .unwrap_or(0);
                u32::from(n) & mask == u32::from(a) & mask
            }
            (IpAddr::V6(n), IpAddr::V6(a)) => {
                let mask = u128::MAX
                    .checked_shl(128 - u32::from(self.prefix))
                    .unwrap_or(0);
                u128::from(n) & mask == u128::from(a) & mask
            }
            _ => false,
        }
    }
}

/// Parse a `priority-subnets` value: addresses or CIDR subnets separated by
/// spaces, tabs or commas. `None` if any entry is invalid.
pub fn parse_subnets(raw: &str) -> Option<Vec<Subnet>> {
    raw.split([' ', '\t', ','])
        .filter(|t| !t.is_empty())
        .map(|t| {
            let (addr, prefix) = match t.split_once('/') {
                Some((a, p)) => (a, Some(p)),
                None => (t, None),
            };
            let net: IpAddr = addr.parse().ok()?;
            let max = if net.is_ipv4() { 32 } else { 128 };
            let prefix = match prefix {
                Some(p) => p.parse::<u8>().ok().filter(|p| *p <= max)?,
                None => max,
            };
            Some(Subnet { net, prefix })
        })
        .collect()
}

static SUBNETS: RwLock<Vec<Subnet>> = RwLock::new(Vec::new());

/// Connected clients admitted as priority clients (INFO
/// `connected_priority_clients`).
pub static PRIORITY_CLIENTS: AtomicU64 = AtomicU64::new(0);
/// Connections refused for maxclients, and how many of them were priority
/// clients (INFO `rejected_connections`, `rejected_priority_connections`).
pub static REJECTED: AtomicU64 = AtomicU64::new(0);
pub static REJECTED_PRIORITY: AtomicU64 = AtomicU64::new(0);

/// Install new priority subnets (CONFIG SET priority-subnets). Clients
/// already connected keep their class.
pub fn set_subnets(subnets: Vec<Subnet>) {
    if let Ok(mut s) = SUBNETS.write() {
        *s = subnets;
    }
}

fn is_priority(ip: IpAddr) -> bool {
    SUBNETS
        .read()
        .is_ok_and(|s| s.iter().any(|n| n.contains(ip)))
}

/// A connection slot; releases it when dropped.
pub struct Slot {
    state: Arc<SharedState>,
    pub priority: bool,
}

impl Drop for Slot {
    fn drop(&mut self) {
        self.state.connected_clients.fetch_sub(1, Ordering::Relaxed);
        if self.priority {
            PRIORITY_CLIENTS.fetch_sub(1, Ordering::Relaxed);
        }
    }
}

/// Admit a connection from `ip`, or refuse it for maxclients.
pub fn admit(state: &Arc<SharedState>, ip: IpAddr) -> Option<Slot> {
    let rc = crate::runtime_config::get();
    let maxclients = rc.int("maxclients").max(0) as u64;
    let reserved = rc.int("maxclients-reserved").max(0) as u64;
    let priority = is_priority(ip);
    let total = state.connected_clients.load(Ordering::Relaxed);
    let mut refused = total >= maxclients;
    if !refused && !priority && reserved > 0 && SUBNETS.read().is_ok_and(|s| !s.is_empty()) {
        let normal_limit = maxclients.saturating_sub(reserved);
        let normal = total.saturating_sub(PRIORITY_CLIENTS.load(Ordering::Relaxed));
        refused = normal >= normal_limit;
    }
    if refused {
        REJECTED.fetch_add(1, Ordering::Relaxed);
        if priority {
            REJECTED_PRIORITY.fetch_add(1, Ordering::Relaxed);
        }
        return None;
    }
    state.connected_clients.fetch_add(1, Ordering::Relaxed);
    if priority {
        PRIORITY_CLIENTS.fetch_add(1, Ordering::Relaxed);
    }
    Some(Slot {
        state: Arc::clone(state),
        priority,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn subnets() {
        let s = parse_subnets("127.0.0.1/32, 10.0.0.0/8 ::1").unwrap();
        assert_eq!(s.len(), 3);
        assert!(s[1].contains("10.1.2.3".parse().unwrap()));
        assert!(!s[1].contains("11.0.0.1".parse().unwrap()));
        assert!(s[0].contains("::ffff:127.0.0.1".parse().unwrap()));
        assert!(s[2].contains("::1".parse().unwrap()));
        assert!(parse_subnets("127.0.0.1/99").is_none());
        assert!(parse_subnets("invalid/24").is_none());
        assert_eq!(parse_subnets("").unwrap().len(), 0);
    }
}
