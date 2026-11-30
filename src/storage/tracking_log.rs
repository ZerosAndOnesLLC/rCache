//! Keyspace changes and reads recorded for client-side caching (CLIENT
//! TRACKING).
//!
//! While at least one client uses tracking (or the server still remembers
//! tracked keys), every database records the keys modified, deleted, expired
//! or evicted, and the command registry records the keys read by a tracking
//! client. The server drains this log after each command (or transaction,
//! or expiry cycle) and turns it into invalidation messages. With tracking
//! unused, recording costs one relaxed atomic load per write.

use bytes::Bytes;
use std::sync::atomic::{AtomicBool, Ordering};

/// Whether changes are recorded at all.
static ACTIVE: AtomicBool = AtomicBool::new(false);

/// Turn change recording on or off (the server keeps it on while tracking
/// has any state).
pub fn set_active(on: bool) {
    ACTIVE.store(on, Ordering::Relaxed);
}

/// Whether changes are being recorded.
#[inline]
pub fn active() -> bool {
    ACTIVE.load(Ordering::Relaxed)
}

/// One recorded event, in execution order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Change {
    /// A key was modified or deleted. `implicit` marks removals that no
    /// client caused (expiry, eviction).
    Key { key: Bytes, implicit: bool },
    /// The tracking client running the command read these keys.
    Read(Vec<Bytes>),
    /// A database was flushed: every cached key is invalid.
    Flush,
}

/// Append `change` to `log`, folding consecutive flushes into one.
pub(crate) fn push(log: &mut Vec<Change>, change: Change) {
    if change == Change::Flush && log.last() == Some(&Change::Flush) {
        return;
    }
    log.push(change);
}
