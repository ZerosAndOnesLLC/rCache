//! CLIENT PAUSE support at the storage layer: while clients are paused, keys
//! past their TTL read as missing but are not deleted (neither lazily nor by
//! the active cycle), so nothing is propagated until the pause ends.

use std::sync::atomic::{AtomicI64, Ordering};

/// Unix ms until which expiry is paused; 0 = not paused.
static EXPIRY_PAUSED_UNTIL_MS: AtomicI64 = AtomicI64::new(0);

/// Pause expiry until `until_ms` (Unix ms), keeping a later existing pause.
pub fn pause_expiry_until(until_ms: i64) {
    EXPIRY_PAUSED_UNTIL_MS.fetch_max(until_ms, Ordering::AcqRel);
}

/// End the pause immediately (CLIENT UNPAUSE).
pub fn resume_expiry() {
    EXPIRY_PAUSED_UNTIL_MS.store(0, Ordering::Release);
}

/// True while a CLIENT PAUSE is in effect.
pub fn expiry_paused() -> bool {
    let until = EXPIRY_PAUSED_UNTIL_MS.load(Ordering::Acquire);
    until > 0 && super::clock::now_unix_ms() < until
}
