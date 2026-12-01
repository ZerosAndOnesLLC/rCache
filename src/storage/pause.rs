//! CLIENT PAUSE support at the storage layer: while clients are paused, keys
//! past their TTL read as missing but are not deleted (neither lazily nor by
//! the active cycle), so nothing is propagated until the pause ends.

//!
//! `import-mode` (Valkey) has the same effect while it is on, and a client
//! marked with CLIENT IMPORT-SOURCE then sees expired keys as live.

use std::cell::Cell;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};

/// CONFIG SET import-mode.
static IMPORT_MODE: AtomicBool = AtomicBool::new(false);

thread_local! {
    /// The command running on this thread comes from an import-source client.
    static IMPORT_SOURCE: Cell<bool> = const { Cell::new(false) };
}

/// Apply CONFIG SET import-mode.
pub fn set_import_mode(on: bool) {
    IMPORT_MODE.store(on, Ordering::Release);
}

/// True while `import-mode` is on: nothing expires and times in the past
/// are stored as given (the import source sends the deletions).
#[inline]
pub fn import_mode() -> bool {
    IMPORT_MODE.load(Ordering::Acquire)
}

/// Marks the command running on this thread as coming from an
/// import-source client (CLIENT IMPORT-SOURCE ON) until dropped.
pub struct ImportSourceGuard(bool);

impl ImportSourceGuard {
    pub fn new(import_source: bool) -> Self {
        let prev = IMPORT_SOURCE.with(|c| c.replace(import_source));
        Self(prev)
    }
}

impl Drop for ImportSourceGuard {
    fn drop(&mut self) {
        IMPORT_SOURCE.with(|c| c.set(self.0));
    }
}

/// The running command may see expired keys (import mode + import-source
/// client).
#[inline]
pub fn import_source_active() -> bool {
    import_mode() && IMPORT_SOURCE.with(|c| c.get())
}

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
    if import_mode() {
        return true;
    }
    let until = EXPIRY_PAUSED_UNTIL_MS.load(Ordering::Acquire);
    until > 0 && super::clock::now_unix_ms() < until
}
