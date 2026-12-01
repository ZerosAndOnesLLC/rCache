//! Process memory accounting: the global allocator counts live bytes, like
//! Redis's zmalloc. `used_memory` in INFO and the maxmemory eviction check use
//! these exact figures instead of per-key estimates (which cannot see
//! collections growing in place).

use std::alloc::System;
use std::sync::atomic::{AtomicUsize, Ordering};

use cap::Cap;

#[global_allocator]
static ALLOCATOR: Cap<System> = Cap::new(System, usize::MAX);

/// Highest value `used()` has returned (sampled, like Redis's peak).
static PEAK: AtomicUsize = AtomicUsize::new(0);

/// Bytes currently allocated by the process.
pub fn used() -> usize {
    let now = ALLOCATOR.allocated();
    PEAK.fetch_max(now, Ordering::Relaxed);
    now
}

/// Highest sampled value of `used()`.
pub fn peak() -> usize {
    PEAK.load(Ordering::Relaxed).max(ALLOCATOR.allocated())
}

/// Bytes allocated once the server was up (MEMORY STATS startup.allocated).
static STARTUP: AtomicUsize = AtomicUsize::new(0);

/// Record the startup allocation (once the server is ready).
pub fn mark_startup() {
    STARTUP.store(used(), Ordering::Relaxed);
}

pub fn startup() -> usize {
    STARTUP.load(Ordering::Relaxed)
}
