//! Event-loop statistics in Valkey's terms (INFO stats `eventloop_*`,
//! `instantaneous_*`, INFO debug). rCache has no single event loop: a
//! "cycle" is a batch of commands a connection processed from one read, or
//! a tick of a server cron task.

use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

pub static CYCLES: AtomicU64 = AtomicU64::new(0);
/// Time spent in cycles, in commands, and in cron ticks (µs).
pub static DURATION_US: AtomicU64 = AtomicU64::new(0);
pub static CMD_DURATION_US: AtomicU64 = AtomicU64::new(0);
pub static CRON_DURATION_US: AtomicU64 = AtomicU64::new(0);
/// Largest number of commands in one cycle, and longest cycle (µs).
pub static CMD_PER_CYCLE_MAX: AtomicU64 = AtomicU64::new(0);
pub static DURATION_MAX_US: AtomicU64 = AtomicU64::new(0);

fn micros_ceil(start: Instant) -> u64 {
    (start.elapsed().as_nanos() as u64).div_ceil(1000)
}

/// A connection processed `commands` commands since `start`.
pub fn batch(start: Instant, commands: u64) {
    let us = micros_ceil(start);
    CYCLES.fetch_add(1, Ordering::Relaxed);
    DURATION_US.fetch_add(us, Ordering::Relaxed);
    CMD_PER_CYCLE_MAX.fetch_max(commands, Ordering::Relaxed);
    DURATION_MAX_US.fetch_max(us, Ordering::Relaxed);
}

/// A command ran for `us` microseconds.
#[inline]
pub fn command(us: u64) {
    CMD_DURATION_US.fetch_add(us, Ordering::Relaxed);
}

/// A cron tick that started at `start` ended.
pub fn cron(start: Instant) {
    let us = micros_ceil(start);
    CYCLES.fetch_add(1, Ordering::Relaxed);
    DURATION_US.fetch_add(us, Ordering::Relaxed);
    CRON_DURATION_US.fetch_add(us, Ordering::Relaxed);
    DURATION_MAX_US.fetch_max(us, Ordering::Relaxed);
}

/// Samples for the instantaneous metrics: (when, cycles, cycle µs,
/// commands, input bytes, output bytes), one every 100 ms, last 16 kept.
type Sample = (Instant, u64, u64, u64, u64, u64);
static SAMPLES: Mutex<Vec<Sample>> = Mutex::new(Vec::new());
const SAMPLE_KEEP: usize = 16;

/// Take a sample (from the clients cron, every 100 ms).
pub fn sample(commands: u64, net_in: u64, net_out: u64) {
    let s = (
        Instant::now(),
        CYCLES.load(Ordering::Relaxed),
        DURATION_US.load(Ordering::Relaxed),
        commands,
        net_in,
        net_out,
    );
    if let Ok(mut v) = SAMPLES.lock() {
        if v.len() == SAMPLE_KEEP {
            v.remove(0);
        }
        v.push(s);
    }
}

/// Rates over the sampled window: cycles/s, µs per cycle, commands/s,
/// input KB/s, output KB/s.
pub fn instantaneous() -> (u64, u64, u64, f64, f64) {
    let Ok(v) = SAMPLES.lock() else {
        return (0, 0, 0, 0.0, 0.0);
    };
    let (Some(first), Some(last)) = (v.first(), v.last()) else {
        return (0, 0, 0, 0.0, 0.0);
    };
    let secs = last.0.duration_since(first.0).as_secs_f64();
    if secs <= 0.0 {
        return (0, 0, 0, 0.0, 0.0);
    }
    let cycles = last.1 - first.1;
    let per_sec = |d: u64| (d as f64 / secs).round() as u64;
    (
        per_sec(cycles),
        (last.2 - first.2).checked_div(cycles).unwrap_or(0),
        per_sec(last.3.saturating_sub(first.3)),
        last.4.saturating_sub(first.4) as f64 / secs / 1024.0,
        last.5.saturating_sub(first.5) as f64 / secs / 1024.0,
    )
}

/// Reset by CONFIG RESETSTAT.
pub fn reset() {
    for c in [
        &CYCLES,
        &DURATION_US,
        &CMD_DURATION_US,
        &CRON_DURATION_US,
        &CMD_PER_CYCLE_MAX,
        &DURATION_MAX_US,
    ] {
        c.store(0, Ordering::Relaxed);
    }
    if let Ok(mut v) = SAMPLES.lock() {
        v.clear();
    }
}
