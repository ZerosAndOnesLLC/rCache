//! HOTKEYS (Valkey 9.2): the most accessed keys of the last completed time
//! window, with their estimated accesses per second.
//!
//! Enabled by `hotkeys-top-k` > 0 (the number of keys tracked and reported);
//! `hotkeys-sampling-percentage` of the key accesses of client commands are
//! sampled into a Space-Saving summary of `hotkeys-top-k` counters per
//! `hotkeys-window-seconds` window. When disabled, the cost per command is
//! one atomic load.

use std::collections::HashMap;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::Instant;

use bytes::Bytes;

use super::CommandContext;
use crate::protocol::RespValue;

static TOP_K: AtomicUsize = AtomicUsize::new(0);
static SAMPLING_PCT: AtomicU64 = AtomicU64::new(1);
static WINDOW_SECS: AtomicU64 = AtomicU64::new(1);

/// Space-Saving counters: (db, key) -> (count, overestimation error).
type Summary = HashMap<(usize, Bytes), (u64, u64)>;

struct Windows {
    live: Summary,
    live_start: Instant,
    live_pct: u64,
    /// Last completed window, its length (µs) and sampling percentage.
    frozen: Summary,
    frozen_us: u64,
    frozen_pct: u64,
}

static STATE: Mutex<Option<Windows>> = Mutex::new(None);

fn state() -> std::sync::MutexGuard<'static, Option<Windows>> {
    STATE.lock().unwrap_or_else(|e| e.into_inner())
}

fn fresh() -> Windows {
    Windows {
        live: HashMap::new(),
        live_start: Instant::now(),
        live_pct: SAMPLING_PCT.load(Ordering::Relaxed),
        frozen: HashMap::new(),
        frozen_us: 0,
        frozen_pct: 0,
    }
}

/// Apply `hotkeys-*` settings (called by CONFIG SET and at startup).
/// Changing the number of keys starts over.
pub fn configure(top_k: Option<usize>, pct: Option<u64>, window_secs: Option<u64>) {
    if let Some(p) = pct {
        SAMPLING_PCT.store(p.clamp(1, 100), Ordering::Relaxed);
    }
    if let Some(w) = window_secs {
        WINDOW_SECS.store(w.max(1), Ordering::Relaxed);
    }
    if let Some(k) = top_k
        && TOP_K.swap(k, Ordering::Relaxed) != k
    {
        *state() = (k > 0).then(fresh);
    }
}

/// Close the live window if it has elapsed: it becomes the reported one,
/// or, after a whole idle window, nothing is reported.
fn rotate(w: &mut Windows) {
    let window_us = WINDOW_SECS.load(Ordering::Relaxed) * 1_000_000;
    let elapsed = w.live_start.elapsed().as_micros() as u64;
    if elapsed < window_us {
        return;
    }
    let windows = elapsed / window_us;
    if windows == 1 {
        w.frozen = std::mem::take(&mut w.live);
        w.frozen_us = elapsed;
        w.frozen_pct = w.live_pct;
    } else {
        w.live.clear();
        w.frozen.clear();
    }
    w.live_start += std::time::Duration::from_micros(windows * window_us);
    w.live_pct = SAMPLING_PCT.load(Ordering::Relaxed);
}

/// Count an access to `key` in `db` (a sampled fraction of them).
fn record_key(w: &mut Windows, cap: usize, db: usize, key: &Bytes) {
    let pct = w.live_pct;
    if pct < 100 && rand::random_range(0..100) >= pct {
        return;
    }
    if let Some(c) = w.live.get_mut(&(db, key.clone())) {
        c.0 += 1;
        return;
    }
    if w.live.len() < cap {
        w.live.insert((db, key.clone()), (1, 0));
        return;
    }
    // Space-Saving: the new key takes over the smallest counter.
    let Some((min_key, &(min, _))) = w.live.iter().min_by_key(|(_, c)| c.0) else {
        return;
    };
    let min_key = min_key.clone();
    w.live.remove(&min_key);
    w.live.insert((db, key.clone()), (min + 1, min));
}

/// Whether hot-key detection is on.
#[inline]
pub fn enabled() -> bool {
    TOP_K.load(Ordering::Relaxed) > 0
}

/// Count the keys a client command in `db` accesses. Introspection
/// (OBJECT, MEMORY USAGE, ...) does not count.
pub fn record(db: usize, args: &[Bytes]) {
    let cap = TOP_K.load(Ordering::Relaxed);
    if cap == 0 || args.is_empty() {
        return;
    }
    let name = args[0].to_ascii_uppercase();
    if matches!(
        name.as_slice(),
        b"OBJECT" | b"MEMORY" | b"DEBUG" | b"DUMP" | b"MIGRATE" | b"WATCH"
    ) {
        return;
    }
    let Ok(keys) = super::command_info::get_key_positions(args) else {
        return;
    };
    if keys.is_empty() {
        return;
    }
    let mut guard = state();
    let Some(w) = guard.as_mut() else {
        return;
    };
    rotate(w);
    for (pos, _) in keys {
        record_key(w, cap, db, &args[pos]);
    }
}

/// Forget everything about `db`, or all databases (FLUSHDB / FLUSHALL).
pub fn purge(db: Option<usize>) {
    if !enabled() {
        return;
    }
    if let Some(w) = state().as_mut() {
        match db {
            None => {
                w.live.clear();
                w.frozen.clear();
            }
            Some(d) => {
                w.live.retain(|(kd, _), _| *kd != d);
                w.frozen.retain(|(kd, _), _| *kd != d);
            }
        }
    }
}

/// Estimated accesses per second from a Space-Saving (count, error) pair:
/// the midpoint of the count's range, scaled for sampling and the window.
fn qps(count: u64, error: u64, pct: u64, duration_us: u64) -> u64 {
    if pct == 0 || duration_us == 0 {
        return 0;
    }
    let twice_mid = (2 * count - error) as u128;
    let den = 2 * pct as u128 * duration_us as u128;
    ((twice_mid * 100 * 1_000_000 + den / 2) / den) as u64
}

/// HOTKEYS GET | RESET | HELP
pub fn cmd_hotkeys(ctx: &mut CommandContext) -> RespValue {
    let sub = ctx.args[1].to_ascii_uppercase();
    match (sub.as_slice(), ctx.args.len()) {
        (b"GET", 2) => {
            let top_k = TOP_K.load(Ordering::Relaxed);
            let mut guard = state();
            let Some(w) = guard.as_mut().filter(|_| top_k > 0) else {
                return RespValue::array(vec![]);
            };
            rotate(w);
            let mut entries: Vec<(&(usize, Bytes), u64)> = w
                .frozen
                .iter()
                .map(|(k, &(c, e))| (k, qps(c, e, w.frozen_pct, w.frozen_us)))
                .collect();
            entries.sort_by_key(|e| std::cmp::Reverse(e.1));
            entries.truncate(top_k);
            RespValue::array(
                entries
                    .into_iter()
                    .map(|((db, key), qps)| {
                        RespValue::array(vec![
                            RespValue::bulk_string(Bytes::from_static(b"key")),
                            RespValue::bulk_string(key.clone()),
                            RespValue::bulk_string(Bytes::from_static(b"db")),
                            RespValue::integer(*db as i64),
                            RespValue::bulk_string(Bytes::from_static(b"qps")),
                            RespValue::integer(qps as i64),
                        ])
                    })
                    .collect(),
            )
        }
        (b"RESET", 2) => {
            if enabled() {
                *state() = Some(fresh());
            }
            RespValue::ok()
        }
        (b"HELP", 2) => super::parse::help_reply(
            "HOTKEYS",
            &[
                "GET",
                "    Return the hottest keys of the last completed window, ordered by",
                "    estimated accesses per second (descending). Each entry reports the",
                "    key name, the database it was accessed in, and the estimated QPS.",
                "RESET",
                "    Clear all collected hot key statistics.",
            ],
        ),
        _ => RespValue::error(format!(
            "ERR unknown subcommand or wrong number of arguments for 'hotkeys|{}'",
            String::from_utf8_lossy(&ctx.args[1]).to_lowercase()
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn space_saving_keeps_the_heaviest() {
        let mut w = fresh();
        w.live_pct = 100;
        for i in 0..100u64 {
            record_key(&mut w, 3, 0, &Bytes::from("hot"));
            record_key(&mut w, 3, 0, &Bytes::from(format!("cold{}", i % 10)));
        }
        assert!(w.live.len() <= 3);
        assert!(w.live[&(0, Bytes::from("hot"))].0 >= 100);
        assert_eq!(qps(100, 0, 100, 1_000_000), 100);
        assert_eq!(qps(100, 0, 50, 1_000_000), 200);
    }
}
