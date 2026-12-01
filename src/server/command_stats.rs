//! Per-command statistics (INFO commandstats / latencystats), sharded so
//! that connections on different threads don't serialize on one lock.
//!
//! Every command updates its counters, so a single lock here was the
//! busiest point of the server: with many connections the hand-off of an
//! async mutex between worker threads cost far more than the update
//! itself. Each thread updates its own shard (an uncontended std mutex);
//! INFO merges the shards.

use std::cell::Cell;
use std::collections::HashMap;
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};

use super::LatencyStats;

const SHARDS: usize = 32;

/// Keyed by command label (a bounded set of names): a fast hasher.
pub type StatsMap = HashMap<String, LatencyStats, foldhash::fast::RandomState>;

pub struct CommandStats {
    shards: Box<[Mutex<StatsMap>]>,
}

/// The shard of the current thread: threads are numbered as they first
/// record a command.
fn shard_index() -> usize {
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    thread_local! {
        static INDEX: Cell<usize> = const { Cell::new(usize::MAX) };
    }
    INDEX.with(|i| {
        if i.get() == usize::MAX {
            i.set(NEXT.fetch_add(1, Ordering::Relaxed) % SHARDS);
        }
        i.get()
    })
}

impl Default for CommandStats {
    fn default() -> Self {
        Self {
            shards: (0..SHARDS)
                .map(|_| Mutex::new(StatsMap::default()))
                .collect(),
        }
    }
}

impl CommandStats {
    /// Update this thread's shard. Never held across an await.
    pub fn with<R>(&self, f: impl FnOnce(&mut StatsMap) -> R) -> R {
        let mut shard = self.shards[shard_index()]
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        f(&mut shard)
    }

    /// All shards merged.
    pub fn snapshot(&self) -> StatsMap {
        let mut merged = StatsMap::default();
        for shard in self.shards.iter() {
            let shard = shard.lock().unwrap_or_else(|e| e.into_inner());
            for (name, s) in shard.iter() {
                match merged.get_mut(name) {
                    Some(m) => m.merge(s),
                    None => {
                        merged.insert(name.clone(), s.clone());
                    }
                }
            }
        }
        merged
    }

    /// Total time spent in commands (µs).
    pub fn total_us(&self) -> u64 {
        self.shards
            .iter()
            .map(|shard| {
                let shard = shard.lock().unwrap_or_else(|e| e.into_inner());
                shard.values().map(|s| s.total_us).sum::<u64>()
            })
            .sum()
    }

    /// CONFIG RESETSTAT.
    pub fn clear(&self) {
        for shard in self.shards.iter() {
            shard.lock().unwrap_or_else(|e| e.into_inner()).clear();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn shards_merge() {
        let stats = CommandStats::default();
        stats.with(|m| {
            m.entry("get".into())
                .or_default()
                .record_call(5, false, true)
        });
        let t = std::thread::spawn(shard_index);
        let other = t.join().unwrap();
        // Record into another shard directly to exercise the merge.
        stats.shards[(other + 1) % SHARDS]
            .lock()
            .unwrap()
            .entry("get".into())
            .or_default()
            .record_call(1, true, true);
        let merged = stats.snapshot();
        let get = &merged["get"];
        assert_eq!(get.count, 2);
        assert_eq!(get.failed, 1);
        assert_eq!(get.total_us, 6);
        assert_eq!(get.min_us, 1);
        assert_eq!(get.max_us, 5);
        assert!(!get.histogram.is_empty());
        assert_eq!(stats.total_us(), 6);
        stats.clear();
        assert!(stats.snapshot().is_empty());
    }
}
