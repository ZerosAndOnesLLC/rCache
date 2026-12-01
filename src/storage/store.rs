use super::db::Database;
use super::tracking_log::{self, Change};
use bytes::Bytes;

/// Maximum size of the eviction pool for LFU.
const EVICTION_POOL_SIZE: usize = 16;

/// The top-level store containing multiple databases.
pub struct Store {
    pub(super) databases: Vec<Database>,
    /// Timestamp (unix secs) of last successful RDB save.
    pub last_save: u64,
    /// Eviction pool for LFU: (key, counter, db_index), kept sorted so the
    /// worst candidate (lowest counter) can be efficiently popped.
    lfu_eviction_pool: Vec<(Bytes, u8, usize)>,
    /// Modification count at the last save (see `dirty`).
    saved_modifications: u64,
    /// Delivers PUBLISH from command handlers (scripts, EXEC); set by the
    /// server. Returns the number of receivers.
    publisher: Option<Publisher>,
    /// Client-side caching: changes and reads in execution order, gathered
    /// from the databases (see `tracking_log`).
    tracking_log: Vec<Change>,
    /// The command now running belongs to a tracking client whose reads
    /// are remembered.
    track_reads: bool,
    /// The background save whose snapshot is being written (see
    /// `super::snapshot`).
    pub(super) snapshot: Option<super::snapshot::StoreSnapshot>,
    /// EXEC is running a transaction (BGSAVE is then scheduled for after it,
    /// as Valkey does).
    in_exec: bool,
}

/// Publishes a message on a channel, returning the number of receivers.
/// Publishes `(channel, message, shard)`; `shard` selects SPUBLISH.
pub type Publisher = std::sync::Arc<dyn Fn(&Bytes, &Bytes, bool) -> i64 + Send + Sync>;

impl std::fmt::Debug for Store {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Store")
            .field("databases", &self.databases.len())
            .field("last_save", &self.last_save)
            .finish()
    }
}

impl Store {
    pub fn new(num_databases: usize) -> Self {
        let databases = (0..num_databases).map(|_| Database::new()).collect();
        Self {
            databases,
            last_save: 0,
            lfu_eviction_pool: Vec::with_capacity(EVICTION_POOL_SIZE),
            saved_modifications: 0,
            publisher: None,
            tracking_log: Vec::new(),
            track_reads: false,
            snapshot: None,
            in_exec: false,
        }
    }

    /// EXEC sets this while it runs the queued commands.
    pub fn set_in_exec(&mut self, on: bool) {
        self.in_exec = on;
    }

    pub fn in_exec(&self) -> bool {
        self.in_exec
    }

    /// Route PUBLISH run by command handlers to the server's subscribers.
    pub fn set_publisher(&mut self, publisher: Publisher) {
        self.publisher = Some(publisher);
    }

    /// PUBLISH: deliver to subscribers, returning how many received it.
    pub fn publish(&self, channel: &Bytes, message: &Bytes) -> i64 {
        self.publisher
            .as_ref()
            .map_or(0, |p| p(channel, message, false))
    }

    /// SPUBLISH: deliver to shard-channel subscribers.
    pub fn spublish(&self, channel: &Bytes, message: &Bytes) -> i64 {
        self.publisher
            .as_ref()
            .map_or(0, |p| p(channel, message, true))
    }

    pub fn db(&self, index: usize) -> &Database {
        &self.databases[index]
    }

    pub fn db_mut(&mut self, index: usize) -> &mut Database {
        &mut self.databases[index]
    }

    pub fn db_count(&self) -> usize {
        self.databases.len()
    }

    /// Toggle loading mode (disables lazy expiry) on every database.
    pub fn set_loading(&mut self, loading: bool) {
        for db in &mut self.databases {
            db.set_loading(loading);
        }
    }

    /// Enable recording of expired/evicted keys for propagation.
    pub fn set_log_removals(&mut self, enabled: bool) {
        for db in &mut self.databases {
            db.set_log_removals(enabled);
        }
    }

    /// Take keys that blocked clients wait on and that were modified since
    /// the last call, as (db_index, key) pairs.
    pub fn take_ready(&mut self) -> Vec<(usize, Bytes)> {
        let mut out = Vec::new();
        for (i, db) in self.databases.iter_mut().enumerate() {
            if db.has_ready() {
                out.extend(db.take_ready().into_iter().map(|k| (i, k)));
            }
        }
        out
    }

    /// Take the keyspace notifications recorded since the last call, in the
    /// order they happened, as (db_index, event, key).
    pub fn take_events(&mut self) -> Vec<crate::notification::Event> {
        if !crate::notification::may_have_events() {
            return Vec::new();
        }
        let mut tagged: Vec<(u64, crate::notification::Event)> = Vec::new();
        let mut dbs_with_events = 0;
        for (i, db) in self.databases.iter_mut().enumerate() {
            let events = db.take_events();
            if !events.is_empty() {
                dbs_with_events += 1;
                tagged.extend(events.into_iter().map(|(seq, ev, key)| (seq, (i, ev, key))));
            }
        }
        // Events of one database are already in order.
        if dbs_with_events > 1 {
            tagged.sort_by_key(|(seq, _)| *seq);
        }
        tagged.into_iter().map(|(_, e)| e).collect()
    }

    /// Drain recorded implicit removals as (db_index, keys) pairs.
    pub fn take_removed(&mut self) -> Vec<(usize, Vec<Vec<Bytes>>)> {
        self.databases
            .iter_mut()
            .enumerate()
            .filter_map(|(i, db)| {
                let keys = db.take_removed();
                (!keys.is_empty()).then_some((i, keys))
            })
            .collect()
    }

    /// Client-side caching: whether reads of the command about to run are
    /// remembered for its (tracking) client.
    pub fn set_track_reads(&mut self, on: bool) {
        self.track_reads = on;
    }

    pub fn tracks_reads(&self) -> bool {
        self.track_reads
    }

    /// Move the changes recorded by the databases into the store's log.
    fn gather_tracking_changes(&mut self) {
        for db in &mut self.databases {
            for change in db.take_tracking_changes() {
                tracking_log::push(&mut self.tracking_log, change);
            }
        }
    }

    /// Position in the tracking log (after gathering pending changes), for
    /// `discard_explicit_changes`.
    pub fn tracking_mark(&mut self) -> usize {
        self.gather_tracking_changes();
        self.tracking_log.len()
    }

    /// Forget client-caused key changes recorded since `mark`: a read-only
    /// command changes nothing (it may only expire keys lazily).
    pub fn discard_explicit_changes(&mut self, mark: usize) {
        self.gather_tracking_changes();
        if mark >= self.tracking_log.len() {
            return;
        }
        let mut tail = self.tracking_log.split_off(mark);
        tail.retain(|c| {
            !matches!(
                c,
                Change::Key {
                    implicit: false,
                    ..
                }
            )
        });
        self.tracking_log.extend(tail);
    }

    /// Record keys read by the tracking client running the command.
    pub fn record_tracked_read(&mut self, keys: Vec<Bytes>) {
        self.gather_tracking_changes();
        self.tracking_log.push(Change::Read(keys));
    }

    /// Take everything recorded for client-side caching, in order.
    pub fn take_tracking_log(&mut self) -> Vec<Change> {
        self.gather_tracking_changes();
        std::mem::take(&mut self.tracking_log)
    }

    /// Swap two databases by index.
    pub fn swap_db(&mut self, a: usize, b: usize) {
        if a != b && a < self.databases.len() && b < self.databases.len() {
            let (left, right) = if a < b {
                let (l, r) = self.databases.split_at_mut(b);
                (&mut l[a], &mut r[0])
            } else {
                let (l, r) = self.databases.split_at_mut(a);
                (&mut r[0], &mut l[b])
            };
            left.swap_with(right);
        }
    }

    /// Flush all databases.
    pub fn flush_all(&mut self) {
        for db in &mut self.databases {
            db.flush();
        }
    }

    /// Total approximate memory usage across all databases.
    pub fn total_used_memory(&self) -> usize {
        self.databases.iter().map(|db| db.used_memory).sum()
    }

    /// Total changes counted so far (the base of `dirty`).
    pub fn modifications(&self) -> u64 {
        self.databases.iter().map(|db| db.stats().2).sum()
    }

    /// Changes since the last successful save (INFO rdb_changes_since_last_save).
    pub fn dirty(&self) -> u64 {
        self.modifications()
            .saturating_sub(self.saved_modifications)
    }

    /// Record a successful save: resets `dirty`.
    pub fn mark_saved(&mut self, unix_secs: u64) {
        self.last_save = unix_secs;
        self.saved_modifications = self.modifications();
    }

    /// Record a successful background save of the snapshot taken when
    /// `modifications()` was `at_snapshot`: changes made during the save stay
    /// counted in `dirty`, as in Valkey.
    pub fn mark_saved_at(&mut self, unix_secs: u64, at_snapshot: u64) {
        self.last_save = unix_secs;
        self.saved_modifications = at_snapshot;
    }

    /// CONFIG RESETSTAT: reset per-database counters.
    pub fn reset_stats(&mut self) {
        for db in &mut self.databases {
            db.reset_stats();
        }
    }

    /// Totals across databases: (hits, misses, expired, evicted).
    pub fn key_stats(&self) -> (u64, u64, u64, u64) {
        self.databases.iter().fold((0, 0, 0, 0), |acc, db| {
            let (h, m, _) = db.stats();
            let (x, e) = db.expired_and_evicted();
            (acc.0 + h, acc.1 + m, acc.2 + x, acc.3 + e)
        })
    }

    /// Check if memory limit is exceeded and try to evict keys.
    /// Returns Ok(()) if under limit or eviction succeeded, Err if OOM and noeviction.
    pub fn check_memory_limit(
        &mut self,
        maxmemory: usize,
        policy: &str,
        samples: usize,
        lfu_log_factor: u64,
        lfu_decay_time: u64,
    ) -> Result<(), ()> {
        if maxmemory == 0 {
            return Ok(());
        }
        // Real allocated bytes (see crate::memory); evicting a key frees its
        // memory immediately, so the loop observes progress.
        if crate::memory::used() <= maxmemory {
            return Ok(());
        }

        // Try to evict until under limit
        let mut attempts = 0;
        while crate::memory::used() > maxmemory && attempts < 100 {
            attempts += 1;
            if !self.evict_one(policy, samples, lfu_log_factor, lfu_decay_time) {
                return Err(());
            }
        }

        if self.total_used_memory() > maxmemory {
            Err(())
        } else {
            Ok(())
        }
    }

    /// Evict a single key according to policy. Returns false if no key could be evicted.
    fn evict_one(
        &mut self,
        policy: &str,
        samples: usize,
        lfu_log_factor: u64,
        lfu_decay_time: u64,
    ) -> bool {
        use rand::seq::IndexedRandom;
        let mut rng = rand::rng();

        match policy {
            "noeviction" => false,
            "allkeys-random" => {
                // Pick a random database with keys, remove a random key
                for db in &mut self.databases {
                    if db.is_empty() {
                        continue;
                    }
                    let keys = db.all_keys();
                    if let Some(key) = keys.choose(&mut rng) {
                        db.evict(key);
                        return true;
                    }
                }
                false
            }
            "volatile-random" => {
                for db in &mut self.databases {
                    let vkeys = db.volatile_keys();
                    if vkeys.is_empty() {
                        continue;
                    }
                    if let Some(key) = vkeys.choose(&mut rng) {
                        db.evict(key);
                        return true;
                    }
                }
                false
            }
            "allkeys-lru" => self.evict_lru(samples, false),
            "volatile-lru" => self.evict_lru(samples, true),
            "allkeys-lfu" => self.evict_lfu(samples, false, lfu_log_factor, lfu_decay_time),
            "volatile-lfu" => self.evict_lfu(samples, true, lfu_log_factor, lfu_decay_time),
            "volatile-ttl" => self.evict_volatile_ttl(samples),
            _ => false,
        }
    }

    /// Evict the least recently used key by sampling.
    fn evict_lru(&mut self, samples: usize, volatile_only: bool) -> bool {
        use rand::seq::IndexedRandom;
        let mut rng = rand::rng();

        let mut best_key: Option<Bytes> = None;
        let mut best_lru = u64::MAX;
        let mut best_db = 0;

        for (db_idx, db) in self.databases.iter().enumerate() {
            let candidates = if volatile_only {
                db.volatile_keys()
            } else {
                db.all_keys()
            };
            if candidates.is_empty() {
                continue;
            }
            let sampled: Vec<&Bytes> = candidates.sample(&mut rng, samples).collect();
            for key in sampled {
                let lru = db.lru_of(key).unwrap_or(0);
                if lru < best_lru {
                    best_lru = lru;
                    best_key = Some(key.clone());
                    best_db = db_idx;
                }
            }
        }

        if let Some(key) = best_key {
            self.databases[best_db].evict(&key);
            true
        } else {
            false
        }
    }

    /// Evict the key with the shortest TTL by sampling.
    fn evict_volatile_ttl(&mut self, samples: usize) -> bool {
        use rand::seq::IndexedRandom;
        let mut rng = rand::rng();

        let mut best_key: Option<Bytes> = None;
        let mut best_ttl = std::time::Duration::MAX;
        let mut best_db = 0;

        for (db_idx, db) in self.databases.iter().enumerate() {
            let vkeys = db.volatile_keys();
            if vkeys.is_empty() {
                continue;
            }
            let sampled: Vec<&Bytes> = vkeys.sample(&mut rng, samples).collect();
            for key in sampled {
                if let Some(ttl) = db.time_to_live(key) {
                    if ttl < best_ttl {
                        best_ttl = ttl;
                        best_key = Some(key.clone());
                        best_db = db_idx;
                    }
                } else {
                    // Already expired or no TTL - evict immediately
                    best_key = Some(key.clone());
                    best_ttl = std::time::Duration::ZERO;
                    best_db = db_idx;
                }
            }
        }

        if let Some(key) = best_key {
            self.databases[best_db].evict(&key);
            true
        } else {
            false
        }
    }

    /// Evict the least frequently used key using an eviction pool.
    /// Samples N keys, merges them into the pool (capped at EVICTION_POOL_SIZE),
    /// then evicts the worst candidate (lowest LFU counter) from the pool.
    fn evict_lfu(
        &mut self,
        samples: usize,
        volatile_only: bool,
        lfu_log_factor: u64,
        lfu_decay_time: u64,
    ) -> bool {
        use rand::seq::IndexedRandom;
        let mut rng = rand::rng();

        // Sample keys and get their LFU counters (applying decay via touch_lfu_with_params)
        let mut sampled_entries: Vec<(Bytes, u8, usize)> = Vec::new();

        for (db_idx, db) in self.databases.iter_mut().enumerate() {
            let candidates = if volatile_only {
                db.volatile_keys()
            } else {
                db.all_keys()
            };
            if candidates.is_empty() {
                continue;
            }
            let chosen: Vec<Bytes> = candidates.sample(&mut rng, samples).cloned().collect();
            for key in chosen {
                // Touch to apply decay before reading the counter
                db.touch_lfu_with_params(&key, lfu_log_factor, lfu_decay_time);
                let counter = db.lfu_of(&key).unwrap_or(0);
                sampled_entries.push((key, counter, db_idx));
            }
        }

        // Merge sampled entries into the eviction pool
        for entry in sampled_entries {
            if self.lfu_eviction_pool.len() < EVICTION_POOL_SIZE {
                self.lfu_eviction_pool.push(entry);
            } else {
                // Find the best (highest counter) entry in the pool and replace it
                // if this new entry is worse (lower counter)
                let best_idx = self
                    .lfu_eviction_pool
                    .iter()
                    .enumerate()
                    .max_by_key(|(_, (_, c, _))| *c)
                    .map(|(i, _)| i);
                if let Some(idx) = best_idx
                    && entry.1 < self.lfu_eviction_pool[idx].1
                {
                    self.lfu_eviction_pool[idx] = entry;
                }
            }
        }

        // Evict the worst candidate (lowest counter) from the pool
        if self.lfu_eviction_pool.is_empty() {
            return false;
        }

        let worst_idx = self
            .lfu_eviction_pool
            .iter()
            .enumerate()
            .min_by_key(|(_, (_, c, _))| *c)
            .map(|(i, _)| i)
            .unwrap();

        let (key, _, db_idx) = self.lfu_eviction_pool.remove(worst_idx);

        // Verify the key still exists before removing
        if db_idx < self.databases.len() && self.databases[db_idx].lfu_of(&key).is_some() {
            self.databases[db_idx].evict(&key);
            true
        } else {
            // Key was already removed; stale pool entry
            false
        }
    }
}
