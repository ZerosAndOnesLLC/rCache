use super::types::RedisObject;
use crate::notification as notify;
use bytes::Bytes;
use indexmap::IndexMap;
use std::collections::{HashMap, HashSet};

/// Hasher of the keyspace and the per-key maps. Keys come from clients, so
/// it must resist hash flooding: aHash, randomly keyed per map (AES-based
/// where the CPU has it), several times cheaper than SipHash on short keys.
pub type KeyHasher = ahash::RandomState;
/// The keyspace: an `IndexMap` (see `Database::data`).
pub type KeyMap = IndexMap<Bytes, RedisObject, KeyHasher>;
type KeyHashMap<V> = HashMap<Bytes, V, KeyHasher>;
type KeyHashSet = HashSet<Bytes, KeyHasher>;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Instant;

/// Clients (and MIGRATEs) relying on per-key versions: while there are
/// none, writes don't record versions (an extra hash-map insert per write
/// that nothing reads).
static VERSION_USERS: AtomicUsize = AtomicUsize::new(0);

/// Keeps per-key versions recorded while it exists (WATCH, MIGRATE).
pub struct VersionTracking(());

impl VersionTracking {
    pub fn start() -> Self {
        VERSION_USERS.fetch_add(1, Ordering::SeqCst);
        Self(())
    }
}

impl Drop for VersionTracking {
    fn drop(&mut self) {
        VERSION_USERS.fetch_sub(1, Ordering::SeqCst);
    }
}

fn versions_tracked() -> bool {
    VERSION_USERS.load(Ordering::Relaxed) > 0
}

/// An LFU maxmemory policy is selected: key accesses update LFU counters
/// instead of LRU times (like Valkey, which keeps one or the other in the
/// object header).
static LFU_POLICY: AtomicBool = AtomicBool::new(false);

/// Follow `maxmemory-policy`.
pub fn set_maxmemory_policy(policy: &str) {
    LFU_POLICY.store(policy.ends_with("-lfu"), Ordering::Relaxed);
}

fn lfu_policy() -> bool {
    LFU_POLICY.load(Ordering::Relaxed)
}

/// Initial LFU counter value for new keys (matches Redis LFU_INIT_VAL).
const LFU_INIT_VAL: u8 = 5;

/// Logarithmic frequency counter with time-based decay for LFU eviction.
#[derive(Debug, Clone)]
pub struct LfuCounter {
    /// Logarithmic frequency counter (0-255).
    pub counter: u8,
    /// Minutes-granularity timestamp for decay calculation (wraps at u16::MAX).
    pub decr_time: u16,
}

impl LfuCounter {
    fn new() -> Self {
        Self {
            counter: LFU_INIT_VAL,
            decr_time: current_minutes(),
        }
    }
}

/// Returns the current time in minutes, wrapping at u16::MAX (from the
/// cached LRU clock: no clock call per access).
fn current_minutes() -> u16 {
    let ms = super::clock::lru_clock_ms().max(0) as u64;
    ((ms / 60_000) & 0xFFFF) as u16
}

/// A single Redis database (one of the 16 numbered databases).
pub struct Database {
    /// The keyspace. An `IndexMap` so a background save can walk it with a
    /// plain position cursor while the lock is released between batches
    /// (see `super::snapshot`): entries only move on removal (`swap_remove`),
    /// which `data_remove` keeps on the right side of the cursor.
    pub(super) data: KeyMap,
    pub(super) expires: KeyHashMap<Instant>,
    /// The background save in progress over this database's data, if any.
    /// Moves with the data on SWAPDB.
    pub(super) snapshot: Option<Box<super::snapshot::DbSnapshot>>,
    /// Monotonically increasing counter for LRU tracking (access order).
    pub(crate) lru_clock: u64,
    pub(crate) lru_map: KeyHashMap<u64>,
    /// LFU frequency counters per key.
    pub(crate) lfu_map: KeyHashMap<LfuCounter>,
    /// Approximate memory usage in bytes.
    pub(crate) used_memory: usize,
    /// Monotonic per-key version, recorded on every mutation path (set,
    /// remove, get_mut, get_or_insert_with) while a `VersionTracking`
    /// exists. WATCH uses this to detect changes in O(1) instead of
    /// rehashing the entire value.
    pub(crate) versions: KeyHashMap<u64>,
    /// Strings last written by a command that leaves Redis' string object
    /// unencoded (APPEND, SETRANGE, SETBIT, ...): OBJECT ENCODING reports
    /// `raw` whatever the content. Any other write clears the mark.
    raw_strings: KeyHashSet,
    pub(crate) version_clock: u64,
    /// Version bumps that are not separate changes for the dirty counter
    /// (see `discount_change`).
    uncounted: u64,
    /// While loading (AOF replay), keys never expire lazily: a logged command
    /// must see the same key state it saw at runtime. Expired keys are removed
    /// by the active expiry cycle once loading completes.
    loading: bool,
    /// When enabled, keys removed by expiry or eviction are recorded so the
    /// server can propagate them as DELs (AOF). Off unless AOF is enabled, so
    /// the log never grows without a consumer.
    log_removals: bool,
    removed_log: Vec<Vec<Bytes>>,
    /// Keys holding a hash with volatile fields (hash field expiration),
    /// visited round-robin by the field expiry cycle from `volatile_cursor`.
    volatile_keys: indexmap::IndexSet<Bytes, KeyHasher>,
    volatile_cursor: usize,
    expired_fields: u64,
    /// Keys that blocked clients wait on (refcounted), and those among them
    /// modified since the last drain. Checked on every version bump; empty
    /// (one branch) when no client is blocked.
    watched: KeyHashMap<u32>,
    ready: Vec<Bytes>,
    /// Keyspace notifications recorded since the last drain, as
    /// (global sequence, event, key). Only filled while notifications are
    /// enabled for the event's class.
    events: Vec<(u64, &'static str, Bytes)>,
    /// Changes recorded for client-side caching while tracking is active
    /// (see `tracking_log`).
    tracking_changes: Vec<super::tracking_log::Change>,
    expired_count: u64,
    evicted_count: u64,
    hits: u64,
    misses: u64,
}

impl Database {
    pub fn new() -> Self {
        Self {
            data: Default::default(),
            expires: Default::default(),
            snapshot: None,
            lru_clock: 0,
            lru_map: Default::default(),
            lfu_map: Default::default(),
            used_memory: 0,
            versions: Default::default(),
            raw_strings: Default::default(),
            version_clock: 0,
            uncounted: 0,
            loading: false,
            log_removals: false,
            removed_log: Vec::new(),
            volatile_keys: Default::default(),
            volatile_cursor: 0,
            expired_fields: 0,
            watched: Default::default(),
            ready: Vec::new(),
            events: Vec::new(),
            tracking_changes: Vec::new(),
            expired_count: 0,
            evicted_count: 0,
            hits: 0,
            misses: 0,
        }
    }

    /// A background save is writing this database: `key`'s value or TTL is
    /// about to change (or the key is about to be deleted). One branch when
    /// no save runs; see `super::snapshot` for the rest.
    #[inline]
    fn before_change(&mut self, key: &Bytes) {
        if self.snapshot.is_some() {
            self.preserve_for_snapshot(key);
        }
    }

    /// Remove `key` from the keyspace, keeping a background save's cursor
    /// valid (see `super::snapshot`).
    #[inline]
    fn data_remove(&mut self, key: &Bytes) -> Option<RedisObject> {
        match self.snapshot.as_deref_mut() {
            None => self.data.swap_remove(key),
            Some(snap) => snap.remove(&mut self.data, key),
        }
    }

    /// Insert or replace `key`. A key new to the keyspace while a background
    /// save runs is not part of the snapshot.
    #[inline]
    fn data_insert(&mut self, key: Bytes, value: RedisObject) {
        if let Some(snap) = self.snapshot.as_deref_mut() {
            snap.note_insert(&self.data, &key);
        }
        self.data.insert(key, value);
    }

    /// Register interest in `key` for a blocked client.
    pub fn watch_blocking(&mut self, key: &Bytes) {
        *self.watched.entry(key.clone()).or_insert(0) += 1;
    }

    /// Drop one blocked client's interest in `key`.
    pub fn unwatch_blocking(&mut self, key: &Bytes) {
        if let Some(n) = self.watched.get_mut(key) {
            *n -= 1;
            if *n == 0 {
                self.watched.remove(key);
            }
        }
    }

    /// Position in the ready list, for [`unready_since`](Self::unready_since).
    pub fn ready_mark(&self) -> usize {
        self.ready.len()
    }

    /// Withdraw the "ready" marks recorded since `mark` for keys that still
    /// exist. For commands whose writes must not wake blocked clients
    /// (XREADGROUP's consumer bookkeeping): a deleted key stays ready, since
    /// blocked XREADGROUP clients must learn their stream is gone.
    pub fn unready_since(&mut self, mark: usize) {
        if self.ready.len() <= mark {
            return;
        }
        let tail = self.ready.split_off(mark);
        for key in tail {
            if !self.data.contains_key(&key) {
                self.ready.push(key);
            }
        }
    }

    /// Take watched keys modified since the last call.
    /// Keys blocked clients wait on were modified since `take_ready`.
    #[inline]
    pub fn has_ready(&self) -> bool {
        !self.ready.is_empty()
    }

    pub fn take_ready(&mut self) -> Vec<Bytes> {
        std::mem::take(&mut self.ready)
    }

    /// Record a keyspace notification of `class` for `key` (a no-op unless
    /// notifications are enabled for that class).
    #[inline]
    pub fn notify(&mut self, class: u32, event: &'static str, key: &Bytes) {
        if notify::enabled(class) {
            self.events.push((notify::next_seq(), event, key.clone()));
        }
    }

    /// Take the notifications recorded since the last call.
    pub fn take_events(&mut self) -> Vec<(u64, &'static str, Bytes)> {
        std::mem::take(&mut self.events)
    }

    /// Record a change of `key` for client-side caching (a no-op unless
    /// tracking is active).
    #[inline]
    fn track_change(&mut self, key: &Bytes, implicit: bool) {
        if super::tracking_log::active() {
            self.tracking_changes
                .push(super::tracking_log::Change::Key {
                    key: key.clone(),
                    implicit,
                });
        }
    }

    /// Take the changes recorded for client-side caching.
    pub(crate) fn take_tracking_changes(&mut self) -> Vec<super::tracking_log::Change> {
        std::mem::take(&mut self.tracking_changes)
    }

    /// True while the AOF is being replayed (expiry is not enforced).
    pub fn is_loading(&self) -> bool {
        self.loading
    }

    pub(crate) fn set_loading(&mut self, loading: bool) {
        self.loading = loading;
    }

    pub(crate) fn set_log_removals(&mut self, enabled: bool) {
        self.log_removals = enabled;
        if !enabled {
            self.removed_log.clear();
        }
    }

    /// Look up a key without lazy expiry, LRU/LFU touches, or version bumps.
    pub fn peek(&self, key: &Bytes) -> Option<&RedisObject> {
        self.data.get(key)
    }

    /// Take the commands (DEL, HDEL) that propagate removals by expiry or
    /// eviction since the last call.
    pub fn take_removed(&mut self) -> Vec<Vec<Bytes>> {
        std::mem::take(&mut self.removed_log)
    }

    /// Lazy expiry: if `key` is past its TTL, delete it (unless clients are
    /// paused, in which case it only reads as missing) and return true.
    fn expire_lazily(&mut self, key: &Bytes) -> bool {
        if !self.is_expired(key) {
            return false;
        }
        if !super::pause::expiry_paused() && self.remove_implicit(key).is_some() {
            self.expired_count += 1;
            self.notify(notify::EXPIRED, "expired", key);
        }
        true
    }

    /// Record a change made through `peek_mut` (WATCH, blocked clients).
    pub fn mark_modified(&mut self, key: &Bytes) {
        if self.data.contains_key(key) {
            self.bump_version(key);
        }
    }

    /// Stop tracking `key` as holding volatile hash fields.
    #[inline]
    fn untrack_volatile(&mut self, key: &Bytes) {
        if !self.volatile_keys.is_empty() {
            self.volatile_keys.swap_remove(key);
        }
    }

    /// Track `key` (about to hold `value`) by whether it has volatile fields.
    #[inline]
    fn retrack_volatile(&mut self, key: &Bytes, value: &RedisObject) {
        self.untrack_volatile(key);
        if let RedisObject::Hash(h) = value
            && h.has_volatile()
        {
            self.volatile_keys.insert(key.clone());
        }
    }

    /// A hash command changed whether `key` has volatile fields.
    pub fn set_volatile(&mut self, key: &Bytes, volatile: bool) {
        if volatile {
            self.volatile_keys.insert(key.clone());
        } else {
            self.untrack_volatile(key);
        }
    }

    /// Keys holding hashes with volatile fields (INFO keyspace).
    pub fn keys_with_volatile_items(&self) -> usize {
        self.volatile_keys.len()
    }

    /// Hash fields removed because they expired (INFO stats).
    pub fn expired_fields(&self) -> u64 {
        self.expired_fields
    }

    /// Count fields removed as expired by a command (an expired field
    /// overwritten, or an expiry time in the past).
    pub fn count_expired_fields(&mut self, n: u64) {
        self.expired_fields += n;
    }

    /// Active expiry of hash fields: visit up to `max_keys` volatile hashes
    /// (round-robin) and delete up to `max_fields` expired fields in total.
    /// Each hash that lost fields emits `hexpired` (and `del` if it became
    /// empty) and is logged as an HDEL (or DEL). Returns fields deleted.
    pub fn expire_fields_cycle(&mut self, max_keys: usize, max_fields: usize) -> usize {
        if self.volatile_keys.is_empty() || self.loading || super::pause::expiry_paused() {
            return 0;
        }
        let now = super::clock::now_unix_ms();
        let mut deleted = 0;
        for _ in 0..max_keys.min(self.volatile_keys.len()) {
            if deleted >= max_fields || self.volatile_keys.is_empty() {
                break;
            }
            if self.volatile_cursor >= self.volatile_keys.len() {
                self.volatile_cursor = 0;
            }
            let key = self.volatile_keys[self.volatile_cursor].clone();
            self.before_change(&key);
            let (fields, empty, still_volatile) = match self.data.get_mut(&key) {
                Some(RedisObject::Hash(h)) => {
                    let fields = h.reap_expired(now, max_fields - deleted);
                    (fields, h.is_empty(), h.has_volatile())
                }
                _ => (Vec::new(), false, false),
            };
            if still_volatile {
                self.volatile_cursor += 1;
            } else {
                // swap_remove moves the last key here: it is visited next.
                self.volatile_keys.swap_remove(&key);
            }
            if fields.is_empty() {
                continue;
            }
            deleted += fields.len();
            self.expired_fields += fields.len() as u64;
            if self.log_removals {
                let mut hdel = Vec::with_capacity(fields.len() + 2);
                hdel.push(Bytes::from_static(b"HDEL"));
                hdel.push(key.clone());
                hdel.extend(fields);
                self.removed_log.push(hdel);
            }
            self.notify(notify::EXPIRED, "hexpired", &key);
            if empty {
                if self.remove_untracked(&key).is_some() {
                    self.track_change(&key, true);
                    if self.log_removals {
                        self.removed_log
                            .push(vec![Bytes::from_static(b"DEL"), key.clone()]);
                    }
                    self.notify(notify::GENERIC, "del", &key);
                }
            } else {
                self.bump_version(&key);
            }
        }
        deleted
    }

    /// A command gave `key` an expiry already in the past: delete it as an
    /// expiration (Valkey's deleteExpiredKeyFromOverwriteAndPropagate), which
    /// counts in `expired_keys` and emits `expired`. Returns true if a key
    /// was deleted.
    pub fn delete_as_expired(&mut self, key: &Bytes) -> bool {
        if self.remove(key).is_some() {
            self.expired_count += 1;
            self.notify(notify::EXPIRED, "expired", key);
            true
        } else {
            false
        }
    }

    /// Delete `key` if it is logically expired (Redis' expireIfNeeded).
    /// Returns true if the key is expired.
    pub fn expire_if_needed(&mut self, key: &Bytes) -> bool {
        !self.expires.is_empty() && self.expire_lazily(key)
    }

    /// Delete `key` because a command gave it an expiry time already in the
    /// past (Valkey's deleteExpiredKeyFromOverwriteAndPropagate): counted as
    /// expired and notified as an `expired` event. Returns true if it existed.
    pub fn expire_now(&mut self, key: &Bytes) -> bool {
        if self.remove(key).is_none() {
            return false;
        }
        self.expired_count += 1;
        self.notify(notify::EXPIRED, "expired", key);
        true
    }

    /// Remove a key chosen by the eviction policy.
    pub fn evict(&mut self, key: &Bytes) {
        if self.remove_implicit(key).is_some() {
            self.evicted_count += 1;
            self.notify(notify::EVICTED, "evicted", key);
        }
    }

    /// Keys removed by expiry and by eviction since startup (INFO stats).
    pub fn expired_and_evicted(&self) -> (u64, u64) {
        (self.expired_count, self.evicted_count)
    }

    /// Remove a key because it expired or was evicted (not by a client
    /// command), recording it for propagation.
    pub fn remove_implicit(&mut self, key: &Bytes) -> Option<RedisObject> {
        let removed = self.remove_untracked(key);
        if removed.is_some() {
            self.track_change(key, true);
            if self.log_removals {
                self.removed_log
                    .push(vec![Bytes::from_static(b"DEL"), key.clone()]);
            }
        }
        removed
    }

    fn bump_version(&mut self, key: &Bytes) {
        self.track_change(key, false);
        self.version_clock = self.version_clock.wrapping_add(1);
        if versions_tracked() {
            self.versions.insert(key.clone(), self.version_clock);
        } else if !self.versions.is_empty() {
            // Nobody compares versions any more: the next tracking starts
            // from content hashes (see `key_version`).
            self.versions = KeyHashMap::default();
        }
        if !self.raw_strings.is_empty() {
            self.raw_strings.remove(key);
        }
        if !self.watched.is_empty() && self.watched.contains_key(key) {
            self.ready.push(key.clone());
        }
    }

    /// Mark the string at `key` as raw-encoded (see `raw_strings`). Call
    /// after the write that produced it.
    pub fn mark_raw_string(&mut self, key: &Bytes) {
        if self.data.contains_key(key) {
            self.raw_strings.insert(key.clone());
        }
    }

    /// Whether the string at `key` was marked raw by `mark_raw_string`.
    pub fn is_raw_string(&self, key: &Bytes) -> bool {
        !self.raw_strings.is_empty() && self.raw_strings.contains(key)
    }

    /// Key version: changes whenever the key is written while a
    /// `VersionTracking` exists; 0 if it was not written since (callers
    /// then compare content). None if the key doesn't exist.
    pub fn key_version(&self, key: &Bytes) -> Option<u64> {
        if self.data.contains_key(key) {
            self.versions.get(key).copied().or(Some(0))
        } else {
            None
        }
    }

    /// Get a value, performing lazy expiration check.
    pub fn get(&mut self, key: &Bytes) -> Option<&RedisObject> {
        if self.expire_lazily(key) {
            self.key_miss(key);
            return None;
        }
        let found = self.data.contains_key(key);
        if found {
            self.touch(key);
        }
        let value = if found { self.data.get(key) } else { None };
        if value.is_some() {
            self.hits += 1;
        } else {
            self.misses += 1;
            if notify::keymiss_enabled() {
                self.events
                    .push((notify::next_seq(), "keymiss", key.clone()));
            }
        }
        value
    }

    /// A read lookup missed: count it and emit `keymiss`.
    fn key_miss(&mut self, key: &Bytes) {
        self.misses += 1;
        if notify::keymiss_enabled() {
            self.events
                .push((notify::next_seq(), "keymiss", key.clone()));
        }
    }

    /// (keyspace_hits, keyspace_misses, modifications) for INFO.
    pub fn stats(&self) -> (u64, u64, u64) {
        (
            self.hits,
            self.misses,
            self.version_clock.wrapping_sub(self.uncounted),
        )
    }

    /// Mutable access for bookkeeping after a write that already bumped the
    /// key's version: no lazy expiry, LRU/LFU touch or version bump, so the
    /// change is not counted twice.
    pub fn peek_mut(&mut self, key: &Bytes) -> Option<&mut RedisObject> {
        self.before_change(key);
        self.data.get_mut(key)
    }

    /// The last version bump was part of a change already counted (e.g. the
    /// push half of LMOVE): keep WATCH/blocking semantics but don't count it
    /// as another change in INFO rdb_changes_since_last_save.
    pub fn discount_change(&mut self) {
        self.uncounted = self.uncounted.wrapping_add(1);
    }

    /// The last write (one version bump) was `n` changes in Redis' dirty
    /// accounting (e.g. LPUSH of n elements, or 0 for an SADD that added
    /// nothing).
    pub fn record_changes(&mut self, n: u64) {
        self.uncounted = self.uncounted.wrapping_add(1).wrapping_sub(n);
    }

    /// Get a mutable reference to a value. Bumps the key's version because
    /// callers obtain &mut to mutate; WATCH semantics treat this as a change.
    pub fn get_mut(&mut self, key: &Bytes) -> Option<&mut RedisObject> {
        if self.expire_lazily(key) {
            return None;
        }
        if self.data.contains_key(key) {
            self.touch(key);
            self.before_change(key);
            self.bump_version(key);
        }
        self.data.get_mut(key)
    }

    /// Get or insert a default value for a key in one hashmap lookup. Performs
    /// lazy expiration first; if the key exists with a wrong type, the caller's
    /// match arm will surface the WRONGTYPE error.
    pub fn get_or_insert_with<F: FnOnce() -> RedisObject>(
        &mut self,
        key: &Bytes,
        default: F,
    ) -> &mut RedisObject {
        self.expire_lazily(key);
        self.touch(key);
        self.bump_version(key);
        self.before_change(key);
        if let Some(snap) = self.snapshot.as_deref_mut() {
            snap.note_insert(&self.data, key);
        }

        use indexmap::map::Entry;
        match self.data.entry(key.clone()) {
            Entry::Occupied(e) => e.into_mut(),
            Entry::Vacant(e) => {
                let value = default();
                let new_size = key.len() + value.estimate_memory() + 64;
                self.used_memory += new_size;
                if notify::enabled(notify::NEW) {
                    self.events.push((notify::next_seq(), "new", key.clone()));
                }
                e.insert(value)
            }
        }
    }

    /// Set a value, removing any existing expiration.
    pub fn set(&mut self, key: Bytes, value: RedisObject) {
        self.expire_before_overwrite(&key);
        self.before_change(&key);
        self.expires.remove(&key);
        self.touch(&key);
        self.bump_version(&key);
        // Update memory tracking
        let new_size = key.len() + value.estimate_memory() + 64;
        if let Some(old) = self.data.get(&key) {
            let old_size = key.len() + old.estimate_memory() + 64;
            self.used_memory = self.used_memory.saturating_sub(old_size);
        } else {
            self.notify(notify::NEW, "new", &key);
        }
        self.used_memory += new_size;
        self.retrack_volatile(&key, &value);
        self.data_insert(key, value);
    }

    /// A write replacing `key` first deletes it if it is logically expired
    /// (Redis' lookupKeyWrite), so the overwrite is a new key.
    fn expire_before_overwrite(&mut self, key: &Bytes) {
        if !self.expires.is_empty() {
            self.expire_lazily(key);
        }
    }

    /// Store the result of a `*STORE` command at `key`: an empty collection
    /// deletes the destination instead (Redis never keeps empty collections).
    /// Emits `event` (of `class`) on store, or `del` if a key was deleted.
    pub fn store_result(
        &mut self,
        key: Bytes,
        value: RedisObject,
        class: u32,
        event: &'static str,
    ) {
        let empty = match &value {
            RedisObject::List(l) => l.is_empty(),
            RedisObject::Set(s) => s.is_empty(),
            RedisObject::Hash(h) => h.is_empty(),
            RedisObject::SortedSet(z) => z.members.is_empty(),
            _ => false,
        };
        if empty {
            if self.remove(&key).is_some() {
                self.notify(notify::GENERIC, "del", &key);
            }
        } else {
            self.set(key.clone(), value);
            self.notify(class, event, &key);
        }
    }

    /// Set a value, keeping the existing expiration if any.
    pub fn set_keep_ttl(&mut self, key: Bytes, value: RedisObject) {
        self.expire_before_overwrite(&key);
        self.before_change(&key);
        self.touch(&key);
        self.bump_version(&key);
        // Update memory tracking
        let new_size = key.len() + value.estimate_memory() + 64;
        if let Some(old) = self.data.get(&key) {
            let old_size = key.len() + old.estimate_memory() + 64;
            self.used_memory = self.used_memory.saturating_sub(old_size);
        } else {
            self.notify(notify::NEW, "new", &key);
        }
        self.used_memory += new_size;
        self.retrack_volatile(&key, &value);
        self.data_insert(key, value);
    }

    /// Check if a key exists (with lazy expiration).
    pub fn exists(&mut self, key: &Bytes) -> bool {
        let found = !self.expire_lazily(key) && self.data.contains_key(key);
        if !found && notify::keymiss_enabled() {
            self.events
                .push((notify::next_seq(), "keymiss", key.clone()));
        }
        found
    }

    /// Remove a key and its expiration.
    pub fn remove(&mut self, key: &Bytes) -> Option<RedisObject> {
        let removed = self.remove_untracked(key);
        if removed.is_some() {
            self.track_change(key, false);
        }
        removed
    }

    /// `remove` without recording the change for client-side caching.
    fn remove_untracked(&mut self, key: &Bytes) -> Option<RedisObject> {
        self.before_change(key);
        self.expires.remove(key);
        self.untrack_volatile(key);
        self.forget_access(key);
        if !self.versions.is_empty() {
            self.versions.remove(key);
        }
        if !self.raw_strings.is_empty() {
            self.raw_strings.remove(key);
        }
        if let Some(obj) = self.data_remove(key) {
            // Deleting a key wakes clients blocked on it (XREADGROUP must
            // learn its stream is gone).
            if !self.watched.is_empty() && self.watched.contains_key(key) {
                self.ready.push(key.clone());
            }
            let size = key.len() + obj.estimate_memory() + 64;
            self.used_memory = self.used_memory.saturating_sub(size);
            Some(obj)
        } else {
            None
        }
    }

    /// Set expiration on a key.
    pub fn set_expire(&mut self, key: &Bytes, when: Instant) -> bool {
        if self.data.contains_key(key) {
            self.before_change(key);
            self.expires.insert(key.clone(), when);
            // Changing a TTL modifies the key for WATCH purposes.
            self.bump_version(key);
            true
        } else {
            false
        }
    }

    /// Remove expiration from a key.
    pub fn persist(&mut self, key: &Bytes) -> bool {
        if !self.expires.contains_key(key) {
            return false;
        }
        self.before_change(key);
        self.expires.remove(key);
        self.bump_version(key);
        true
    }

    /// Get the expiration time for a key.
    pub fn get_expire(&self, key: &Bytes) -> Option<Instant> {
        self.expires.get(key).copied()
    }

    /// Check if a key has expired.
    fn is_expired(&self, key: &Bytes) -> bool {
        if self.loading {
            return false;
        }
        if let Some(expire) = self.expires.get(key) {
            Instant::now() >= *expire && !super::pause::import_source_active()
        } else {
            false
        }
    }

    /// Get the TTL remaining in milliseconds, or None if no expiry.
    pub fn ttl_ms(&mut self, key: &Bytes) -> Option<i64> {
        if self.expire_lazily(key) {
            return Some(-2); // Key doesn't exist
        }
        if !self.data.contains_key(key) {
            return Some(-2);
        }
        match self.expires.get(key) {
            Some(expire) => {
                let now = Instant::now();
                if *expire > now {
                    Some((*expire - now).as_millis() as i64)
                } else if super::pause::import_source_active() {
                    Some(0)
                } else {
                    Some(-2)
                }
            }
            None => Some(-1), // No expiry
        }
    }

    /// Number of keys (including not-yet-expired).
    pub fn len(&self) -> usize {
        self.data.len()
    }

    pub fn is_empty(&self) -> bool {
        self.data.is_empty()
    }

    /// Number of keys with an expiration set.
    pub fn expires_len(&self) -> usize {
        self.expires.len()
    }

    /// Clear all data.
    pub fn flush(&mut self) {
        // As in Valkey, flushing data a point-in-time save is writing
        // cancels the save.
        if let Some(snap) = self.snapshot.as_deref_mut() {
            snap.cancel();
        }
        // Fresh tables: the memory goes back to the allocator.
        self.data = KeyMap::default();
        self.expires = KeyHashMap::default();
        self.lru_map = KeyHashMap::default();
        self.lfu_map = KeyHashMap::default();
        self.versions.clear();
        self.raw_strings.clear();
        self.volatile_keys.clear();
        self.used_memory = 0;
        self.ready.extend(self.watched.keys().cloned());
        if super::tracking_log::active() {
            super::tracking_log::push(
                &mut self.tracking_changes,
                super::tracking_log::Change::Flush,
            );
        }
    }

    /// CONFIG RESETSTAT: clear hit/miss and expiry/eviction counters.
    pub fn reset_stats(&mut self) {
        self.hits = 0;
        self.misses = 0;
        self.expired_count = 0;
        self.expired_fields = 0;
        self.evicted_count = 0;
    }

    /// Active expiration: sample random keys with TTL and delete expired ones.
    /// Returns the number of keys deleted.
    pub fn expire_cycle(&mut self, sample_size: usize) -> usize {
        use rand::seq::IteratorRandom;
        if super::pause::expiry_paused() {
            return 0;
        }
        let mut rng = rand::rng();
        let mut deleted = 0;

        let expired_keys: Vec<Bytes> = self
            .expires
            .iter()
            .sample(&mut rng, sample_size)
            .into_iter()
            .filter(|(_, expire)| Instant::now() >= **expire)
            .map(|(key, _)| key.clone())
            .collect();

        for key in expired_keys {
            if self.remove_implicit(&key).is_some() {
                self.expired_count += 1;
                deleted += 1;
                self.notify(notify::EXPIRED, "expired", &key);
            }
        }

        deleted
    }

    /// Get all keys matching a glob pattern.
    pub fn keys(&mut self, pattern: &str) -> Vec<Bytes> {
        let keys: Vec<Bytes> = self.data.keys().cloned().collect();
        // [M3] Collect expired keys during iteration and clean them up after
        let mut expired_keys = Vec::new();
        let result: Vec<Bytes> = keys
            .into_iter()
            .filter(|k| {
                if self.is_expired(k) {
                    expired_keys.push(k.clone());
                    return false;
                }
                let key_str = String::from_utf8_lossy(k);
                glob_match(pattern, &key_str)
            })
            .collect();
        for k in expired_keys {
            self.expire_lazily(&k);
        }
        result
    }

    /// Get a random key.
    pub fn random_key(&mut self) -> Option<Bytes> {
        use rand::seq::IteratorRandom;
        let mut rng = rand::rng();
        loop {
            let key = self.data.keys().choose(&mut rng)?.clone();
            if self.is_expired(&key) {
                // While clients are paused nothing is deleted; Redis returns
                // the (logically expired) key rather than looping forever.
                if super::pause::expiry_paused() {
                    return Some(key);
                }
                self.expire_lazily(&key);
                if self.data.is_empty() {
                    return None;
                }
                continue;
            }
            return Some(key);
        }
    }

    /// Rename a key. Returns false if source doesn't exist.
    pub fn rename(&mut self, from: &Bytes, to: Bytes) -> bool {
        if self.expire_lazily(from) {
            return false;
        }
        if self.data.contains_key(from) {
            self.before_change(from);
            self.before_change(&to);
        }
        if let Some(value) = self.data_remove(from) {
            self.track_change(from, false);
            let expire = self.expires.remove(from);
            // [C1] Remove source from lru/lfu maps
            self.forget_access(from);
            // [C2] If destination already exists, subtract its memory before overwriting
            if let Some(old_dest) = self.data.get(&to) {
                let old_dest_size = to.len() + old_dest.estimate_memory() + 64;
                self.used_memory = self.used_memory.saturating_sub(old_dest_size);
            }
            // Remove destination's old expiry/lru/lfu if it existed
            self.expires.remove(&to);
            self.forget_access(&to);
            self.untrack_volatile(from);
            self.retrack_volatile(&to, &value);
            self.data_insert(to.clone(), value);
            if let Some(exp) = expire {
                self.expires.insert(to.clone(), exp);
            }
            self.notify(notify::NEW, "new", &to);
            // [C1] Add destination to lru/lfu maps
            self.touch(&to);
            // The destination changed: WATCH and blocked clients must see it.
            let raw = self.is_raw_string(from);
            self.versions.remove(from);
            self.raw_strings.remove(from);
            self.bump_version(&to);
            if raw {
                self.mark_raw_string(&to);
            }
            true
        } else {
            false
        }
    }

    /// Get the type name of a key.
    pub fn key_type(&mut self, key: &Bytes) -> &'static str {
        match self.get_no_touch(key) {
            Some(obj) => obj.type_name(),
            None => "none",
        }
    }

    /// Swap all data with another database.
    pub fn swap_with(&mut self, other: &mut Database) {
        std::mem::swap(&mut self.data, &mut other.data);
        std::mem::swap(&mut self.expires, &mut other.expires);
        std::mem::swap(&mut self.snapshot, &mut other.snapshot);
        std::mem::swap(&mut self.lru_map, &mut other.lru_map);
        std::mem::swap(&mut self.lfu_map, &mut other.lfu_map);
        std::mem::swap(&mut self.raw_strings, &mut other.raw_strings);
        // [M4] Also swap used_memory
        std::mem::swap(&mut self.used_memory, &mut other.used_memory);
        std::mem::swap(&mut self.volatile_keys, &mut other.volatile_keys);
        // Every watched key may now hold different data.
        self.ready.extend(self.watched.keys().cloned());
        other.ready.extend(other.watched.keys().cloned());
    }

    /// Copy a key to a destination. Returns false if source doesn't exist.
    pub fn copy_key(&mut self, from: &Bytes, to: Bytes, replace: bool) -> bool {
        if self.expire_lazily(from) {
            return false;
        }
        if !replace && self.data.contains_key(&to) {
            return false;
        }
        if let Some(value) = self.data.get(from).cloned() {
            self.before_change(&to);
            let expire = self.expires.get(from).copied();
            // [C3] If destination already exists, subtract its memory before overwriting
            if let Some(old_dest) = self.data.get(&to) {
                let old_dest_size = to.len() + old_dest.estimate_memory() + 64;
                self.used_memory = self.used_memory.saturating_sub(old_dest_size);
            }
            // [C4] Remove old destination's lru/lfu entries if replacing
            self.forget_access(&to);
            // The copy carries the source's TTL, not the replaced key's.
            self.expires.remove(&to);
            // [C3] Add new destination's memory
            let new_size = to.len() + value.estimate_memory() + 64;
            self.used_memory += new_size;
            self.retrack_volatile(&to, &value);
            self.data_insert(to.clone(), value);
            if let Some(exp) = expire {
                self.expires.insert(to.clone(), exp);
            }
            self.notify(notify::NEW, "new", &to);
            // [C4] Add destination to lru/lfu maps
            self.touch(&to);
            let raw = self.is_raw_string(from);
            self.bump_version(&to);
            if raw {
                self.mark_raw_string(&to);
            }
            true
        } else {
            false
        }
    }

    /// Iterate keys for SCAN command. Returns (new_cursor, keys).
    pub fn scan(
        &mut self,
        cursor: usize,
        pattern: Option<&str>,
        count: usize,
        type_filter: Option<&str>,
    ) -> (usize, Vec<Bytes>) {
        let all_keys: Vec<Bytes> = self.data.keys().cloned().collect();
        let total = all_keys.len();

        if total == 0 {
            return (0, vec![]);
        }

        let mut result = Vec::new();
        let start = cursor;
        let mut i = start;
        let mut scanned = 0;

        while scanned < count.max(10) && i < total {
            let key = &all_keys[i % total];
            i += 1;
            scanned += 1;

            if self.is_expired(key) {
                continue;
            }

            if let Some(pat) = pattern {
                let key_str = String::from_utf8_lossy(key);
                if !glob_match(pat, &key_str) {
                    continue;
                }
            }

            if let Some(tf) = type_filter
                && let Some(obj) = self.data.get(key)
                && !obj.type_name().eq_ignore_ascii_case(tf)
            {
                continue;
            }

            result.push(key.clone());
        }

        let new_cursor = if i >= total { 0 } else { i };
        (new_cursor, result)
    }

    /// Record an access to an existing key: its LFU counter under an LFU
    /// policy, else its LRU time.
    #[inline]
    fn touch(&mut self, key: &Bytes) {
        if lfu_policy() {
            self.touch_lfu(key);
        } else {
            self.touch_lru(key);
        }
    }

    /// Drop a key's access data.
    #[inline]
    fn forget_access(&mut self, key: &Bytes) {
        if !self.lru_map.is_empty() {
            self.lru_map.remove(key);
        }
        if !self.lfu_map.is_empty() {
            self.lfu_map.remove(key);
        }
    }

    fn touch_lru(&mut self, key: &Bytes) {
        self.lru_clock += 1;
        let now = super::clock::lru_clock_ms().max(0) as u64;
        match self.lru_map.get_mut(key) {
            Some(at) => *at = now,
            None => {
                self.lru_map.insert(key.clone(), now);
            }
        }
    }

    /// Update the LFU counter for a key using default parameters (log_factor=10, decay_time=1).
    fn touch_lfu(&mut self, key: &Bytes) {
        self.touch_lfu_with_params(key, 10, 1);
    }

    /// Update the LFU counter for a key with configurable parameters.
    /// Applies time-based decay first, then probabilistic increment.
    pub fn touch_lfu_with_params(&mut self, key: &Bytes, lfu_log_factor: u64, lfu_decay_time: u64) {
        use rand::RngExt;

        let now_minutes = current_minutes();
        let entry = match self.lfu_map.get_mut(key) {
            Some(e) => e,
            None => self
                .lfu_map
                .entry(key.clone())
                .or_insert_with(LfuCounter::new),
        };

        // Decay: reduce counter based on elapsed time
        let elapsed = if now_minutes >= entry.decr_time {
            (now_minutes - entry.decr_time) as u64
        } else {
            // Handle u16 wrap-around
            (now_minutes as u64) + (u16::MAX as u64) - (entry.decr_time as u64) + 1
        };
        // A decay time of 0 disables decay (checked_div yields None).
        if let Some(num_periods) = elapsed.checked_div(lfu_decay_time)
            && num_periods > 0
        {
            let decrement = num_periods.min(entry.counter as u64);
            entry.counter = entry.counter.saturating_sub(decrement as u8);
            entry.decr_time = now_minutes;
        }

        // Probabilistic increment: probability = 1 / (counter * lfu_log_factor + 1)
        if entry.counter < 255 {
            let p = 1.0 / ((entry.counter as f64) * (lfu_log_factor as f64) + 1.0);
            let r: f64 = rand::rng().random();
            if r < p {
                entry.counter = entry.counter.saturating_add(1);
            }
        }
    }

    /// Set the LFU counter for an existing key (RESTORE ... FREQ).
    pub fn set_lfu(&mut self, key: &Bytes, counter: u8) {
        if self.data.contains_key(key) {
            self.lfu_map.insert(
                key.clone(),
                LfuCounter {
                    counter,
                    decr_time: current_minutes(),
                },
            );
        }
    }

    /// Get the LFU counter value for a key.
    pub fn lfu_of(&self, key: &Bytes) -> Option<u8> {
        self.lfu_map.get(key).map(|c| c.counter)
    }

    /// Iterate over all key-value pairs (for persistence).
    pub fn iter(&self) -> impl Iterator<Item = (&Bytes, &RedisObject)> {
        self.data.iter()
    }

    /// Get the expiry map (for persistence).
    pub fn expires_iter(&self) -> impl Iterator<Item = (&Bytes, &Instant)> {
        self.expires.iter()
    }

    /// Insert a key-value pair directly (used by persistence loading).
    pub fn set_raw(&mut self, key: Bytes, value: RedisObject) {
        self.before_change(&key);
        let new_size = key.len() + value.estimate_memory() + 64;
        if let Some(old) = self.data.get(&key) {
            let old_size = key.len() + old.estimate_memory() + 64;
            self.used_memory = self.used_memory.saturating_sub(old_size);
        }
        self.used_memory += new_size;
        // [H6] Create lru/lfu entries for the key
        self.touch(&key);
        self.retrack_volatile(&key, &value);
        self.data_insert(key, value);
    }

    /// Set expiration directly (used by persistence loading).
    pub fn set_expire_raw(&mut self, key: Bytes, when: Instant) {
        // [H7] Only set expiry if the key actually exists in data
        if self.data.contains_key(&key) {
            self.before_change(&key);
            self.expires.insert(key, when);
        }
    }

    /// Get all keys (for eviction sampling).
    pub fn all_keys(&self) -> Vec<Bytes> {
        self.data.keys().cloned().collect()
    }

    /// Get all keys that have an expiry set (for volatile eviction).
    pub fn volatile_keys(&self) -> Vec<Bytes> {
        self.expires.keys().cloned().collect()
    }

    /// Get the LRU access time (Unix ms, cached clock) for a key.
    pub fn lru_of(&self, key: &Bytes) -> Option<u64> {
        self.lru_map.get(key).copied()
    }

    /// Milliseconds since `key` was last accessed (OBJECT IDLETIME).
    pub fn idle_ms(&self, key: &Bytes) -> Option<u64> {
        if !self.data.contains_key(key) {
            return None;
        }
        let now = super::clock::lru_clock_ms().max(0) as u64;
        Some(
            self.lru_map
                .get(key)
                .map_or(0, |at| now.saturating_sub(*at)),
        )
    }

    /// Set the last access time to `secs` seconds ago (RESTORE IDLETIME).
    pub fn set_idle_secs(&mut self, key: &Bytes, secs: u64) {
        if self.data.contains_key(key) {
            let now = super::clock::lru_clock_ms().max(0) as u64;
            self.lru_map
                .insert(key.clone(), now.saturating_sub(secs.saturating_mul(1000)));
        }
    }

    /// Look up a key without touching its access time or frequency (Redis'
    /// LOOKUP_NOTOUCH: TYPE, TTL, OBJECT, ...). Lazy expiry still applies.
    pub fn get_no_touch(&mut self, key: &Bytes) -> Option<&RedisObject> {
        if self.expire_lazily(key) {
            self.key_miss(key);
            return None;
        }
        let value = self.data.get(key);
        if value.is_some() {
            self.hits += 1;
        } else {
            self.misses += 1;
            if notify::keymiss_enabled() {
                self.events
                    .push((notify::next_seq(), "keymiss", key.clone()));
            }
        }
        value
    }

    /// Get the time-to-live remaining for a key, if it has an expiry.
    pub fn time_to_live(&self, key: &Bytes) -> Option<std::time::Duration> {
        self.expires.get(key).and_then(|exp| {
            let now = Instant::now();
            if *exp > now { Some(*exp - now) } else { None }
        })
    }
}

/// Simple glob pattern matching supporting *, ?, [abc], [a-z].
pub fn glob_match(pattern: &str, input: &str) -> bool {
    let pat: Vec<char> = pattern.chars().collect();
    let inp: Vec<char> = input.chars().collect();
    glob_match_inner(&pat, &inp)
}

/// Redis' matcher recurses once per `*` group and gives up (no match) past
/// 1000 levels, to protect against abusive patterns. For patterns with that
/// many groups, return each `*` position's group number so the iterative
/// matcher can reproduce the cut-off.
fn star_groups(pat: &[char]) -> Option<Vec<u32>> {
    const MAX_NESTING: usize = 1000;
    if pat.iter().filter(|c| **c == '*').count() <= MAX_NESTING {
        return None;
    }
    let mut ranks = vec![0u32; pat.len()];
    let mut n = 0u32;
    for i in 0..pat.len() {
        if pat[i] == '*' {
            if i == 0 || pat[i - 1] != '*' {
                n += 1;
            }
            ranks[i] = n;
        }
    }
    Some(ranks)
}

fn glob_match_inner(pat: &[char], inp: &[char]) -> bool {
    let ranks = star_groups(pat);
    let mut pi = 0;
    let mut ii = 0;
    let mut star_pi = None;
    let mut star_ii = None;

    while ii < inp.len() {
        if pi < pat.len() && pat[pi] == '?' {
            pi += 1;
            ii += 1;
        } else if pi < pat.len() && pat[pi] == '*' {
            if let Some(r) = &ranks
                && r[pi] > 1000
                && pat[pi..].iter().any(|c| *c != '*')
            {
                return false;
            }
            star_pi = Some(pi);
            star_ii = Some(ii);
            pi += 1;
        } else if pi < pat.len() && pat[pi] == '[' {
            // Character class
            if let Some((matched, end)) = match_char_class(&pat[pi..], inp[ii]) {
                if matched {
                    pi += end;
                    ii += 1;
                } else if let (Some(sp), Some(si)) = (star_pi, star_ii) {
                    pi = sp + 1;
                    ii = si + 1;
                    star_ii = Some(si + 1);
                } else {
                    return false;
                }
            } else {
                return false;
            }
        } else if pi < pat.len() && pat[pi] == '\\' && pi + 1 < pat.len() {
            pi += 1;
            if pat[pi] == inp[ii] {
                pi += 1;
                ii += 1;
            } else if let (Some(sp), Some(si)) = (star_pi, star_ii) {
                pi = sp + 1;
                ii = si + 1;
                star_ii = Some(si + 1);
            } else {
                return false;
            }
        } else if pi < pat.len() && pat[pi] == inp[ii] {
            pi += 1;
            ii += 1;
        } else if let (Some(sp), Some(si)) = (star_pi, star_ii) {
            pi = sp + 1;
            ii = si + 1;
            star_ii = Some(si + 1);
        } else {
            return false;
        }
    }

    while pi < pat.len() && pat[pi] == '*' {
        pi += 1;
    }

    pi == pat.len()
}

fn match_char_class(pat: &[char], ch: char) -> Option<(bool, usize)> {
    if pat.is_empty() || pat[0] != '[' {
        return None;
    }

    let mut i = 1;
    let negate = if i < pat.len() && pat[i] == '^' {
        i += 1;
        true
    } else {
        false
    };

    let mut matched = false;
    while i < pat.len() && pat[i] != ']' {
        if i + 2 < pat.len() && pat[i + 1] == '-' {
            let lo = pat[i];
            let hi = pat[i + 2];
            if ch >= lo && ch <= hi {
                matched = true;
            }
            i += 3;
        } else {
            if pat[i] == ch {
                matched = true;
            }
            i += 1;
        }
    }

    if i < pat.len() && pat[i] == ']' {
        let result = if negate { !matched } else { matched };
        Some((result, i + 1))
    } else {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_glob_match() {
        let deep = "*?".repeat(2000);
        assert!(!glob_match(&deep, &"a".repeat(2000)));
        assert!(glob_match(&deep[..200], &"a".repeat(200)));
        assert!(glob_match("*", "anything"));
        assert!(glob_match("h?llo", "hello"));
        assert!(glob_match("h?llo", "hallo"));
        assert!(!glob_match("h?llo", "hlo"));
        assert!(glob_match("h*llo", "hello"));
        assert!(glob_match("h*llo", "heeeello"));
        assert!(glob_match("h[ae]llo", "hello"));
        assert!(glob_match("h[ae]llo", "hallo"));
        assert!(!glob_match("h[ae]llo", "hillo"));
        assert!(glob_match("h[a-e]llo", "hcllo"));
        assert!(!glob_match("h[a-e]llo", "hzllo"));
        assert!(glob_match("h[^a-e]llo", "hzllo"));
        assert!(!glob_match("h[^a-e]llo", "hcllo"));
        assert!(glob_match("*", ""));
        assert!(glob_match("user:*", "user:123"));
        assert!(!glob_match("user:*", "admin:123"));
    }

    #[test]
    fn test_lfu_counter_new_key() {
        // LFU counters are kept under an LFU policy (no other test needs LRU).
        set_maxmemory_policy("allkeys-lfu");
        let mut db = Database::new();
        let key = Bytes::from("test");
        db.set(
            key.clone(),
            crate::storage::RedisObject::String(Bytes::from("val")),
        );
        let counter = db.lfu_of(&key);
        assert!(counter.is_some());
        // New keys start at LFU_INIT_VAL (5) and may get incremented by touch
        assert!(counter.unwrap() >= 5);
    }

    #[test]
    fn test_lfu_counter_increments_on_access() {
        // LFU counters are kept under an LFU policy (no other test needs LRU).
        set_maxmemory_policy("allkeys-lfu");
        let mut db = Database::new();
        let key = Bytes::from("test");
        db.set(
            key.clone(),
            crate::storage::RedisObject::String(Bytes::from("val")),
        );
        let initial = db.lfu_of(&key).unwrap();

        // Access many times to probabilistically increase counter
        for _ in 0..1000 {
            db.get(&key);
        }
        let after = db.lfu_of(&key).unwrap();
        // After 1000 accesses, counter should have grown beyond initial
        assert!(
            after > initial,
            "LFU counter should grow with access: initial={}, after={}",
            initial,
            after
        );
    }

    #[test]
    fn test_lfu_counter_removed_on_delete() {
        // LFU counters are kept under an LFU policy (no other test needs LRU).
        set_maxmemory_policy("allkeys-lfu");
        let mut db = Database::new();
        let key = Bytes::from("test");
        db.set(
            key.clone(),
            crate::storage::RedisObject::String(Bytes::from("val")),
        );
        assert!(db.lfu_of(&key).is_some());
        db.remove(&key);
        assert!(db.lfu_of(&key).is_none());
    }

    #[test]
    fn test_lfu_counter_cleared_on_flush() {
        // LFU counters are kept under an LFU policy (no other test needs LRU).
        set_maxmemory_policy("allkeys-lfu");
        let mut db = Database::new();
        let key = Bytes::from("test");
        db.set(
            key.clone(),
            crate::storage::RedisObject::String(Bytes::from("val")),
        );
        assert!(db.lfu_of(&key).is_some());
        db.flush();
        assert!(db.lfu_of(&key).is_none());
    }
}
