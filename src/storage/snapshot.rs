//! Point-in-time snapshots of the keyspace for background saves (BGSAVE
//! without fork; Valkey's "forkless" save).
//!
//! A save records the snapshot point under the store lock
//! ([`Store::snapshot_begin`]) and then walks every non-empty database in
//! bounded batches ([`Store::snapshot_step`]), releasing the lock between
//! batches so clients keep being served. Each database keeps a
//! [`DbSnapshot`] while it is being written:
//!
//! - `cursor`: keyspace positions below it have been written. The keyspace is
//!   an `IndexMap`, whose entries only move on removal; [`DbSnapshot::remove`]
//!   keeps visited entries below the cursor and unvisited ones at or above it.
//! - Copy-on-write at key granularity: before a key at or above the cursor
//!   changes (value or TTL) or is deleted, expired or evicted, the database
//!   serializes its snapshot-time value into `cow` and remembers the key in
//!   `skip`, so the walk does not write it again.
//! - Keys created after the snapshot point go into `skip` too.
//!
//! So every key of the snapshot is written exactly once, with its value at
//! the snapshot point, and nothing newer is. When no save runs the cost to a
//! write is one `Option` test (`Database::before_change`); during a save the
//! extra memory is proportional to the keys modified, not to the dataset.
//!
//! FLUSHDB / FLUSHALL of data being written cancels the save, as in Valkey;
//! SWAPDB moves a database's snapshot with its data (entries keep the
//! database index they had at the snapshot point).

use super::db::Database;
use super::store::Store;
use super::types::RedisObject;
use crate::persistence::rdb;
use crate::persistence::rdb_value::Encoder;
use bytes::Bytes;
use indexmap::IndexMap;
use std::collections::HashSet;
use std::time::{Duration, Instant};

/// The save in progress over one database.
pub(crate) struct DbSnapshot {
    /// The database's index at the snapshot point.
    orig_db: usize,
    /// Keyspace positions below this have been written.
    cursor: usize,
    /// Keys at or above the cursor the walk must not write: already written
    /// by copy-on-write, or created after the snapshot point.
    skip: HashSet<Bytes>,
    /// Entries written by copy-on-write since the last batch.
    cow: Vec<u8>,
    cow_entries: u64,
    /// Content flags of the entries written (see `rdb::magic`).
    flags: u8,
    encoder: Encoder,
    /// The data was flushed: the save is abandoned.
    cancelled: bool,
    error: Option<String>,
}

impl DbSnapshot {
    fn new(orig_db: usize, encoder: Encoder) -> Self {
        Self {
            orig_db,
            cursor: 0,
            skip: HashSet::new(),
            cow: Vec::new(),
            cow_entries: 0,
            flags: 0,
            encoder,
            cancelled: false,
            error: None,
        }
    }

    /// Abandon the save (the data is being flushed).
    pub(super) fn cancel(&mut self) {
        self.cancelled = true;
        self.cow = Vec::new();
        self.skip = HashSet::new();
    }

    /// `key` is about to be inserted: if it is new to the keyspace it is not
    /// part of the snapshot.
    pub(super) fn note_insert(&mut self, data: &IndexMap<Bytes, RedisObject>, key: &Bytes) {
        if !self.cancelled && !data.contains_key(key) {
            self.skip.insert(key.clone());
        }
    }

    /// Remove `key` from `data`, keeping written entries below the cursor:
    /// `swap_remove` moves the last entry into the hole, so a hole below the
    /// cursor is first swapped with the last written entry, which then
    /// leaves the written range.
    pub(super) fn remove(
        &mut self,
        data: &mut IndexMap<Bytes, RedisObject>,
        key: &Bytes,
    ) -> Option<RedisObject> {
        let idx = data.get_index_of(key)?;
        if !self.cancelled && idx < self.cursor {
            let last_written = self.cursor - 1;
            data.swap_indices(idx, last_written);
            self.cursor = last_written;
            return data.swap_remove_index(last_written).map(|(_, v)| v);
        }
        data.swap_remove_index(idx).map(|(_, v)| v)
    }

    /// Serialize an entry into the copy-on-write buffer.
    fn preserve(&mut self, key: &Bytes, value: &RedisObject, expire: Option<Instant>) {
        let start = self.cow.len();
        match rdb::write_entry(&mut self.cow, &self.encoder, key, value, expire) {
            Ok(flags) => {
                self.flags |= flags;
                self.cow_entries += 1;
            }
            Err(e) => {
                self.cow.truncate(start);
                self.error.get_or_insert_with(|| e.to_string());
            }
        }
        self.skip.insert(key.clone());
    }
}

impl Database {
    /// Copy-on-write: `key` is about to change; if the save has not written
    /// it yet, write its snapshot-time value now.
    #[cold]
    pub(super) fn preserve_for_snapshot(&mut self, key: &Bytes) {
        let Some(snap) = self.snapshot.as_deref_mut() else {
            return;
        };
        if snap.cancelled {
            return;
        }
        let Some((idx, k, v)) = self.data.get_full(key) else {
            return;
        };
        if idx < snap.cursor || snap.skip.contains(key) {
            return;
        }
        let expire = self.expires.get(key).copied();
        snap.preserve(k, v, expire);
    }

    /// A background save is writing this database.
    #[cfg(test)]
    pub fn snapshot_active(&self) -> bool {
        self.snapshot.is_some()
    }

    /// Bytes of the keyspace's lookup tables: (main, expires). The main
    /// table is the `IndexMap`'s index table, plus each entry's stored hash
    /// and its slot (key handle and value header).
    pub fn table_overhead(&self) -> (usize, usize) {
        let indices = hashbrown_table_bytes(self.data.capacity(), std::mem::size_of::<usize>());
        let entries = self.data.capacity()
            * (std::mem::size_of::<usize>()
                + std::mem::size_of::<Bytes>()
                + std::mem::size_of::<RedisObject>());
        let expires = hashbrown_table_bytes(
            self.expires.capacity(),
            std::mem::size_of::<(Bytes, Instant)>(),
        );
        (indices + entries, expires)
    }

    /// Bytes of the lookup tables proper (MEMORY STATS
    /// `overhead.db.hashtable.lut`): the index table with the entries'
    /// stored hashes, and the expires table.
    pub fn lookup_table_bytes(&self) -> usize {
        hashbrown_table_bytes(self.data.capacity(), std::mem::size_of::<usize>())
            + self.data.capacity() * std::mem::size_of::<usize>()
            + hashbrown_table_bytes(
                self.expires.capacity(),
                std::mem::size_of::<(Bytes, Instant)>(),
            )
    }
}

/// Approximate bytes of a hashbrown table with `capacity` usable slots of
/// `slot` bytes: buckets (a power of two, 7/8 usable once past 8) plus one
/// control byte each and a trailing control group.
fn hashbrown_table_bytes(capacity: usize, slot: usize) -> usize {
    if capacity == 0 {
        return 0;
    }
    let buckets = if capacity < 8 {
        (capacity + 1).next_power_of_two()
    } else {
        (capacity * 8 / 7).next_power_of_two()
    };
    buckets * (slot + 1) + 16
}

/// Store-wide state of a background save.
pub(crate) struct StoreSnapshot {
    id: u64,
    /// Database the last `SELECTDB` written selected.
    writer_db: Option<usize>,
    /// Content flags of everything written so far.
    flags: u8,
}

/// Limits of one batch of a background save.
#[derive(Debug, Clone, Copy)]
pub struct StepBudget {
    pub max_keys: usize,
    pub max_bytes: usize,
    pub max_time: Duration,
}

/// How a background save stands after a batch.
#[derive(Debug, PartialEq, Eq)]
pub enum StepState {
    Running,
    /// Every entry has been written; `flags` are the content flags.
    Done {
        flags: u8,
    },
    /// The save was cancelled (its data flushed, or another save or a
    /// cancel replaced it).
    Cancelled,
    Failed(String),
}

/// Result of a batch.
#[derive(Debug)]
pub struct Step {
    /// Entries appended to the output.
    pub entries: u64,
    pub state: StepState,
}

/// The beginning of a snapshot's file.
pub struct SnapshotStart {
    /// Placeholder magic, AUX fields, function libraries and the size hints
    /// of every database: what the file starts with.
    pub header: Vec<u8>,
    /// Keys in the snapshot.
    pub keys: u64,
}

fn select(out: &mut Vec<u8>, writer_db: &mut Option<usize>, db: usize) {
    if *writer_db != Some(db) {
        rdb::write_select_db(out, db);
        *writer_db = Some(db);
    }
}

impl Store {
    /// Record a snapshot point for background save `id`. The header starts
    /// with the Redis 7.2 magic; the save settles the real one when it ends
    /// (see `rdb::magic`).
    pub fn snapshot_begin(&mut self, id: u64) -> SnapshotStart {
        self.snapshot_end();
        let encoder = Encoder::new();
        let mut header = Vec::with_capacity(256);
        rdb::write_preamble(&mut header, &rdb::magic(0), self.total_used_memory());
        let mut writer_db = None;
        let mut keys = 0u64;
        for (i, db) in self.databases.iter_mut().enumerate() {
            if db.is_empty() {
                continue;
            }
            // Size hints for every database up front, as Valkey's forkless
            // save writes them.
            rdb::write_db_header(&mut header, i, db.len(), db.expires_len());
            keys += db.len() as u64;
            db.snapshot = Some(Box::new(DbSnapshot::new(i, encoder.clone())));
            writer_db = Some(i);
        }
        self.snapshot = Some(StoreSnapshot {
            id,
            writer_db,
            flags: 0,
        });
        SnapshotStart { header, keys }
    }

    /// The background save whose snapshot is being written, if any.
    pub fn snapshot_id(&self) -> Option<u64> {
        self.snapshot.as_ref().map(|s| s.id)
    }

    /// Drop the state of any background save (cancel, or after it ended).
    pub fn snapshot_end(&mut self) {
        self.snapshot = None;
        for db in &mut self.databases {
            db.snapshot = None;
        }
    }

    /// Write the next batch of save `id` to `out`: the entries copied on
    /// write since the last batch, then up to `budget` more from the walk.
    pub fn snapshot_step(&mut self, id: u64, budget: StepBudget, out: &mut Vec<u8>) -> Step {
        let cancelled = Step {
            entries: 0,
            state: StepState::Cancelled,
        };
        if self.snapshot.as_ref().is_none_or(|s| s.id != id) {
            return cancelled;
        }
        let mut failure = None;
        for db in &self.databases {
            if let Some(snap) = db.snapshot.as_deref() {
                if snap.cancelled {
                    self.snapshot_end();
                    return cancelled;
                }
                if let Some(e) = &snap.error {
                    failure = Some(e.clone());
                }
            }
        }
        if let Some(e) = failure {
            self.snapshot_end();
            return Step {
                entries: 0,
                state: StepState::Failed(e),
            };
        }
        let Some(st) = self.snapshot.as_mut() else {
            return cancelled;
        };

        // Entries copied on write since the last batch.
        let mut entries = 0;
        for db in &mut self.databases {
            let Some(snap) = db.snapshot.as_deref_mut() else {
                continue;
            };
            if snap.cow.is_empty() {
                continue;
            }
            select(out, &mut st.writer_db, snap.orig_db);
            out.extend_from_slice(&snap.cow);
            // Give back a buffer a burst of writes grew.
            if snap.cow.capacity() > 1 << 20 {
                snap.cow = Vec::new();
            } else {
                snap.cow.clear();
            }
            entries += snap.cow_entries;
            snap.cow_entries = 0;
            st.flags |= snap.flags;
        }

        // Continue the walk in the database with the lowest original index.
        let target = self
            .databases
            .iter()
            .enumerate()
            .filter_map(|(i, db)| db.snapshot.as_deref().map(|s| (s.orig_db, i)))
            .min();
        let Some((orig_db, index)) = target else {
            let flags = st.flags;
            self.snapshot = None;
            return Step {
                entries,
                state: StepState::Done { flags },
            };
        };
        select(out, &mut st.writer_db, orig_db);
        let db = &mut self.databases[index];
        let started = Instant::now();
        let mut scanned = 0usize;
        let mut finished = false;
        let mut failure = None;
        if let Some(snap) = db.snapshot.as_deref_mut() {
            loop {
                if snap.cursor >= db.data.len() {
                    finished = true;
                    break;
                }
                if scanned >= budget.max_keys
                    || out.len() >= budget.max_bytes
                    || (scanned % 32 == 31 && started.elapsed() >= budget.max_time)
                {
                    break;
                }
                let Some((key, value)) = db.data.get_index(snap.cursor) else {
                    finished = true;
                    break;
                };
                snap.cursor += 1;
                scanned += 1;
                // Past the cursor a key never needs skipping again.
                if !snap.skip.is_empty() && snap.skip.remove(key) {
                    continue;
                }
                let expire = db.expires.get(key).copied();
                match rdb::write_entry(out, &snap.encoder, key, value, expire) {
                    Ok(flags) => {
                        snap.flags |= flags;
                        entries += 1;
                    }
                    Err(e) => {
                        failure = Some(e.to_string());
                        break;
                    }
                }
            }
            st.flags |= snap.flags;
        }
        if let Some(e) = failure {
            self.snapshot_end();
            return Step {
                entries,
                state: StepState::Failed(e),
            };
        }
        if finished {
            // Nothing was copied on write since the drain above: the lock
            // is held.
            db.snapshot = None;
        }
        Step {
            entries,
            state: StepState::Running,
        }
    }
}
