//! Shared AOF logging for every path that mutates the store (RESP commands,
//! transactions, MIGRATE, active expiry, eviction, HTTP API).
//!
//! Callers must still hold the store lock when calling these functions, so
//! the order of entries in the AOF matches the order of execution. Lock order
//! is always store -> aof_writer.

use bytes::Bytes;

use super::SharedState;
use crate::persistence::propagate;
use crate::protocol::RespValue;
use crate::storage::Store;

/// One AOF entry: the database it applies to and the command.
pub type Entry = (usize, Vec<Bytes>);

/// DELs for keys removed by lazy/active expiry or eviction since the last
/// drain. Empty unless AOF is enabled.
pub fn drain_removed(store: &mut Store) -> Vec<Entry> {
    store
        .take_removed()
        .into_iter()
        .flat_map(|(db, keys)| {
            keys.into_iter()
                .map(move |k| (db, vec![Bytes::from_static(b"DEL"), k]))
        })
        .collect()
}

/// Entries for one executed command: implicit removals first (they happened
/// before or during the command), then the command's own effect.
pub fn command_entries(
    store: &mut Store,
    db: usize,
    cmd: &str,
    args: &[Bytes],
    result: &RespValue,
) -> Vec<Entry> {
    let mut entries = drain_removed(store);
    if propagate::is_write_command(cmd) {
        entries.extend(
            propagate::aof_entries(cmd, args, result, store.db(db))
                .into_iter()
                .map(|e| (db, e)),
        );
    }
    entries
}

/// Append entries to the AOF. Returns the writer's offset after the append,
/// or `None` if nothing was written (AOF disabled, empty batch, or I/O error).
pub async fn append(state: &SharedState, entries: &[Entry], atomic: bool) -> Option<u64> {
    if entries.is_empty() {
        return None;
    }
    let mut aof = state.aof_writer.lock().await;
    let writer = aof.as_mut()?;
    match writer.append_batch(entries, atomic) {
        Ok(()) => Some(writer.write_offset()),
        Err(e) => {
            tracing::error!("AOF write error: {}", e);
            None
        }
    }
}
