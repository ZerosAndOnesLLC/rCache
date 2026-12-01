//! Keyspace notifications (`notify-keyspace-events`), following Redis.
//!
//! Commands record events on the database they modify (see
//! `Database::notify`); the connection that ran the command drains them from
//! the store and publishes them once the command (or EXEC, or script) is done,
//! while still holding the store lock so subscribers see events in execution
//! order. With notifications disabled (the default), recording an event is a
//! single atomic load and draining is a single atomic load.

use crate::server::{PubSubManager, SharedState};
use crate::storage::Store;
use bytes::{BufMut, Bytes, BytesMut};
use std::cell::Cell;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};

/// Notification classes (same bits as Redis' NOTIFY_*).
pub const KEYSPACE: u32 = 1 << 0; // K
pub const KEYEVENT: u32 = 1 << 1; // E
pub const GENERIC: u32 = 1 << 2; // g
pub const STRING: u32 = 1 << 3; // $
pub const LIST: u32 = 1 << 4; // l
pub const SET: u32 = 1 << 5; // s
pub const HASH: u32 = 1 << 6; // h
pub const ZSET: u32 = 1 << 7; // z
pub const EXPIRED: u32 = 1 << 8; // x
pub const EVICTED: u32 = 1 << 9; // e
pub const STREAM: u32 = 1 << 10; // t
pub const KEY_MISS: u32 = 1 << 11; // m (not part of A)
pub const MODULE: u32 = 1 << 13; // d
pub const NEW: u32 = 1 << 14; // n (not part of A)
pub const PATH_HASH: u32 = 1 << 15; // p (Valkey 9.2 path hashes)
/// `A`: every class except key-miss and new.
pub const ALL: u32 =
    GENERIC | STRING | LIST | SET | HASH | ZSET | EXPIRED | EVICTED | STREAM | MODULE | PATH_HASH;

/// Active `notify-keyspace-events` flags.
static FLAGS: AtomicU32 = AtomicU32::new(0);
/// Set once notifications were ever enabled: from then on, stores are
/// drained after every command (events recorded before notifications were
/// switched off must not linger).
static EVER_ENABLED: AtomicBool = AtomicBool::new(false);
/// Global event sequence, used to merge events recorded on different
/// databases (MOVE, COPY ... DB) back into execution order.
static SEQ: AtomicU64 = AtomicU64::new(0);

/// Parse a class string (`KEA`, `Kg$`, ...). None on an unknown character.
pub fn parse_flags(classes: &str) -> Option<u32> {
    let mut flags = 0;
    for c in classes.chars() {
        flags |= match c {
            'A' => ALL,
            'g' => GENERIC,
            '$' => STRING,
            'l' => LIST,
            's' => SET,
            'h' => HASH,
            'z' => ZSET,
            'x' => EXPIRED,
            'e' => EVICTED,
            'K' => KEYSPACE,
            'E' => KEYEVENT,
            't' => STREAM,
            'm' => KEY_MISS,
            'd' => MODULE,
            'n' => NEW,
            'p' => PATH_HASH,
            _ => return None,
        };
    }
    Some(flags)
}

/// Normalized class string for CONFIG GET (Valkey's keyspaceEventsFlagsToString).
pub fn flags_to_string(flags: u32) -> String {
    let mut s = String::new();
    if flags & ALL == ALL {
        s.push('A');
    } else {
        for (bit, c) in [
            (GENERIC, 'g'),
            (STRING, '$'),
            (LIST, 'l'),
            (SET, 's'),
            (HASH, 'h'),
            (ZSET, 'z'),
            (EXPIRED, 'x'),
            (EVICTED, 'e'),
            (STREAM, 't'),
            (MODULE, 'd'),
            (PATH_HASH, 'p'),
        ] {
            if flags & bit != 0 {
                s.push(c);
            }
        }
    }
    for (bit, c) in [
        (NEW, 'n'),
        (KEYSPACE, 'K'),
        (KEYEVENT, 'E'),
        (KEY_MISS, 'm'),
    ] {
        if flags & bit != 0 {
            s.push(c);
        }
    }
    s
}

/// Install new flags (CONFIG SET notify-keyspace-events).
pub fn set_flags(flags: u32) {
    if flags != 0 {
        EVER_ENABLED.store(true, Ordering::Relaxed);
    }
    FLAGS.store(flags, Ordering::Relaxed);
}

/// Whether events of `class` are published. Events are only recorded when
/// at least one of K/E is also set (otherwise nobody can receive them).
#[inline]
pub fn enabled(class: u32) -> bool {
    let flags = FLAGS.load(Ordering::Relaxed);
    flags & class != 0 && flags & (KEYSPACE | KEYEVENT) != 0
}

thread_local! {
    /// Set while a write command runs: its key lookups are write lookups,
    /// which never emit `keymiss` in Redis.
    static WRITE_LOOKUPS: Cell<bool> = const { Cell::new(false) };
}

/// Whether a missed lookup should emit `keymiss` now.
#[inline]
pub fn keymiss_enabled() -> bool {
    enabled(KEY_MISS) && !WRITE_LOOKUPS.with(Cell::get)
}

/// Run `f` (a command handler) with `keymiss` suppressed if `write` is set.
/// Handlers run synchronously, so a thread-local flag is enough.
pub fn with_write_lookups<R>(write: bool, f: impl FnOnce() -> R) -> R {
    if !write {
        return f();
    }
    let prev = WRITE_LOOKUPS.with(|w| w.replace(true));
    let r = f();
    WRITE_LOOKUPS.with(|w| w.set(prev));
    r
}

/// Whether stores may hold recorded events that need draining.
#[inline]
pub fn may_have_events() -> bool {
    EVER_ENABLED.load(Ordering::Relaxed)
}

/// Next event sequence number.
#[inline]
pub fn next_seq() -> u64 {
    SEQ.fetch_add(1, Ordering::Relaxed)
}

/// A recorded event: (database index, event name, key).
pub type Event = (usize, &'static str, Bytes);

/// Publish recorded events on the keyspace/keyevent channels.
pub fn publish(pubsub: &mut PubSubManager, events: &[Event]) {
    let flags = FLAGS.load(Ordering::Relaxed);
    for (db, event, key) in events {
        let db_str = db.to_string();
        let db_str = db_str.as_str();
        if flags & KEYSPACE != 0 {
            let channel = channel_name(b"__keyspace@", db_str, key);
            pubsub.publish(&channel, &Bytes::from_static(event.as_bytes()));
        }
        if flags & KEYEVENT != 0 {
            let channel = channel_name(b"__keyevent@", db_str, event.as_bytes());
            pubsub.publish(&channel, key);
        }
    }
}

/// Publish the events recorded in `store` since the last drain. Call with
/// the store lock held, after a command (or EXEC, or a script) ran, so
/// subscribers receive events in execution order.
pub async fn flush(state: &SharedState, store: &mut Store) {
    let events = store.take_events();
    if !events.is_empty() {
        let mut pubsub = state.pubsub();
        publish(&mut pubsub, &events);
    }
}

fn channel_name(prefix: &[u8], db: &str, suffix: &[u8]) -> Bytes {
    let mut buf = BytesMut::with_capacity(prefix.len() + db.len() + 3 + suffix.len());
    buf.put_slice(prefix);
    buf.put_slice(db.as_bytes());
    buf.put_slice(b"__:");
    buf.put_slice(suffix);
    buf.freeze()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn flags_round_trip() {
        let f = |s: &str| flags_to_string(parse_flags(s).unwrap());
        assert_eq!(f("gKE"), "gKE");
        assert_eq!(f("$lshzxeKE"), "$lshzxeKE");
        assert_eq!(f("KA"), "AK");
        assert_eq!(f("AKEmn"), "AnKEm");
        assert_eq!(f("KEAn"), "AnKE");
        assert_eq!(f("pKE"), "pKE");
        assert_eq!(f("EA"), "AE");
        assert_eq!(f("nE"), "nE");
        assert_eq!(f(""), "");
        assert!(parse_flags("Kq").is_none());
    }

    /// The only test that changes the global flags (tests run in parallel).
    #[test]
    fn records_and_publishes_events() {
        use crate::storage::{RedisObject, Store};
        set_flags(parse_flags("KEAn").unwrap());

        // Recording: `new` on creation, events across databases in order.
        let mut store = Store::new(4);
        let key = Bytes::from_static(b"foo");
        store
            .db_mut(2)
            .set(key.clone(), RedisObject::String(Bytes::from_static(b"v")));
        store.db_mut(2).notify(STRING, "set", &key);
        store.db_mut(0).notify(GENERIC, "move_from", &key);
        store.db_mut(2).notify(GENERIC, "move_to", &key);
        // Overwriting an existing key is not `new`.
        store
            .db_mut(2)
            .set(key.clone(), RedisObject::String(Bytes::from_static(b"w")));
        let events = store.take_events();
        let names: Vec<(usize, &str)> = events.iter().map(|(db, ev, _)| (*db, *ev)).collect();
        assert_eq!(
            names,
            vec![(2, "new"), (2, "set"), (0, "move_from"), (2, "move_to")]
        );
        assert!(store.take_events().is_empty());

        // Publishing on both channels.
        let mut pubsub = PubSubManager::new();
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let tx = crate::server::outbox::Outbox::new(tx, None);
        pubsub.subscribe(
            crate::server::pubsub::SubKind::Pattern,
            1,
            Bytes::from_static(b"*"),
            &tx,
        );
        publish(&mut pubsub, &[(3, "set", key.clone())]);

        // Disabled classes record nothing.
        set_flags(parse_flags("Kl").unwrap());
        store.db_mut(1).notify(STRING, "set", &key);
        assert!(store.take_events().is_empty());
        set_flags(0);

        let a = format!("{:?}", rx.try_recv().unwrap());
        let b = format!("{:?}", rx.try_recv().unwrap());
        assert!(a.contains("__keyspace@3__:foo") && a.contains("set"));
        assert!(b.contains("__keyevent@3__:set") && b.contains("foo"));
        assert!(rx.try_recv().is_err());
    }
}
