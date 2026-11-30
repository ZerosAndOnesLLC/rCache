//! Client-side caching (CLIENT TRACKING), following Redis's tracking.c.
//!
//! * Default mode: the keys a client reads are remembered in a table
//!   (key -> client ids). When such a key changes, each client gets one
//!   invalidation message for it and the key is dropped from the table
//!   (it is tracked again on the next read). Disabling tracking leaves the
//!   client's ids in the table; they are skipped and cleaned up lazily.
//! * BCAST mode: clients subscribe to key prefixes; keys changed under a
//!   prefix are batched and sent after each command (or transaction).
//! * Invalidations go to the client itself (RESP3 push) or to the client it
//!   redirects to (RESP3 push, or a `message` on `__redis__:invalidate` for
//!   a subscribed RESP2 client).
//!
//! The keyspace side (`storage::tracking_log`) records changes and reads in
//! execution order; [`process`] turns them into messages under the store
//! lock, so messages follow execution order across connections.

use bytes::Bytes;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::Arc;
use tokio::sync::mpsc::UnboundedSender;

use super::SharedState;
use super::clients::ClientRegistry;
use crate::protocol::RespValue;
use crate::storage::Store;
use crate::storage::tracking_log::{self, Change};

/// Channel name for invalidations redirected to a RESP2 client.
pub const INVALIDATE_CHANNEL: &[u8] = b"__redis__:invalidate";

/// A message for a connection, rendered when it is written (the shape
/// depends on the receiver's protocol and pub/sub state at that time).
#[derive(Debug, Clone)]
pub enum TrackingPush {
    /// Keys to invalidate; `None` means every key (after a flush).
    /// `redirected` is set when the receiver gets it on another client's
    /// behalf (only then may a RESP2 subscriber receive it).
    Invalidate {
        keys: Option<Arc<[Bytes]>>,
        redirected: bool,
    },
    /// The client this connection redirects to is gone.
    RedirBroken(u64),
}

impl TrackingPush {
    /// The reply frame for a receiver using `resp` that is (or not) in
    /// pub/sub mode, or `None` when such a receiver gets nothing.
    pub fn render(&self, resp: u8, subscribed: bool) -> Option<RespValue> {
        match self {
            TrackingPush::Invalidate { keys, redirected } => {
                let payload = match keys {
                    Some(keys) => RespValue::Array(
                        keys.iter()
                            .map(|k| RespValue::BulkString(k.clone()))
                            .collect(),
                    ),
                    None if resp >= 3 => RespValue::Resp3Null,
                    None => RespValue::Null,
                };
                if resp >= 3 {
                    Some(RespValue::Push(vec![
                        RespValue::bulk_string(Bytes::from_static(b"invalidate")),
                        payload,
                    ]))
                } else if *redirected && subscribed {
                    Some(RespValue::Array(vec![
                        RespValue::bulk_string(Bytes::from_static(b"message")),
                        RespValue::bulk_string(Bytes::from_static(INVALIDATE_CHANNEL)),
                        payload,
                    ]))
                } else {
                    None
                }
            }
            TrackingPush::RedirBroken(id) => (resp >= 3).then(|| {
                RespValue::Push(vec![
                    RespValue::bulk_string(Bytes::from_static(b"tracking-redir-broken")),
                    RespValue::Integer(*id as i64),
                ])
            }),
        }
    }
}

/// Tracking options of one client, as given to CLIENT TRACKING ON.
#[derive(Debug, Clone, Default)]
pub struct TrackingOptions {
    /// Client id to redirect to; 0 = none.
    pub redirect: u64,
    pub bcast: bool,
    pub optin: bool,
    pub optout: bool,
    pub noloop: bool,
    pub prefixes: Vec<Bytes>,
}

/// Shared tracking state of a client with tracking enabled.
struct TrackingClient {
    redirect: u64,
    bcast: bool,
    noloop: bool,
    broken_redirect: bool,
    prefixes: BTreeSet<Bytes>,
    /// The client's own message channel.
    tx: UnboundedSender<TrackingPush>,
}

/// A BCAST prefix: its subscribers and the keys changed under it since the
/// last broadcast, with the client that changed each last (None when no
/// client did, e.g. expiry), for NOLOOP.
#[derive(Default)]
struct BcastState {
    clients: BTreeSet<u64>,
    keys: BTreeMap<Bytes, Option<u64>>,
}

#[derive(Default)]
pub struct TrackingState {
    /// key -> ids of clients that may cache it.
    table: HashMap<Bytes, HashSet<u64>>,
    /// Ids stored across the whole table (INFO tracking_total_items).
    total_items: u64,
    prefixes: BTreeMap<Bytes, BcastState>,
    clients: HashMap<u64, TrackingClient>,
}

/// What tracking currently holds: (keys, items, prefixes) for INFO.
pub struct Totals {
    pub keys: usize,
    pub items: u64,
    pub prefixes: usize,
}

/// Where messages produced while processing go.
struct Outbox<'a> {
    registry: &'a ClientRegistry,
    /// The client whose command (or transaction) produced the changes.
    current: Option<u64>,
    /// Messages for `current`, which its connection writes around the reply.
    own: Vec<TrackingPush>,
}

impl Outbox<'_> {
    fn deliver(&mut self, id: u64, tx: &UnboundedSender<TrackingPush>, msg: TrackingPush) {
        if self.current == Some(id) {
            self.own.push(msg);
        } else {
            let _ = tx.send(msg);
        }
    }
}

impl TrackingState {
    /// Whether nothing at all is tracked (change recording can stop).
    fn is_idle(&self) -> bool {
        self.clients.is_empty() && self.table.is_empty() && self.prefixes.is_empty()
    }

    /// Prefix overlap check for CLIENT TRACKING ON BCAST: a new prefix must
    /// not overlap the client's existing prefixes nor another new one.
    pub fn check_prefixes(&self, id: u64, prefixes: &[Bytes]) -> Result<(), String> {
        let overlap = |a: &[u8], b: &[u8]| {
            let n = a.len().min(b.len());
            a[..n] == b[..n]
        };
        let existing = self.clients.get(&id).map(|c| &c.prefixes);
        for (i, p) in prefixes.iter().enumerate() {
            if let Some(found) = existing.and_then(|set| set.iter().find(|e| overlap(e, p))) {
                return Err(format!(
                    "ERR Prefix '{}' overlaps with an existing prefix '{}'. Prefixes for a single client must not overlap.",
                    String::from_utf8_lossy(p),
                    String::from_utf8_lossy(found)
                ));
            }
            if let Some(other) = prefixes[i + 1..].iter().find(|o| overlap(p, o)) {
                return Err(format!(
                    "ERR Prefix '{}' overlaps with another provided prefix '{}'. Prefixes for a single client must not overlap.",
                    String::from_utf8_lossy(p),
                    String::from_utf8_lossy(other)
                ));
            }
        }
        Ok(())
    }

    /// CLIENT TRACKING ON: enable (or update) tracking for `id`. Prefixes
    /// accumulate across calls, as in Redis.
    pub fn enable(&mut self, id: u64, opts: &TrackingOptions, tx: UnboundedSender<TrackingPush>) {
        let client = self.clients.entry(id).or_insert_with(|| TrackingClient {
            redirect: 0,
            bcast: false,
            noloop: false,
            broken_redirect: false,
            prefixes: BTreeSet::new(),
            tx,
        });
        client.redirect = opts.redirect;
        client.bcast = opts.bcast;
        client.noloop = opts.noloop;
        client.broken_redirect = false;
        if opts.bcast {
            let empty = [Bytes::new()];
            let prefixes = if opts.prefixes.is_empty() {
                &empty[..]
            } else {
                &opts.prefixes[..]
            };
            for p in prefixes {
                client.prefixes.insert(p.clone());
                self.prefixes
                    .entry(p.clone())
                    .or_default()
                    .clients
                    .insert(id);
            }
        }
        tracking_log::set_active(true);
    }

    /// CLIENT TRACKING OFF / disconnect: forget the client. Its ids in the
    /// key table are removed lazily, except that the table is dropped once
    /// no client tracks anymore (nobody could receive its invalidations),
    /// so an unused tracking feature costs nothing.
    pub fn disable(&mut self, id: u64) {
        if let Some(client) = self.clients.remove(&id) {
            for p in &client.prefixes {
                if let Some(bs) = self.prefixes.get_mut(p) {
                    bs.clients.remove(&id);
                    if bs.clients.is_empty() {
                        self.prefixes.remove(p);
                    }
                }
            }
        }
        if self.clients.is_empty() {
            self.table = HashMap::new();
            self.total_items = 0;
        }
        tracking_log::set_active(!self.is_idle());
    }

    /// (broken redirect, BCAST prefixes) of a tracking client.
    pub fn client_info(&self, id: u64) -> Option<(bool, Vec<Bytes>)> {
        self.clients
            .get(&id)
            .map(|c| (c.broken_redirect, c.prefixes.iter().cloned().collect()))
    }

    pub fn totals(&self) -> Totals {
        Totals {
            keys: self.table.len(),
            items: self.total_items,
            prefixes: self.prefixes.len(),
        }
    }

    /// Remember that `id` may cache `keys`.
    fn remember(&mut self, id: u64, keys: Vec<Bytes>) {
        for key in keys {
            if self.table.entry(key).or_default().insert(id) {
                self.total_items += 1;
            }
        }
    }

    /// Send `keys` (None = all keys) to client `id`, through its redirect
    /// if it has one.
    fn send(
        clients: &mut HashMap<u64, TrackingClient>,
        id: u64,
        keys: Option<Arc<[Bytes]>>,
        out: &mut Outbox,
    ) {
        let Some(client) = clients.get_mut(&id) else {
            return;
        };
        if client.redirect == 0 {
            out.deliver(
                id,
                &client.tx,
                TrackingPush::Invalidate {
                    keys,
                    redirected: false,
                },
            );
            return;
        }
        let sent = out.registry.push_sender(client.redirect).is_some_and(|tx| {
            tx.send(TrackingPush::Invalidate {
                keys,
                redirected: true,
            })
            .is_ok()
        });
        if !sent {
            client.broken_redirect = true;
            let msg = TrackingPush::RedirBroken(client.redirect);
            out.deliver(id, &client.tx, msg);
        }
    }

    /// A key changed (`writer` = the client that changed it, if any).
    /// `bcast` is false when the key is only dropped from the table.
    fn invalidate_key(&mut self, key: &Bytes, writer: Option<u64>, bcast: bool, out: &mut Outbox) {
        if bcast {
            for (prefix, bs) in self.prefixes.iter_mut() {
                if key.starts_with(prefix) {
                    bs.keys.insert(key.clone(), writer);
                }
            }
        }
        let Some(ids) = self.table.remove(key) else {
            return;
        };
        self.total_items -= ids.len() as u64;
        let mut single: Option<Arc<[Bytes]>> = None;
        for id in ids {
            let Some(client) = self.clients.get(&id) else {
                continue;
            };
            // Keys remembered before switching to BCAST are not reported,
            // and NOLOOP skips the client's own changes.
            if client.bcast || (client.noloop && out.current == Some(id)) {
                continue;
            }
            let keys = single
                .get_or_insert_with(|| Arc::from(vec![key.clone()]))
                .clone();
            Self::send(&mut self.clients, id, Some(keys), out);
        }
    }

    /// A flush: every tracking client is told all its keys are invalid.
    fn invalidate_all(&mut self, out: &mut Outbox) {
        let ids: Vec<u64> = self.clients.keys().copied().collect();
        for id in ids {
            Self::send(&mut self.clients, id, None, out);
        }
        self.table.clear();
        self.total_items = 0;
    }

    /// Send the keys changed under each BCAST prefix to its clients.
    fn broadcast(&mut self, out: &mut Outbox) {
        let TrackingState {
            prefixes, clients, ..
        } = self;
        for bs in prefixes.values_mut() {
            if bs.keys.is_empty() {
                continue;
            }
            let keys = std::mem::take(&mut bs.keys);
            let all: Arc<[Bytes]> = keys.keys().cloned().collect();
            for &id in &bs.clients {
                let Some(client) = clients.get(&id) else {
                    continue;
                };
                if client.noloop {
                    let own: Vec<Bytes> = keys
                        .iter()
                        .filter(|(_, w)| **w != Some(id))
                        .map(|(k, _)| k.clone())
                        .collect();
                    if !own.is_empty() {
                        Self::send(clients, id, Some(own.into()), out);
                    }
                } else {
                    Self::send(clients, id, Some(Arc::clone(&all)), out);
                }
            }
        }
    }

    /// tracking-table-max-keys: drop keys over the limit, invalidating them
    /// for the clients that tracked them.
    fn enforce_limit(&mut self, max_keys: usize, out: &mut Outbox) {
        if max_keys == 0 || self.table.len() <= max_keys {
            return;
        }
        let excess = self.table.len() - max_keys;
        let victims: Vec<Bytes> = self.table.keys().take(excess).cloned().collect();
        for key in victims {
            self.invalidate_key(&key, None, false, out);
        }
    }
}

/// Turn the changes and reads recorded in `store` into invalidation
/// messages. Call with the store lock held after each command, transaction,
/// expiry cycle, etc. `current` is the client that ran the command, if any;
/// messages addressed to it are returned (its connection writes them next
/// to the reply) instead of being queued on its channel.
pub fn process(state: &SharedState, store: &mut Store, current: Option<u64>) -> Vec<TrackingPush> {
    if !tracking_log::active() {
        return Vec::new();
    }
    let log = store.take_tracking_log();
    let mut tracking = state.tracking();
    let mut out = Outbox {
        registry: &state.clients,
        current,
        own: Vec::new(),
    };
    for change in log {
        match change {
            Change::Key { key, implicit } => {
                let writer = if implicit { None } else { current };
                tracking.invalidate_key(&key, writer, true, &mut out);
            }
            Change::Read(keys) => {
                if let Some(id) = current {
                    tracking.remember(id, keys);
                }
            }
            Change::Flush => tracking.invalidate_all(&mut out),
        }
    }
    tracking.broadcast(&mut out);
    // Redis applies the table limit from its cron (or before the next
    // command), outside the current client's command: NOLOOP does not hide
    // these invalidations and they are not tied to the reply.
    out.current = None;
    if !tracking.table.is_empty() {
        let max_keys = crate::runtime_config::get()
            .int("tracking-table-max-keys")
            .max(0) as usize;
        tracking.enforce_limit(max_keys, &mut out);
    }
    tracking_log::set_active(!tracking.is_idle());
    out.own
}

#[cfg(test)]
mod tests {
    use super::*;

    fn opts() -> TrackingOptions {
        TrackingOptions::default()
    }

    #[test]
    fn prefix_overlap_errors() {
        let mut t = TrackingState::default();
        let p = |s: &'static str| Bytes::from_static(s.as_bytes());
        let err = t.check_prefixes(1, &[p("FOOBAR"), p("FOO")]).unwrap_err();
        assert!(err.starts_with("ERR Prefix 'FOOBAR' overlaps with another provided prefix 'FOO'"));
        let (tx, _rx) = tokio::sync::mpsc::unbounded_channel();
        let o = TrackingOptions {
            bcast: true,
            prefixes: vec![p("FOO"), p("BAR")],
            ..opts()
        };
        t.enable(1, &o, tx);
        let err = t.check_prefixes(1, &[p("FO")]).unwrap_err();
        assert!(err.starts_with("ERR Prefix 'FO' overlaps with an existing prefix 'FOO'"));
        assert!(t.check_prefixes(1, &[p("BAZ")]).is_ok());
        t.disable(1);
        assert_eq!(t.totals().prefixes, 0);
    }

    #[test]
    fn render_shapes() {
        let keys: Arc<[Bytes]> = Arc::from(vec![Bytes::from_static(b"k")]);
        let inv = TrackingPush::Invalidate {
            keys: Some(keys),
            redirected: true,
        };
        assert!(matches!(inv.render(3, false), Some(RespValue::Push(_))));
        assert!(matches!(inv.render(2, true), Some(RespValue::Array(_))));
        assert!(inv.render(2, false).is_none());
        let own = TrackingPush::Invalidate {
            keys: None,
            redirected: false,
        };
        assert!(own.render(2, true).is_none());
        assert!(TrackingPush::RedirBroken(5).render(2, false).is_none());
    }
}
