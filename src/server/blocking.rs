//! Blocking commands (BLPOP, BZPOPMIN, XREAD BLOCK, ...).
//!
//! A blocked client registers interest in its keys (both here, to receive a
//! wake-up, and on the `Database`, which records "ready" keys whenever one of
//! them is modified). After every command the server drains ready keys and
//! wakes their waiters, which then retry the non-blocking form of the command.
//! Registration happens before the first attempt, and wake-ups are
//! `Notify` permits, so a write landing between the attempt and the wait is
//! never missed.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use tokio::sync::Notify;

use super::SharedState;
use crate::protocol::RespValue;
use crate::storage::{RedisObject, Store};

/// How a blocked client was released by `CLIENT UNBLOCK`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Unblock {
    None = 0,
    Timeout = 1,
    Error = 2,
}

pub struct Waiter {
    notify: Notify,
    unblock: AtomicU8,
}

impl Waiter {
    pub async fn notified(&self) {
        self.notify.notified().await;
    }

    pub fn unblock_reason(&self) -> Unblock {
        match self.unblock.load(Ordering::Acquire) {
            1 => Unblock::Timeout,
            2 => Unblock::Error,
            _ => Unblock::None,
        }
    }
}

#[derive(Default)]
struct Inner {
    /// (db, key) -> blocked clients, each with whether it wants to be woken
    /// when the key is deleted (XREADGROUP: "blocked on nokey").
    by_key: HashMap<(usize, Bytes), Vec<(u64, bool)>>,
    clients: HashMap<u64, Arc<Waiter>>,
    /// Clients woken by a key change whose retry has not finished yet. Other
    /// clients' commands wait until this is empty, so blocked clients are
    /// served before anything else runs (Redis serves them right after the
    /// command that readied their keys).
    serving: HashSet<u64>,
}

pub struct BlockingRegistry {
    inner: Mutex<Inner>,
    /// Number of clients in `serving`, observable without the lock.
    serving_count: tokio::sync::watch::Sender<usize>,
}

impl Default for BlockingRegistry {
    fn default() -> Self {
        Self {
            inner: Mutex::default(),
            serving_count: tokio::sync::watch::Sender::new(0),
        }
    }
}

/// Longest a command waits for woken blocked clients to be served; a safety
/// net only, as a woken client normally retries within microseconds.
const SERVE_WAIT_LIMIT: Duration = Duration::from_secs(1);

impl BlockingRegistry {
    fn publish_serving(&self, inner: &Inner) {
        let n = inner.serving.len();
        self.serving_count.send_if_modified(|c| {
            let changed = *c != n;
            *c = n;
            changed
        });
    }

    /// Some woken blocked client is still waiting for its turn.
    pub fn serving(&self) -> bool {
        *self.serving_count.borrow() != 0
    }

    /// Wait until no woken blocked client is still waiting for its turn.
    /// Called before each top-level command of every client.
    pub async fn wait_for_served(&self) {
        if *self.serving_count.borrow() == 0 {
            return;
        }
        let mut rx = self.serving_count.subscribe();
        let _ = tokio::time::timeout(SERVE_WAIT_LIMIT, rx.wait_for(|n| *n == 0)).await;
    }

    pub fn register(
        &self,
        client_id: u64,
        db: usize,
        keys: &[Bytes],
        on_nokey: bool,
    ) -> Arc<Waiter> {
        let waiter = Arc::new(Waiter {
            notify: Notify::new(),
            unblock: AtomicU8::new(Unblock::None as u8),
        });
        if let Ok(mut inner) = self.inner.lock() {
            for key in keys {
                inner
                    .by_key
                    .entry((db, key.clone()))
                    .or_default()
                    .push((client_id, on_nokey));
            }
            inner.clients.insert(client_id, Arc::clone(&waiter));
        }
        waiter
    }

    pub fn unregister(&self, client_id: u64, db: usize, keys: &[Bytes]) {
        if let Ok(mut inner) = self.inner.lock() {
            // Leaving while holding a turn (timeout, kill, disconnect): hand
            // it to the next client in line so the key is not left unserved.
            if inner.serving.contains(&client_id) {
                Self::wake_next(&mut inner, client_id, db, keys);
                inner.serving.remove(&client_id);
            }
            for key in keys {
                let k = (db, key.clone());
                if let Some(ids) = inner.by_key.get_mut(&k) {
                    ids.retain(|&(id, _)| id != client_id);
                    if ids.is_empty() {
                        inner.by_key.remove(&k);
                    }
                }
            }
            inner.clients.remove(&client_id);
            self.publish_serving(&inner);
        }
    }

    /// A key changed: wake the longest-waiting client on it. Clients are
    /// served one at a time in arrival order (like Redis); each passes the
    /// turn on with [`pass_on`](Self::pass_on) after its attempt.
    pub fn signal(&self, ready: &[(usize, Bytes)]) {
        let Ok(mut inner) = self.inner.lock() else {
            return;
        };
        for k in ready {
            if let Some(&(id, _)) = inner.by_key.get(k).and_then(|w| w.first())
                && let Some(w) = inner.clients.get(&id)
            {
                w.notify.notify_one();
                inner.serving.insert(id);
            }
        }
        self.publish_serving(&inner);
    }

    /// Whether `client_id` was given a turn to retry (by a key it waits on
    /// becoming ready, or by the client ahead of it passing the turn on).
    /// Wake-up permits can outlive the turn they were issued for; a client
    /// woken without a turn must keep waiting, or it could take data meant
    /// for clients that blocked earlier.
    pub fn has_turn(&self, client_id: u64) -> bool {
        self.inner
            .lock()
            .is_ok_and(|inner| inner.serving.contains(&client_id))
    }

    /// After `client_id`'s attempt, wake the next client queued behind it on
    /// each of `keys`, so every waiter gets a turn in order.
    pub fn pass_on(&self, client_id: u64, db: usize, keys: &[Bytes]) {
        let Ok(mut inner) = self.inner.lock() else {
            return;
        };
        Self::wake_next(&mut inner, client_id, db, keys);
        inner.serving.remove(&client_id);
        self.publish_serving(&inner);
    }

    fn wake_next(inner: &mut Inner, client_id: u64, db: usize, keys: &[Bytes]) {
        for key in keys {
            let Some(waiters) = inner.by_key.get(&(db, key.clone())) else {
                continue;
            };
            let next = waiters
                .iter()
                .skip_while(|(id, _)| *id != client_id)
                .nth(1)
                .map(|(id, _)| *id);
            if let Some(id) = next
                && let Some(w) = inner.clients.get(&id)
            {
                w.notify.notify_one();
                inner.serving.insert(id);
            }
        }
    }

    /// Number of distinct keys clients are blocked on (INFO total_blocking_keys).
    pub fn keys_count(&self) -> usize {
        self.inner.lock().map(|i| i.by_key.len()).unwrap_or(0)
    }

    /// Keys with at least one client that is woken by the key's deletion
    /// (INFO total_blocking_keys_on_nokey).
    pub fn nokey_keys_count(&self) -> usize {
        self.inner
            .lock()
            .map(|i| {
                i.by_key
                    .values()
                    .filter(|w| w.iter().any(|(_, nk)| *nk))
                    .count()
            })
            .unwrap_or(0)
    }

    /// `CLIENT UNBLOCK`: returns false if the client is not blocked.
    pub fn unblock(&self, client_id: u64, reason: Unblock) -> bool {
        let Ok(inner) = self.inner.lock() else {
            return false;
        };
        match inner.clients.get(&client_id) {
            Some(w) => {
                w.unblock.store(reason as u8, Ordering::Release);
                w.notify.notify_one();
                true
            }
            None => false,
        }
    }
}

/// Wake clients blocked on keys modified by the command that just ran. Call
/// with the store lock held, after executing a command.
pub fn signal_ready(state: &SharedState, store: &mut Store) {
    let ready = store.take_ready();
    if !ready.is_empty() {
        state.blocking.signal(&ready);
    }
}

pub fn is_blocking(cmd: &str) -> bool {
    matches!(
        cmd,
        "BLPOP"
            | "BRPOP"
            | "BLMOVE"
            | "BRPOPLPUSH"
            | "BLMPOP"
            | "BZPOPMIN"
            | "BZPOPMAX"
            | "BZMPOP"
            | "XREAD"
            | "XREADGROUP"
    )
}

/// A parsed blocking request.
pub struct BlockSpec {
    pub keys: Vec<Bytes>,
    /// `None` blocks forever.
    pub timeout: Option<Duration>,
    /// Reply when the timeout expires.
    pub timeout_reply: RespValue,
}

/// Redis's getTimeoutFromObjectOrReply for second-based timeouts.
fn seconds_timeout(arg: &Bytes) -> Result<Option<Duration>, RespValue> {
    let secs: f64 = std::str::from_utf8(arg)
        .ok()
        .and_then(parse_long_double)
        .filter(|v: &f64| !v.is_nan())
        .ok_or_else(|| RespValue::error("ERR timeout is not a float or out of range"))?;
    let ms = (secs * 1000.0).ceil();
    if ms > i64::MAX as f64 {
        return Err(RespValue::error("ERR timeout is out of range"));
    }
    if ms < 0.0 {
        return Err(RespValue::error("ERR timeout is negative"));
    }
    ms_deadline(ms as i64)
}

/// Like C's strtold for the forms clients send: decimal floats and
/// hexadecimal integers (`0x1F`), with an optional sign.
fn parse_long_double(s: &str) -> Option<f64> {
    let (neg, body) = match s.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, s.strip_prefix('+').unwrap_or(s)),
    };
    let value = match body.strip_prefix("0x").or_else(|| body.strip_prefix("0X")) {
        Some(hex) => u128::from_str_radix(hex, 16).ok()? as f64,
        None => body.parse::<f64>().ok()?,
    };
    Some(if neg { -value } else { value })
}

/// A positive millisecond timeout must not overflow when added to now.
fn ms_deadline(ms: i64) -> Result<Option<Duration>, RespValue> {
    if ms > 0 && ms > i64::MAX - crate::storage::clock::now_unix_ms() {
        return Err(RespValue::error("ERR timeout is out of range"));
    }
    Ok((ms > 0).then(|| Duration::from_millis(ms as u64)))
}

fn upper(arg: &Bytes) -> String {
    String::from_utf8_lossy(arg).to_ascii_uppercase()
}

/// Parse a blocking command. `Ok(None)` means "run it as a normal command"
/// (malformed arity, which the handler reports, or XREAD without BLOCK, or
/// XREADGROUP reading history).
pub fn parse(cmd: &str, args: &[Bytes]) -> Result<Option<BlockSpec>, RespValue> {
    let n = args.len();
    let (keys, timeout, timeout_reply) = match cmd {
        "BLPOP" | "BRPOP" | "BZPOPMIN" | "BZPOPMAX" if n >= 3 => (
            args[1..n - 1].to_vec(),
            seconds_timeout(&args[n - 1])?,
            RespValue::NullArray,
        ),
        "BLMOVE" if n == 6 => (
            vec![args[1].clone()],
            seconds_timeout(&args[5])?,
            RespValue::Null,
        ),
        "BRPOPLPUSH" if n == 4 => (
            vec![args[1].clone()],
            seconds_timeout(&args[3])?,
            RespValue::Null,
        ),
        "BLMPOP" | "BZMPOP" if n >= 5 => {
            let timeout = seconds_timeout(&args[1])?;
            let numkeys: usize = match std::str::from_utf8(&args[2])
                .ok()
                .and_then(|s| s.parse().ok())
            {
                Some(k) if k > 0 && 3 + k <= n => k,
                _ => return Ok(None),
            };
            (args[3..3 + numkeys].to_vec(), timeout, RespValue::NullArray)
        }
        "XREAD" | "XREADGROUP" => {
            let Some(streams_at) = args.iter().position(|a| a.eq_ignore_ascii_case(b"STREAMS"))
            else {
                return Ok(None);
            };
            let block_at = args[..streams_at]
                .iter()
                .position(|a| a.eq_ignore_ascii_case(b"BLOCK"));
            let Some(block_at) = block_at else {
                return Ok(None);
            };
            let Some(ms_arg) = args.get(block_at + 1) else {
                return Ok(None);
            };
            let ms: i64 = std::str::from_utf8(ms_arg)
                .ok()
                .and_then(|s| s.parse().ok())
                .ok_or_else(|| RespValue::error("ERR timeout is not an integer or out of range"))?;
            if ms < 0 {
                return Err(RespValue::error("ERR timeout is negative"));
            }
            let rest = &args[streams_at + 1..];
            if rest.is_empty() || !rest.len().is_multiple_of(2) {
                return Ok(None);
            }
            let (keys, ids) = rest.split_at(rest.len() / 2);
            // XREADGROUP only blocks when reading new messages (">").
            if cmd == "XREADGROUP" && ids.iter().any(|id| id.as_ref() != b">") {
                return Ok(None);
            }
            (keys.to_vec(), ms_deadline(ms)?, RespValue::NullArray)
        }
        _ => return Ok(None),
    };
    Ok(Some(BlockSpec {
        keys,
        timeout,
        timeout_reply,
    }))
}

/// XREAD: replace `$` IDs with each stream's current last ID, so retries only
/// return entries added after the client blocked.
pub fn pin_xread_ids(args: &mut [Bytes], store: &Store, db: usize) {
    let Some(streams_at) = args.iter().position(|a| a.eq_ignore_ascii_case(b"STREAMS")) else {
        return;
    };
    let half = (args.len() - streams_at - 1) / 2;
    for i in 0..half {
        let id_at = streams_at + 1 + half + i;
        if args[id_at].as_ref() != b"$" {
            continue;
        }
        let key = &args[streams_at + 1 + i];
        let pinned = match store.db(db).peek(key) {
            Some(RedisObject::Stream(s)) => format!("{}-{}", s.last_id.ms, s.last_id.seq),
            _ => "0-0".to_string(),
        };
        args[id_at] = Bytes::from(pinned);
    }
}

/// True if a blocking command's reply means "nothing available yet".
pub fn is_empty_reply(v: &RespValue) -> bool {
    matches!(
        v,
        RespValue::Null | RespValue::NullArray | RespValue::Resp3Null
    ) || matches!(v, RespValue::Array(a) if a.is_empty())
        || matches!(v, RespValue::Map(m) if m.is_empty())
}

pub fn parse_unblock_reason(arg: Option<&Bytes>) -> Option<Unblock> {
    match arg.map(upper).as_deref() {
        None | Some("TIMEOUT") => Some(Unblock::Timeout),
        Some("ERROR") => Some(Unblock::Error),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(parts: &[&str]) -> Vec<Bytes> {
        parts.iter().map(|s| Bytes::from(s.to_string())).collect()
    }

    #[test]
    fn parses_keys_and_timeouts() {
        let s = parse("BLPOP", &args(&["BLPOP", "a", "b", "1.5"]))
            .unwrap()
            .unwrap();
        assert_eq!(s.keys, args(&["a", "b"]));
        assert_eq!(s.timeout, Some(Duration::from_millis(1500)));

        let s = parse("BLMPOP", &args(&["BLMPOP", "0", "2", "a", "b", "LEFT"]))
            .unwrap()
            .unwrap();
        assert_eq!(s.keys, args(&["a", "b"]));
        assert_eq!(s.timeout, None);

        let s = parse(
            "XREAD",
            &args(&["XREAD", "BLOCK", "100", "STREAMS", "s1", "s2", "$", "0"]),
        )
        .unwrap()
        .unwrap();
        assert_eq!(s.keys, args(&["s1", "s2"]));
        assert_eq!(s.timeout, Some(Duration::from_millis(100)));
    }

    #[test]
    fn non_blocking_forms_run_normally() {
        assert!(
            parse("XREAD", &args(&["XREAD", "STREAMS", "s", "0"]))
                .unwrap()
                .is_none()
        );
        assert!(
            parse(
                "XREADGROUP",
                &args(&[
                    "XREADGROUP",
                    "GROUP",
                    "g",
                    "c",
                    "BLOCK",
                    "0",
                    "STREAMS",
                    "s",
                    "0"
                ])
            )
            .unwrap()
            .is_none(),
            "XREADGROUP with an explicit ID reads history and never blocks"
        );
    }

    #[test]
    fn rejects_bad_timeouts() {
        assert!(parse("BLPOP", &args(&["BLPOP", "a", "-1"])).is_err());
        assert!(parse("BLPOP", &args(&["BLPOP", "a", "x"])).is_err());
        assert!(
            parse(
                "XREAD",
                &args(&["XREAD", "BLOCK", "-5", "STREAMS", "s", "$"])
            )
            .is_err()
        );
    }

    #[test]
    fn signal_wakes_registered_waiter_and_unblock_sets_reason() {
        let reg = BlockingRegistry::default();
        let w = reg.register(1, 0, &args(&["k"]), false);
        reg.signal(&[(0, Bytes::from("other"))]);
        reg.signal(&[(0, Bytes::from("k"))]);
        // A permit is stored, so this completes immediately.
        block_on_with_timeout(w.notified());
        assert!(reg.unblock(1, Unblock::Error));
        assert_eq!(w.unblock_reason(), Unblock::Error);
        reg.unregister(1, 0, &args(&["k"]));
        assert!(!reg.unblock(1, Unblock::Timeout));
    }

    fn block_on_with_timeout<F: std::future::Future>(f: F) -> F::Output {
        tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap()
            .block_on(async {
                tokio::time::timeout(Duration::from_secs(1), f)
                    .await
                    .expect("waiter was not notified")
            })
    }
}
