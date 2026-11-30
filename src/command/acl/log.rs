//! The ACL security log (ACL LOG) and the `acl_access_denied_*` INFO
//! counters.

use std::collections::VecDeque;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

use bytes::Bytes;

use super::selector::Reason;
use crate::protocol::RespValue;

/// Where a refused command was run from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Context {
    Toplevel,
    Multi,
    Lua,
}

impl Context {
    fn name(self) -> &'static str {
        match self {
            Context::Toplevel => "toplevel",
            Context::Multi => "multi",
            Context::Lua => "lua",
        }
    }
}

/// Entries closer together than this are merged.
const GROUPING_MAX_MS: u64 = 60_000;

struct Entry {
    count: u64,
    reason: Reason,
    context: Context,
    object: Bytes,
    username: String,
    /// Milliseconds since the epoch of the last update.
    ctime: u64,
    cinfo: String,
    entry_id: u64,
    created: u64,
}

struct Log {
    entries: VecDeque<Entry>,
    next_id: u64,
}

static LOG: Mutex<Log> = Mutex::new(Log {
    entries: VecDeque::new(),
    next_id: 0,
});

static MAX_LEN: AtomicUsize = AtomicUsize::new(128);

static DENIED_AUTH: AtomicU64 = AtomicU64::new(0);
static DENIED_CMD: AtomicU64 = AtomicU64::new(0);
static DENIED_KEY: AtomicU64 = AtomicU64::new(0);
static DENIED_CHANNEL: AtomicU64 = AtomicU64::new(0);
static DENIED_DB: AtomicU64 = AtomicU64::new(0);

/// `acllog-max-len`. As in Valkey, the log is trimmed to the new length
/// when the next entry is added.
pub fn set_max_len(n: usize) {
    MAX_LEN.store(n, Ordering::Relaxed);
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// Record a refusal (Redis's addACLLogEntry).
pub fn add(reason: Reason, context: Context, object: Bytes, username: &str, cinfo: String) {
    match reason {
        Reason::Auth => &DENIED_AUTH,
        Reason::Command => &DENIED_CMD,
        Reason::Key => &DENIED_KEY,
        Reason::Channel => &DENIED_CHANNEL,
        Reason::Database => &DENIED_DB,
    }
    .fetch_add(1, Ordering::Relaxed);

    let now = now_ms();
    let Ok(mut log) = LOG.lock() else {
        return;
    };
    let max = MAX_LEN.load(Ordering::Relaxed);
    if max == 0 {
        log.entries.clear();
        return;
    }
    let similar = log.entries.iter().take(10).position(|e| {
        e.reason == reason
            && e.context == context
            && e.ctime.abs_diff(now) <= GROUPING_MAX_MS
            && e.object == object
            && e.username == username
    });
    if let Some(i) = similar {
        if let Some(mut e) = log.entries.remove(i) {
            e.cinfo = cinfo;
            e.ctime = now;
            e.count += 1;
            log.entries.push_front(e);
        }
        return;
    }
    let entry_id = log.next_id;
    log.next_id += 1;
    log.entries.push_front(Entry {
        count: 1,
        reason,
        context,
        object,
        username: username.to_string(),
        ctime: now,
        cinfo,
        entry_id,
        created: now,
    });
    log.entries.truncate(max);
}

pub fn reset() {
    if let Ok(mut log) = LOG.lock() {
        log.entries.clear();
    }
}

/// ACL LOG [count]: the newest `count` entries.
pub fn reply(count: usize) -> RespValue {
    let now = now_ms();
    let bulk = |s: &str| RespValue::bulk_string(Bytes::from(s.to_string()));
    let Ok(log) = LOG.lock() else {
        return RespValue::array(vec![]);
    };
    RespValue::array(
        log.entries
            .iter()
            .take(count)
            .map(|e| {
                let reason = match e.reason {
                    Reason::Command => "command",
                    Reason::Key => "key",
                    Reason::Channel => "channel",
                    Reason::Auth => "auth",
                    Reason::Database => "database",
                };
                RespValue::Map(vec![
                    (bulk("count"), RespValue::integer(e.count as i64)),
                    (bulk("reason"), bulk(reason)),
                    (bulk("context"), bulk(e.context.name())),
                    (bulk("object"), RespValue::bulk_string(e.object.clone())),
                    (bulk("username"), bulk(&e.username)),
                    (
                        bulk("age-seconds"),
                        RespValue::Double(now.saturating_sub(e.ctime) as f64 / 1000.0),
                    ),
                    (bulk("client-info"), bulk(&e.cinfo)),
                    (bulk("entry-id"), RespValue::integer(e.entry_id as i64)),
                    (
                        bulk("timestamp-created"),
                        RespValue::integer(e.created as i64),
                    ),
                    (
                        bulk("timestamp-last-updated"),
                        RespValue::integer(e.ctime as i64),
                    ),
                ])
            })
            .collect(),
    )
}

/// INFO stats counters.
#[derive(Debug, Clone, Copy, Default)]
pub struct DeniedCounts {
    pub auth: u64,
    pub cmd: u64,
    pub key: u64,
    pub channel: u64,
    pub db: u64,
}

pub fn denied_counts() -> DeniedCounts {
    DeniedCounts {
        auth: DENIED_AUTH.load(Ordering::Relaxed),
        cmd: DENIED_CMD.load(Ordering::Relaxed),
        key: DENIED_KEY.load(Ordering::Relaxed),
        channel: DENIED_CHANNEL.load(Ordering::Relaxed),
        db: DENIED_DB.load(Ordering::Relaxed),
    }
}

/// CONFIG RESETSTAT clears the counters.
pub fn reset_counts() {
    for c in [
        &DENIED_AUTH,
        &DENIED_CMD,
        &DENIED_KEY,
        &DENIED_CHANNEL,
        &DENIED_DB,
    ] {
        c.store(0, Ordering::Relaxed);
    }
}
