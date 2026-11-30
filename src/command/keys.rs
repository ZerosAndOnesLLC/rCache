use super::registry::CommandContext;
use crate::protocol::RespValue;
use crate::storage::RedisObject;
use crate::storage::clock;
use bytes::Bytes;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

pub fn cmd_del(ctx: &mut CommandContext) -> RespValue {
    let mut count = 0i64;
    let db = ctx.store.db_mut(ctx.db_index);
    for key in &ctx.args[1..] {
        if db.remove(key).is_some() {
            count += 1;
        }
    }
    RespValue::integer(count)
}

pub fn cmd_exists(ctx: &mut CommandContext) -> RespValue {
    let mut count = 0i64;
    let keys: Vec<Bytes> = ctx.args[1..].to_vec();
    for key in &keys {
        if ctx.db().exists(key) {
            count += 1;
        }
    }
    RespValue::integer(count)
}

/// Parse NX/XX/GT/LT for the EXPIRE family, with Redis's error messages.
fn parse_expire_flags(args: &[Bytes], start: usize) -> Result<(bool, bool, bool, bool), RespValue> {
    let (mut nx, mut xx, mut gt, mut lt) = (false, false, false, false);
    for arg in &args[start..] {
        match String::from_utf8_lossy(arg).to_ascii_uppercase().as_str() {
            "NX" => nx = true,
            "XX" => xx = true,
            "GT" => gt = true,
            "LT" => lt = true,
            _ => {
                return Err(RespValue::error(format!(
                    "ERR Unsupported option {}",
                    String::from_utf8_lossy(arg)
                )));
            }
        }
    }
    if nx && (xx || gt || lt) {
        return Err(RespValue::error(
            "ERR NX and XX, GT or LT options at the same time are not compatible",
        ));
    }
    if gt && lt {
        return Err(RespValue::error(
            "ERR GT and LT options at the same time are not compatible",
        ));
    }
    Ok((nx, xx, gt, lt))
}

/// EXPIRE, PEXPIRE, EXPIREAT and PEXPIREAT, following Redis's
/// `expireGenericCommand`: the time is converted to absolute milliseconds
/// with overflow checks, NX/XX/GT/LT are evaluated against the current TTL
/// (a key without a TTL counts as never expiring), and a time in the past
/// deletes the key.
fn expire_generic(ctx: &mut CommandContext, cmd: &str, seconds: bool, relative: bool) -> RespValue {
    let key = ctx.args[1].clone();
    let Some(mut when) = super::parse::int(&ctx.args[2]) else {
        return RespValue::error("ERR value is not an integer or out of range");
    };
    let flags = match parse_expire_flags(&ctx.args, 3) {
        Ok(f) => f,
        Err(e) => return e,
    };
    let (nx, xx, gt, lt) = flags;
    let invalid = || RespValue::error(format!("ERR invalid expire time in '{}' command", cmd));

    if seconds {
        if !(i64::MIN / 1000..=i64::MAX / 1000).contains(&when) {
            return invalid();
        }
        when *= 1000;
    }
    if relative {
        let base = clock::now_unix_ms();
        if when > i64::MAX - base {
            return invalid();
        }
        when += base;
    }

    let db = ctx.db();
    if !db.exists(&key) {
        return RespValue::integer(0);
    }
    let current = db.get_expire(&key).map(clock::instant_to_unix_ms);
    if nx && current.is_some() {
        return RespValue::integer(0);
    }
    if xx && current.is_none() {
        return RespValue::integer(0);
    }
    if gt && current.is_none_or(|cur| when <= cur) {
        return RespValue::integer(0);
    }
    if lt && current.is_some_and(|cur| when >= cur) {
        return RespValue::integer(0);
    }

    if when <= clock::now_unix_ms() && !db.is_loading() {
        db.remove(&key);
    } else {
        db.set_expire(&key, clock::unix_ms_to_instant(when));
    }
    RespValue::integer(1)
}

pub fn cmd_expire(ctx: &mut CommandContext) -> RespValue {
    expire_generic(ctx, "expire", true, true)
}

pub fn cmd_pexpire(ctx: &mut CommandContext) -> RespValue {
    expire_generic(ctx, "pexpire", false, true)
}

pub fn cmd_expireat(ctx: &mut CommandContext) -> RespValue {
    expire_generic(ctx, "expireat", true, false)
}

pub fn cmd_pexpireat(ctx: &mut CommandContext) -> RespValue {
    expire_generic(ctx, "pexpireat", false, false)
}

pub fn cmd_ttl(ctx: &mut CommandContext) -> RespValue {
    let key = ctx.args[1].clone();
    match ctx.db().ttl_ms(&key) {
        Some(ms) if ms >= 0 => RespValue::integer(clock::ms_to_rounded_secs(ms)),
        Some(code) => RespValue::integer(code),
        None => RespValue::integer(-2),
    }
}

pub fn cmd_pttl(ctx: &mut CommandContext) -> RespValue {
    let key = ctx.args[1].clone();
    match ctx.db().ttl_ms(&key) {
        Some(v) => RespValue::integer(v),
        None => RespValue::integer(-2),
    }
}

pub fn cmd_persist(ctx: &mut CommandContext) -> RespValue {
    let key = ctx.args[1].clone();
    if ctx.db().persist(&key) {
        RespValue::integer(1)
    } else {
        RespValue::integer(0)
    }
}

/// Absolute expiry in Unix ms: -2 missing key, -1 no expiry.
fn expire_time_ms(ctx: &mut CommandContext) -> i64 {
    let key = ctx.args[1].clone();
    let db = ctx.db();
    if !db.exists(&key) {
        return -2;
    }
    match db.get_expire(&key) {
        Some(at) => clock::instant_to_unix_ms(at),
        None => -1,
    }
}

pub fn cmd_expiretime(ctx: &mut CommandContext) -> RespValue {
    match expire_time_ms(ctx) {
        ms if ms < 0 => RespValue::integer(ms),
        ms => RespValue::integer(clock::ms_to_rounded_secs(ms)),
    }
}

pub fn cmd_pexpiretime(ctx: &mut CommandContext) -> RespValue {
    RespValue::integer(expire_time_ms(ctx))
}

pub fn cmd_type(ctx: &mut CommandContext) -> RespValue {
    let key = ctx.args[1].clone();
    let t = ctx.db().key_type(&key);
    RespValue::simple_string(t)
}

pub fn cmd_rename(ctx: &mut CommandContext) -> RespValue {
    let from = ctx.args[1].clone();
    let to = ctx.args[2].clone();
    if ctx.db().rename(&from, to) {
        RespValue::ok()
    } else {
        RespValue::error("ERR no such key")
    }
}

pub fn cmd_renamenx(ctx: &mut CommandContext) -> RespValue {
    let from = ctx.args[1].clone();
    let to = ctx.args[2].clone();
    let db = ctx.db();
    if !db.exists(&from) {
        return RespValue::error("ERR no such key");
    }
    if db.exists(&to) {
        return RespValue::integer(0);
    }
    db.rename(&from, to);
    RespValue::integer(1)
}

pub fn cmd_randomkey(ctx: &mut CommandContext) -> RespValue {
    match ctx.db().random_key() {
        Some(key) => RespValue::bulk_string(key),
        None => RespValue::Null,
    }
}

pub fn cmd_keys(ctx: &mut CommandContext) -> RespValue {
    let pattern = String::from_utf8_lossy(&ctx.args[1]).to_string();
    let keys = ctx.db().keys(&pattern);
    let items: Vec<RespValue> = keys.into_iter().map(RespValue::bulk_string).collect();
    RespValue::array(items)
}

pub fn cmd_object(ctx: &mut CommandContext) -> RespValue {
    if ctx.args.len() < 2 {
        return RespValue::wrong_arity("object");
    }
    let subcmd = String::from_utf8_lossy(&ctx.args[1]).to_uppercase();
    match subcmd.as_str() {
        "HELP" => RespValue::array(vec![
            RespValue::simple_string("OBJECT subcommand [arguments]"),
            RespValue::simple_string("ENCODING <key> - Return the encoding of a key."),
            RespValue::simple_string("REFCOUNT <key> - Return the reference count of a key."),
            RespValue::simple_string("IDLETIME <key> - Return the idle time of a key."),
            RespValue::simple_string("FREQ <key> - Return the access frequency of a key."),
            RespValue::simple_string("HELP - Return this help message."),
        ]),
        "ENCODING" => {
            if ctx.args.len() < 3 {
                return RespValue::wrong_arity("object|encoding");
            }
            let key = ctx.args[2].clone();
            let db = ctx.db();
            match db.get(&key) {
                Some(obj) => RespValue::bulk_string(Bytes::from(obj.encoding_name())),
                None => RespValue::Null,
            }
        }
        "REFCOUNT" => {
            if ctx.args.len() < 3 {
                return RespValue::wrong_arity("object|refcount");
            }
            let key = ctx.args[2].clone();
            if ctx.db().exists(&key) {
                RespValue::integer(1)
            } else {
                RespValue::Null
            }
        }
        "IDLETIME" => {
            if ctx.args.len() < 3 {
                return RespValue::wrong_arity("object|idletime");
            }
            let key = ctx.args[2].clone();
            if ctx.db().exists(&key) {
                RespValue::integer(0)
            } else {
                RespValue::Null
            }
        }
        "FREQ" => {
            if ctx.args.len() < 3 {
                return RespValue::wrong_arity("object|freq");
            }
            let key = ctx.args[2].clone();
            let db = ctx.db();
            if !db.exists(&key) {
                return RespValue::Null;
            }
            let counter = db.lfu_of(&key).unwrap_or(0);
            RespValue::integer(counter as i64)
        }
        _ => RespValue::error(format!(
            "ERR unknown subcommand or wrong number of arguments for 'object|{}'",
            subcmd.to_lowercase()
        )),
    }
}

pub fn cmd_copy(ctx: &mut CommandContext) -> RespValue {
    let from = ctx.args[1].clone();
    let to = ctx.args[2].clone();
    let mut replace = false;

    let mut i = 3;
    while i < ctx.args.len() {
        let opt = String::from_utf8_lossy(&ctx.args[i]).to_uppercase();
        match opt.as_str() {
            "REPLACE" => replace = true,
            "DB" => {
                // Cross-DB copy not implemented yet, just skip
                i += 1;
            }
            _ => return RespValue::error("ERR syntax error"),
        }
        i += 1;
    }

    if ctx.db().copy_key(&from, to, replace) {
        RespValue::integer(1)
    } else {
        RespValue::integer(0)
    }
}

pub fn cmd_touch(ctx: &mut CommandContext) -> RespValue {
    let mut count = 0i64;
    let keys: Vec<Bytes> = ctx.args[1..].to_vec();
    for key in &keys {
        if ctx.db().exists(key) {
            count += 1;
        }
    }
    RespValue::integer(count)
}

pub fn cmd_sort(ctx: &mut CommandContext) -> RespValue {
    let key = ctx.args[1].clone();
    let db = ctx.db();

    let items: Vec<Bytes> = match db.get(&key) {
        Some(RedisObject::List(list)) => list.iter().cloned().collect(),
        Some(RedisObject::Set(set)) => set.iter().cloned().collect(),
        Some(RedisObject::SortedSet(zset)) => zset
            .range_by_index(0, -1)
            .into_iter()
            .map(|(m, _)| m)
            .collect(),
        Some(RedisObject::Stream(_)) | Some(RedisObject::Json(_)) => {
            return RespValue::wrong_type();
        }
        Some(_) => return RespValue::wrong_type(),
        // Missing key sorts as empty; options (incl. STORE) still apply.
        None => Vec::new(),
    };

    let mut alpha = false;
    let mut desc = false;
    let mut limit_offset: Option<usize> = None;
    let mut limit_count: Option<usize> = None;
    let mut store_dest: Option<Bytes> = None;

    let mut i = 2;
    while i < ctx.args.len() {
        let opt = String::from_utf8_lossy(&ctx.args[i]).to_uppercase();
        match opt.as_str() {
            "ALPHA" => alpha = true,
            "ASC" => desc = false,
            "DESC" => desc = true,
            "LIMIT" => {
                if i + 2 >= ctx.args.len() {
                    return RespValue::error("ERR syntax error");
                }
                limit_offset = Some(
                    String::from_utf8_lossy(&ctx.args[i + 1])
                        .parse()
                        .unwrap_or(0),
                );
                limit_count = Some(
                    String::from_utf8_lossy(&ctx.args[i + 2])
                        .parse()
                        .unwrap_or(0),
                );
                i += 2;
            }
            "STORE" => {
                if i + 1 >= ctx.args.len() {
                    return RespValue::error("ERR syntax error");
                }
                store_dest = Some(ctx.args[i + 1].clone());
                i += 1;
            }
            "BY" | "GET" => {
                // Skip patterns (basic implementation)
                i += 1;
            }
            _ => return RespValue::error("ERR syntax error"),
        }
        i += 1;
    }

    let mut sorted = items;
    if alpha {
        sorted.sort_by(|a, b| {
            let sa = String::from_utf8_lossy(a);
            let sb = String::from_utf8_lossy(b);
            sa.cmp(&sb)
        });
    } else {
        // Validate all values are numeric first (Redis behavior)
        for item in &sorted {
            if String::from_utf8_lossy(item).parse::<f64>().is_err() {
                return RespValue::error("ERR One or more scores can't be converted into double");
            }
        }
        sorted.sort_by(|a, b| {
            let fa: f64 = String::from_utf8_lossy(a).parse().unwrap_or(0.0);
            let fb: f64 = String::from_utf8_lossy(b).parse().unwrap_or(0.0);
            fa.partial_cmp(&fb).unwrap_or(std::cmp::Ordering::Equal)
        });
    }

    if desc {
        sorted.reverse();
    }

    if let (Some(offset), Some(count)) = (limit_offset, limit_count) {
        sorted = sorted.into_iter().skip(offset).take(count).collect();
    }

    if let Some(dest) = store_dest {
        let list: std::collections::VecDeque<Bytes> = sorted.into_iter().collect();
        let len = list.len() as i64;
        ctx.db().store_result(dest, RedisObject::List(list));
        RespValue::integer(len)
    } else {
        let items: Vec<RespValue> = sorted.into_iter().map(RespValue::bulk_string).collect();
        RespValue::array(items)
    }
}

/// MOVE key db - move a key to another database
pub fn cmd_move(ctx: &mut CommandContext) -> RespValue {
    let key = ctx.args[1].clone();
    let target_db = match super::parse::usize_(&ctx.args[2]) {
        Some(v) => v,
        None => return RespValue::error("ERR value is not an integer or out of range"),
    };

    if target_db >= ctx.store.db_count() {
        return RespValue::error("ERR invalid DB index");
    }

    if target_db == ctx.db_index {
        return RespValue::error("ERR source and destination objects are the same");
    }

    // Capture the expiry before removing from source
    let src_db = ctx.store.db_mut(ctx.db_index);
    let expiry = src_db.get_expire(&key);
    let obj = match src_db.remove(&key) {
        Some(o) => o,
        None => return RespValue::integer(0),
    };

    let dst_db = ctx.store.db_mut(target_db);
    if dst_db.exists(&key) {
        // Key exists in destination -- restore data AND expiry to source
        let src_db = ctx.store.db_mut(ctx.db_index);
        src_db.set(key.clone(), obj);
        if let Some(exp) = expiry {
            src_db.set_expire(&key, exp);
        }
        return RespValue::integer(0);
    }

    dst_db.set(key.clone(), obj);
    // Transfer the expiry to the destination db
    if let Some(exp) = expiry {
        dst_db.set_expire(&key, exp);
    }
    RespValue::integer(1)
}

/// DUMP key — serialize the value at `key` into an rCache DUMP payload.
///
/// The payload is portable between rCache instances (see
/// `persistence::dump`), not to/from Redis.
pub fn cmd_dump(ctx: &mut CommandContext) -> RespValue {
    let key = ctx.args[1].clone();
    match ctx.db().get(&key) {
        Some(value) => match crate::persistence::dump::serialize(value) {
            Ok(payload) => RespValue::bulk_string(Bytes::from(payload)),
            Err(e) => RespValue::error(format!("ERR DUMP failed: {}", e)),
        },
        None => RespValue::Null,
    }
}

/// RESTORE key ttl serialized-value [REPLACE] [ABSTTL] [IDLETIME seconds] [FREQ frequency]
///
/// `ttl` is milliseconds (0 = no expiry), or an absolute Unix ms timestamp with
/// ABSTTL. IDLETIME is validated but not applied: rCache's LRU is an access
/// counter, not a clock, so an idle time cannot be represented.
pub fn cmd_restore(ctx: &mut CommandContext) -> RespValue {
    let key = ctx.args[1].clone();
    let ttl = match super::parse::int(&ctx.args[2]) {
        Some(v) => v,
        None => return RespValue::error("ERR value is not an integer or out of range"),
    };

    let mut replace = false;
    let mut absttl = false;
    let mut idletime: Option<i64> = None;
    let mut freq: Option<u8> = None;
    let mut i = 4;
    while i < ctx.args.len() {
        let opt = String::from_utf8_lossy(&ctx.args[i]).to_ascii_uppercase();
        match opt.as_str() {
            "REPLACE" => replace = true,
            "ABSTTL" => absttl = true,
            "IDLETIME" if i + 1 < ctx.args.len() && freq.is_none() => {
                i += 1;
                match super::parse::int(&ctx.args[i]) {
                    Some(v) if v >= 0 => idletime = Some(v),
                    Some(_) => {
                        return RespValue::error("ERR Invalid IDLETIME value, must be >= 0");
                    }
                    None => {
                        return RespValue::error("ERR value is not an integer or out of range");
                    }
                }
            }
            "FREQ" if i + 1 < ctx.args.len() && idletime.is_none() => {
                i += 1;
                match super::parse::int(&ctx.args[i]) {
                    Some(v) if (0..=255).contains(&v) => freq = Some(v as u8),
                    Some(_) => {
                        return RespValue::error("ERR Invalid FREQ value, must be >= 0 and <= 255");
                    }
                    None => {
                        return RespValue::error("ERR value is not an integer or out of range");
                    }
                }
            }
            _ => return RespValue::error("ERR syntax error"),
        }
        i += 1;
    }

    if ttl < 0 {
        return RespValue::error("ERR Invalid TTL value, must be >= 0");
    }

    if !replace && ctx.db().exists(&key) {
        return RespValue::error("BUSYKEY Target key name already exists.");
    }

    let value = match crate::persistence::dump::deserialize(&ctx.args[3]) {
        Some(v) => v,
        None => return RespValue::error("ERR DUMP payload version or checksum are wrong"),
    };

    // Resolve the expiry. A TTL already in the past means the key is
    // restored-and-immediately-expired: Redis deletes any existing key and
    // returns OK without creating the new one.
    let expire_at = if ttl == 0 {
        None
    } else {
        let remaining_ms = if absttl {
            let now_ms = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis() as i64;
            ttl - now_ms
        } else {
            ttl
        };
        if remaining_ms <= 0 {
            ctx.db().remove(&key);
            return RespValue::ok();
        }
        Some(Instant::now() + Duration::from_millis(remaining_ms as u64))
    };

    let db = ctx.db();
    db.set(key.clone(), value);
    if let Some(when) = expire_at {
        db.set_expire(&key, when);
    }
    if let Some(f) = freq {
        db.set_lfu(&key, f);
    }
    RespValue::ok()
}
