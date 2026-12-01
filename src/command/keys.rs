use super::registry::CommandContext;
use crate::notification as notify;
use crate::protocol::RespValue;
use crate::storage::clock;
use bytes::Bytes;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

pub fn cmd_del(ctx: &mut CommandContext) -> RespValue {
    let mut count = 0i64;
    let db = ctx.store.db_mut(ctx.db_index);
    for key in &ctx.args[1..] {
        // A logically expired key is expired (not deleted) first.
        db.expire_if_needed(key);
        if db.remove(key).is_some() {
            db.notify(notify::GENERIC, "del", key);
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
pub(super) fn parse_expire_flags(
    args: &[Bytes],
    start: usize,
) -> Result<(bool, bool, bool, bool), RespValue> {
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

    if when <= clock::now_unix_ms() && !db.is_loading() && !crate::storage::pause::import_mode() {
        db.delete_as_expired(&key);
    } else {
        db.set_expire(&key, clock::unix_ms_to_instant(when));
        db.notify(notify::GENERIC, "expire", &key);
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
    if ctx.db().exists(&key) && ctx.db().persist(&key) {
        ctx.notify(notify::GENERIC, "persist", &key);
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
    let db = ctx.db();
    if from == to {
        // Renaming a key to itself changes nothing.
        return if db.exists(&from) {
            RespValue::ok()
        } else {
            RespValue::error("ERR no such key")
        };
    }
    if db.rename(&from, to.clone()) {
        db.notify(notify::GENERIC, "rename_from", &from);
        db.notify(notify::GENERIC, "rename_to", &to);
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
    db.rename(&from, to.clone());
    db.notify(notify::GENERIC, "rename_from", &from);
    db.notify(notify::GENERIC, "rename_to", &to);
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

/// Whether an LFU eviction policy is configured (OBJECT FREQ/IDLETIME).
fn lfu_policy() -> bool {
    crate::runtime_config::get()
        .maxmemory_policy_name()
        .ends_with("-lfu")
}

pub fn cmd_object(ctx: &mut CommandContext) -> RespValue {
    if ctx.args.len() < 2 {
        return RespValue::wrong_arity("object");
    }
    let subcmd = String::from_utf8_lossy(&ctx.args[1]).to_uppercase();
    match subcmd.as_str() {
        "HELP" if ctx.args.len() == 2 => super::parse::help_reply(
            "OBJECT",
            &[
                "ENCODING <key>",
                "    Return the kind of internal representation used in order to store the value",
                "    associated with a <key>.",
                "FREQ <key>",
                "    Return the access frequency index of the <key>. The returned integer is",
                "    proportional to the logarithm of the recent access frequency of the key.",
                "IDLETIME <key>",
                "    Return the idle time of the <key>, that is the approximated number of",
                "    seconds elapsed since the last access to the key.",
                "REFCOUNT <key>",
                "    Return the number of references of the value associated with the specified",
                "    <key>.",
            ],
        ),
        "ENCODING" => {
            if ctx.args.len() < 3 {
                return RespValue::wrong_arity("object|encoding");
            }
            let key = ctx.args[2].clone();
            let db = ctx.db();
            let raw = db.is_raw_string(&key);
            match db.get_no_touch(&key) {
                Some(obj) => RespValue::bulk_string(Bytes::from(obj.encoding_name(raw))),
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
            let db = ctx.db();
            if !db.exists(&key) {
                return RespValue::Null;
            }
            if lfu_policy() {
                return RespValue::error(
                    "ERR An LFU maxmemory policy is selected, idle time not tracked. Please \
                     note that when switching between policies at runtime LRU and LFU data will \
                     take some time to adjust.",
                );
            }
            RespValue::integer((db.idle_ms(&key).unwrap_or(0) / 1000) as i64)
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
            if !lfu_policy() {
                return RespValue::error(
                    "ERR An LFU maxmemory policy is not selected, access frequency not tracked. \
                     Please note that when switching between policies at runtime LRU and LFU \
                     data will take some time to adjust.",
                );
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
    let src_db = ctx.db_index;
    let mut dst_db = src_db;

    let mut i = 3;
    while i < ctx.args.len() {
        let opt = &ctx.args[i];
        if opt.eq_ignore_ascii_case(b"REPLACE") {
            replace = true;
        } else if opt.eq_ignore_ascii_case(b"DB") && i + 1 < ctx.args.len() {
            let id = match super::parse::int(&ctx.args[i + 1]) {
                Some(v) if i32::try_from(v).is_ok() => v,
                _ => return RespValue::error("ERR value is not an integer or out of range"),
            };
            if id < 0 || id as usize >= ctx.store.db_count() {
                return RespValue::error("ERR DB index is out of range");
            }
            dst_db = id as usize;
            i += 1;
        } else {
            return RespValue::error("ERR syntax error");
        }
        i += 1;
    }

    if src_db == dst_db && from == to {
        return RespValue::error("ERR source and destination objects are the same");
    }

    if src_db == dst_db {
        let db = ctx.db();
        let copied = db.copy_key(&from, to.clone(), replace);
        if copied {
            db.notify(notify::GENERIC, "copy_to", &to);
        }
        return RespValue::integer(copied as i64);
    }

    let src = ctx.store.db_mut(src_db);
    let Some(value) = src.get(&from).cloned() else {
        return RespValue::integer(0);
    };
    let expire = src.get_expire(&from);
    let raw = src.is_raw_string(&from);

    let dst = ctx.store.db_mut(dst_db);
    if dst.exists(&to) {
        if !replace {
            return RespValue::integer(0);
        }
        dst.remove(&to);
    }
    dst.set(to.clone(), value);
    if let Some(when) = expire {
        dst.set_expire(&to, when);
    }
    if raw {
        dst.mark_raw_string(&to);
    }
    dst.notify(notify::GENERIC, "copy_to", &to);
    RespValue::integer(1)
}

pub fn cmd_touch(ctx: &mut CommandContext) -> RespValue {
    let mut count = 0i64;
    let keys: Vec<Bytes> = ctx.args[1..].to_vec();
    for key in &keys {
        if ctx.db().get(key).is_some() {
            count += 1;
        }
    }
    RespValue::integer(count)
}

/// MOVE key db - move a key to another database
pub fn cmd_move(ctx: &mut CommandContext) -> RespValue {
    let key = ctx.args[1].clone();
    // MOVE key db [REPLACE]: REPLACE overwrites an existing destination key.
    let replace = match ctx.args.len() {
        3 => false,
        4 if ctx.args[3].eq_ignore_ascii_case(b"REPLACE") => true,
        _ => return RespValue::error("ERR syntax error"),
    };
    let target_db = match super::parse::int(&ctx.args[2]) {
        Some(v) if (i32::MIN as i64..=i32::MAX as i64).contains(&v) => v,
        _ => return RespValue::error("ERR value is not an integer or out of range"),
    };
    if target_db < 0 || target_db as usize >= ctx.store.db_count() {
        return RespValue::error("ERR DB index is out of range");
    }
    let target_db = target_db as usize;

    if target_db == ctx.db_index {
        return RespValue::error("ERR source and destination objects are the same");
    }

    if !ctx.db().exists(&key) || (ctx.store.db_mut(target_db).exists(&key) && !replace) {
        return RespValue::integer(0);
    }
    // Capture the expiry before removing from source
    let src_db = ctx.store.db_mut(ctx.db_index);
    let expiry = src_db.get_expire(&key);
    let Some(obj) = src_db.remove(&key) else {
        return RespValue::integer(0);
    };

    let dst_db = ctx.store.db_mut(target_db);
    dst_db.set(key.clone(), obj);
    // Transfer the expiry to the destination db
    if let Some(exp) = expiry {
        dst_db.set_expire(&key, exp);
    }
    ctx.notify(notify::GENERIC, "move_from", &key);
    ctx.store
        .db_mut(target_db)
        .notify(notify::GENERIC, "move_to", &key);
    RespValue::integer(1)
}

/// DUMP key — serialize the value at `key` into a Redis-compatible DUMP
/// payload (RDB version 11, see `persistence::dump`).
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

    // Same check order as Redis: key existence, then TTL, then payload.
    if !replace && ctx.db().exists(&key) {
        return RespValue::error("BUSYKEY Target key name already exists.");
    }

    let ttl = match super::parse::int(&ctx.args[2]) {
        Some(v) => v,
        None => return RespValue::error("ERR value is not an integer or out of range"),
    };
    if ttl < 0 {
        return RespValue::error("ERR Invalid TTL value, must be >= 0");
    }
    if !absttl && ttl > i64::MAX - clock::now_unix_ms() {
        return RespValue::error("ERR invalid expire time in 'restore' command");
    }

    let value = match crate::persistence::dump::deserialize(&ctx.args[3]) {
        Ok(v) => v,
        Err(e) => return RespValue::error(e.message()),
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
            if ctx.db().remove(&key).is_some() {
                ctx.notify(notify::GENERIC, "del", &key);
            }
            return RespValue::ok();
        }
        Some(Instant::now() + Duration::from_millis(remaining_ms as u64))
    };

    let db = ctx.db();
    // REPLACE deletes the old key: the restored one is a new key.
    db.remove(&key);
    db.set(key.clone(), value);
    if let Some(when) = expire_at {
        db.set_expire(&key, when);
    }
    if let Some(secs) = idletime {
        db.set_idle_secs(&key, secs as u64);
    }
    if let Some(f) = freq {
        db.set_lfu(&key, f);
    }
    db.notify(notify::GENERIC, "restore", &key);
    RespValue::ok()
}
