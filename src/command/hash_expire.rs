//! Hash field expiration commands (Valkey 9): HSETEX, HGETEX, HGETDEL,
//! HEXPIRE / HPEXPIRE / HEXPIREAT / HPEXPIREAT, HPERSIST and HTTL / HPTTL /
//! HEXPIRETIME / HPEXPIRETIME.

use super::ext_args::{self as ext, ExtCmd};
use super::hash::{after_hash_write, field_now};
use super::registry::CommandContext;
use crate::notification as notify;
use crate::protocol::RespValue;
use crate::storage::hash_ttl::{ExpireCond, FIELD_EXPIRED_NOW, FIELD_NOT_EXIST, FIELD_UPDATED};
use crate::storage::{HashValue, RedisObject, clock};
use bytes::Bytes;

fn numfields_error() -> RespValue {
    RespValue::error(
        "ERR numfields should be greater than 0 and match the provided number of fields",
    )
}

fn not_integer() -> RespValue {
    RespValue::error("ERR value is not an integer or out of range")
}

/// Index of the first `FIELDS` token in `args[from..len-1]`.
fn find_fields(args: &[Bytes], from: usize) -> Option<usize> {
    (from..args.len().saturating_sub(1)).find(|&i| args[i].eq_ignore_ascii_case(b"FIELDS"))
}

/// Valkey's convertExpireArgumentToUnixTime: `arg` in seconds or ms,
/// relative to `base` (0 for absolute times).
fn expire_time(arg: &Bytes, base: i64, seconds: bool, cmd: &str) -> Result<i64, RespValue> {
    let invalid = || RespValue::error(format!("ERR invalid expire time in '{cmd}' command"));
    let mut when = super::parse::int(arg).ok_or_else(not_integer)?;
    if when < 0 {
        return Err(invalid());
    }
    if seconds {
        when = when.checked_mul(1000).ok_or_else(invalid)?;
    }
    when.checked_add(base).ok_or_else(invalid)
}

/// Valkey's checkAlreadyExpired.
fn already_expired(ctx: &mut CommandContext, when: i64) -> bool {
    !ctx.db().is_loading() && !crate::storage::pause::import_mode() && when <= clock::now_unix_ms()
}

/// The hash at `key` for a write: Ok(None) if missing.
fn lookup_hash(ctx: &mut CommandContext, key: &Bytes) -> Result<bool, RespValue> {
    match ctx.db().get(key) {
        Some(RedisObject::Hash(_)) => Ok(true),
        Some(_) => Err(RespValue::wrong_type()),
        None => Ok(false),
    }
}

fn hash_mut<'a>(ctx: &'a mut CommandContext, key: &Bytes) -> Option<&'a mut HashValue> {
    match ctx.db().peek_mut(key) {
        Some(RedisObject::Hash(h)) => Some(h),
        _ => None,
    }
}

/// After fields were changed: bump the key, count the changes, and delete
/// the key (emitting `del`) if the hash is now empty.
fn finish_change(ctx: &mut CommandContext, key: &Bytes, changes: u64) {
    let db = ctx.db();
    db.mark_modified(key);
    db.record_changes(changes);
    if matches!(db.peek(key), Some(RedisObject::Hash(h)) if h.is_empty()) {
        db.remove(key);
        db.notify(notify::GENERIC, "del", key);
    }
}

/// HSETEX key [NX | XX] [FNX | FXX] [EX s | PX ms | EXAT ts | PXAT ms-ts |
///     KEEPTTL] FIELDS numfields field value [field value ...]
pub fn cmd_hsetex(ctx: &mut CommandContext) -> RespValue {
    let mut num_fields = 0i64;
    let mut fields_index = ctx.args.len();
    let mut opts = ext::ExtArgs::default();
    if let Some(fi) = find_fields(&ctx.args, 2) {
        opts = match ext::parse(&ctx.args, 2, fi, ExtCmd::HSet) {
            Ok(o) => o,
            Err(e) => return e,
        };
        num_fields = match super::parse::int(&ctx.args[fi + 1]) {
            Some(n) => n,
            None => return not_integer(),
        };
        fields_index = fi + 2;
    }
    if num_fields <= 0
        || num_fields > i64::MAX / 2
        || (num_fields * 2) as usize != ctx.args.len() - fields_index
    {
        return numfields_error();
    }

    let key = ctx.args[1].clone();
    let exists = match lookup_hash(ctx, &key) {
        Ok(e) => e,
        Err(e) => return e,
    };
    if (opts.has(ext::NX) && exists) || (opts.has(ext::XX) && !exists) {
        return RespValue::integer(0);
    }
    let keep_ttl = opts.has(ext::KEEPTTL);
    let mut when = None;
    let mut set_expired = false;
    if !keep_ttl && let Some(arg) = &opts.expire {
        let base = if opts.has(ext::EXAT | ext::PXAT) {
            0
        } else {
            clock::now_unix_ms()
        };
        let t = match expire_time(arg, base, opts.has(ext::EX | ext::EXAT), "hsetex") {
            Ok(t) => t,
            Err(e) => return e,
        };
        set_expired = already_expired(ctx, t);
        when = Some(t);
    }

    if opts.has(ext::FNX | ext::FXX) {
        let args = &ctx.args;
        match ctx.store.db_mut(ctx.db_index).peek(&key) {
            Some(RedisObject::Hash(h)) => {
                for f in args[fields_index..].iter().step_by(2) {
                    let live = h.contains_live(f);
                    if (opts.has(ext::FNX) && live) || (opts.has(ext::FXX) && !live) {
                        return RespValue::integer(0);
                    }
                }
            }
            _ if opts.has(ext::FXX) => return RespValue::integer(0),
            _ => {}
        }
    }

    let now = field_now(ctx.db());
    if !exists {
        ctx.db()
            .get_or_insert_with(&key, || RedisObject::Hash(HashValue::new()));
    }
    let args = std::mem::take(&mut ctx.args);
    let Some(hash) = hash_mut(ctx, &key) else {
        ctx.args = args;
        return RespValue::integer(0);
    };
    let was_volatile = hash.has_volatile();
    let mut changes = 0u64;
    let mut expired_overwritten = 0u64;
    let mut reaped = 0u64;
    for pair in args[fields_index..].chunks(2) {
        if set_expired {
            if hash.remove(&pair[0]).is_some() {
                changes += 1;
            }
            // Counted like an active expiration, whether or not it existed.
            reaped += 1;
        } else {
            let out = hash.set_field(pair[0].clone(), pair[1].clone(), when, keep_ttl, now);
            changes += 1;
            expired_overwritten += u64::from(out.expired_overwritten);
        }
    }
    let has_expire_opt = opts.expire.is_some();
    ctx.args = args;
    ctx.db().count_expired_fields(reaped);
    if changes > 0 {
        after_hash_write(ctx, &key, was_volatile, expired_overwritten);
    }
    ctx.notify(notify::HASH, "hset", &key);
    if has_expire_opt {
        ctx.notify(notify::HASH, "hexpire", &key);
    }
    if set_expired {
        ctx.notify(notify::HASH, "hexpired", &key);
    }
    finish_change(ctx, &key, changes);
    RespValue::integer(1)
}

/// HGETEX key [EX s | PX ms | EXAT ts | PXAT ms-ts | PERSIST]
///     FIELDS numfields field [field ...]
pub fn cmd_hgetex(ctx: &mut CommandContext) -> RespValue {
    let mut num_fields = -1i64;
    let mut fields_index = ctx.args.len();
    let mut opts = ext::ExtArgs::default();
    if let Some(fi) = find_fields(&ctx.args, 2) {
        opts = match ext::parse(&ctx.args, 2, fi, ExtCmd::HGet) {
            Ok(o) => o,
            Err(e) => return e,
        };
        num_fields = match super::parse::int(&ctx.args[fi + 1]) {
            Some(n) => n,
            None => return not_integer(),
        };
        fields_index = fi + 2;
    }
    if num_fields <= 0 || num_fields as usize != ctx.args.len() - fields_index {
        return numfields_error();
    }

    let key = ctx.args[1].clone();
    let exists = match lookup_hash(ctx, &key) {
        Ok(e) => e,
        Err(e) => return e,
    };
    let persist = opts.has(ext::PERSIST);
    let (mut when, mut set_expired) = (None, false);
    if !persist && let Some(arg) = &opts.expire {
        let base = if opts.has(ext::EXAT | ext::PXAT) {
            0
        } else {
            clock::now_unix_ms()
        };
        let t = match expire_time(arg, base, opts.has(ext::EX | ext::EXAT), "hgetex") {
            Ok(t) => t,
            Err(e) => return e,
        };
        set_expired = already_expired(ctx, t);
        if !set_expired {
            when = Some(t);
        }
    }

    let now = field_now(ctx.db());
    let args = std::mem::take(&mut ctx.args);
    let fields = &args[fields_index..];
    let mut reply = Vec::with_capacity(fields.len());
    let mut changes = 0u64;
    let mut was_volatile = false;
    match hash_mut(ctx, &key) {
        Some(hash) => {
            was_volatile = hash.has_volatile();
            for f in fields {
                reply.push(match hash.get_live(f) {
                    Some(v) => RespValue::bulk_string(v.clone()),
                    None => RespValue::Null,
                });
                let changed = if set_expired {
                    hash.delete_live(f)
                } else if let Some(t) = when {
                    hash.set_field_expire(f, t, ExpireCond::default(), now) == FIELD_UPDATED
                } else if persist {
                    hash.persist_field(f) == FIELD_UPDATED
                } else {
                    false
                };
                changes += u64::from(changed);
            }
        }
        None => reply.extend(fields.iter().map(|_| RespValue::Null)),
    }
    ctx.args = args;
    if exists && changes > 0 {
        if set_expired {
            ctx.db().count_expired_fields(changes);
        }
        after_hash_write(ctx, &key, was_volatile, 0);
        let event = if set_expired {
            "hexpired"
        } else if when.is_some() {
            "hexpire"
        } else {
            "hpersist"
        };
        ctx.notify(notify::HASH, event, &key);
        finish_change(ctx, &key, changes);
    }
    RespValue::array(reply)
}

/// HGETDEL key FIELDS numfields field [field ...]
pub fn cmd_hgetdel(ctx: &mut CommandContext) -> RespValue {
    if !ctx.args[2].eq_ignore_ascii_case(b"FIELDS") {
        return RespValue::error("ERR syntax error");
    }
    let num_fields = match super::parse::int(&ctx.args[3]) {
        Some(n) => n,
        None => return not_integer(),
    };
    if num_fields <= 0 || num_fields as usize != ctx.args.len() - 4 {
        return numfields_error();
    }
    let key = ctx.args[1].clone();
    let exists = match lookup_hash(ctx, &key) {
        Ok(e) => e,
        Err(e) => return e,
    };
    let args = std::mem::take(&mut ctx.args);
    let mut reply = Vec::with_capacity(args.len() - 4);
    let mut deleted = 0u64;
    let mut was_volatile = false;
    let mut emptied = false;
    if let Some(hash) = hash_mut(ctx, &key) {
        was_volatile = hash.has_volatile();
        for f in &args[4..] {
            if emptied {
                reply.push(RespValue::Null);
                continue;
            }
            reply.push(match hash.get_live(f) {
                Some(v) => RespValue::bulk_string(v.clone()),
                None => RespValue::Null,
            });
            if hash.delete_live(f) {
                deleted += 1;
                emptied = hash.is_empty();
            }
        }
    } else {
        reply.extend(args[4..].iter().map(|_| RespValue::Null));
    }
    ctx.args = args;
    if exists && deleted > 0 {
        after_hash_write(ctx, &key, was_volatile, 0);
        ctx.notify(notify::HASH, "hdel", &key);
        finish_change(ctx, &key, deleted);
    }
    RespValue::array(reply)
}

/// HEXPIRE family: `seconds` for HEXPIRE/HEXPIREAT, `relative` for
/// HEXPIRE/HPEXPIRE.
fn hexpire_generic(
    ctx: &mut CommandContext,
    cmd: &str,
    seconds: bool,
    relative: bool,
) -> RespValue {
    let mut num_fields = 0i64;
    let mut fields_index = ctx.args.len();
    let mut cond = ExpireCond::default();
    if let Some(fi) = find_fields(&ctx.args, 3) {
        match super::keys::parse_expire_flags(&ctx.args[..fi], 3) {
            Ok((nx, xx, gt, lt)) => cond = ExpireCond { nx, xx, gt, lt },
            Err(e) => return e,
        }
        num_fields = match super::parse::int(&ctx.args[fi + 1]) {
            Some(n) => n,
            None => return not_integer(),
        };
        fields_index = fi + 2;
    }
    if num_fields <= 0 || num_fields as usize != ctx.args.len() - fields_index {
        return numfields_error();
    }
    let base = if relative { clock::now_unix_ms() } else { 0 };
    let when = match expire_time(&ctx.args[2], base, seconds, cmd) {
        Ok(t) => t,
        Err(e) => return e,
    };
    let key = ctx.args[1].clone();
    let exists = match lookup_hash(ctx, &key) {
        Ok(e) => e,
        Err(e) => return e,
    };
    let now = field_now(ctx.db());
    let args = std::mem::take(&mut ctx.args);
    let fields = &args[fields_index..];
    let mut reply = Vec::with_capacity(fields.len());
    let (mut expired, mut updated) = (0u64, 0u64);
    let mut was_volatile = false;
    match hash_mut(ctx, &key) {
        Some(hash) => {
            was_volatile = hash.has_volatile();
            for f in fields {
                let r = if hash.is_empty() {
                    FIELD_NOT_EXIST
                } else {
                    hash.set_field_expire(f, when, cond, now)
                };
                match r {
                    FIELD_UPDATED => updated += 1,
                    FIELD_EXPIRED_NOW => expired += 1,
                    _ => {}
                }
                reply.push(RespValue::integer(r));
            }
        }
        None => reply.extend(fields.iter().map(|_| RespValue::integer(FIELD_NOT_EXIST))),
    }
    ctx.args = args;
    if exists && expired + updated > 0 {
        ctx.db().count_expired_fields(expired);
        after_hash_write(ctx, &key, was_volatile, 0);
        let event = if expired > 0 { "hexpired" } else { "hexpire" };
        ctx.notify(notify::HASH, event, &key);
        finish_change(ctx, &key, expired + updated);
    }
    RespValue::array(reply)
}

pub fn cmd_hexpire(ctx: &mut CommandContext) -> RespValue {
    hexpire_generic(ctx, "hexpire", true, true)
}

pub fn cmd_hpexpire(ctx: &mut CommandContext) -> RespValue {
    hexpire_generic(ctx, "hpexpire", false, true)
}

pub fn cmd_hexpireat(ctx: &mut CommandContext) -> RespValue {
    hexpire_generic(ctx, "hexpireat", true, false)
}

pub fn cmd_hpexpireat(ctx: &mut CommandContext) -> RespValue {
    hexpire_generic(ctx, "hpexpireat", false, false)
}

/// `FIELDS numfields field...` at args[2..] for HPERSIST and the HTTL
/// family; `mismatch` is the error for a count that doesn't match.
fn fixed_fields(args: &[Bytes], mismatch: fn() -> RespValue) -> Result<(), RespValue> {
    if !args[2].eq_ignore_ascii_case(b"FIELDS") {
        return Err(RespValue::error("ERR syntax error"));
    }
    let n = super::parse::int(&args[3]).ok_or_else(not_integer)?;
    if n <= 0 || n as usize != args.len() - 4 {
        return Err(mismatch());
    }
    Ok(())
}

/// HPERSIST key FIELDS numfields field [field ...]
pub fn cmd_hpersist(ctx: &mut CommandContext) -> RespValue {
    if let Err(e) = fixed_fields(&ctx.args, numfields_error) {
        return e;
    }
    let key = ctx.args[1].clone();
    let exists = match lookup_hash(ctx, &key) {
        Ok(e) => e,
        Err(e) => return e,
    };
    let args = std::mem::take(&mut ctx.args);
    let mut reply = Vec::with_capacity(args.len() - 4);
    let mut changes = 0u64;
    let mut was_volatile = false;
    match hash_mut(ctx, &key) {
        Some(hash) => {
            was_volatile = hash.has_volatile();
            for f in &args[4..] {
                let r = hash.persist_field(f);
                changes += u64::from(r == FIELD_UPDATED);
                reply.push(RespValue::integer(r));
            }
        }
        None => reply.extend(
            args[4..]
                .iter()
                .map(|_| RespValue::integer(FIELD_NOT_EXIST)),
        ),
    }
    ctx.args = args;
    if exists && changes > 0 {
        after_hash_write(ctx, &key, was_volatile, 0);
        ctx.notify(notify::HASH, "hpersist", &key);
        finish_change(ctx, &key, changes);
    }
    RespValue::array(reply)
}

/// HTTL family: remaining time (`relative`) or absolute expiry, in seconds
/// or milliseconds; -1 without expiry, -2 for a missing field or key.
fn httl_generic(ctx: &mut CommandContext, relative: bool, seconds: bool) -> RespValue {
    if let Err(e) = fixed_fields(&ctx.args, || RespValue::error("ERR syntax error")) {
        return e;
    }
    let key = ctx.args[1].clone();
    let base = if relative { clock::now_unix_ms() } else { 0 };
    let db = ctx.store.db_mut(ctx.db_index);
    let fields = &ctx.args[4..];
    let hash = match db.get(&key) {
        Some(RedisObject::Hash(h)) => Some(h),
        Some(_) => return RespValue::wrong_type(),
        None => None,
    };
    RespValue::array(
        fields
            .iter()
            .map(|f| {
                let Some(h) = hash.filter(|h| h.contains_live(f)) else {
                    return RespValue::integer(FIELD_NOT_EXIST);
                };
                match h.field_expiry(f) {
                    None => RespValue::integer(-1),
                    Some(at) => {
                        let r = (at - base).max(0);
                        RespValue::integer(if seconds { (r + 500) / 1000 } else { r })
                    }
                }
            })
            .collect(),
    )
}

pub fn cmd_httl(ctx: &mut CommandContext) -> RespValue {
    httl_generic(ctx, true, true)
}

pub fn cmd_hpttl(ctx: &mut CommandContext) -> RespValue {
    httl_generic(ctx, true, false)
}

pub fn cmd_hexpiretime(ctx: &mut CommandContext) -> RespValue {
    httl_generic(ctx, false, true)
}

pub fn cmd_hpexpiretime(ctx: &mut CommandContext) -> RespValue {
    httl_generic(ctx, false, false)
}
