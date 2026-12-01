use super::registry::CommandContext;
use crate::notification as notify;
use crate::protocol::RespValue;
use crate::storage::{Database, HashValue, RedisObject};
use bytes::Bytes;

/// Upper bound on the magnitude of a negative HRANDFIELD `count` (the
/// with-duplicates form), preventing an unbounded allocation.
const MAX_RAND_COUNT: u64 = 1_000_000;

/// The time hash writes compare field expiries against: never expired
/// while loading the AOF or in import mode (Valkey ignores expiry then).
pub(super) fn field_now(db: &Database) -> i64 {
    if db.is_loading() || crate::storage::pause::import_mode() {
        i64::MIN
    } else {
        crate::storage::clock::now_unix_ms()
    }
}

fn ensure_hash<'a>(
    ctx: &'a mut CommandContext,
    key: &Bytes,
) -> Result<&'a mut HashValue, RespValue> {
    match ctx
        .db()
        .get_or_insert_with(key, || RedisObject::Hash(HashValue::new()))
    {
        RedisObject::Hash(h) => Ok(h),
        _ => Err(RespValue::wrong_type()),
    }
}

/// Delete `key` if it holds an empty hash. Returns true if it was deleted.
fn cleanup_empty_hash(ctx: &mut CommandContext, key: &Bytes) -> bool {
    let db = ctx.db();
    if let Some(RedisObject::Hash(h)) = db.peek(key)
        && h.is_empty()
    {
        db.remove(key);
        return true;
    }
    false
}

/// After a write: keep the volatile-key index in step with the hash, and
/// account for expired fields that the write overwrote.
pub(super) fn after_hash_write(
    ctx: &mut CommandContext,
    key: &Bytes,
    was_volatile: bool,
    expired_overwritten: u64,
) {
    let db = ctx.db();
    let volatile = matches!(db.peek(key), Some(RedisObject::Hash(h)) if h.has_volatile());
    if volatile != was_volatile {
        db.set_volatile(key, volatile);
    }
    if expired_overwritten > 0 {
        db.count_expired_fields(expired_overwritten);
        db.notify(notify::HASH, "hexpired", key);
    }
}

pub fn cmd_hset(ctx: &mut CommandContext) -> RespValue {
    hset_generic(ctx, "hset")
}

/// HMSET: HSET that replies OK.
pub fn cmd_hmset(ctx: &mut CommandContext) -> RespValue {
    match hset_generic(ctx, "hmset") {
        RespValue::Integer(_) => RespValue::ok(),
        other => other,
    }
}

fn hset_generic(ctx: &mut CommandContext, name: &str) -> RespValue {
    let key = ctx.args[1].clone();
    if !(ctx.args.len() - 2).is_multiple_of(2) {
        return RespValue::wrong_arity(name);
    }
    let now = field_now(ctx.db());
    let args = std::mem::take(&mut ctx.args);
    let hash = match ensure_hash(ctx, &key) {
        Ok(h) => h,
        Err(e) => {
            ctx.args = args;
            return e;
        }
    };
    let was_volatile = hash.has_volatile();
    let mut added = 0i64;
    let mut expired = 0u64;
    for chunk in args[2..].chunks(2) {
        let out = hash.set_field(chunk[0].clone(), chunk[1].clone(), None, false, now);
        if !out.updated {
            added += 1;
        }
        expired += u64::from(out.expired_overwritten);
    }
    let pairs = (args.len() - 2) / 2;
    ctx.args = args;
    // Valkey counts every field written.
    ctx.db().record_changes(pairs as u64);
    after_hash_write(ctx, &key, was_volatile, expired);
    ctx.notify(notify::HASH, "hset", &key);
    RespValue::integer(added)
}

pub fn cmd_hsetnx(ctx: &mut CommandContext) -> RespValue {
    let key = ctx.args[1].clone();
    let field = ctx.args[2].clone();
    let value = ctx.args[3].clone();
    let now = field_now(ctx.db());

    let hash = match ensure_hash(ctx, &key) {
        Ok(h) => h,
        Err(e) => return e,
    };

    // Valkey checks the argument lengths for conversion before the lookup.
    hash.note_elem_len(field.len().max(value.len()));
    if hash.contains_live(&field) {
        return RespValue::integer(0);
    }
    let was_volatile = hash.has_volatile();
    let out = hash.set_field(field, value, None, false, now);
    after_hash_write(ctx, &key, was_volatile, u64::from(out.expired_overwritten));
    ctx.notify(notify::HASH, "hset", &key);
    RespValue::integer(1)
}

pub fn cmd_hget(ctx: &mut CommandContext) -> RespValue {
    let key = ctx.args[1].clone();
    let field = ctx.args[2].clone();
    let db = ctx.db();
    match db.get(&key) {
        Some(RedisObject::Hash(h)) => match h.get_live(&field) {
            Some(v) => RespValue::bulk_string(v.clone()),
            None => RespValue::Null,
        },
        Some(_) => RespValue::wrong_type(),
        None => RespValue::Null,
    }
}

pub fn cmd_hmget(ctx: &mut CommandContext) -> RespValue {
    let key = ctx.args[1].clone();
    let db = ctx.store.db_mut(ctx.db_index);
    let fields = &ctx.args[2..];
    match db.get(&key) {
        Some(RedisObject::Hash(h)) => RespValue::array(
            fields
                .iter()
                .map(|f| match h.get_live(f) {
                    Some(v) => RespValue::bulk_string(v.clone()),
                    None => RespValue::Null,
                })
                .collect(),
        ),
        Some(_) => RespValue::wrong_type(),
        None => RespValue::array(fields.iter().map(|_| RespValue::Null).collect()),
    }
}

pub fn cmd_hdel(ctx: &mut CommandContext) -> RespValue {
    let key = ctx.args[1].clone();
    let db = ctx.store.db_mut(ctx.db_index);
    let fields = &ctx.args[2..];
    let (removed, was_volatile) = match db.get_mut(&key) {
        Some(RedisObject::Hash(h)) => {
            let was_volatile = h.has_volatile();
            let mut removed = 0i64;
            for f in fields {
                // An expired field is left to the expiry cycle.
                if h.delete_live(f) {
                    removed += 1;
                }
            }
            (removed, was_volatile)
        }
        Some(_) => return RespValue::wrong_type(),
        None => return RespValue::integer(0),
    };
    ctx.db().record_changes(removed as u64);
    if removed > 0 {
        after_hash_write(ctx, &key, was_volatile, 0);
        ctx.notify(notify::HASH, "hdel", &key);
    }
    if cleanup_empty_hash(ctx, &key) {
        ctx.notify(notify::GENERIC, "del", &key);
    }
    RespValue::integer(removed)
}

pub fn cmd_hexists(ctx: &mut CommandContext) -> RespValue {
    let key = ctx.args[1].clone();
    let field = ctx.args[2].clone();
    let db = ctx.db();
    match db.get(&key) {
        Some(RedisObject::Hash(h)) => RespValue::integer(i64::from(h.contains_live(&field))),
        Some(_) => RespValue::wrong_type(),
        None => RespValue::integer(0),
    }
}

/// HLEN counts expired fields that have not been reclaimed yet, as Valkey.
pub fn cmd_hlen(ctx: &mut CommandContext) -> RespValue {
    let key = ctx.args[1].clone();
    let db = ctx.db();
    match db.get(&key) {
        Some(RedisObject::Hash(h)) => RespValue::integer(h.len() as i64),
        Some(_) => RespValue::wrong_type(),
        None => RespValue::integer(0),
    }
}

/// HKEYS / HVALS / HGETALL.
fn hgetall_generic(ctx: &mut CommandContext, keys: bool, values: bool) -> RespValue {
    let key = ctx.args[1].clone();
    let db = ctx.db();
    match db.get(&key) {
        Some(RedisObject::Hash(h)) => {
            let per = usize::from(keys) + usize::from(values);
            let mut items = Vec::with_capacity(h.len() * per);
            for (k, v) in h.live_iter() {
                if keys {
                    items.push(RespValue::bulk_string(k.clone()));
                }
                if values {
                    items.push(RespValue::bulk_string(v.clone()));
                }
            }
            RespValue::array(items)
        }
        Some(_) => RespValue::wrong_type(),
        None => RespValue::array(vec![]),
    }
}

pub fn cmd_hkeys(ctx: &mut CommandContext) -> RespValue {
    hgetall_generic(ctx, true, false)
}

pub fn cmd_hvals(ctx: &mut CommandContext) -> RespValue {
    hgetall_generic(ctx, false, true)
}

pub fn cmd_hgetall(ctx: &mut CommandContext) -> RespValue {
    hgetall_generic(ctx, true, true)
}

/// Write the result of HINCRBY / HINCRBYFLOAT: a live field keeps its
/// expiry; an expired one is replaced by a persistent field.
fn store_incr(
    ctx: &mut CommandContext,
    key: &Bytes,
    field: Bytes,
    value: Bytes,
    event: &'static str,
) {
    let now = field_now(ctx.db());
    let Some(RedisObject::Hash(hash)) = ctx.db().peek_mut(key) else {
        return;
    };
    let was_volatile = hash.has_volatile();
    let out = hash.set_field(field, value, None, true, now);
    after_hash_write(ctx, key, was_volatile, u64::from(out.expired_overwritten));
    ctx.notify(notify::HASH, event, key);
}

pub fn cmd_hincrby(ctx: &mut CommandContext) -> RespValue {
    let key = ctx.args[1].clone();
    let field = ctx.args[2].clone();
    let delta = match super::parse::int(&ctx.args[3]) {
        Some(v) => v,
        None => return RespValue::error("ERR value is not an integer or out of range"),
    };

    let hash = match ensure_hash(ctx, &key) {
        Ok(h) => h,
        Err(e) => return e,
    };

    let current: i64 = match hash.get_live(&field) {
        Some(v) => match std::str::from_utf8(v).ok().and_then(|s| s.parse().ok()) {
            Some(n) => n,
            None => return RespValue::error("ERR hash value is not an integer"),
        },
        None => 0,
    };

    let new_val = match current.checked_add(delta) {
        Some(v) => v,
        None => {
            cleanup_empty_hash(ctx, &key);
            return RespValue::error("ERR increment or decrement would overflow");
        }
    };

    store_incr(
        ctx,
        &key,
        field,
        Bytes::from(new_val.to_string()),
        "hincrby",
    );
    RespValue::integer(new_val)
}

pub fn cmd_hincrbyfloat(ctx: &mut CommandContext) -> RespValue {
    let key = ctx.args[1].clone();
    let field = ctx.args[2].clone();
    let delta = match super::parse::long_double(&ctx.args[3]) {
        Some(v) if v.is_finite() => v,
        Some(_) => return RespValue::error("ERR value is NaN or Infinity"),
        None => return RespValue::error("ERR value is not a valid float"),
    };

    let hash = match ensure_hash(ctx, &key) {
        Ok(h) => h,
        Err(e) => return e,
    };

    let current: f64 = match hash.get_live(&field) {
        Some(v) => match super::parse::long_double(v) {
            Some(n) => n,
            None => return RespValue::error("ERR hash value is not a float"),
        },
        None => 0.0,
    };

    let new_val = current + delta;
    if new_val.is_infinite() || new_val.is_nan() {
        cleanup_empty_hash(ctx, &key);
        return RespValue::error("ERR increment would produce NaN or Infinity");
    }

    let s = Bytes::from(super::parse::format_human_float(new_val));
    store_incr(ctx, &key, field, s.clone(), "hincrbyfloat");
    RespValue::bulk_string(s)
}

pub fn cmd_hstrlen(ctx: &mut CommandContext) -> RespValue {
    let key = ctx.args[1].clone();
    let field = ctx.args[2].clone();
    let db = ctx.db();
    match db.get(&key) {
        Some(RedisObject::Hash(h)) => match h.get_live(&field) {
            Some(v) => RespValue::integer(v.len() as i64),
            None => RespValue::integer(0),
        },
        Some(_) => RespValue::wrong_type(),
        None => RespValue::integer(0),
    }
}

pub fn cmd_hrandfield(ctx: &mut CommandContext) -> RespValue {
    let key = ctx.args[1].clone();
    let count = if ctx.args.len() > 2 {
        match super::parse::int(&ctx.args[2]) {
            Some(v) => Some(v),
            None => return RespValue::error("ERR value is not an integer or out of range"),
        }
    } else {
        None
    };

    let with_values =
        ctx.args.len() > 3 && String::from_utf8_lossy(&ctx.args[3]).to_uppercase() == "WITHVALUES";

    // Valkey's range checks: the count is within ±LONG_MAX, and within half
    // of that WITHVALUES (two replies per field).
    if count == Some(i64::MIN) {
        return RespValue::error(
            "ERR value is out of range, value must between -9223372036854775807 and 9223372036854775807",
        );
    }
    if with_values && count.is_some_and(|n| !(-(i64::MAX / 2)..=i64::MAX / 2).contains(&n)) {
        return RespValue::error("ERR value is out of range");
    }

    let empty = || {
        if count.is_some() {
            RespValue::array(vec![])
        } else {
            RespValue::Null
        }
    };
    let db = ctx.db();
    let hash = match db.get(&key) {
        Some(RedisObject::Hash(hash)) => hash,
        Some(_) => return RespValue::wrong_type(),
        None => return empty(),
    };
    let live = hash.live_len();
    if live == 0 {
        return empty();
    }

    use rand::seq::IteratorRandom;
    let mut rng = rand::rng();
    let push = |items: &mut Vec<RespValue>, k: &Bytes, v: &Bytes| {
        items.push(RespValue::bulk_string(k.clone()));
        if with_values {
            items.push(RespValue::bulk_string(v.clone()));
        }
    };

    match count {
        None => match hash.live_iter().choose(&mut rng) {
            Some((k, _)) => RespValue::bulk_string(k.clone()),
            None => RespValue::Null,
        },
        Some(n) if n >= 0 => {
            let n = (n as usize).min(live);
            let mut items = Vec::with_capacity(n * 2);
            for (k, v) in hash.live_iter().sample(&mut rng, n) {
                push(&mut items, k, v);
            }
            RespValue::array(items)
        }
        Some(n) => {
            // Negative count allows duplicates. Valkey streams such a reply
            // and stops when the client's output-buffer limit closes the
            // connection. A count past MAX_RAND_COUNT is produced only up to
            // that limit (the connection then closes the client the same
            // way); without a limit it is refused rather than built.
            let requested = n.unsigned_abs();
            let byte_cap = if requested <= MAX_RAND_COUNT {
                u64::MAX
            } else {
                let hard = crate::runtime_config::get()
                    .obuf_limit(crate::runtime_config::ClientClass::Normal)
                    .hard;
                if hard == 0 {
                    return RespValue::error("ERR count value is out of range");
                }
                hard
            };
            use rand::seq::IndexedRandom;
            let entries: Vec<(&Bytes, &Bytes)> = hash.live_iter().collect();
            let mut items = Vec::with_capacity(requested.min(MAX_RAND_COUNT) as usize * 2);
            // Serialized size of a bulk string: `$<len>\r\n<data>\r\n`.
            let bulk_len = |b: &Bytes| (b.len() + b.len().to_string().len() + 5) as u64;
            let mut bytes = 0u64;
            for _ in 0..requested {
                if let Some((k, v)) = entries.choose(&mut rng) {
                    push(&mut items, k, v);
                    bytes += bulk_len(k) + if with_values { bulk_len(v) } else { 0 };
                }
                if bytes > byte_cap {
                    break;
                }
            }
            RespValue::array(items)
        }
    }
}
