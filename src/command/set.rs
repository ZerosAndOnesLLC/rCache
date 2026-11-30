use super::registry::CommandContext;
use crate::notification as notify;
use crate::protocol::RespValue;
use crate::storage::{RedisObject, SetValue};
use bytes::Bytes;
use std::collections::HashSet;

/// Upper bound on the magnitude of a negative `count` for SRANDMEMBER /
/// ZRANDMEMBER / HRANDFIELD (the with-duplicates form), preventing an
/// attacker from forcing a multi-billion-element allocation.
const MAX_RAND_COUNT: u64 = 1_000_000;

fn get_set<'a>(
    ctx: &'a mut CommandContext,
    key: &Bytes,
) -> Result<Option<&'a SetValue>, RespValue> {
    match ctx.db().get(key) {
        Some(RedisObject::Set(s)) => Ok(Some(s)),
        Some(_) => Err(RespValue::wrong_type()),
        None => Ok(None),
    }
}

fn get_set_mut<'a>(
    ctx: &'a mut CommandContext,
    key: &Bytes,
) -> Result<Option<&'a mut SetValue>, RespValue> {
    match ctx.db().get_mut(key) {
        Some(RedisObject::Set(s)) => Ok(Some(s)),
        Some(_) => Err(RespValue::wrong_type()),
        None => Ok(None),
    }
}

fn ensure_set<'a>(ctx: &'a mut CommandContext, key: &Bytes) -> Result<&'a mut SetValue, RespValue> {
    match ctx
        .db()
        .get_or_insert_with(key, || RedisObject::Set(SetValue::new()))
    {
        RedisObject::Set(s) => Ok(s),
        _ => Err(RespValue::wrong_type()),
    }
}

/// Delete `key` if it holds an empty set, emitting `del`.
fn cleanup_empty_set(ctx: &mut CommandContext, key: &Bytes) {
    let db = ctx.db();
    if let Some(RedisObject::Set(s)) = db.get(key)
        && s.is_empty()
    {
        db.remove(key);
        db.notify(notify::GENERIC, "del", key);
    }
}

pub fn cmd_sadd(ctx: &mut CommandContext) -> RespValue {
    let key = ctx.args[1].clone();
    let members: Vec<Bytes> = ctx.args[2..].to_vec();
    let set = match ensure_set(ctx, &key) {
        Ok(s) => s,
        Err(e) => return e,
    };
    set.size_hint(&members[0], members.len());
    let mut added = 0i64;
    for m in members {
        if set.insert(m) {
            added += 1;
        }
    }
    ctx.db().record_changes(added as u64);
    if added > 0 {
        ctx.notify(notify::SET, "sadd", &key);
    }
    RespValue::integer(added)
}

pub fn cmd_srem(ctx: &mut CommandContext) -> RespValue {
    let key = ctx.args[1].clone();
    let members: Vec<Bytes> = ctx.args[2..].to_vec();
    match get_set_mut(ctx, &key) {
        Ok(Some(set)) => {
            let mut removed = 0i64;
            for m in members {
                if set.remove(&m) {
                    removed += 1;
                }
            }
            ctx.db().record_changes(removed as u64);
            if removed > 0 {
                ctx.notify(notify::SET, "srem", &key);
            }
            cleanup_empty_set(ctx, &key);
            RespValue::integer(removed)
        }
        Ok(None) => RespValue::integer(0),
        Err(e) => e,
    }
}

pub fn cmd_sismember(ctx: &mut CommandContext) -> RespValue {
    let key = ctx.args[1].clone();
    let member = ctx.args[2].clone();
    // SISMEMBER key member [XX]: with XX a missing key replies -1.
    let xx = match ctx.args.len() {
        3 => false,
        4 if ctx.args[3].eq_ignore_ascii_case(b"XX") => true,
        _ => return RespValue::error("ERR syntax error"),
    };
    match get_set(ctx, &key) {
        Ok(Some(set)) => RespValue::integer(if set.contains(&member) { 1 } else { 0 }),
        Ok(None) => RespValue::integer(if xx { -1 } else { 0 }),
        Err(e) => e,
    }
}

pub fn cmd_smismember(ctx: &mut CommandContext) -> RespValue {
    let key = ctx.args[1].clone();
    let members: Vec<Bytes> = ctx.args[2..].to_vec();
    match get_set(ctx, &key) {
        Ok(Some(set)) => {
            let results: Vec<RespValue> = members
                .iter()
                .map(|m| RespValue::integer(if set.contains(m) { 1 } else { 0 }))
                .collect();
            RespValue::array(results)
        }
        Ok(None) => RespValue::array(members.iter().map(|_| RespValue::integer(0)).collect()),
        Err(e) => e,
    }
}

pub fn cmd_smembers(ctx: &mut CommandContext) -> RespValue {
    let key = ctx.args[1].clone();
    match get_set(ctx, &key) {
        Ok(Some(set)) => {
            let items: Vec<RespValue> = set
                .iter()
                .map(|m| RespValue::bulk_string(m.clone()))
                .collect();
            RespValue::array(items)
        }
        Ok(None) => RespValue::array(vec![]),
        Err(e) => e,
    }
}

pub fn cmd_scard(ctx: &mut CommandContext) -> RespValue {
    let key = ctx.args[1].clone();
    match get_set(ctx, &key) {
        Ok(Some(set)) => RespValue::integer(set.len() as i64),
        Ok(None) => RespValue::integer(0),
        Err(e) => e,
    }
}

pub fn cmd_srandmember(ctx: &mut CommandContext) -> RespValue {
    let key = ctx.args[1].clone();
    let count = if ctx.args.len() > 2 {
        match super::parse::int(&ctx.args[2]) {
            Some(v) => Some(v),
            None => return RespValue::error("ERR value is not an integer or out of range"),
        }
    } else {
        None
    };

    match get_set(ctx, &key) {
        Ok(Some(set)) => {
            if set.is_empty() {
                return if count.is_some() {
                    RespValue::array(vec![])
                } else {
                    RespValue::Null
                };
            }

            use rand::seq::IteratorRandom;
            let mut rng = rand::rng();

            match count {
                None => {
                    let member = set.iter().choose(&mut rng).unwrap();
                    RespValue::bulk_string(member.clone())
                }
                Some(n) if n >= 0 => {
                    let n = n as usize;
                    let members: Vec<RespValue> = set
                        .iter()
                        .sample(&mut rng, n.min(set.len()))
                        .into_iter()
                        .map(|m| RespValue::bulk_string(m.clone()))
                        .collect();
                    RespValue::array(members)
                }
                Some(n) => {
                    // Negative count: allow duplicates. Cap the magnitude (and
                    // guard i64::MIN's negation) so a huge count can't allocate
                    // billions of elements.
                    let n = match n.checked_neg() {
                        Some(v) if v as u64 <= MAX_RAND_COUNT => v as usize,
                        _ => return RespValue::error("ERR count value is out of range"),
                    };
                    use rand::seq::IndexedRandom;
                    let items: Vec<&Bytes> = set.iter().collect();
                    let members: Vec<RespValue> = (0..n)
                        .map(|_| RespValue::bulk_string((*items.choose(&mut rng).unwrap()).clone()))
                        .collect();
                    RespValue::array(members)
                }
            }
        }
        Ok(None) => {
            if count.is_some() {
                RespValue::array(vec![])
            } else {
                RespValue::Null
            }
        }
        Err(e) => e,
    }
}

pub fn cmd_spop(ctx: &mut CommandContext) -> RespValue {
    let key = ctx.args[1].clone();
    let count = if ctx.args.len() > 2 {
        match super::parse::usize_(&ctx.args[2]) {
            Some(v) => Some(v),
            None => return RespValue::error("ERR value is not an integer or out of range"),
        }
    } else {
        None
    };

    match get_set_mut(ctx, &key) {
        Ok(Some(set)) => {
            if set.is_empty() {
                return if count.is_some() {
                    RespValue::array(vec![])
                } else {
                    RespValue::Null
                };
            }

            use rand::seq::IteratorRandom;
            let mut rng = rand::rng();

            match count {
                None => {
                    let member = set.iter().choose(&mut rng).unwrap().clone();
                    set.remove(&member);
                    ctx.notify(notify::SET, "spop", &key);
                    cleanup_empty_set(ctx, &key);
                    RespValue::bulk_string(member)
                }
                Some(n) => {
                    let to_pop: Vec<Bytes> = set
                        .iter()
                        .sample(&mut rng, n.min(set.len()))
                        .into_iter()
                        .cloned()
                        .collect();
                    for m in &to_pop {
                        set.remove(m);
                    }
                    if !to_pop.is_empty() {
                        ctx.notify(notify::SET, "spop", &key);
                    }
                    cleanup_empty_set(ctx, &key);
                    RespValue::array(to_pop.into_iter().map(RespValue::bulk_string).collect())
                }
            }
        }
        Ok(None) => {
            if count.is_some() {
                RespValue::array(vec![])
            } else {
                RespValue::Null
            }
        }
        Err(e) => e,
    }
}

// Helper to collect a set from the db or return an empty set if key doesn't exist.
fn collect_set(ctx: &mut CommandContext, key: &Bytes) -> Result<HashSet<Bytes>, RespValue> {
    match ctx.db().get(key) {
        Some(RedisObject::Set(s)) => Ok(s.iter().cloned().collect()),
        Some(_) => Err(RespValue::wrong_type()),
        None => Ok(HashSet::new()),
    }
}

pub fn cmd_sdiff(ctx: &mut CommandContext) -> RespValue {
    let keys: Vec<Bytes> = ctx.args[1..].to_vec();
    let mut result = match collect_set(ctx, &keys[0]) {
        Ok(s) => s,
        Err(e) => return e,
    };
    for key in &keys[1..] {
        let other = match collect_set(ctx, key) {
            Ok(s) => s,
            Err(e) => return e,
        };
        result = result.difference(&other).cloned().collect();
    }
    let items: Vec<RespValue> = result.into_iter().map(RespValue::bulk_string).collect();
    RespValue::array(items)
}

pub fn cmd_sdiffstore(ctx: &mut CommandContext) -> RespValue {
    let dest = ctx.args[1].clone();
    let keys: Vec<Bytes> = ctx.args[2..].to_vec();
    let mut result = match collect_set(ctx, &keys[0]) {
        Ok(s) => s,
        Err(e) => return e,
    };
    for key in &keys[1..] {
        let other = match collect_set(ctx, key) {
            Ok(s) => s,
            Err(e) => return e,
        };
        result = result.difference(&other).cloned().collect();
    }
    let len = result.len() as i64;
    ctx.db().store_result(
        dest,
        RedisObject::Set(result.into()),
        notify::SET,
        "sdiffstore",
    );
    RespValue::integer(len)
}

pub fn cmd_sinter(ctx: &mut CommandContext) -> RespValue {
    let keys: Vec<Bytes> = ctx.args[1..].to_vec();
    let mut result = match collect_set(ctx, &keys[0]) {
        Ok(s) => s,
        Err(e) => return e,
    };
    for key in &keys[1..] {
        let other = match collect_set(ctx, key) {
            Ok(s) => s,
            Err(e) => return e,
        };
        result = result.intersection(&other).cloned().collect();
    }
    let items: Vec<RespValue> = result.into_iter().map(RespValue::bulk_string).collect();
    RespValue::array(items)
}

pub fn cmd_sinterstore(ctx: &mut CommandContext) -> RespValue {
    let dest = ctx.args[1].clone();
    let keys: Vec<Bytes> = ctx.args[2..].to_vec();
    let mut result = match collect_set(ctx, &keys[0]) {
        Ok(s) => s,
        Err(e) => return e,
    };
    for key in &keys[1..] {
        let other = match collect_set(ctx, key) {
            Ok(s) => s,
            Err(e) => return e,
        };
        result = result.intersection(&other).cloned().collect();
    }
    let len = result.len() as i64;
    ctx.db().store_result(
        dest,
        RedisObject::Set(result.into()),
        notify::SET,
        "sinterstore",
    );
    RespValue::integer(len)
}

pub fn cmd_sintercard(ctx: &mut CommandContext) -> RespValue {
    let range = match super::parse::numkeys(&ctx.args, 1) {
        Ok(r) => r,
        Err(e) => return e,
    };
    let keys: Vec<Bytes> = ctx.args[range.clone()].to_vec();

    let mut limit = 0usize;
    let mut i = range.end;
    while i < ctx.args.len() {
        let opt = String::from_utf8_lossy(&ctx.args[i]).to_ascii_uppercase();
        if opt == "LIMIT" && i + 1 < ctx.args.len() {
            limit = match super::parse::int(&ctx.args[i + 1]) {
                Some(v) if v >= 0 => v as usize,
                _ => return RespValue::error("ERR LIMIT can't be negative"),
            };
            i += 2;
        } else {
            return RespValue::error("ERR syntax error");
        }
    }

    let mut result = match collect_set(ctx, &keys[0]) {
        Ok(s) => s,
        Err(e) => return e,
    };
    for key in &keys[1..] {
        let other = match collect_set(ctx, key) {
            Ok(s) => s,
            Err(e) => return e,
        };
        result = result.intersection(&other).cloned().collect();
    }

    let count = if limit > 0 {
        result.len().min(limit)
    } else {
        result.len()
    };
    RespValue::integer(count as i64)
}

pub fn cmd_sunion(ctx: &mut CommandContext) -> RespValue {
    let keys: Vec<Bytes> = ctx.args[1..].to_vec();
    let mut result = HashSet::new();
    for key in &keys {
        let other = match collect_set(ctx, key) {
            Ok(s) => s,
            Err(e) => return e,
        };
        result = result.union(&other).cloned().collect();
    }
    let items: Vec<RespValue> = result.into_iter().map(RespValue::bulk_string).collect();
    RespValue::array(items)
}

pub fn cmd_sunionstore(ctx: &mut CommandContext) -> RespValue {
    let dest = ctx.args[1].clone();
    let keys: Vec<Bytes> = ctx.args[2..].to_vec();
    let mut result = HashSet::new();
    for key in &keys {
        let other = match collect_set(ctx, key) {
            Ok(s) => s,
            Err(e) => return e,
        };
        result = result.union(&other).cloned().collect();
    }
    let len = result.len() as i64;
    ctx.db().store_result(
        dest,
        RedisObject::Set(result.into()),
        notify::SET,
        "sunionstore",
    );
    RespValue::integer(len)
}

pub fn cmd_smove(ctx: &mut CommandContext) -> RespValue {
    let src = ctx.args[1].clone();
    let dst = ctx.args[2].clone();
    let member = ctx.args[3].clone();

    // Type-check both keys before touching either (Redis replies WRONGTYPE
    // for a bad destination even when the move would be a no-op).
    let db = ctx.db();
    let in_src = match db.get(&src) {
        Some(RedisObject::Set(s)) => s.contains(&member),
        Some(_) => return RespValue::wrong_type(),
        None => return RespValue::integer(0),
    };
    let in_dst = match db.get(&dst) {
        Some(RedisObject::Set(s)) => s.contains(&member),
        Some(_) => return RespValue::wrong_type(),
        None => false,
    };
    if src == dst || !in_src {
        return RespValue::integer(in_src as i64);
    }

    if let Some(RedisObject::Set(s)) = db.get_mut(&src) {
        s.remove(&member);
    }
    ctx.notify(notify::SET, "srem", &src);
    cleanup_empty_set(ctx, &src);

    // Only touch the destination when the member is actually added, so a
    // WATCH on it is not invalidated by a no-op.
    if !in_dst {
        match ensure_set(ctx, &dst) {
            Ok(s) => {
                s.insert(member);
            }
            Err(e) => return e,
        }
        ctx.notify(notify::SET, "sadd", &dst);
    }
    RespValue::integer(1)
}
