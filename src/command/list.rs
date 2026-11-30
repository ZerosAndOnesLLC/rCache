use super::registry::CommandContext;
use crate::notification as notify;
use crate::protocol::RespValue;
use crate::storage::{ListValue, RedisObject};
use bytes::Bytes;

const ERR_NOT_INT: &str = "ERR value is not an integer or out of range";
const ERR_NOT_POSITIVE: &str = "ERR value is out of range, must be positive";

#[derive(Clone, Copy, PartialEq, Eq)]
enum End {
    Left,
    Right,
}

fn parse_end(arg: &[u8]) -> Result<End, RespValue> {
    if arg.eq_ignore_ascii_case(b"LEFT") {
        Ok(End::Left)
    } else if arg.eq_ignore_ascii_case(b"RIGHT") {
        Ok(End::Right)
    } else {
        Err(RespValue::error("ERR syntax error"))
    }
}

fn get_list<'a>(
    ctx: &'a mut CommandContext,
    key: &Bytes,
) -> Result<Option<&'a mut ListValue>, RespValue> {
    match ctx.db().get_mut(key) {
        Some(RedisObject::List(list)) => Ok(Some(list)),
        Some(_) => Err(RespValue::wrong_type()),
        None => Ok(None),
    }
}

fn ensure_list<'a>(
    ctx: &'a mut CommandContext,
    key: &Bytes,
) -> Result<&'a mut ListValue, RespValue> {
    match ctx
        .db()
        .get_or_insert_with(key, || RedisObject::List(ListValue::new()))
    {
        RedisObject::List(list) => Ok(list),
        _ => Err(RespValue::wrong_type()),
    }
}

/// Type-check `key` without touching it: Ok(true) if it is a non-empty
/// list, Ok(false) if missing.
fn peek_list(ctx: &mut CommandContext, key: &Bytes) -> Result<bool, RespValue> {
    match ctx.db().get(key) {
        Some(RedisObject::List(l)) => Ok(!l.is_empty()),
        Some(_) => Err(RespValue::wrong_type()),
        None => Ok(false),
    }
}

/// After removing elements: delete an emptied list (emitting `del`),
/// otherwise let it convert back to the compact encoding.
fn after_removal(ctx: &mut CommandContext, key: &Bytes) {
    let db = ctx.db();
    let empty = match db.peek_mut(key) {
        Some(RedisObject::List(list)) => {
            list.shrink_check();
            list.is_empty()
        }
        _ => false,
    };
    if empty {
        db.remove(key);
        db.notify(notify::GENERIC, "del", key);
    }
}

fn push_event(end: End) -> &'static str {
    match end {
        End::Left => "lpush",
        End::Right => "rpush",
    }
}

fn pop_event(end: End) -> &'static str {
    match end {
        End::Left => "lpop",
        End::Right => "rpop",
    }
}

fn push_generic(ctx: &mut CommandContext, end: End, only_existing: bool) -> RespValue {
    let key = ctx.args[1].clone();
    let values: Vec<Bytes> = ctx.args[2..].to_vec();
    let list = if only_existing {
        match get_list(ctx, &key) {
            Ok(Some(l)) => l,
            Ok(None) => return RespValue::integer(0),
            Err(e) => return e,
        }
    } else {
        match ensure_list(ctx, &key) {
            Ok(l) => l,
            Err(e) => return e,
        }
    };
    list.grow_check(&values);
    let n = values.len() as u64;
    for v in values {
        match end {
            End::Left => list.push_front(v),
            End::Right => list.push_back(v),
        }
    }
    let len = list.len() as i64;
    ctx.db().record_changes(n);
    ctx.notify(notify::LIST, push_event(end), &key);
    RespValue::integer(len)
}

pub fn cmd_lpush(ctx: &mut CommandContext) -> RespValue {
    push_generic(ctx, End::Left, false)
}

pub fn cmd_rpush(ctx: &mut CommandContext) -> RespValue {
    push_generic(ctx, End::Right, false)
}

pub fn cmd_lpushx(ctx: &mut CommandContext) -> RespValue {
    push_generic(ctx, End::Left, true)
}

pub fn cmd_rpushx(ctx: &mut CommandContext) -> RespValue {
    push_generic(ctx, End::Right, true)
}

/// Pop up to `count` elements from `end` of an existing, non-empty list.
fn pop_n(ctx: &mut CommandContext, key: &Bytes, end: End, count: usize) -> Vec<Bytes> {
    let mut out = Vec::new();
    if let Some(RedisObject::List(list)) = ctx.db().get_mut(key) {
        for _ in 0..count {
            let v = match end {
                End::Left => list.pop_front(),
                End::Right => list.pop_back(),
            };
            match v {
                Some(v) => out.push(v),
                None => break,
            }
        }
    }
    if !out.is_empty() {
        ctx.db().record_changes(out.len() as u64);
        ctx.notify(notify::LIST, pop_event(end), key);
    }
    after_removal(ctx, key);
    out
}

fn pop_generic(ctx: &mut CommandContext, end: End, name: &str) -> RespValue {
    if ctx.args.len() > 3 {
        return RespValue::wrong_arity(name);
    }
    let key = ctx.args[1].clone();
    let count = if ctx.args.len() == 3 {
        match super::parse::int(&ctx.args[2]) {
            Some(v) if v >= 0 => Some(v as usize),
            Some(_) => return RespValue::error(ERR_NOT_POSITIVE),
            None => return RespValue::error(ERR_NOT_INT),
        }
    } else {
        None
    };

    match peek_list(ctx, &key) {
        Ok(true) => {}
        Ok(false) => {
            return if count.is_some() {
                RespValue::NullArray
            } else {
                RespValue::Null
            };
        }
        Err(e) => return e,
    }

    match count {
        None => {
            let mut v = pop_n(ctx, &key, end, 1);
            v.pop()
                .map(RespValue::bulk_string)
                .unwrap_or(RespValue::Null)
        }
        Some(0) => RespValue::array(vec![]),
        Some(n) => RespValue::array(
            pop_n(ctx, &key, end, n)
                .into_iter()
                .map(RespValue::bulk_string)
                .collect(),
        ),
    }
}

pub fn cmd_lpop(ctx: &mut CommandContext) -> RespValue {
    pop_generic(ctx, End::Left, "lpop")
}

pub fn cmd_rpop(ctx: &mut CommandContext) -> RespValue {
    pop_generic(ctx, End::Right, "rpop")
}

pub fn cmd_llen(ctx: &mut CommandContext) -> RespValue {
    let key = ctx.args[1].clone();
    let db = ctx.db();
    match db.get(&key) {
        Some(RedisObject::List(list)) => RespValue::integer(list.len() as i64),
        Some(_) => RespValue::wrong_type(),
        None => RespValue::integer(0),
    }
}

pub fn cmd_lindex(ctx: &mut CommandContext) -> RespValue {
    let key = ctx.args[1].clone();
    let index = match super::parse::int(&ctx.args[2]) {
        Some(v) => v,
        None => return RespValue::error(ERR_NOT_INT),
    };

    let db = ctx.db();
    match db.get(&key) {
        Some(RedisObject::List(list)) => {
            let len = list.len() as i64;
            let idx = if index < 0 { len + index } else { index };
            if idx < 0 || idx >= len {
                RespValue::Null
            } else {
                RespValue::bulk_string(list[idx as usize].clone())
            }
        }
        Some(_) => RespValue::wrong_type(),
        None => RespValue::Null,
    }
}

pub fn cmd_lrange(ctx: &mut CommandContext) -> RespValue {
    let key = ctx.args[1].clone();
    let start = match super::parse::int(&ctx.args[2]) {
        Some(v) => v,
        None => return RespValue::error(ERR_NOT_INT),
    };
    let stop = match super::parse::int(&ctx.args[3]) {
        Some(v) => v,
        None => return RespValue::error(ERR_NOT_INT),
    };

    let db = ctx.db();
    match db.get(&key) {
        Some(RedisObject::List(list)) => {
            let len = list.len() as i64;
            let s = if start < 0 {
                (len + start).max(0)
            } else {
                start
            };
            let e = if stop < 0 {
                len + stop
            } else {
                stop.min(len - 1)
            };
            if s > e || s >= len {
                return RespValue::array(vec![]);
            }
            let items: Vec<RespValue> = list
                .range(s as usize..=e as usize)
                .map(|v| RespValue::bulk_string(v.clone()))
                .collect();
            RespValue::array(items)
        }
        Some(_) => RespValue::wrong_type(),
        None => RespValue::array(vec![]),
    }
}

pub fn cmd_lset(ctx: &mut CommandContext) -> RespValue {
    let key = ctx.args[1].clone();
    let value = ctx.args[3].clone();

    match ctx.db().get(&key) {
        Some(RedisObject::List(_)) => {}
        Some(_) => return RespValue::wrong_type(),
        None => return RespValue::error("ERR no such key"),
    }
    let index = match super::parse::int(&ctx.args[2]) {
        Some(v) => v,
        None => return RespValue::error(ERR_NOT_INT),
    };

    let Ok(Some(list)) = get_list(ctx, &key) else {
        return RespValue::error("ERR no such key");
    };
    list.grow_check(std::iter::once(&value));
    let len = list.len() as i64;
    let idx = if index < 0 { len + index } else { index };
    if idx < 0 || idx >= len {
        return RespValue::error("ERR index out of range");
    }
    list.replace(idx as usize, value);
    list.shrink_check();
    ctx.notify(notify::LIST, "lset", &key);
    RespValue::ok()
}

pub fn cmd_linsert(ctx: &mut CommandContext) -> RespValue {
    let key = ctx.args[1].clone();
    let pivot = ctx.args[3].clone();
    let value = ctx.args[4].clone();

    let before = if ctx.args[2].eq_ignore_ascii_case(b"BEFORE") {
        true
    } else if ctx.args[2].eq_ignore_ascii_case(b"AFTER") {
        false
    } else {
        return RespValue::error("ERR syntax error");
    };

    match peek_list(ctx, &key) {
        Ok(true) => {}
        Ok(false) => return RespValue::integer(0),
        Err(e) => return e,
    }
    let pos = match ctx.db().get(&key) {
        Some(RedisObject::List(list)) => list.iter().position(|v| v == &pivot),
        _ => None,
    };
    let Ok(Some(list)) = get_list(ctx, &key) else {
        return RespValue::integer(0);
    };
    // Redis converts before searching for the pivot.
    list.grow_check(std::iter::once(&value));
    match pos {
        Some(pos) => {
            list.insert(if before { pos } else { pos + 1 }, value);
            let len = list.len() as i64;
            ctx.notify(notify::LIST, "linsert", &key);
            RespValue::integer(len)
        }
        None => RespValue::integer(-1),
    }
}

pub fn cmd_lrem(ctx: &mut CommandContext) -> RespValue {
    let key = ctx.args[1].clone();
    let count = match super::parse::int(&ctx.args[2]) {
        Some(v) => v,
        None => return RespValue::error(ERR_NOT_INT),
    };
    let value = ctx.args[3].clone();

    let positions: Vec<usize> = match ctx.db().get(&key) {
        Some(RedisObject::List(list)) => {
            let limit = if count == 0 {
                usize::MAX
            } else {
                count.unsigned_abs().min(usize::MAX as u64) as usize
            };
            let matching = list
                .iter()
                .enumerate()
                .filter(|(_, v)| **v == value)
                .map(|(i, _)| i);
            if count >= 0 {
                matching.take(limit).collect()
            } else {
                let mut v: Vec<usize> = matching.collect();
                let skip = v.len().saturating_sub(limit);
                v.drain(..skip);
                v
            }
        }
        Some(_) => return RespValue::wrong_type(),
        None => return RespValue::integer(0),
    };
    if positions.is_empty() {
        return RespValue::integer(0);
    }

    if let Ok(Some(list)) = get_list(ctx, &key) {
        let mut next = positions.iter().peekable();
        list.retain_indexed(|i, _| {
            if next.peek() == Some(&&i) {
                next.next();
                false
            } else {
                true
            }
        });
    }
    ctx.notify(notify::LIST, "lrem", &key);
    after_removal(ctx, &key);
    RespValue::integer(positions.len() as i64)
}

pub fn cmd_ltrim(ctx: &mut CommandContext) -> RespValue {
    let key = ctx.args[1].clone();
    let start = match super::parse::int(&ctx.args[2]) {
        Some(v) => v,
        None => return RespValue::error(ERR_NOT_INT),
    };
    let stop = match super::parse::int(&ctx.args[3]) {
        Some(v) => v,
        None => return RespValue::error(ERR_NOT_INT),
    };

    match get_list(ctx, &key) {
        Ok(Some(list)) => {
            let len = list.len() as i64;
            let s = if start < 0 {
                (len + start).max(0)
            } else {
                start
            };
            let e = if stop < 0 { len + stop } else { stop };
            if s > e || s >= len {
                list.keep_range(1, 0);
            } else {
                list.keep_range(s as usize, e.min(len - 1) as usize);
            }
            ctx.notify(notify::LIST, "ltrim", &key);
            after_removal(ctx, &key);
            RespValue::ok()
        }
        Ok(None) => RespValue::ok(),
        Err(e) => e,
    }
}

pub fn cmd_lpos(ctx: &mut CommandContext) -> RespValue {
    let key = ctx.args[1].clone();
    let element = ctx.args[2].clone();

    let mut rank: i64 = 1;
    let mut count: Option<usize> = None;
    let mut maxlen: usize = 0;

    let mut i = 3;
    while i < ctx.args.len() {
        let opt = &ctx.args[i];
        let more = i + 1 < ctx.args.len();
        if opt.eq_ignore_ascii_case(b"RANK") && more {
            i += 1;
            rank = match super::parse::int(&ctx.args[i]) {
                Some(i64::MIN) => {
                    return RespValue::error(
                        "ERR value is out of range, value must between -9223372036854775807 \
                         and 9223372036854775807",
                    );
                }
                Some(v) => v,
                None => return RespValue::error(ERR_NOT_INT),
            };
            if rank == 0 {
                return RespValue::error(
                    "ERR RANK can't be zero: use 1 to start from the first match, 2 from the \
                     second ... or use negative to start from the end of the list",
                );
            }
        } else if opt.eq_ignore_ascii_case(b"COUNT") && more {
            i += 1;
            count = Some(match super::parse::int(&ctx.args[i]) {
                Some(v) if v >= 0 => v as usize,
                Some(_) => return RespValue::error("ERR COUNT can't be negative"),
                None => return RespValue::error(ERR_NOT_INT),
            });
        } else if opt.eq_ignore_ascii_case(b"MAXLEN") && more {
            i += 1;
            maxlen = match super::parse::int(&ctx.args[i]) {
                Some(v) if v >= 0 => v as usize,
                Some(_) => return RespValue::error("ERR MAXLEN can't be negative"),
                None => return RespValue::error(ERR_NOT_INT),
            };
        } else {
            return RespValue::error("ERR syntax error");
        }
        i += 1;
    }

    let db = ctx.db();
    let list = match db.get(&key) {
        Some(RedisObject::List(list)) => list,
        Some(_) => return RespValue::wrong_type(),
        None => {
            return if count.is_some() {
                RespValue::array(vec![])
            } else {
                RespValue::Null
            };
        }
    };

    let len = list.len();
    let scan = if maxlen == 0 { len } else { maxlen.min(len) };
    let skip = (rank.unsigned_abs() - 1) as usize;
    // COUNT 0 means "all matches".
    let want = match count {
        Some(0) => usize::MAX,
        Some(n) => n,
        None => 1,
    };
    let indexes: Box<dyn Iterator<Item = usize>> = if rank > 0 {
        Box::new(0..scan)
    } else {
        Box::new((len - scan..len).rev())
    };
    let matches: Vec<i64> = indexes
        .filter(|&i| list[i] == element)
        .skip(skip)
        .take(want)
        .map(|i| i as i64)
        .collect();

    if count.is_some() {
        RespValue::array(matches.into_iter().map(RespValue::integer).collect())
    } else {
        matches
            .first()
            .map(|&v| RespValue::integer(v))
            .unwrap_or(RespValue::Null)
    }
}

/// Shared by LMOVE, RPOPLPUSH and their blocking forms (retried by the
/// blocking layer).
fn move_generic(ctx: &mut CommandContext, from: End, to: End) -> RespValue {
    let src = ctx.args[1].clone();
    let dst = ctx.args[2].clone();

    match peek_list(ctx, &src) {
        Ok(true) => {}
        Ok(false) => return RespValue::Null,
        Err(e) => return e,
    }
    if let Err(e) = peek_list(ctx, &dst) {
        return e;
    }

    let value = match get_list(ctx, &src) {
        Ok(Some(list)) => match from {
            End::Left => list.pop_front(),
            End::Right => list.pop_back(),
        },
        _ => None,
    };
    let Some(value) = value else {
        return RespValue::Null;
    };

    if let Ok(list) = ensure_list(ctx, &dst) {
        list.grow_check(std::iter::once(&value));
        match to {
            End::Left => list.push_front(value.clone()),
            End::Right => list.push_back(value.clone()),
        }
        ctx.notify(notify::LIST, push_event(to), &dst);
    }
    // Redis counts a move as one change.
    ctx.db().discount_change();
    ctx.notify(notify::LIST, pop_event(from), &src);
    after_removal(ctx, &src);
    RespValue::bulk_string(value)
}

pub fn cmd_lmove(ctx: &mut CommandContext) -> RespValue {
    let from = match parse_end(&ctx.args[3]) {
        Ok(v) => v,
        Err(e) => return e,
    };
    let to = match parse_end(&ctx.args[4]) {
        Ok(v) => v,
        Err(e) => return e,
    };
    move_generic(ctx, from, to)
}

pub fn cmd_blmove(ctx: &mut CommandContext) -> RespValue {
    cmd_lmove(ctx)
}

/// RPOPLPUSH src dst - equivalent to LMOVE src dst RIGHT LEFT
pub fn cmd_rpoplpush(ctx: &mut CommandContext) -> RespValue {
    move_generic(ctx, End::Right, End::Left)
}

/// BRPOPLPUSH src dst timeout (the blocking layer retries this).
pub fn cmd_brpoplpush(ctx: &mut CommandContext) -> RespValue {
    move_generic(ctx, End::Right, End::Left)
}

/// LMPOP / BLMPOP: `numkeys_idx` is the position of numkeys.
fn mpop_generic(ctx: &mut CommandContext, numkeys_idx: usize) -> RespValue {
    let numkeys = match super::parse::int(&ctx.args[numkeys_idx]) {
        Some(v) if v > 0 => v as usize,
        _ => return RespValue::error("ERR numkeys should be greater than 0"),
    };
    let where_idx = match numkeys_idx
        .checked_add(numkeys)
        .and_then(|v| v.checked_add(1))
    {
        Some(v) if v < ctx.args.len() => v,
        _ => return RespValue::error("ERR syntax error"),
    };
    let end = match parse_end(&ctx.args[where_idx]) {
        Ok(v) => v,
        Err(e) => return e,
    };
    let mut count: Option<usize> = None;
    let mut i = where_idx + 1;
    while i < ctx.args.len() {
        if count.is_none() && ctx.args[i].eq_ignore_ascii_case(b"COUNT") && i + 1 < ctx.args.len() {
            count = match super::parse::int(&ctx.args[i + 1]) {
                Some(v) if v > 0 => Some(v as usize),
                _ => return RespValue::error("ERR count should be greater than 0"),
            };
            i += 2;
        } else {
            return RespValue::error("ERR syntax error");
        }
    }
    let count = count.unwrap_or(1);

    let keys: Vec<Bytes> = ctx.args[numkeys_idx + 1..where_idx].to_vec();
    for key in &keys {
        match peek_list(ctx, key) {
            Ok(true) => {
                let items = pop_n(ctx, key, end, count);
                return RespValue::array(vec![
                    RespValue::bulk_string(key.clone()),
                    RespValue::array(items.into_iter().map(RespValue::bulk_string).collect()),
                ]);
            }
            Ok(false) => continue,
            Err(e) => return e,
        }
    }
    RespValue::NullArray
}

pub fn cmd_lmpop(ctx: &mut CommandContext) -> RespValue {
    mpop_generic(ctx, 1)
}

pub fn cmd_blmpop(ctx: &mut CommandContext) -> RespValue {
    if ctx.args.len() < 3 {
        return RespValue::wrong_arity("blmpop");
    }
    mpop_generic(ctx, 2)
}

/// BLPOP / BRPOP non-blocking attempt: the first non-empty list wins; a
/// wrong-type key fails the command.
fn bpop_generic(ctx: &mut CommandContext, end: End) -> RespValue {
    let keys: Vec<Bytes> = ctx.args[1..ctx.args.len() - 1].to_vec();
    for key in &keys {
        match peek_list(ctx, key) {
            Ok(true) => {
                let mut v = pop_n(ctx, key, end, 1);
                if let Some(val) = v.pop() {
                    return RespValue::array(vec![
                        RespValue::bulk_string(key.clone()),
                        RespValue::bulk_string(val),
                    ]);
                }
            }
            Ok(false) => continue,
            Err(e) => return e,
        }
    }
    RespValue::NullArray
}

pub fn cmd_blpop(ctx: &mut CommandContext) -> RespValue {
    bpop_generic(ctx, End::Left)
}

pub fn cmd_brpop(ctx: &mut CommandContext) -> RespValue {
    bpop_generic(ctx, End::Right)
}
