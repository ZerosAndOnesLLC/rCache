//! Stream commands, ported from Redis 7.2 `t_stream.c`.

use bytes::Bytes;
use std::time::{SystemTime, UNIX_EPOCH};

use super::registry::CommandContext;
use crate::notification as notify;
use crate::protocol::RespValue;
use crate::storage::stream::{AppendError, TrimArgs, TrimStrategy};
use crate::storage::types::{
    ConsumerData, ConsumerGroup, INVALID_ENTRIES_READ, PendingEntry, RedisObject, StreamData,
    StreamId,
};

// === Helpers ===

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

fn err(msg: &str) -> RespValue {
    RespValue::error(format!("ERR {msg}"))
}

fn syntax_err() -> RespValue {
    RespValue::error("ERR syntax error")
}

fn invalid_id() -> RespValue {
    err("Invalid stream ID specified as stream command argument")
}

fn not_integer() -> RespValue {
    err("value is not an integer or out of range")
}

fn lower(arg: &Bytes) -> String {
    String::from_utf8_lossy(arg).to_ascii_lowercase()
}

fn is(arg: &Bytes, word: &str) -> bool {
    arg.eq_ignore_ascii_case(word.as_bytes())
}

/// `getLongLongFromObjectOrReply`, with an optional custom error message.
fn parse_ll(arg: &Bytes, msg: Option<&str>) -> Result<i64, RespValue> {
    super::parse::int(arg).ok_or_else(|| match msg {
        Some(m) => err(m),
        None => not_integer(),
    })
}

/// `string2ull`
fn parse_u64(s: &[u8]) -> Option<u64> {
    std::str::from_utf8(s).ok()?.parse().ok()
}

/// `streamGenericParseIDOrReply`. Returns the ID and whether the sequence
/// was given (`false` only for `ms-*` when `allow_seq_star`).
fn parse_id_generic(
    arg: &[u8],
    missing_seq: u64,
    strict: bool,
    allow_seq_star: bool,
) -> Result<(StreamId, bool), RespValue> {
    if arg.len() > 127 {
        return Err(invalid_id());
    }
    if arg == b"-" || arg == b"+" {
        if strict {
            return Err(invalid_id());
        }
        return Ok((
            if arg == b"-" {
                StreamId::min()
            } else {
                StreamId::max()
            },
            true,
        ));
    }
    let (ms_part, seq_part) = match arg.iter().position(|&c| c == b'-') {
        Some(p) => (&arg[..p], Some(&arg[p + 1..])),
        None => (arg, None),
    };
    let ms = parse_u64(ms_part).ok_or_else(invalid_id)?;
    let (seq, seq_given) = match seq_part {
        Some(b"*") if allow_seq_star => (0, false),
        Some(s) => (parse_u64(s).ok_or_else(invalid_id)?, true),
        None => (missing_seq, true),
    };
    Ok((StreamId { ms, seq }, seq_given))
}

/// `streamParseIDOrReply`
fn parse_id(arg: &[u8], missing_seq: u64) -> Result<StreamId, RespValue> {
    parse_id_generic(arg, missing_seq, false, false).map(|(id, _)| id)
}

/// `streamParseStrictIDOrReply`
fn parse_strict_id(arg: &[u8], missing_seq: u64) -> Result<StreamId, RespValue> {
    parse_id_generic(arg, missing_seq, true, false).map(|(id, _)| id)
}

/// `streamParseIntervalIDOrReply`: returns the ID and whether it is exclusive.
fn parse_interval_id(arg: &[u8], missing_seq: u64) -> Result<(StreamId, bool), RespValue> {
    if arg.len() > 1 && arg[0] == b'(' {
        Ok((parse_strict_id(&arg[1..], missing_seq)?, true))
    } else {
        Ok((parse_id(arg, missing_seq)?, false))
    }
}

/// Start of a range, applying `(` exclusion.
fn range_start(arg: &[u8]) -> Result<StreamId, RespValue> {
    let (id, ex) = parse_interval_id(arg, 0)?;
    if ex {
        return id
            .incr()
            .ok_or_else(|| err("invalid start ID for the interval"));
    }
    Ok(id)
}

/// End of a range, applying `(` exclusion.
fn range_end(arg: &[u8]) -> Result<StreamId, RespValue> {
    let (id, ex) = parse_interval_id(arg, u64::MAX)?;
    if ex {
        return id
            .decr()
            .ok_or_else(|| err("invalid end ID for the interval"));
    }
    Ok(id)
}

fn id_reply(id: &StreamId) -> RespValue {
    RespValue::bulk_string(Bytes::from(id.to_string()))
}

fn bulk(s: &'static str) -> RespValue {
    RespValue::bulk_string(Bytes::from_static(s.as_bytes()))
}

fn format_entry(id: &StreamId, fields: &[(Bytes, Bytes)]) -> RespValue {
    let mut field_values: Vec<RespValue> = Vec::with_capacity(fields.len() * 2);
    for (k, v) in fields {
        field_values.push(RespValue::bulk_string(k.clone()));
        field_values.push(RespValue::bulk_string(v.clone()));
    }
    RespValue::array(vec![id_reply(id), RespValue::array(field_values)])
}

use super::parse::help_reply;

/// `addReplySubcommandSyntaxError`
fn subcommand_syntax_error(args: &[Bytes]) -> RespValue {
    err(&format!(
        "unknown subcommand or wrong number of arguments for '{}'. Try {} HELP.",
        String::from_utf8_lossy(&args[1]),
        String::from_utf8_lossy(&args[0]).to_ascii_uppercase()
    ))
}

/// Container-command dispatch checks: unknown subcommand and subcommand arity.
fn check_subcommand(args: &[Bytes], table: &[(&str, i32)]) -> Result<String, RespValue> {
    let cmd = String::from_utf8_lossy(&args[0]).to_ascii_lowercase();
    let sub = lower(&args[1]);
    let Some((_, arity)) = table.iter().find(|(name, _)| *name == sub) else {
        return Err(err(&format!(
            "unknown subcommand '{}'. Try {} HELP.",
            String::from_utf8_lossy(&args[1]),
            cmd.to_ascii_uppercase()
        )));
    };
    let n = args.len() as i32;
    if (*arity > 0 && n != *arity) || (*arity < 0 && n < -*arity) {
        return Err(err(&format!(
            "wrong number of arguments for '{cmd}|{sub}' command"
        )));
    }
    Ok(sub)
}

enum Lookup<'a> {
    Missing,
    Found(&'a mut StreamData),
}

fn lookup<'a>(ctx: &'a mut CommandContext, key: &Bytes) -> Result<Lookup<'a>, RespValue> {
    match ctx.db().get_mut(key) {
        Some(RedisObject::Stream(s)) => Ok(Lookup::Found(s)),
        Some(_) => Err(RespValue::wrong_type()),
        None => Ok(Lookup::Missing),
    }
}

/// Read-only lookup: unlike `lookup`, does not bump the key version (WATCH).
fn lookup_ro<'a>(
    ctx: &'a mut CommandContext,
    key: &Bytes,
) -> Result<Option<&'a StreamData>, RespValue> {
    match ctx.db().get(key) {
        Some(RedisObject::Stream(s)) => Ok(Some(s)),
        Some(_) => Err(RespValue::wrong_type()),
        None => Ok(None),
    }
}

/// Make sure `consumer` exists in `group` (`streamCreateConsumer`) and mark
/// it as seen now. Returns true if the consumer was created.
fn touch_consumer(group: &mut ConsumerGroup, consumer: &Bytes, now: u64) -> bool {
    let mut created = false;
    group
        .consumers
        .entry(consumer.clone())
        .or_insert_with(|| {
            created = true;
            ConsumerData::new(now)
        })
        .seen_time = now;
    created
}

const CREATECONSUMER: &str = "xgroup-createconsumer";

/// Remove the PEL entry `id` from the group and its owner.
fn remove_nack(group: &mut ConsumerGroup, id: &StreamId) {
    if let Some(nack) = group.pel.remove(id)
        && let Some(c) = group.consumers.get_mut(&nack.consumer)
    {
        c.pel.remove(id);
    }
}

/// Transfer the (existing) PEL entry `id` to `consumer`.
fn assign_nack(group: &mut ConsumerGroup, id: &StreamId, consumer: &Bytes) {
    let Some(nack) = group.pel.get_mut(id) else {
        return;
    };
    if nack.consumer != *consumer {
        let old = std::mem::replace(&mut nack.consumer, consumer.clone());
        if let Some(c) = group.consumers.get_mut(&old) {
            c.pel.remove(id);
        }
    }
    if let Some(c) = group.consumers.get_mut(consumer) {
        c.pel.insert(id.clone());
    }
}

// === Trim argument parsing ===

struct AddTrimArgs {
    id: StreamId,
    id_given: bool,
    seq_given: bool,
    no_mkstream: bool,
    trim: Option<TrimArgs>,
}

/// `streamParseAddOrTrimArgsOrReply`. Returns the parsed arguments and the
/// index of the ID argument (XADD) or the end of the arguments.
fn parse_add_or_trim(args: &[Bytes], xadd: bool) -> Result<(AddTrimArgs, usize), RespValue> {
    let mut out = AddTrimArgs {
        id: StreamId::zero(),
        id_given: false,
        seq_given: true,
        no_mkstream: false,
        trim: None,
    };
    let mut strategy: Option<TrimStrategy> = None;
    let mut approx = false;
    let mut limit: i64 = 0;
    let mut limit_given = false;
    let argc = args.len();
    let mut i = 2;
    while i < argc {
        let moreargs = argc - 1 - i;
        let opt = &args[i];
        if xadd && opt.as_ref() == b"*" {
            break;
        } else if (is(opt, "maxlen") || is(opt, "minid")) && moreargs > 0 {
            if strategy.is_some() {
                return Err(err(
                    "syntax error, MAXLEN and MINID options at the same time are not compatible",
                ));
            }
            approx = false;
            let next = &args[i + 1];
            if moreargs >= 2 && next.as_ref() == b"~" {
                approx = true;
                i += 1;
            } else if moreargs >= 2 && next.as_ref() == b"=" {
                i += 1;
            }
            if is(opt, "maxlen") {
                let maxlen = parse_ll(&args[i + 1], None)?;
                if maxlen < 0 {
                    return Err(err("The MAXLEN argument must be >= 0."));
                }
                strategy = Some(TrimStrategy::MaxLen(maxlen as u64));
            } else {
                strategy = Some(TrimStrategy::MinId(parse_strict_id(&args[i + 1], 0)?));
            }
            i += 1;
        } else if is(opt, "limit") && moreargs > 0 {
            limit = parse_ll(&args[i + 1], None)?;
            if limit < 0 {
                return Err(err("The LIMIT argument must be >= 0."));
            }
            limit_given = true;
            i += 1;
        } else if xadd && is(opt, "nomkstream") {
            out.no_mkstream = true;
        } else if xadd {
            let (id, seq_given) = parse_id_generic(opt, 0, true, true)?;
            out.id = id;
            out.seq_given = seq_given;
            out.id_given = true;
            break;
        } else {
            return Err(syntax_err());
        }
        i += 1;
    }

    if limit != 0 && strategy.is_none() {
        return Err(err(
            "syntax error, LIMIT cannot be used without specifying a trimming strategy",
        ));
    }
    if !xadd && strategy.is_none() {
        return Err(err(
            "syntax error, XTRIM must be called with a trimming strategy",
        ));
    }
    if limit_given {
        if !approx {
            return Err(err(
                "syntax error, LIMIT cannot be used without the special ~ option",
            ));
        }
    } else if approx {
        let max_entries = crate::runtime_config::get().int("stream-node-max-entries");
        limit = max_entries.saturating_mul(100);
        if limit <= 0 {
            limit = 10000;
        }
        limit = limit.min(1_000_000);
    } else {
        limit = 0;
    }
    out.trim = strategy.map(|strategy| TrimArgs {
        strategy,
        approx,
        limit: limit as u64,
    });
    Ok((out, i))
}

// === XADD ===

pub fn cmd_xadd(ctx: &mut CommandContext) -> RespValue {
    let args = ctx.args.clone();
    let (parsed, idpos) = match parse_add_or_trim(&args, true) {
        Ok(v) => v,
        Err(e) => return e,
    };
    let field_pos = idpos + 1;
    if args.len() < field_pos + 2 || !(args.len() - field_pos).is_multiple_of(2) {
        return RespValue::wrong_arity("xadd");
    }
    if parsed.id_given && parsed.seq_given && parsed.id.is_zero() {
        return err("The ID specified in XADD must be greater than 0-0");
    }

    let key = args[1].clone();
    let created = match ctx.db().get(&key) {
        Some(RedisObject::Stream(_)) => false,
        Some(_) => return RespValue::wrong_type(),
        None if parsed.no_mkstream => return RespValue::Null,
        None => {
            ctx.db()
                .set(key.clone(), RedisObject::Stream(StreamData::new()));
            true
        }
    };
    let Ok(Lookup::Found(s)) = lookup(ctx, &key) else {
        return RespValue::wrong_type();
    };

    if s.last_id == StreamId::max() {
        return err("The stream has exhausted the last possible ID, unable to add more items");
    }

    let id = if parsed.id_given {
        if parsed.seq_given || s.last_id.ms != parsed.id.ms {
            Some(parsed.id.clone())
        } else {
            s.last_id.incr().filter(|_| s.last_id.seq != u64::MAX)
        }
    } else {
        s.next_auto_id(now_ms())
    };
    let fields: Vec<(Bytes, Bytes)> = args[field_pos..]
        .chunks(2)
        .map(|c| (c[0].clone(), c[1].clone()))
        .collect();
    let result = match id {
        Some(id) => s.append(id, fields),
        None => Err(AppendError::IdTooSmall),
    };
    let id = match result {
        Ok(id) => id,
        Err(e) => {
            if created {
                ctx.db().remove(&key);
            }
            return match e {
                AppendError::IdTooSmall => err(
                    "The ID specified in XADD is equal or smaller than the target stream top item",
                ),
                AppendError::TooLarge => err("Elements are too large to be stored"),
            };
        }
    };
    let trimmed = parsed.trim.as_ref().is_some_and(|t| s.trim(t) > 0);
    ctx.notify(notify::STREAM, "xadd", &key);
    if trimmed {
        ctx.notify(notify::STREAM, "xtrim", &key);
    }
    id_reply(&id)
}

// === XLEN ===

pub fn cmd_xlen(ctx: &mut CommandContext) -> RespValue {
    let key = ctx.args[1].clone();
    match lookup_ro(ctx, &key) {
        Ok(Some(s)) => RespValue::integer(s.len() as i64),
        Ok(None) => RespValue::integer(0),
        Err(e) => e,
    }
}

// === XRANGE / XREVRANGE ===

fn xrange_generic(ctx: &mut CommandContext, rev: bool) -> RespValue {
    let args = ctx.args.clone();
    let (start_arg, end_arg) = if rev {
        (&args[3], &args[2])
    } else {
        (&args[2], &args[3])
    };
    let start = match range_start(start_arg) {
        Ok(id) => id,
        Err(e) => return e,
    };
    let end = match range_end(end_arg) {
        Ok(id) => id,
        Err(e) => return e,
    };
    let mut count: i64 = -1;
    let mut j = 4;
    while j < args.len() {
        if is(&args[j], "COUNT") && j + 1 < args.len() {
            count = match parse_ll(&args[j + 1], None) {
                Ok(v) => v.max(0),
                Err(e) => return e,
            };
            j += 2;
        } else {
            return syntax_err();
        }
    }
    let s = match lookup_ro(ctx, &args[1]) {
        Ok(Some(s)) => s,
        Ok(None) => return RespValue::array(vec![]),
        Err(e) => return e,
    };
    if count == 0 {
        return RespValue::NullArray;
    }
    let limit = if count < 0 {
        usize::MAX
    } else {
        count as usize
    };
    if start > end {
        return RespValue::array(vec![]);
    }
    let range = s.entries.range(start..=end);
    let items: Vec<RespValue> = if rev {
        range
            .rev()
            .take(limit)
            .map(|(id, f)| format_entry(id, f))
            .collect()
    } else {
        range
            .take(limit)
            .map(|(id, f)| format_entry(id, f))
            .collect()
    };
    RespValue::array(items)
}

pub fn cmd_xrange(ctx: &mut CommandContext) -> RespValue {
    xrange_generic(ctx, false)
}

pub fn cmd_xrevrange(ctx: &mut CommandContext) -> RespValue {
    xrange_generic(ctx, true)
}

// === XDEL ===

pub fn cmd_xdel(ctx: &mut CommandContext) -> RespValue {
    let args = ctx.args.clone();
    let s = match lookup(ctx, &args[1]) {
        Ok(Lookup::Found(s)) => s,
        Ok(Lookup::Missing) => return RespValue::integer(0),
        Err(e) => return e,
    };
    let mut ids = Vec::with_capacity(args.len() - 2);
    for a in &args[2..] {
        match parse_strict_id(a, 0) {
            Ok(id) => ids.push(id),
            Err(e) => return e,
        }
    }
    let mut deleted = 0;
    let mut first_entry = false;
    for id in &ids {
        if s.delete_entry(id) {
            if *id == s.first_id {
                first_entry = true;
            }
            if *id > s.max_deleted_entry_id {
                s.max_deleted_entry_id = id.clone();
            }
            deleted += 1;
        }
    }
    if deleted > 0 {
        if s.entries.is_empty() {
            s.first_id = StreamId::zero();
        } else if first_entry && let Some(first) = s.entries.keys().next() {
            s.first_id = first.clone();
        }
        ctx.notify(notify::STREAM, "xdel", &args[1]);
    }
    RespValue::integer(deleted)
}

// === XDELEX / XACKDEL ===

/// How XDELEX / XACKDEL treat references from consumer groups' PELs.
#[derive(Clone, Copy, PartialEq, Eq)]
enum PelMode {
    /// Delete the entry, leaving PEL references (XDEL behaviour).
    KeepRef,
    /// Delete the entry and remove it from every PEL.
    DelRef,
    /// Delete only entries every group has acknowledged.
    Acked,
}

/// XDELEX key [KEEPREF | DELREF | ACKED] IDS numids id [id ...]
pub fn cmd_xdelex(ctx: &mut CommandContext) -> RespValue {
    xdelex_generic(ctx, false)
}

/// XACKDEL key group [KEEPREF | DELREF | ACKED] IDS numids id [id ...]
pub fn cmd_xackdel(ctx: &mut CommandContext) -> RespValue {
    xdelex_generic(ctx, true)
}

/// Valkey's xdelGenericCommand for XDELEX and XACKDEL. Per ID: 1 deleted
/// (or acknowledged), -1 not found (or not pending in the target group),
/// 2 kept because a group still references it (ACKED).
fn xdelex_generic(ctx: &mut CommandContext, has_group: bool) -> RespValue {
    let args = ctx.args.clone();
    let key = &args[1];
    let exists = match lookup_ro(ctx, key) {
        Ok(s) => s.is_some(),
        Err(e) => return e,
    };
    let mut argi = if has_group { 3 } else { 2 };
    let arg = |i: usize| args.get(i).map(|a| a.as_ref()).unwrap_or_default();
    let mode = if arg(argi).eq_ignore_ascii_case(b"KEEPREF") {
        argi += 1;
        PelMode::KeepRef
    } else if arg(argi).eq_ignore_ascii_case(b"DELREF") {
        argi += 1;
        PelMode::DelRef
    } else if arg(argi).eq_ignore_ascii_case(b"ACKED") {
        argi += 1;
        PelMode::Acked
    } else {
        PelMode::KeepRef
    };
    if !arg(argi).eq_ignore_ascii_case(b"IDS") {
        return syntax_err();
    }
    argi += 1;
    let numids = match args.get(argi).and_then(super::parse::int) {
        Some(n) if n > 0 => n as usize,
        _ => return err("Number of IDs must be a positive integer"),
    };
    argi += 1;
    if numids != args.len() - argi {
        return syntax_err();
    }
    let not_found = || RespValue::array(vec![RespValue::integer(-1); numids]);
    if !exists {
        return not_found();
    }
    let group_name = has_group.then(|| args[2].clone());
    let Ok(Lookup::Found(s)) = lookup(ctx, key) else {
        return not_found();
    };
    if let Some(g) = &group_name
        && !s.groups.contains_key(g)
    {
        return not_found();
    }
    let mut ids = Vec::with_capacity(numids);
    for a in &args[argi..] {
        match parse_strict_id(a, 0) {
            Ok(id) => ids.push(id),
            Err(e) => return e,
        }
    }

    let mut resps = vec![1i64; numids];
    let mut acked_flags = vec![false; numids];
    let mut acked = 0u64;
    // Phase 1 (XACKDEL): acknowledge in the target group; an entry not
    // pending there is "not found".
    if let Some(g) = &group_name
        && let Some(group) = s.groups.get_mut(g)
    {
        for (j, id) in ids.iter().enumerate() {
            if group.pel.contains_key(id) {
                remove_nack(group, id);
                acked += 1;
                acked_flags[j] = true;
            } else {
                resps[j] = -1;
            }
        }
    }
    // Phase 2: the other groups' references.
    if mode != PelMode::KeepRef {
        let exists: Vec<bool> = ids.iter().map(|id| s.entries.contains_key(id)).collect();
        for (name, cg) in s.groups.iter_mut() {
            if group_name.as_ref() == Some(name) {
                continue;
            }
            for (j, id) in ids.iter().enumerate() {
                if resps[j] != 1 {
                    continue;
                }
                match mode {
                    PelMode::DelRef => {
                        if cg.pel.contains_key(id) {
                            remove_nack(cg, id);
                            acked += 1;
                        }
                    }
                    _ => {
                        if cg.pel.contains_key(id) || (exists[j] && *id > cg.last_delivered) {
                            resps[j] = 2;
                        }
                    }
                }
            }
        }
        if mode == PelMode::Acked && group_name.is_none() {
            for (j, r) in resps.iter_mut().enumerate() {
                if *r == 1 && !exists[j] {
                    *r = -1;
                }
            }
        }
    }
    // Deletion.
    let mut deleted = 0u64;
    let mut first_entry = false;
    for (j, id) in ids.iter().enumerate() {
        if resps[j] != 1 {
            continue;
        }
        if s.delete_entry(id) {
            deleted += 1;
            if *id == s.first_id {
                first_entry = true;
            }
            if *id > s.max_deleted_entry_id {
                s.max_deleted_entry_id = id.clone();
            }
        } else if !acked_flags[j] {
            resps[j] = -1;
        }
    }
    if deleted > 0 {
        if s.entries.is_empty() {
            s.first_id = StreamId::zero();
        } else if first_entry && let Some(first) = s.entries.keys().next() {
            s.first_id = first.clone();
        }
    }
    ctx.db().record_changes(deleted + acked);
    if deleted > 0 {
        ctx.notify(notify::STREAM, "xdel", key);
    }
    RespValue::array(resps.into_iter().map(RespValue::integer).collect())
}

// === XTRIM ===

pub fn cmd_xtrim(ctx: &mut CommandContext) -> RespValue {
    let args = ctx.args.clone();
    let (parsed, _) = match parse_add_or_trim(&args, false) {
        Ok(v) => v,
        Err(e) => return e,
    };
    let s = match lookup(ctx, &args[1]) {
        Ok(Lookup::Found(s)) => s,
        Ok(Lookup::Missing) => return RespValue::integer(0),
        Err(e) => return e,
    };
    let deleted = parsed.trim.as_ref().map(|t| s.trim(t)).unwrap_or(0);
    if deleted > 0 {
        ctx.notify(notify::STREAM, "xtrim", &args[1]);
    }
    RespValue::integer(deleted as i64)
}

// === XREAD / XREADGROUP ===

/// `streamReplyWithRange` for a consumer group reading new entries.
fn deliver_new(
    s: &mut StreamData,
    group_name: &Bytes,
    consumer: &Bytes,
    start: &StreamId,
    count: usize,
    noack: bool,
    now: u64,
) -> Vec<RespValue> {
    let ids: Vec<StreamId> = s
        .entries
        .range(start.clone()..)
        .take(if count == 0 { usize::MAX } else { count })
        .map(|(id, _)| id.clone())
        .collect();
    let mut out = Vec::with_capacity(ids.len());
    for id in ids {
        let Some(group) = s.groups.get(group_name) else {
            break;
        };
        if id > group.last_delivered {
            let incremental = group.entries_read != INVALID_ENTRIES_READ
                && group.last_delivered >= s.first_id
                && !s.range_has_tombstones(Some(&group.last_delivered), None);
            let estimate = if !incremental && s.entries_added != 0 {
                Some(
                    s.estimate_distance_from_first_ever_entry(&id)
                        .map(|v| v as i64)
                        .unwrap_or(INVALID_ENTRIES_READ),
                )
            } else {
                None
            };
            if let Some(group) = s.groups.get_mut(group_name) {
                if incremental {
                    group.entries_read += 1;
                } else if let Some(v) = estimate {
                    group.entries_read = v;
                }
                group.last_delivered = id.clone();
            }
        }
        if let Some(fields) = s.entries.get(&id) {
            out.push(format_entry(&id, fields));
        }
        if !noack && let Some(group) = s.groups.get_mut(group_name) {
            if group.pel.contains_key(&id) {
                assign_nack(group, &id, consumer);
                if let Some(nack) = group.pel.get_mut(&id) {
                    nack.delivery_time = now;
                    nack.delivery_count = 1;
                }
            } else {
                group.pel.insert(
                    id.clone(),
                    PendingEntry {
                        consumer: consumer.clone(),
                        delivery_time: now,
                        delivery_count: 1,
                    },
                );
                if let Some(c) = group.consumers.get_mut(consumer) {
                    c.pel.insert(id.clone());
                }
            }
            if let Some(c) = group.consumers.get_mut(consumer) {
                c.active_time = now as i64;
            }
        }
    }
    out
}

/// `streamReplyWithRangeFromConsumerPEL`: a consumer's history.
fn deliver_history(
    s: &mut StreamData,
    group_name: &Bytes,
    consumer: &Bytes,
    start: &StreamId,
    count: usize,
    now: u64,
) -> Vec<RespValue> {
    let Some(group) = s.groups.get_mut(group_name) else {
        return Vec::new();
    };
    let Some(c) = group.consumers.get(consumer) else {
        return Vec::new();
    };
    let ids: Vec<StreamId> = c
        .pel
        .range(start.clone()..)
        .take(if count == 0 { usize::MAX } else { count })
        .cloned()
        .collect();
    let mut out = Vec::with_capacity(ids.len());
    for id in ids {
        match s.entries.get(&id) {
            Some(fields) => {
                out.push(format_entry(&id, fields));
                if let Some(nack) = group.pel.get_mut(&id) {
                    nack.delivery_time = now;
                    nack.delivery_count += 1;
                }
            }
            None => out.push(RespValue::array(vec![id_reply(&id), RespValue::NullArray])),
        }
    }
    out
}

fn xread_generic(ctx: &mut CommandContext, xreadgroup: bool) -> RespValue {
    let args = ctx.args.clone();
    let argc = args.len();
    let cmd_name = if xreadgroup { "xreadgroup" } else { "xread" };
    let mut count: i64 = 0;
    let mut streams_arg = 0;
    let mut streams_count = 0;
    let mut noack = false;
    let mut groupname: Option<Bytes> = None;
    let mut consumername: Option<Bytes> = None;

    let mut i = 1;
    while i < argc {
        let moreargs = argc - i - 1;
        let o = &args[i];
        if is(o, "BLOCK") && moreargs > 0 {
            i += 1;
            match parse_ll(&args[i], Some("timeout is not an integer or out of range")) {
                Ok(t) if t < 0 => return err("timeout is negative"),
                Ok(_) => {}
                Err(e) => return e,
            }
        } else if is(o, "COUNT") && moreargs > 0 {
            i += 1;
            count = match parse_ll(&args[i], None) {
                Ok(v) => v.max(0),
                Err(e) => return e,
            };
        } else if is(o, "STREAMS") && moreargs > 0 {
            streams_arg = i + 1;
            streams_count = argc - streams_arg;
            if !streams_count.is_multiple_of(2) {
                return err(&format!(
                    "Unbalanced '{cmd_name}' list of streams: for each stream key an ID or '{}' must be specified.",
                    if xreadgroup { '>' } else { '$' }
                ));
            }
            streams_count /= 2;
            break;
        } else if is(o, "GROUP") && moreargs >= 2 {
            if !xreadgroup {
                return err(
                    "The GROUP option is only supported by XREADGROUP. You called XREAD instead.",
                );
            }
            groupname = Some(args[i + 1].clone());
            consumername = Some(args[i + 2].clone());
            i += 2;
        } else if is(o, "NOACK") {
            if !xreadgroup {
                return err(
                    "The NOACK option is only supported by XREADGROUP. You called XREAD instead.",
                );
            }
            noack = true;
        } else {
            return syntax_err();
        }
        i += 1;
    }

    if streams_arg == 0 {
        return syntax_err();
    }
    if xreadgroup && groupname.is_none() {
        return err("Missing GROUP option for XREADGROUP");
    }

    // Resolve the IDs; `None` stands for ">".
    let mut ids: Vec<Option<StreamId>> = Vec::with_capacity(streams_count);
    for idx in 0..streams_count {
        let key = &args[streams_arg + idx];
        let id_arg = &args[streams_arg + streams_count + idx];
        let s = match lookup_ro(ctx, key) {
            Ok(s) => s,
            Err(e) => return e,
        };
        if let Some(g) = &groupname
            && s.as_ref().is_none_or(|s| !s.groups.contains_key(g))
        {
            return RespValue::error(format!(
                "NOGROUP No such key '{}' or consumer group '{}' in XREADGROUP with GROUP option",
                String::from_utf8_lossy(key),
                String::from_utf8_lossy(g)
            ));
        }
        if id_arg.as_ref() == b"$" {
            if xreadgroup {
                return err(
                    "The $ ID is meaningless in the context of XREADGROUP: you want to read the history of this consumer by specifying a proper ID, or use the > ID to get new messages. The $ ID would just return an empty result set.",
                );
            }
            ids.push(Some(
                s.map(|s| s.last_id.clone()).unwrap_or_else(StreamId::zero),
            ));
        } else if id_arg.as_ref() == b"+" {
            // XREAD's "+": the last entry of the stream (Valkey 8).
            if xreadgroup {
                return err(
                    "The + ID is meaningless in the context of XREADGROUP: you want to read the history of this consumer by specifying a proper ID, or use the > ID to get new messages. The + ID would just return an empty result set.",
                );
            }
            match s.filter(|s| !s.is_empty()) {
                Some(s) => match s.last_id.decr() {
                    Some(id) => ids.push(Some(id)),
                    None => return err("the stream last element ID is 0-0"),
                },
                None => ids.push(Some(StreamId::zero())),
            }
        } else if id_arg.as_ref() == b">" {
            if !xreadgroup {
                return err(
                    "The > ID can be specified only when calling XREADGROUP using the GROUP <group> <consumer> option.",
                );
            }
            ids.push(None);
        } else {
            match parse_strict_id(id_arg, 0) {
                Ok(id) => ids.push(Some(id)),
                Err(e) => return e,
            }
        }
    }

    let now = now_ms();
    let count = count as usize;
    let mut results = Vec::new();
    let mut created_consumers: Vec<Bytes> = Vec::new();
    for (idx, gt) in ids.into_iter().enumerate() {
        let key = args[streams_arg + idx].clone();
        let entries = match (&groupname, &consumername) {
            (Some(g), Some(consumer)) => {
                let Ok(Lookup::Found(s)) = lookup(ctx, &key) else {
                    continue;
                };
                let Some(group) = s.groups.get_mut(g) else {
                    continue;
                };
                if touch_consumer(group, consumer, now) {
                    created_consumers.push(key.clone());
                }
                let last_delivered = group.last_delivered.clone();
                match gt {
                    Some(id) => {
                        let start = id.incr().unwrap_or_else(StreamId::zero);
                        Some(deliver_history(s, g, consumer, &start, count, now))
                    }
                    None => match s.entries.keys().next_back() {
                        Some(maxid) if *maxid > last_delivered => {
                            let start = last_delivered.incr().unwrap_or_else(StreamId::zero);
                            Some(deliver_new(s, g, consumer, &start, count, noack, now))
                        }
                        _ => None,
                    },
                }
            }
            _ => {
                let Ok(Some(s)) = lookup_ro(ctx, &key) else {
                    continue;
                };
                let gt = gt.unwrap_or_else(StreamId::max);
                match s.entries.keys().next_back() {
                    Some(maxid) if *maxid > gt => {
                        let start = gt.incr().unwrap_or_else(StreamId::zero);
                        Some(
                            s.entries
                                .range(start..)
                                .take(if count == 0 { usize::MAX } else { count })
                                .map(|(id, f)| format_entry(id, f))
                                .collect(),
                        )
                    }
                    _ => None,
                }
            }
        };
        if let Some(entries) = entries {
            results.push(RespValue::array(vec![
                RespValue::bulk_string(key),
                RespValue::array(entries),
            ]));
        }
    }

    for key in &created_consumers {
        ctx.notify(notify::STREAM, CREATECONSUMER, key);
    }
    if results.is_empty() {
        RespValue::NullArray
    } else {
        RespValue::array(results)
    }
}

pub fn cmd_xread(ctx: &mut CommandContext) -> RespValue {
    xread_generic(ctx, false)
}

pub fn cmd_xreadgroup(ctx: &mut CommandContext) -> RespValue {
    // Delivering entries or creating/updating a consumer doesn't give other
    // blocked readers anything new, so (as in Valkey) it doesn't wake them.
    // Otherwise two blocked XREADGROUP clients wake each other endlessly.
    let db_index = ctx.db_index;
    let mark = ctx.store.db(db_index).ready_mark();
    let reply = xread_generic(ctx, true);
    ctx.store.db_mut(db_index).unready_since(mark);
    reply
}

// === XGROUP ===

pub fn cmd_xgroup(ctx: &mut CommandContext) -> RespValue {
    let args = ctx.args.clone();
    let sub = match check_subcommand(
        &args,
        &[
            ("create", -5),
            ("setid", -5),
            ("destroy", 4),
            ("createconsumer", 5),
            ("delconsumer", 5),
            ("help", 2),
        ],
    ) {
        Ok(s) => s,
        Err(e) => return e,
    };
    let argc = args.len();
    let mut mkstream = false;
    let mut entries_read = INVALID_ENTRIES_READ;
    let mut exists = false;

    if argc >= 4 {
        let mut i = 5;
        while i < argc {
            if sub == "create" && is(&args[i], "MKSTREAM") {
                mkstream = true;
                i += 1;
            } else if (sub == "create" || sub == "setid")
                && is(&args[i], "ENTRIESREAD")
                && i + 1 < argc
            {
                entries_read = match parse_ll(&args[i + 1], None) {
                    Ok(v) => v,
                    Err(e) => return e,
                };
                if entries_read < 0 && entries_read != INVALID_ENTRIES_READ {
                    return err("value for ENTRIESREAD must be positive or -1");
                }
                i += 2;
            } else {
                return subcommand_syntax_error(&args);
            }
        }
        match lookup_ro(ctx, &args[2]) {
            Ok(found) => exists = found.is_some(),
            Err(e) => return e,
        }
    }

    let key = args.get(2).cloned().unwrap_or_default();
    let grpname = args.get(3).cloned().unwrap_or_default();
    let no_group = || {
        RespValue::error(format!(
            "NOGROUP No such consumer group '{}' for key name '{}'",
            String::from_utf8_lossy(&grpname),
            String::from_utf8_lossy(&key)
        ))
    };

    if argc >= 4 && !mkstream {
        if !exists {
            return err(
                "The XGROUP subcommand requires the key to exist. Note that for CREATE you may want to use the MKSTREAM option to create an empty stream automatically.",
            );
        }
        if let Ok(Some(s)) = lookup_ro(ctx, &key)
            && !s.groups.contains_key(&grpname)
            && matches!(sub.as_str(), "setid" | "createconsumer" | "delconsumer")
        {
            return no_group();
        }
    }

    match sub.as_str() {
        "help" => help_reply(
            "XGROUP",
            &[
                "CREATE <key> <groupname> <id|$> [option]",
                "    Create a new consumer group. Options are:",
                "    * MKSTREAM",
                "      Create the empty stream if it does not exist.",
                "    * ENTRIESREAD entries_read",
                "      Set the group's entries_read counter (internal use).",
                "CREATECONSUMER <key> <groupname> <consumer>",
                "    Create a new consumer in the specified group.",
                "DELCONSUMER <key> <groupname> <consumer>",
                "    Remove the specified consumer.",
                "DESTROY <key> <groupname>",
                "    Remove the specified group.",
                "SETID <key> <groupname> <id|$> [ENTRIESREAD entries_read]",
                "    Set the current group ID and entries_read counter.",
            ],
        ),
        "create" if argc <= 8 => {
            let id = if args[4].as_ref() == b"$" {
                match lookup_ro(ctx, &key) {
                    Ok(Some(s)) => s.last_id.clone(),
                    _ => StreamId::zero(),
                }
            } else {
                match parse_strict_id(&args[4], 0) {
                    Ok(id) => id,
                    Err(e) => return e,
                }
            };
            if !exists {
                ctx.db()
                    .set(key.clone(), RedisObject::Stream(StreamData::new()));
            }
            let Ok(Lookup::Found(s)) = lookup(ctx, &key) else {
                return RespValue::wrong_type();
            };
            if s.groups.contains_key(&grpname) {
                return RespValue::error("BUSYGROUP Consumer Group name already exists");
            }
            s.groups
                .insert(grpname, ConsumerGroup::with_entries_read(id, entries_read));
            ctx.notify(notify::STREAM, "xgroup-create", &key);
            RespValue::ok()
        }
        "setid" if argc == 5 || argc == 7 => {
            let Ok(Lookup::Found(s)) = lookup(ctx, &key) else {
                return no_group();
            };
            let id = if args[4].as_ref() == b"$" {
                s.last_id.clone()
            } else {
                match parse_id(&args[4], 0) {
                    Ok(id) => id,
                    Err(e) => return e,
                }
            };
            match s.groups.get_mut(&grpname) {
                Some(g) => {
                    g.last_delivered = id;
                    g.entries_read = entries_read;
                    ctx.notify(notify::STREAM, "xgroup-setid", &key);
                    RespValue::ok()
                }
                None => no_group(),
            }
        }
        "destroy" => match lookup(ctx, &key) {
            Ok(Lookup::Found(s)) => {
                let destroyed = s.groups.remove(&grpname).is_some();
                if destroyed {
                    ctx.notify(notify::STREAM, "xgroup-destroy", &key);
                }
                RespValue::integer(destroyed as i64)
            }
            _ => RespValue::integer(0),
        },
        "createconsumer" => {
            let consumer = args[4].clone();
            let Ok(Lookup::Found(s)) = lookup(ctx, &key) else {
                return no_group();
            };
            let Some(g) = s.groups.get_mut(&grpname) else {
                return no_group();
            };
            match g.consumers.entry(consumer) {
                std::collections::btree_map::Entry::Occupied(_) => RespValue::integer(0),
                std::collections::btree_map::Entry::Vacant(e) => {
                    e.insert(ConsumerData::new(now_ms()));
                    ctx.notify(notify::STREAM, CREATECONSUMER, &key);
                    RespValue::integer(1)
                }
            }
        }
        "delconsumer" => {
            let Ok(Lookup::Found(s)) = lookup(ctx, &key) else {
                return no_group();
            };
            let Some(g) = s.groups.get_mut(&grpname) else {
                return no_group();
            };
            match g.consumers.remove(&args[4]) {
                Some(c) => {
                    for id in &c.pel {
                        g.pel.remove(id);
                    }
                    ctx.notify(notify::STREAM, "xgroup-delconsumer", &key);
                    RespValue::integer(c.pel.len() as i64)
                }
                None => RespValue::integer(0),
            }
        }
        _ => subcommand_syntax_error(&args),
    }
}

// === XSETID ===

pub fn cmd_xsetid(ctx: &mut CommandContext) -> RespValue {
    let args = ctx.args.clone();
    let id = match parse_strict_id(&args[2], 0) {
        Ok(id) => id,
        Err(e) => return e,
    };
    let mut entries_added: i64 = -1;
    let mut max_xdel_id = StreamId::zero();
    let mut i = 3;
    while i < args.len() {
        let moreargs = args.len() - 1 - i;
        if is(&args[i], "ENTRIESADDED") && moreargs > 0 {
            entries_added = match parse_ll(&args[i + 1], None) {
                Ok(v) => v,
                Err(e) => return e,
            };
            if entries_added < 0 {
                return err("entries_added must be positive");
            }
            i += 2;
        } else if is(&args[i], "MAXDELETEDID") && moreargs > 0 {
            max_xdel_id = match parse_strict_id(&args[i + 1], 0) {
                Ok(v) => v,
                Err(e) => return e,
            };
            if id < max_xdel_id {
                return err(
                    "The ID specified in XSETID is smaller than the provided max_deleted_entry_id",
                );
            }
            i += 2;
        } else {
            return syntax_err();
        }
    }

    let s = match lookup(ctx, &args[1]) {
        Ok(Lookup::Found(s)) => s,
        Ok(Lookup::Missing) => return err("no such key"),
        Err(e) => return e,
    };
    if id < s.max_deleted_entry_id {
        return err("The ID specified in XSETID is smaller than current max_deleted_entry_id");
    }
    if let Some(maxid) = s.entries.keys().next_back() {
        if id < *maxid {
            return err("The ID specified in XSETID is smaller than the target stream top item");
        }
        if entries_added != -1 && s.len() as i64 > entries_added {
            return err(
                "The entries_added specified in XSETID is smaller than the target stream length",
            );
        }
    }
    s.last_id = id;
    if entries_added != -1 {
        s.entries_added = entries_added as u64;
    }
    if !max_xdel_id.is_zero() {
        s.max_deleted_entry_id = max_xdel_id;
    }
    ctx.notify(notify::STREAM, "xsetid", &args[1]);
    RespValue::ok()
}

// === XACK ===

pub fn cmd_xack(ctx: &mut CommandContext) -> RespValue {
    let args = ctx.args.clone();
    let s = match lookup(ctx, &args[1]) {
        Ok(Lookup::Found(s)) => s,
        Ok(Lookup::Missing) => return RespValue::integer(0),
        Err(e) => return e,
    };
    let Some(group) = s.groups.get_mut(&args[2]) else {
        return RespValue::integer(0);
    };
    let mut ids = Vec::with_capacity(args.len() - 3);
    for a in &args[3..] {
        match parse_strict_id(a, 0) {
            Ok(id) => ids.push(id),
            Err(e) => return e,
        }
    }
    let mut acked = 0;
    for id in &ids {
        if group.pel.contains_key(id) {
            remove_nack(group, id);
            acked += 1;
        }
    }
    RespValue::integer(acked)
}

// === XPENDING ===

pub fn cmd_xpending(ctx: &mut CommandContext) -> RespValue {
    let args = ctx.args.clone();
    let argc = args.len();
    let justinfo = argc == 3;
    if argc != 3 && !(6..=9).contains(&argc) {
        return syntax_err();
    }
    let mut minidle: i64 = 0;
    let mut count: i64 = 0;
    let mut range = (StreamId::zero(), StreamId::max());
    let mut consumername: Option<Bytes> = None;
    if argc >= 6 {
        let mut startidx = 3;
        if is(&args[3], "IDLE") {
            minidle = match parse_ll(&args[4], None) {
                Ok(v) => v,
                Err(e) => return e,
            };
            if argc < 8 {
                return syntax_err();
            }
            startidx += 2;
        }
        count = match parse_ll(&args[startidx + 2], None) {
            Ok(v) => v.max(0),
            Err(e) => return e,
        };
        range.0 = match range_start(&args[startidx]) {
            Ok(id) => id,
            Err(e) => return e,
        };
        range.1 = match range_end(&args[startidx + 1]) {
            Ok(id) => id,
            Err(e) => return e,
        };
        if startidx + 3 < argc {
            consumername = Some(args[startidx + 3].clone());
        }
    }

    let s = match lookup_ro(ctx, &args[1]) {
        Ok(s) => s,
        Err(e) => return e,
    };
    let Some(group) = s.and_then(|s| s.groups.get(&args[2])) else {
        return RespValue::error(format!(
            "NOGROUP No such key '{}' or consumer group '{}'",
            String::from_utf8_lossy(&args[1]),
            String::from_utf8_lossy(&args[2])
        ));
    };

    if justinfo {
        let (Some(first), Some(last)) = (group.pel.keys().next(), group.pel.keys().next_back())
        else {
            return RespValue::array(vec![
                RespValue::integer(0),
                RespValue::Null,
                RespValue::Null,
                RespValue::NullArray,
            ]);
        };
        let consumers: Vec<RespValue> = group
            .consumers
            .iter()
            .filter(|(_, c)| !c.pel.is_empty())
            .map(|(name, c)| {
                RespValue::array(vec![
                    RespValue::bulk_string(name.clone()),
                    RespValue::bulk_string(Bytes::from(c.pel.len().to_string())),
                ])
            })
            .collect();
        return RespValue::array(vec![
            RespValue::integer(group.pel.len() as i64),
            id_reply(first),
            id_reply(last),
            RespValue::array(consumers),
        ]);
    }

    let ids: Vec<&StreamId> = match &consumername {
        Some(name) => match group.consumers.get(name) {
            Some(c) => c.pel.range(range.0.clone()..).collect(),
            None => return RespValue::array(vec![]),
        },
        None => group
            .pel
            .range(range.0.clone()..)
            .map(|(id, _)| id)
            .collect(),
    };
    let now = now_ms() as i64;
    let mut out = Vec::new();
    for id in ids {
        if count == 0 || *id > range.1 {
            break;
        }
        let Some(nack) = group.pel.get(id) else {
            continue;
        };
        let idle = now - nack.delivery_time as i64;
        if minidle != 0 && idle < minidle {
            continue;
        }
        count -= 1;
        out.push(RespValue::array(vec![
            id_reply(id),
            RespValue::bulk_string(nack.consumer.clone()),
            RespValue::integer(idle.max(0)),
            RespValue::integer(nack.delivery_count as i64),
        ]));
    }
    RespValue::array(out)
}

// === XCLAIM ===

pub fn cmd_xclaim(ctx: &mut CommandContext) -> RespValue {
    let args = ctx.args.clone();
    let argc = args.len();
    let nogroup = || {
        RespValue::error(format!(
            "NOGROUP No such key '{}' or consumer group '{}'",
            String::from_utf8_lossy(&args[1]),
            String::from_utf8_lossy(&args[2])
        ))
    };
    match lookup_ro(ctx, &args[1]) {
        Ok(Some(s)) if s.groups.contains_key(&args[2]) => {}
        Ok(_) => return nogroup(),
        Err(e) => return e,
    }

    let minidle = match parse_ll(&args[4], Some("Invalid min-idle-time argument for XCLAIM")) {
        Ok(v) => v.max(0),
        Err(e) => return e,
    };

    let mut ids = Vec::new();
    let mut j = 5;
    while j < argc {
        match parse_strict_id(&args[j], 0) {
            Ok(id) => ids.push(id),
            Err(_) => break,
        }
        j += 1;
    }

    let now = now_ms() as i64;
    let mut force = false;
    let mut justid = false;
    let mut deliverytime: i64 = -1;
    let mut retrycount: i64 = -1;
    let mut last_id = StreamId::zero();
    while j < argc {
        let moreargs = argc - 1 - j;
        let opt = &args[j];
        if is(opt, "FORCE") {
            force = true;
        } else if is(opt, "JUSTID") {
            justid = true;
        } else if is(opt, "IDLE") && moreargs > 0 {
            j += 1;
            deliverytime = match parse_ll(&args[j], Some("Invalid IDLE option argument for XCLAIM"))
            {
                Ok(v) => now - v,
                Err(e) => return e,
            };
        } else if is(opt, "TIME") && moreargs > 0 {
            j += 1;
            deliverytime = match parse_ll(&args[j], Some("Invalid TIME option argument for XCLAIM"))
            {
                Ok(v) => v,
                Err(e) => return e,
            };
        } else if is(opt, "RETRYCOUNT") && moreargs > 0 {
            j += 1;
            retrycount = match parse_ll(
                &args[j],
                Some("Invalid RETRYCOUNT option argument for XCLAIM"),
            ) {
                Ok(v) => v,
                Err(e) => return e,
            };
        } else if is(opt, "LASTID") && moreargs > 0 {
            j += 1;
            last_id = match parse_strict_id(&args[j], 0) {
                Ok(v) => v,
                Err(e) => return e,
            };
        } else {
            return err(&format!(
                "Unrecognized XCLAIM option '{}'",
                String::from_utf8_lossy(opt)
            ));
        }
        j += 1;
    }
    if deliverytime < 0 || deliverytime > now {
        deliverytime = now;
    }

    let Ok(Lookup::Found(s)) = lookup(ctx, &args[1]) else {
        return nogroup();
    };
    let consumer = args[3].clone();
    let Some(group) = s.groups.get_mut(&args[2]) else {
        return nogroup();
    };
    if last_id > group.last_delivered {
        group.last_delivered = last_id;
    }
    let created = touch_consumer(group, &consumer, now as u64);

    let mut out = Vec::new();
    for id in ids {
        let exists = s.entries.contains_key(&id);
        let Some(group) = s.groups.get_mut(&args[2]) else {
            break;
        };
        if !exists {
            remove_nack(group, &id);
            continue;
        }
        let mut fresh = false;
        if force && !group.pel.contains_key(&id) {
            group.pel.insert(
                id.clone(),
                PendingEntry {
                    consumer: consumer.clone(),
                    delivery_time: now as u64,
                    delivery_count: 1,
                },
            );
            fresh = true;
        }
        let Some(nack) = group.pel.get(&id) else {
            continue;
        };
        if !fresh && minidle != 0 && now - (nack.delivery_time as i64) < minidle {
            continue;
        }
        assign_nack(group, &id, &consumer);
        if let Some(nack) = group.pel.get_mut(&id) {
            nack.delivery_time = deliverytime as u64;
            if retrycount >= 0 {
                nack.delivery_count = retrycount as u64;
            } else if !justid {
                nack.delivery_count += 1;
            }
        }
        if let Some(c) = group.consumers.get_mut(&consumer) {
            c.active_time = now;
        }
        if justid {
            out.push(id_reply(&id));
        } else if let Some(fields) = s.entries.get(&id) {
            out.push(format_entry(&id, fields));
        }
    }
    if created {
        ctx.notify(notify::STREAM, CREATECONSUMER, &args[1]);
    }
    RespValue::array(out)
}

// === XAUTOCLAIM ===

pub fn cmd_xautoclaim(ctx: &mut CommandContext) -> RespValue {
    const ATTEMPTS_FACTOR: i64 = 10;
    let args = ctx.args.clone();
    let argc = args.len();
    let minidle = match parse_ll(
        &args[4],
        Some("Invalid min-idle-time argument for XAUTOCLAIM"),
    ) {
        Ok(v) => v.max(0),
        Err(e) => return e,
    };
    let start = match range_start(&args[5]) {
        Ok(id) => id,
        Err(e) => return e,
    };
    let mut count: i64 = 100;
    let mut justid = false;
    let mut j = 6;
    while j < argc {
        let moreargs = argc - 1 - j;
        if is(&args[j], "COUNT") && moreargs > 0 {
            let max_count = i64::MAX / 16;
            count = match super::parse::int(&args[j + 1]) {
                Some(v) if (1..=max_count).contains(&v) => v,
                _ => return err("COUNT must be > 0"),
            };
            j += 1;
        } else if is(&args[j], "JUSTID") {
            justid = true;
        } else {
            return syntax_err();
        }
        j += 1;
    }

    let nogroup = || {
        RespValue::error(format!(
            "NOGROUP No such key '{}' or consumer group '{}'",
            String::from_utf8_lossy(&args[1]),
            String::from_utf8_lossy(&args[2])
        ))
    };
    let s = match lookup(ctx, &args[1]) {
        Ok(Lookup::Found(s)) if s.groups.contains_key(&args[2]) => s,
        Ok(_) => return nogroup(),
        Err(e) => return e,
    };
    let consumer = args[3].clone();
    let now = now_ms();
    let Some(group) = s.groups.get_mut(&args[2]) else {
        return nogroup();
    };
    let created = touch_consumer(group, &consumer, now);

    let keys: Vec<StreamId> = group.pel.range(start..).map(|(k, _)| k.clone()).collect();
    let mut attempts = count.saturating_mul(ATTEMPTS_FACTOR);
    let mut claimed = Vec::new();
    let mut deleted_ids = Vec::new();
    let mut i = 0;
    loop {
        if attempts == 0 {
            break;
        }
        attempts -= 1;
        if count == 0 || i >= keys.len() {
            break;
        }
        let id = &keys[i];
        i += 1;
        if !s.entries.contains_key(id) {
            remove_nack(group, id);
            deleted_ids.push(id_reply(id));
            count -= 1;
            continue;
        }
        let Some(nack) = group.pel.get(id) else {
            continue;
        };
        if minidle != 0 && (now as i64 - nack.delivery_time as i64) < minidle {
            continue;
        }
        assign_nack(group, id, &consumer);
        if let Some(nack) = group.pel.get_mut(id) {
            nack.delivery_time = now;
            if !justid {
                nack.delivery_count += 1;
            }
        }
        if justid {
            claimed.push(id_reply(id));
        } else if let Some(fields) = s.entries.get(id) {
            claimed.push(format_entry(id, fields));
        }
        count -= 1;
        if let Some(c) = group.consumers.get_mut(&consumer) {
            c.active_time = now as i64;
        }
    }
    let endid = keys.get(i).cloned().unwrap_or_else(StreamId::zero);
    if created {
        ctx.notify(notify::STREAM, CREATECONSUMER, &args[1]);
    }
    RespValue::array(vec![
        id_reply(&endid),
        RespValue::array(claimed),
        RespValue::array(deleted_ids),
    ])
}

// === XINFO ===

/// `streamReplyWithCGLag`
fn group_lag(s: &StreamData, cg: &ConsumerGroup) -> RespValue {
    let lag = if s.entries_added == 0 || s.entries.is_empty() {
        Some(0)
    } else if cg.last_delivered < s.first_id && s.max_deleted_entry_id < s.first_id {
        Some(s.len() as i64)
    } else if cg.entries_read != INVALID_ENTRIES_READ
        && !s.range_has_tombstones(Some(&cg.last_delivered), None)
    {
        Some(s.entries_added as i64 - cg.entries_read)
    } else {
        s.estimate_distance_from_first_ever_entry(&cg.last_delivered)
            .map(|read| s.entries_added as i64 - read as i64)
    };
    match lag {
        Some(v) => RespValue::integer(v),
        None => RespValue::Null,
    }
}

fn entries_read_reply(cg: &ConsumerGroup) -> RespValue {
    if cg.entries_read != INVALID_ENTRIES_READ {
        RespValue::integer(cg.entries_read)
    } else {
        RespValue::Null
    }
}

/// `rax->numnodes` cannot be reproduced exactly without a radix tree; report
/// the keys plus the root.
fn radix_tree_nodes(s: &StreamData) -> i64 {
    s.nodes.len() as i64 + 1
}

fn xinfo_stream(s: &StreamData, args: &[Bytes]) -> RespValue {
    let opts = &args[3..];
    let mut full = false;
    let mut count: i64 = 10;
    if !opts.is_empty() {
        if (opts.len() != 1 && opts.len() != 3) || !is(&opts[0], "full") {
            return subcommand_syntax_error(args);
        }
        full = true;
        if opts.len() == 3 {
            if !is(&opts[1], "count") {
                return subcommand_syntax_error(args);
            }
            count = match parse_ll(&opts[2], None) {
                Ok(v) if v < 0 => 10,
                Ok(v) => v,
                Err(e) => return e,
            };
        }
    }
    let limit = if count == 0 {
        usize::MAX
    } else {
        count as usize
    };

    let mut out = vec![
        bulk("length"),
        RespValue::integer(s.len() as i64),
        bulk("radix-tree-keys"),
        RespValue::integer(s.nodes.len() as i64),
        bulk("radix-tree-nodes"),
        RespValue::integer(radix_tree_nodes(s)),
        bulk("last-generated-id"),
        id_reply(&s.last_id),
        bulk("max-deleted-entry-id"),
        id_reply(&s.max_deleted_entry_id),
        bulk("entries-added"),
        RespValue::integer(s.entries_added as i64),
        bulk("recorded-first-entry-id"),
        id_reply(&s.first_id),
    ];

    if !full {
        out.push(bulk("groups"));
        out.push(RespValue::integer(s.groups.len() as i64));
        out.push(bulk("first-entry"));
        out.push(match s.entries.iter().next() {
            Some((id, f)) => format_entry(id, f),
            None => RespValue::Null,
        });
        out.push(bulk("last-entry"));
        out.push(match s.entries.iter().next_back() {
            Some((id, f)) => format_entry(id, f),
            None => RespValue::Null,
        });
        return RespValue::array(out);
    }

    out.push(bulk("entries"));
    out.push(RespValue::array(
        s.entries
            .iter()
            .take(limit)
            .map(|(id, f)| format_entry(id, f))
            .collect(),
    ));
    out.push(bulk("groups"));
    let groups = s
        .groups
        .iter()
        .map(|(name, cg)| {
            let pending: Vec<RespValue> = cg
                .pel
                .iter()
                .take(limit)
                .map(|(id, nack)| {
                    RespValue::array(vec![
                        id_reply(id),
                        RespValue::bulk_string(nack.consumer.clone()),
                        RespValue::integer(nack.delivery_time as i64),
                        RespValue::integer(nack.delivery_count as i64),
                    ])
                })
                .collect();
            let consumers: Vec<RespValue> = cg
                .consumers
                .iter()
                .map(|(cname, c)| {
                    let cpending: Vec<RespValue> = c
                        .pel
                        .iter()
                        .take(limit)
                        .filter_map(|id| {
                            cg.pel.get(id).map(|nack| {
                                RespValue::array(vec![
                                    id_reply(id),
                                    RespValue::integer(nack.delivery_time as i64),
                                    RespValue::integer(nack.delivery_count as i64),
                                ])
                            })
                        })
                        .collect();
                    RespValue::array(vec![
                        bulk("name"),
                        RespValue::bulk_string(cname.clone()),
                        bulk("seen-time"),
                        RespValue::integer(c.seen_time as i64),
                        bulk("active-time"),
                        RespValue::integer(c.active_time),
                        bulk("pel-count"),
                        RespValue::integer(c.pel.len() as i64),
                        bulk("pending"),
                        RespValue::array(cpending),
                    ])
                })
                .collect();
            RespValue::array(vec![
                bulk("name"),
                RespValue::bulk_string(name.clone()),
                bulk("last-delivered-id"),
                id_reply(&cg.last_delivered),
                bulk("entries-read"),
                entries_read_reply(cg),
                bulk("lag"),
                group_lag(s, cg),
                bulk("pel-count"),
                RespValue::integer(cg.pel.len() as i64),
                bulk("pending"),
                RespValue::array(pending),
                bulk("consumers"),
                RespValue::array(consumers),
            ])
        })
        .collect();
    out.push(RespValue::array(groups));
    RespValue::array(out)
}

pub fn cmd_xinfo(ctx: &mut CommandContext) -> RespValue {
    let args = ctx.args.clone();
    let sub = match check_subcommand(
        &args,
        &[("consumers", 4), ("groups", 3), ("stream", -3), ("help", 2)],
    ) {
        Ok(s) => s,
        Err(e) => return e,
    };
    if sub == "help" {
        return help_reply(
            "XINFO",
            &[
                "CONSUMERS <key> <groupname>",
                "    Show consumers of <groupname>.",
                "GROUPS <key>",
                "    Show the stream consumer groups.",
                "STREAM <key> [FULL [COUNT <count>]",
                "    Show information about the stream.",
            ],
        );
    }
    let s = match lookup_ro(ctx, &args[2]) {
        Ok(Some(s)) => s,
        Ok(None) => return err("no such key"),
        Err(e) => return e,
    };
    match sub.as_str() {
        "consumers" => {
            let Some(cg) = s.groups.get(&args[3]) else {
                return RespValue::error(format!(
                    "NOGROUP No such consumer group '{}' for key name '{}'",
                    String::from_utf8_lossy(&args[3]),
                    String::from_utf8_lossy(&args[2])
                ));
            };
            let now = now_ms() as i64;
            RespValue::array(
                cg.consumers
                    .iter()
                    .map(|(name, c)| {
                        let inactive = if c.active_time != -1 {
                            now - c.active_time
                        } else {
                            -1
                        };
                        RespValue::array(vec![
                            bulk("name"),
                            RespValue::bulk_string(name.clone()),
                            bulk("pending"),
                            RespValue::integer(c.pel.len() as i64),
                            bulk("idle"),
                            RespValue::integer((now - c.seen_time as i64).max(0)),
                            bulk("inactive"),
                            RespValue::integer(inactive),
                        ])
                    })
                    .collect(),
            )
        }
        "groups" => RespValue::array(
            s.groups
                .iter()
                .map(|(name, cg)| {
                    RespValue::array(vec![
                        bulk("name"),
                        RespValue::bulk_string(name.clone()),
                        bulk("consumers"),
                        RespValue::integer(cg.consumers.len() as i64),
                        bulk("pending"),
                        RespValue::integer(cg.pel.len() as i64),
                        bulk("last-delivered-id"),
                        id_reply(&cg.last_delivered),
                        bulk("entries-read"),
                        entries_read_reply(cg),
                        bulk("lag"),
                        group_lag(s, cg),
                    ])
                })
                .collect(),
        ),
        _ => xinfo_stream(s, &args),
    }
}
