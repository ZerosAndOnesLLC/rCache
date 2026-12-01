//! Sorted-set commands, following Redis 7.2's t_zset.c: argument parsing,
//! error messages, range semantics (rank, score and lex ranges with LIMIT),
//! and the union/intersection/difference family (which also accepts plain
//! sets as inputs, scoring their members 1).

use super::registry::CommandContext;
use crate::notification as notify;
use crate::protocol::RespValue;
use crate::storage::RedisObject;
use crate::storage::types::{ScoreKey, SortedSetData};
use bytes::Bytes;
use std::collections::HashMap;
use std::ops::Bound;

/// Upper bound on the magnitude of a negative ZRANDMEMBER `count` (the
/// with-duplicates form), preventing an unbounded allocation.
const MAX_RAND_COUNT: u64 = 1_000_000;

const ERR_NOT_INT: &str = "ERR value is not an integer or out of range";
const ERR_NOT_POSITIVE: &str = "ERR value is out of range, must be positive";
const ERR_SCORE_RANGE: &str = "ERR min or max is not a float";
const ERR_LEX_RANGE: &str = "ERR min or max not valid string range item";
const ERR_SYNTAX: &str = "ERR syntax error";

fn get_zset<'a>(
    ctx: &'a mut CommandContext,
    key: &Bytes,
) -> Result<Option<&'a SortedSetData>, RespValue> {
    match ctx.db().get(key) {
        Some(RedisObject::SortedSet(z)) => Ok(Some(z)),
        Some(_) => Err(RespValue::wrong_type()),
        None => Ok(None),
    }
}

fn get_zset_mut<'a>(
    ctx: &'a mut CommandContext,
    key: &Bytes,
) -> Result<Option<&'a mut SortedSetData>, RespValue> {
    match ctx.db().get_mut(key) {
        Some(RedisObject::SortedSet(z)) => Ok(Some(z)),
        Some(_) => Err(RespValue::wrong_type()),
        None => Ok(None),
    }
}

fn ensure_zset<'a>(
    ctx: &'a mut CommandContext,
    key: &Bytes,
) -> Result<&'a mut SortedSetData, RespValue> {
    match ctx
        .db()
        .get_or_insert_with(key, || RedisObject::SortedSet(SortedSetData::new()))
    {
        RedisObject::SortedSet(z) => Ok(z),
        _ => Err(RespValue::wrong_type()),
    }
}

/// Type-check `key` without touching it: Ok(true) if it is a non-empty
/// sorted set, Ok(false) if missing.
fn peek_zset(ctx: &mut CommandContext, key: &Bytes) -> Result<bool, RespValue> {
    match ctx.db().get(key) {
        Some(RedisObject::SortedSet(z)) => Ok(!z.is_empty()),
        Some(_) => Err(RespValue::wrong_type()),
        None => Ok(false),
    }
}

/// Delete `key` if it holds an empty sorted set. Returns true if deleted.
fn cleanup_empty_zset(ctx: &mut CommandContext, key: &Bytes) -> bool {
    let db = ctx.db();
    if let Some(RedisObject::SortedSet(z)) = db.get(key)
        && z.is_empty()
    {
        db.remove(key);
        return true;
    }
    false
}

/// After removing members: emit `event`, then delete an emptied set
/// (emitting `del`).
fn after_removal(ctx: &mut CommandContext, key: &Bytes, event: &'static str) {
    ctx.notify(notify::ZSET, event, key);
    if cleanup_empty_zset(ctx, key) {
        ctx.notify(notify::GENERIC, "del", key);
    }
}

fn score_reply(score: f64) -> RespValue {
    RespValue::bulk_string(Bytes::from(super::parse::format_double(score)))
}

/// Parse a double like Redis' `string2d`: the whole argument must be a
/// number (no surrounding spaces, not empty) and NaN is rejected.
fn parse_double(b: &[u8]) -> Option<f64> {
    let v: f64 = std::str::from_utf8(b).ok()?.parse().ok()?;
    (!v.is_nan()).then_some(v)
}

/// Parse a range bound like Valkey's `strtod` use in zslParseRange:
/// leading spaces are skipped, hex floats are accepted, an empty bound is
/// an error.
fn parse_range_double(b: &[u8]) -> Option<f64> {
    if b.is_empty() {
        return None;
    }
    let s = std::str::from_utf8(b).ok()?.trim_start();
    parse_double(s.as_bytes()).or_else(|| super::parse::hex_float(s))
}

fn parse_long(b: &Bytes) -> Result<i64, RespValue> {
    super::parse::int(b).ok_or_else(|| RespValue::error(ERR_NOT_INT))
}

// ---------------------------------------------------------------------------
// Ranges
// ---------------------------------------------------------------------------

struct ScoreRange {
    min: f64,
    max: f64,
    minex: bool,
    maxex: bool,
}

impl ScoreRange {
    fn parse(min: &[u8], max: &[u8]) -> Result<Self, RespValue> {
        let item = |b: &[u8]| -> Option<(f64, bool)> {
            match b.first() {
                Some(b'(') => parse_range_double(&b[1..]).map(|v| (v, true)),
                _ => parse_range_double(b).map(|v| (v, false)),
            }
        };
        match (item(min), item(max)) {
            (Some((min, minex)), Some((max, maxex))) => Ok(ScoreRange {
                min,
                max,
                minex,
                maxex,
            }),
            _ => Err(RespValue::error(ERR_SCORE_RANGE)),
        }
    }

    fn gte_min(&self, v: f64) -> bool {
        if self.minex {
            v > self.min
        } else {
            v >= self.min
        }
    }

    fn lte_max(&self, v: f64) -> bool {
        if self.maxex {
            v < self.max
        } else {
            v <= self.max
        }
    }

    /// Members in range, ascending (or descending when `rev`).
    fn iter<'a>(
        &'a self,
        z: &'a SortedSetData,
        rev: bool,
    ) -> Box<dyn Iterator<Item = &'a ScoreKey> + 'a> {
        if !rev {
            let start = ScoreKey {
                score: self.min,
                member: Bytes::new(),
            };
            Box::new(
                z.scores
                    .range((Bound::Included(start), Bound::Unbounded))
                    .skip_while(move |k| !self.gte_min(k.score))
                    .take_while(move |k| self.lte_max(k.score)),
            )
        } else {
            // Everything with a score <= max sorts before (next_up(max), "").
            let upper = if self.max == f64::INFINITY {
                Bound::Unbounded
            } else {
                Bound::Excluded(ScoreKey {
                    score: self.max.next_up(),
                    member: Bytes::new(),
                })
            };
            Box::new(
                z.scores
                    .range((Bound::Unbounded, upper))
                    .rev()
                    .skip_while(move |k| !self.lte_max(k.score))
                    .take_while(move |k| self.gte_min(k.score)),
            )
        }
    }
}

enum LexBound {
    NegInf,
    PosInf,
    Incl(Bytes),
    Excl(Bytes),
}

struct LexRange {
    min: LexBound,
    max: LexBound,
}

impl LexRange {
    fn parse(min: &Bytes, max: &Bytes) -> Result<Self, RespValue> {
        let item = |b: &Bytes| -> Option<LexBound> {
            match b.first()? {
                b'+' if b.len() == 1 => Some(LexBound::PosInf),
                b'-' if b.len() == 1 => Some(LexBound::NegInf),
                b'[' => Some(LexBound::Incl(b.slice(1..))),
                b'(' => Some(LexBound::Excl(b.slice(1..))),
                _ => None,
            }
        };
        match (item(min), item(max)) {
            (Some(min), Some(max)) => Ok(LexRange { min, max }),
            _ => Err(RespValue::error(ERR_LEX_RANGE)),
        }
    }

    fn gte_min(&self, m: &[u8]) -> bool {
        match &self.min {
            LexBound::NegInf => true,
            LexBound::PosInf => false,
            LexBound::Incl(b) => m >= &b[..],
            LexBound::Excl(b) => m > &b[..],
        }
    }

    fn lte_max(&self, m: &[u8]) -> bool {
        match &self.max {
            LexBound::NegInf => false,
            LexBound::PosInf => true,
            LexBound::Incl(b) => m <= &b[..],
            LexBound::Excl(b) => m < &b[..],
        }
    }

    /// Valkey's zslIsInLexRange: the range is not empty and overlaps the
    /// members at the two ends of the set (in score order).
    fn may_overlap(&self, z: &SortedSetData) -> bool {
        let empty = match (&self.min, &self.max) {
            (LexBound::PosInf, _) | (_, LexBound::NegInf) => true,
            (LexBound::Incl(a), LexBound::Incl(b)) => a > b,
            (LexBound::Incl(a) | LexBound::Excl(a), LexBound::Incl(b) | LexBound::Excl(b)) => {
                a >= b
            }
            _ => false,
        };
        if empty {
            return false;
        }
        match (z.scores.first(), z.scores.last()) {
            (Some(head), Some(tail)) => self.gte_min(&tail.member) && self.lte_max(&head.member),
            _ => false,
        }
    }

    /// Members in range in set order (or reversed). Lex ranges are only
    /// meaningful when all scores are equal; with mixed scores the range is
    /// the run starting at the first member past the start bound, as in
    /// Valkey.
    fn iter<'a>(
        &'a self,
        z: &'a SortedSetData,
        rev: bool,
    ) -> Box<dyn Iterator<Item = &'a ScoreKey> + 'a> {
        if !self.may_overlap(z) {
            return Box::new(std::iter::empty());
        }
        if !rev {
            Box::new(
                z.scores
                    .iter()
                    .skip_while(move |k| !self.gte_min(&k.member))
                    .take_while(move |k| self.lte_max(&k.member)),
            )
        } else {
            Box::new(
                z.scores
                    .iter()
                    .rev()
                    .skip_while(move |k| !self.lte_max(&k.member))
                    .take_while(move |k| self.gte_min(&k.member)),
            )
        }
    }
}

/// Apply LIMIT offset/count: a negative offset yields nothing, a negative
/// count means "all".
fn apply_limit<'a, I: Iterator<Item = &'a ScoreKey> + 'a>(
    it: I,
    offset: i64,
    limit: i64,
) -> Box<dyn Iterator<Item = &'a ScoreKey> + 'a> {
    if offset < 0 {
        return Box::new(std::iter::empty());
    }
    let it = it.skip(offset as usize);
    if limit < 0 {
        Box::new(it)
    } else {
        Box::new(it.take(limit as usize))
    }
}

/// Normalise a rank range Redis-style; None when empty.
fn rank_bounds(len: usize, start: i64, end: i64) -> Option<(usize, usize)> {
    let len = len as i64;
    let mut start = if start < 0 { len + start } else { start };
    let end = if end < 0 { len + end } else { end };
    if start < 0 {
        start = 0;
    }
    if start > end || start >= len {
        return None;
    }
    Some((start as usize, end.min(len - 1) as usize))
}

fn rank_range(z: &SortedSetData, start: i64, end: i64, rev: bool) -> Vec<(Bytes, f64)> {
    let Some((s, e)) = rank_bounds(z.len(), start, end) else {
        return Vec::new();
    };
    let n = e - s + 1;
    let pick = |k: &ScoreKey| (k.member.clone(), k.score);
    if rev {
        z.scores.iter().rev().skip(s).take(n).map(pick).collect()
    } else {
        z.scores.iter().skip(s).take(n).map(pick).collect()
    }
}

#[derive(Clone, Copy, PartialEq)]
enum RangeType {
    Auto,
    Rank,
    Score,
    Lex,
}

fn format_items(items: Vec<(Bytes, f64)>, withscores: bool) -> RespValue {
    let mut out = Vec::with_capacity(items.len() * if withscores { 2 } else { 1 });
    for (m, s) in items {
        out.push(RespValue::bulk_string(m));
        if withscores {
            out.push(score_reply(s));
        }
    }
    RespValue::array(out)
}

/// Redis' zrangeGenericCommand. `first` is the index of the source key;
/// `store` is the ZRANGESTORE destination.
fn zrange_generic(
    ctx: &mut CommandContext,
    first: usize,
    store: Option<Bytes>,
    mut rangetype: RangeType,
    mut rev: Option<bool>,
) -> RespValue {
    let key = ctx.args[first].clone();
    let mut minidx = first + 1;
    let mut maxidx = first + 2;
    let mut withscores = false;
    // XX: a missing key replies with a null array instead of an empty one.
    let mut key_exist = false;
    let (mut offset, mut limit) = (0i64, -1i64);

    let mut j = first + 3;
    while j < ctx.args.len() {
        let left = ctx.args.len() - j - 1;
        let a = &ctx.args[j];
        if store.is_none() && a.eq_ignore_ascii_case(b"WITHSCORES") {
            withscores = true;
        } else if store.is_none() && a.eq_ignore_ascii_case(b"XX") {
            key_exist = true;
        } else if a.eq_ignore_ascii_case(b"LIMIT") && left >= 2 {
            offset = match parse_long(&ctx.args[j + 1]) {
                Ok(v) => v,
                Err(e) => return e,
            };
            limit = match parse_long(&ctx.args[j + 2]) {
                Ok(v) => v,
                Err(e) => return e,
            };
            j += 2;
        } else if rev.is_none() && a.eq_ignore_ascii_case(b"REV") {
            rev = Some(true);
        } else if rangetype == RangeType::Auto && a.eq_ignore_ascii_case(b"BYLEX") {
            rangetype = RangeType::Lex;
        } else if rangetype == RangeType::Auto && a.eq_ignore_ascii_case(b"BYSCORE") {
            rangetype = RangeType::Score;
        } else {
            return RespValue::error(ERR_SYNTAX);
        }
        j += 1;
    }
    let rev = rev.unwrap_or(false);
    if rangetype == RangeType::Auto {
        rangetype = RangeType::Rank;
    }
    if limit != -1 && rangetype == RangeType::Rank {
        return RespValue::error(
            "ERR syntax error, LIMIT is only supported in combination with either BYSCORE or BYLEX",
        );
    }
    if withscores && rangetype == RangeType::Lex {
        return RespValue::error(
            "ERR syntax error, WITHSCORES not supported in combination with BYLEX",
        );
    }
    if rev && rangetype != RangeType::Rank {
        std::mem::swap(&mut minidx, &mut maxidx);
    }

    enum Spec {
        Rank(i64, i64),
        Score(ScoreRange),
        Lex(LexRange),
    }
    let (min, max) = (ctx.args[minidx].clone(), ctx.args[maxidx].clone());
    let spec = match rangetype {
        RangeType::Score => match ScoreRange::parse(&min, &max) {
            Ok(r) => Spec::Score(r),
            Err(e) => return e,
        },
        RangeType::Lex => match LexRange::parse(&min, &max) {
            Ok(r) => Spec::Lex(r),
            Err(e) => return e,
        },
        _ => match (parse_long(&min), parse_long(&max)) {
            (Ok(s), Ok(e)) => Spec::Rank(s, e),
            (Err(e), _) | (_, Err(e)) => return e,
        },
    };

    let items: Vec<(Bytes, f64)> = match get_zset(ctx, &key) {
        Ok(Some(z)) => {
            let pick = |k: &ScoreKey| (k.member.clone(), k.score);
            match &spec {
                Spec::Rank(s, e) => rank_range(z, *s, *e, rev),
                Spec::Score(r) => apply_limit(r.iter(z, rev), offset, limit)
                    .map(pick)
                    .collect(),
                Spec::Lex(r) => apply_limit(r.iter(z, rev), offset, limit)
                    .map(pick)
                    .collect(),
            }
        }
        Ok(None) if key_exist => return RespValue::NullArray,
        Ok(None) => Vec::new(),
        Err(e) => return e,
    };

    match store {
        None => format_items(items, withscores),
        Some(dst) => {
            let n = items.len() as i64;
            let mut result = SortedSetData::new();
            for (m, s) in items {
                result.insert(m, s);
            }
            ctx.db().store_result(
                dst,
                RedisObject::SortedSet(result),
                notify::ZSET,
                "zrangestore",
            );
            RespValue::integer(n)
        }
    }
}

pub fn cmd_zrange(ctx: &mut CommandContext) -> RespValue {
    zrange_generic(ctx, 1, None, RangeType::Auto, None)
}

pub fn cmd_zrangestore(ctx: &mut CommandContext) -> RespValue {
    let dst = ctx.args[1].clone();
    zrange_generic(ctx, 2, Some(dst), RangeType::Auto, None)
}

pub fn cmd_zrevrange(ctx: &mut CommandContext) -> RespValue {
    zrange_generic(ctx, 1, None, RangeType::Rank, Some(true))
}

pub fn cmd_zrangebyscore(ctx: &mut CommandContext) -> RespValue {
    zrange_generic(ctx, 1, None, RangeType::Score, Some(false))
}

pub fn cmd_zrevrangebyscore(ctx: &mut CommandContext) -> RespValue {
    zrange_generic(ctx, 1, None, RangeType::Score, Some(true))
}

pub fn cmd_zrangebylex(ctx: &mut CommandContext) -> RespValue {
    zrange_generic(ctx, 1, None, RangeType::Lex, Some(false))
}

pub fn cmd_zrevrangebylex(ctx: &mut CommandContext) -> RespValue {
    zrange_generic(ctx, 1, None, RangeType::Lex, Some(true))
}

pub fn cmd_zcount(ctx: &mut CommandContext) -> RespValue {
    let key = ctx.args[1].clone();
    let range = match ScoreRange::parse(&ctx.args[2], &ctx.args[3]) {
        Ok(r) => r,
        Err(e) => return e,
    };
    match get_zset(ctx, &key) {
        Ok(Some(z)) => RespValue::integer(range.iter(z, false).count() as i64),
        Ok(None) => RespValue::integer(0),
        Err(e) => e,
    }
}

pub fn cmd_zlexcount(ctx: &mut CommandContext) -> RespValue {
    let key = ctx.args[1].clone();
    let range = match LexRange::parse(&ctx.args[2], &ctx.args[3]) {
        Ok(r) => r,
        Err(e) => return e,
    };
    match get_zset(ctx, &key) {
        Ok(Some(z)) => RespValue::integer(range.iter(z, false).count() as i64),
        Ok(None) => RespValue::integer(0),
        Err(e) => e,
    }
}

fn zremrange_generic(ctx: &mut CommandContext, rangetype: RangeType) -> RespValue {
    let key = ctx.args[1].clone();
    let (a, b) = (ctx.args[2].clone(), ctx.args[3].clone());
    let to_remove: Vec<Bytes> = match rangetype {
        RangeType::Score => {
            let r = match ScoreRange::parse(&a, &b) {
                Ok(r) => r,
                Err(e) => return e,
            };
            match get_zset(ctx, &key) {
                Ok(Some(z)) => r.iter(z, false).map(|k| k.member.clone()).collect(),
                Ok(None) => return RespValue::integer(0),
                Err(e) => return e,
            }
        }
        RangeType::Lex => {
            let r = match LexRange::parse(&a, &b) {
                Ok(r) => r,
                Err(e) => return e,
            };
            match get_zset(ctx, &key) {
                Ok(Some(z)) => r.iter(z, false).map(|k| k.member.clone()).collect(),
                Ok(None) => return RespValue::integer(0),
                Err(e) => return e,
            }
        }
        _ => {
            let (s, e) = match (parse_long(&a), parse_long(&b)) {
                (Ok(s), Ok(e)) => (s, e),
                (Err(e), _) | (_, Err(e)) => return e,
            };
            match get_zset(ctx, &key) {
                Ok(Some(z)) => rank_range(z, s, e, false)
                    .into_iter()
                    .map(|(m, _)| m)
                    .collect(),
                Ok(None) => return RespValue::integer(0),
                Err(e) => return e,
            }
        }
    };
    if to_remove.is_empty() {
        return RespValue::integer(0);
    }
    if let Ok(Some(z)) = get_zset_mut(ctx, &key) {
        for m in &to_remove {
            z.remove(m);
        }
    }
    let event = match rangetype {
        RangeType::Score => "zremrangebyscore",
        RangeType::Lex => "zremrangebylex",
        _ => "zremrangebyrank",
    };
    after_removal(ctx, &key, event);
    RespValue::integer(to_remove.len() as i64)
}

pub fn cmd_zremrangebyscore(ctx: &mut CommandContext) -> RespValue {
    zremrange_generic(ctx, RangeType::Score)
}

pub fn cmd_zremrangebylex(ctx: &mut CommandContext) -> RespValue {
    zremrange_generic(ctx, RangeType::Lex)
}

pub fn cmd_zremrangebyrank(ctx: &mut CommandContext) -> RespValue {
    zremrange_generic(ctx, RangeType::Rank)
}

// ---------------------------------------------------------------------------
// ZADD / ZINCRBY / ZREM / scores
// ---------------------------------------------------------------------------

pub fn cmd_zadd(ctx: &mut CommandContext) -> RespValue {
    zadd_generic(ctx, false)
}

pub fn cmd_zincrby(ctx: &mut CommandContext) -> RespValue {
    zadd_generic(ctx, true)
}

/// ZADD / ZINCRBY (`incr` forced on), following Redis' zaddGenericCommand.
fn zadd_generic(ctx: &mut CommandContext, force_incr: bool) -> RespValue {
    let key = ctx.args[1].clone();
    let (mut nx, mut xx, mut gt, mut lt, mut ch, mut incr) =
        (false, false, false, false, false, force_incr);

    let mut i = 2;
    while i < ctx.args.len() {
        let opt = &ctx.args[i];
        if opt.eq_ignore_ascii_case(b"NX") {
            nx = true;
        } else if opt.eq_ignore_ascii_case(b"XX") {
            xx = true;
        } else if opt.eq_ignore_ascii_case(b"CH") {
            ch = true;
        } else if opt.eq_ignore_ascii_case(b"INCR") {
            incr = true;
        } else if opt.eq_ignore_ascii_case(b"GT") {
            gt = true;
        } else if opt.eq_ignore_ascii_case(b"LT") {
            lt = true;
        } else {
            break;
        }
        i += 1;
    }

    let rest = ctx.args.len() - i;
    if rest == 0 || !rest.is_multiple_of(2) {
        return RespValue::error(ERR_SYNTAX);
    }
    if nx && xx {
        return RespValue::error("ERR XX and NX options at the same time are not compatible");
    }
    if (gt && nx) || (lt && nx) || (gt && lt) {
        return RespValue::error(
            "ERR GT, LT, and/or NX options at the same time are not compatible",
        );
    }
    if incr && rest > 2 {
        return RespValue::error("ERR INCR option supports a single increment-element pair");
    }

    let mut pairs: Vec<(f64, Bytes)> = Vec::with_capacity(rest / 2);
    for c in ctx.args[i..].chunks(2) {
        match parse_double(&c[0]) {
            Some(v) => pairs.push((v, c[1].clone())),
            None => return RespValue::error("ERR value is not a valid float"),
        }
    }

    let exists = match ctx.db().get(&key) {
        Some(RedisObject::SortedSet(_)) => true,
        Some(_) => return RespValue::wrong_type(),
        None => false,
    };
    if !exists && xx {
        return if incr {
            RespValue::Null
        } else {
            RespValue::integer(0)
        };
    }

    let zset = match ensure_zset(ctx, &key) {
        Ok(z) => z,
        Err(e) => return e,
    };
    // Redis sizes a new set from the element count and the first member.
    zset.size_hint(pairs.len(), if exists { 0 } else { pairs[0].1.len() });

    let (mut added, mut updated, mut processed) = (0i64, 0i64, 0usize);
    let mut last_score = 0.0;
    let mut nan = false;
    for (score, member) in pairs {
        match zset.score(&member) {
            Some(cur) => {
                if nx {
                    continue;
                }
                let new = if incr { score + cur } else { score };
                if new.is_nan() {
                    nan = true;
                    break;
                }
                if (lt && new >= cur) || (gt && new <= cur) {
                    continue;
                }
                processed += 1;
                last_score = new;
                if new != cur {
                    zset.insert(member, new);
                    updated += 1;
                }
            }
            None => {
                if xx {
                    continue;
                }
                zset.insert(member, score);
                processed += 1;
                last_score = score;
                added += 1;
            }
        }
    }
    ctx.db().record_changes((added + updated) as u64);
    if added == 0 {
        cleanup_empty_zset(ctx, &key);
    }
    if added > 0 || updated > 0 {
        ctx.notify(notify::ZSET, if incr { "zincr" } else { "zadd" }, &key);
    }
    if nan {
        return RespValue::error("ERR resulting score is not a number (NaN)");
    }

    if incr {
        if processed > 0 {
            score_reply(last_score)
        } else {
            RespValue::Null
        }
    } else {
        RespValue::integer(if ch { added + updated } else { added })
    }
}

pub fn cmd_zrem(ctx: &mut CommandContext) -> RespValue {
    let key = ctx.args[1].clone();
    match peek_zset(ctx, &key) {
        Ok(true) => {}
        Ok(false) => return RespValue::integer(0),
        Err(e) => return e,
    }
    let members: Vec<Bytes> = ctx.args[2..].to_vec();
    let mut removed = 0i64;
    if let Ok(Some(z)) = get_zset_mut(ctx, &key) {
        for m in &members {
            if z.remove(m) {
                removed += 1;
            }
        }
    }
    ctx.db().record_changes(removed as u64);
    if removed > 0 {
        after_removal(ctx, &key, "zrem");
    }
    RespValue::integer(removed)
}

pub fn cmd_zscore(ctx: &mut CommandContext) -> RespValue {
    let key = ctx.args[1].clone();
    let member = ctx.args[2].clone();
    match get_zset(ctx, &key) {
        Ok(Some(z)) => z.score(&member).map(score_reply).unwrap_or(RespValue::Null),
        Ok(None) => RespValue::Null,
        Err(e) => e,
    }
}

pub fn cmd_zmscore(ctx: &mut CommandContext) -> RespValue {
    let key = ctx.args[1].clone();
    let members: Vec<Bytes> = ctx.args[2..].to_vec();
    match get_zset(ctx, &key) {
        Ok(z) => RespValue::array(
            members
                .iter()
                .map(|m| {
                    z.and_then(|z| z.score(m))
                        .map(score_reply)
                        .unwrap_or(RespValue::Null)
                })
                .collect(),
        ),
        Err(e) => e,
    }
}

pub fn cmd_zcard(ctx: &mut CommandContext) -> RespValue {
    let key = ctx.args[1].clone();
    match get_zset(ctx, &key) {
        Ok(Some(z)) => RespValue::integer(z.len() as i64),
        Ok(None) => RespValue::integer(0),
        Err(e) => e,
    }
}

pub fn cmd_zrank(ctx: &mut CommandContext) -> RespValue {
    zrank_generic(ctx, false)
}

pub fn cmd_zrevrank(ctx: &mut CommandContext) -> RespValue {
    zrank_generic(ctx, true)
}

/// ZRANK / ZREVRANK key member [WITHSCORE]
fn zrank_generic(ctx: &mut CommandContext, reverse: bool) -> RespValue {
    let name = if reverse { "zrevrank" } else { "zrank" };
    if ctx.args.len() > 4 {
        return RespValue::wrong_arity(name);
    }
    let key = ctx.args[1].clone();
    let member = ctx.args[2].clone();
    let withscore = match ctx.args.get(3) {
        None => false,
        Some(a) if a.eq_ignore_ascii_case(b"WITHSCORE") => true,
        Some(_) => return RespValue::error(ERR_SYNTAX),
    };
    let missing = if withscore {
        RespValue::NullArray
    } else {
        RespValue::Null
    };
    match get_zset(ctx, &key) {
        Ok(Some(z)) => {
            let rank = if reverse {
                z.rev_rank(&member)
            } else {
                z.rank(&member)
            };
            match (rank, z.score(&member)) {
                (Some(r), Some(score)) if withscore => {
                    RespValue::array(vec![RespValue::integer(r as i64), score_reply(score)])
                }
                (Some(r), _) => RespValue::integer(r as i64),
                _ => missing,
            }
        }
        Ok(None) => missing,
        Err(e) => e,
    }
}

// ---------------------------------------------------------------------------
// Pops
// ---------------------------------------------------------------------------

#[derive(Clone, Copy)]
enum Where {
    Min,
    Max,
}

fn pop_n(ctx: &mut CommandContext, key: &Bytes, wh: Where, count: usize) -> Vec<(Bytes, f64)> {
    let mut out = Vec::new();
    if let Ok(Some(z)) = get_zset_mut(ctx, key) {
        for _ in 0..count {
            let item = match wh {
                Where::Min => z.pop_min(),
                Where::Max => z.pop_max(),
            };
            match item {
                Some(v) => out.push(v),
                None => break,
            }
        }
    }
    if out.is_empty() {
        cleanup_empty_zset(ctx, key);
    } else {
        let event = match wh {
            Where::Min => "zpopmin",
            Where::Max => "zpopmax",
        };
        after_removal(ctx, key, event);
    }
    out
}

fn zpop_minmax(ctx: &mut CommandContext, wh: Where) -> RespValue {
    if ctx.args.len() > 3 {
        return RespValue::error(ERR_SYNTAX);
    }
    let key = ctx.args[1].clone();
    let count = match ctx.args.get(2) {
        None => 1,
        Some(a) => match super::parse::int(a) {
            Some(v) if v >= 0 => v as usize,
            Some(_) => return RespValue::error(ERR_NOT_POSITIVE),
            None => return RespValue::error(ERR_NOT_INT),
        },
    };
    match peek_zset(ctx, &key) {
        Ok(true) => {}
        Ok(false) => return RespValue::array(vec![]),
        Err(e) => return e,
    }
    if count == 0 {
        return RespValue::array(vec![]);
    }
    format_items(pop_n(ctx, &key, wh, count), true)
}

pub fn cmd_zpopmin(ctx: &mut CommandContext) -> RespValue {
    zpop_minmax(ctx, Where::Min)
}

pub fn cmd_zpopmax(ctx: &mut CommandContext) -> RespValue {
    zpop_minmax(ctx, Where::Max)
}

/// BZPOPMIN / BZPOPMAX non-blocking attempt: [key, member, score].
fn bzpop(ctx: &mut CommandContext, wh: Where) -> RespValue {
    let keys: Vec<Bytes> = ctx.args[1..ctx.args.len() - 1].to_vec();
    for key in &keys {
        match peek_zset(ctx, key) {
            Ok(true) => {
                if let Some((m, s)) = pop_n(ctx, key, wh, 1).pop() {
                    return RespValue::array(vec![
                        RespValue::bulk_string(key.clone()),
                        RespValue::bulk_string(m),
                        score_reply(s),
                    ]);
                }
            }
            Ok(false) => continue,
            Err(e) => return e,
        }
    }
    RespValue::NullArray
}

pub fn cmd_bzpopmin(ctx: &mut CommandContext) -> RespValue {
    bzpop(ctx, Where::Min)
}

pub fn cmd_bzpopmax(ctx: &mut CommandContext) -> RespValue {
    bzpop(ctx, Where::Max)
}

/// ZMPOP / BZMPOP: `numkeys_idx` is the position of numkeys.
fn zmpop_generic(ctx: &mut CommandContext, numkeys_idx: usize) -> RespValue {
    let numkeys = match super::parse::int(&ctx.args[numkeys_idx]) {
        Some(v) if v > 0 => v as usize,
        _ => return RespValue::error("ERR numkeys should be greater than 0"),
    };
    let where_idx = match numkeys_idx
        .checked_add(numkeys)
        .and_then(|v| v.checked_add(1))
    {
        Some(v) if v < ctx.args.len() => v,
        _ => return RespValue::error(ERR_SYNTAX),
    };
    let wh = if ctx.args[where_idx].eq_ignore_ascii_case(b"MIN") {
        Where::Min
    } else if ctx.args[where_idx].eq_ignore_ascii_case(b"MAX") {
        Where::Max
    } else {
        return RespValue::error(ERR_SYNTAX);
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
            return RespValue::error(ERR_SYNTAX);
        }
    }
    let count = count.unwrap_or(1);

    let keys: Vec<Bytes> = ctx.args[numkeys_idx + 1..where_idx].to_vec();
    for key in &keys {
        match peek_zset(ctx, key) {
            Ok(true) => {
                let items = pop_n(ctx, key, wh, count);
                return RespValue::array(vec![
                    RespValue::bulk_string(key.clone()),
                    RespValue::array(
                        items
                            .into_iter()
                            .map(|(m, s)| {
                                RespValue::array(vec![RespValue::bulk_string(m), score_reply(s)])
                            })
                            .collect(),
                    ),
                ]);
            }
            Ok(false) => continue,
            Err(e) => return e,
        }
    }
    RespValue::NullArray
}

pub fn cmd_zmpop(ctx: &mut CommandContext) -> RespValue {
    zmpop_generic(ctx, 1)
}

pub fn cmd_bzmpop(ctx: &mut CommandContext) -> RespValue {
    zmpop_generic(ctx, 2)
}

// ---------------------------------------------------------------------------
// ZRANDMEMBER
// ---------------------------------------------------------------------------

pub fn cmd_zrandmember(ctx: &mut CommandContext) -> RespValue {
    let key = ctx.args[1].clone();
    let mut withscores = false;
    let count = match ctx.args.get(2) {
        None => None,
        Some(a) => {
            let l = match super::parse::int(a) {
                Some(i64::MIN) => {
                    return RespValue::error(
                        "ERR value is out of range, value must between -9223372036854775807 \
                         and 9223372036854775807",
                    );
                }
                Some(v) => v,
                None => return RespValue::error(ERR_NOT_INT),
            };
            match ctx.args.len() {
                3 => {}
                4 if ctx.args[3].eq_ignore_ascii_case(b"WITHSCORES") => {
                    withscores = true;
                    if !(-(i64::MAX / 2)..=i64::MAX / 2).contains(&l) {
                        return RespValue::error("ERR value is out of range");
                    }
                }
                _ => return RespValue::error(ERR_SYNTAX),
            }
            Some(l)
        }
    };

    let z = match get_zset(ctx, &key) {
        Ok(Some(z)) => z,
        Ok(None) => {
            return if count.is_some() {
                RespValue::array(vec![])
            } else {
                RespValue::Null
            };
        }
        Err(e) => return e,
    };

    use rand::seq::{IndexedRandom, IteratorRandom};
    let mut rng = rand::rng();
    match count {
        None => match z.random_member() {
            Some((m, _)) => RespValue::bulk_string(m.clone()),
            None => RespValue::Null,
        },
        Some(n) if n >= 0 => {
            let n = (n as usize).min(z.len());
            let picked: Vec<(Bytes, f64)> = z
                .members
                .iter()
                .sample(&mut rng, n)
                .into_iter()
                .map(|(m, s)| (m.clone(), *s))
                .collect();
            format_items(picked, withscores)
        }
        Some(n) => {
            // Negative count allows duplicates; cap the magnitude to avoid an
            // unbounded allocation.
            let n = n.unsigned_abs();
            if n > MAX_RAND_COUNT {
                return RespValue::error("ERR count value is out of range");
            }
            let all: Vec<(&Bytes, &f64)> = z.members.iter().collect();
            let picked: Vec<(Bytes, f64)> = (0..n)
                .filter_map(|_| all.choose(&mut rng).map(|(m, s)| ((*m).clone(), **s)))
                .collect();
            format_items(picked, withscores)
        }
    }
}

// ---------------------------------------------------------------------------
// ZUNION / ZINTER / ZDIFF (+STORE) / ZINTERCARD
// ---------------------------------------------------------------------------

#[derive(Clone, Copy, PartialEq)]
enum SetOp {
    Union,
    Inter,
    Diff,
}

#[derive(Clone, Copy)]
enum Aggregate {
    Sum,
    Min,
    Max,
}

impl Aggregate {
    fn apply(self, a: f64, b: f64) -> f64 {
        match self {
            Aggregate::Sum => {
                let v = a + b;
                // inf + -inf: Redis uses 0 rather than NaN.
                if v.is_nan() { 0.0 } else { v }
            }
            Aggregate::Min => a.min(b),
            Aggregate::Max => a.max(b),
        }
    }
}

/// One input of a set operation: a sorted set, or a plain set scored 1.
struct Source {
    items: HashMap<Bytes, f64>,
    weight: f64,
}

impl Source {
    fn weighted(&self, s: f64) -> f64 {
        let v = s * self.weight;
        if v.is_nan() { 0.0 } else { v }
    }
}

enum Output {
    Reply,
    Store(Bytes),
    Card,
}

fn zsetop_generic(
    ctx: &mut CommandContext,
    numkeys_idx: usize,
    op: SetOp,
    output: Output,
    name: &str,
) -> RespValue {
    let setnum = match super::parse::int(&ctx.args[numkeys_idx]) {
        Some(v) => v,
        None => return RespValue::error(ERR_NOT_INT),
    };
    if setnum < 1 {
        return RespValue::error(format!(
            "ERR at least 1 input key is needed for '{}' command",
            name
        ));
    }
    if setnum as u64 > (ctx.args.len() - numkeys_idx - 1) as u64 {
        return RespValue::error(ERR_SYNTAX);
    }
    let setnum = setnum as usize;
    let first = numkeys_idx + 1;
    let keys: Vec<Bytes> = ctx.args[first..first + setnum].to_vec();

    let mut sources: Vec<Source> = Vec::with_capacity(setnum);
    for key in &keys {
        let items = match ctx.db().get(key) {
            Some(RedisObject::SortedSet(z)) => z.members.clone(),
            Some(RedisObject::Set(s)) => s.iter().map(|m| (m.clone(), 1.0)).collect(),
            Some(_) => return RespValue::wrong_type(),
            None => HashMap::new(),
        };
        sources.push(Source { items, weight: 1.0 });
    }

    let card_only = matches!(output, Output::Card);
    let mut aggregate = Aggregate::Sum;
    let mut withscores = false;
    let mut limit = 0usize;
    let mut j = first + setnum;
    while j < ctx.args.len() {
        let remaining = ctx.args.len() - j;
        let a = &ctx.args[j];
        if op != SetOp::Diff
            && !card_only
            && remaining > setnum
            && a.eq_ignore_ascii_case(b"WEIGHTS")
        {
            for (k, src) in sources.iter_mut().enumerate() {
                match parse_double(&ctx.args[j + 1 + k]) {
                    Some(w) => src.weight = w,
                    None => return RespValue::error("ERR weight value is not a float"),
                }
            }
            j += setnum + 1;
        } else if op != SetOp::Diff
            && !card_only
            && remaining >= 2
            && a.eq_ignore_ascii_case(b"AGGREGATE")
        {
            let v = &ctx.args[j + 1];
            aggregate = if v.eq_ignore_ascii_case(b"SUM") {
                Aggregate::Sum
            } else if v.eq_ignore_ascii_case(b"MIN") {
                Aggregate::Min
            } else if v.eq_ignore_ascii_case(b"MAX") {
                Aggregate::Max
            } else {
                return RespValue::error(ERR_SYNTAX);
            };
            j += 2;
        } else if matches!(output, Output::Reply) && a.eq_ignore_ascii_case(b"WITHSCORES") {
            withscores = true;
            j += 1;
        } else if card_only && remaining >= 2 && a.eq_ignore_ascii_case(b"LIMIT") {
            limit = match super::parse::int(&ctx.args[j + 1]) {
                Some(v) if v >= 0 => v as usize,
                _ => return RespValue::error("ERR LIMIT can't be negative"),
            };
            j += 2;
        } else {
            return RespValue::error(ERR_SYNTAX);
        }
    }

    // Redis processes union/intersection inputs from the smallest up.
    if op != SetOp::Diff {
        sources.sort_by_key(|s| s.items.len());
    }

    let mut result: HashMap<Bytes, f64> = HashMap::new();
    match op {
        SetOp::Inter => {
            let (head, rest) = sources.split_first().expect("setnum >= 1");
            let mut count = 0usize;
            for (m, &s) in &head.items {
                let mut score = head.weighted(s);
                let mut all = true;
                for other in rest {
                    match other.items.get(m) {
                        Some(&os) => score = aggregate.apply(score, other.weighted(os)),
                        None => {
                            all = false;
                            break;
                        }
                    }
                }
                if !all {
                    continue;
                }
                if card_only {
                    count += 1;
                    if limit > 0 && count >= limit {
                        break;
                    }
                } else {
                    result.insert(m.clone(), score);
                }
            }
            if card_only {
                return RespValue::integer(count as i64);
            }
        }
        SetOp::Union => {
            for src in &sources {
                for (m, &s) in &src.items {
                    let v = src.weighted(s);
                    result
                        .entry(m.clone())
                        .and_modify(|cur| *cur = aggregate.apply(*cur, v))
                        .or_insert(v);
                }
            }
        }
        SetOp::Diff => {
            let (head, rest) = sources.split_first().expect("setnum >= 1");
            for (m, &s) in &head.items {
                if !rest.iter().any(|o| o.items.contains_key(m)) {
                    result.insert(m.clone(), s);
                }
            }
        }
    }

    let mut zset = SortedSetData::new();
    for (m, s) in result {
        zset.insert(m, s);
    }
    match output {
        Output::Store(dst) => {
            let n = zset.len() as i64;
            let event = match op {
                SetOp::Union => "zunionstore",
                SetOp::Inter => "zinterstore",
                SetOp::Diff => "zdiffstore",
            };
            ctx.db()
                .store_result(dst, RedisObject::SortedSet(zset), notify::ZSET, event);
            RespValue::integer(n)
        }
        _ => format_items(
            zset.scores
                .iter()
                .map(|k| (k.member.clone(), k.score))
                .collect(),
            withscores,
        ),
    }
}

pub fn cmd_zunionstore(ctx: &mut CommandContext) -> RespValue {
    let dst = ctx.args[1].clone();
    zsetop_generic(ctx, 2, SetOp::Union, Output::Store(dst), "zunionstore")
}

pub fn cmd_zinterstore(ctx: &mut CommandContext) -> RespValue {
    let dst = ctx.args[1].clone();
    zsetop_generic(ctx, 2, SetOp::Inter, Output::Store(dst), "zinterstore")
}

pub fn cmd_zdiffstore(ctx: &mut CommandContext) -> RespValue {
    let dst = ctx.args[1].clone();
    zsetop_generic(ctx, 2, SetOp::Diff, Output::Store(dst), "zdiffstore")
}

pub fn cmd_zunion(ctx: &mut CommandContext) -> RespValue {
    zsetop_generic(ctx, 1, SetOp::Union, Output::Reply, "zunion")
}

pub fn cmd_zinter(ctx: &mut CommandContext) -> RespValue {
    zsetop_generic(ctx, 1, SetOp::Inter, Output::Reply, "zinter")
}

pub fn cmd_zdiff(ctx: &mut CommandContext) -> RespValue {
    zsetop_generic(ctx, 1, SetOp::Diff, Output::Reply, "zdiff")
}

pub fn cmd_zintercard(ctx: &mut CommandContext) -> RespValue {
    zsetop_generic(ctx, 1, SetOp::Inter, Output::Card, "zintercard")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn zset(items: &[(&str, f64)]) -> SortedSetData {
        let mut z = SortedSetData::new();
        for (m, s) in items {
            z.insert(Bytes::from(m.to_string()), *s);
        }
        z
    }

    fn members<'a>(it: impl Iterator<Item = &'a ScoreKey>) -> Vec<String> {
        it.map(|k| String::from_utf8_lossy(&k.member).to_string())
            .collect()
    }

    #[test]
    fn score_ranges() {
        let z = zset(&[("a", 1.0), ("b", 2.0), ("c", 3.0), ("d", 3.0)]);
        let r = ScoreRange::parse(b"(1", b"3").unwrap();
        assert_eq!(members(r.iter(&z, false)), ["b", "c", "d"]);
        assert_eq!(members(r.iter(&z, true)), ["d", "c", "b"]);
        let r = ScoreRange::parse(b"-inf", b"(3").unwrap();
        assert_eq!(members(r.iter(&z, true)), ["b", "a"]);
        assert!(ScoreRange::parse(b"1", b"nan").is_err());
        assert!(ScoreRange::parse(b"x", b"1").is_err());
    }

    #[test]
    fn lex_ranges() {
        let z = zset(&[("a", 0.0), ("b", 0.0), ("c", 0.0), ("d", 0.0)]);
        let lr = |a: &str, b: &str| {
            LexRange::parse(&Bytes::from(a.to_string()), &Bytes::from(b.to_string())).unwrap()
        };
        assert_eq!(members(lr("[b", "(d").iter(&z, false)), ["b", "c"]);
        assert_eq!(members(lr("-", "+").iter(&z, true)), ["d", "c", "b", "a"]);
        assert!(members(lr("+", "-").iter(&z, false)).is_empty());
        assert!(LexRange::parse(&Bytes::from("foo"), &Bytes::from("+")).is_err());
    }

    #[test]
    fn rank_bounds_match_redis() {
        assert_eq!(rank_bounds(4, 0, -1), Some((0, 3)));
        assert_eq!(rank_bounds(4, 0, -5), None);
        assert_eq!(rank_bounds(4, 5, -1), None);
        assert_eq!(rank_bounds(4, -10, 1), Some((0, 1)));
        assert_eq!(rank_bounds(4, 2, 100), Some((2, 3)));
    }
}
