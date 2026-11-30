use super::registry::CommandContext;
use crate::protocol::RespValue;
use crate::storage::RedisObject;
use crate::storage::db::glob_match;
use bytes::Bytes;

/// What is being scanned: the keyspace or a collection of a given type.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Target {
    Keys,
    Set,
    Hash,
    Zset,
}

/// Options shared by SCAN, SSCAN, HSCAN and ZSCAN.
struct ScanOpts {
    pattern: Option<String>,
    count: usize,
    type_filter: Option<String>,
    /// NOVALUES (HSCAN) / NOSCORES (ZSCAN).
    only_keys: bool,
}

/// Type names SCAN's TYPE filter knows.
const TYPE_NAMES: &[&str] = &[
    "string", "list", "set", "zset", "hash", "stream", "pathhash", "json",
];

/// Valkey's parseScanCursorOrReply.
fn parse_cursor(arg: &Bytes) -> Result<usize, RespValue> {
    super::parse::u64_(arg)
        .filter(|_| !arg.starts_with(b"+"))
        .map(|c| c as usize)
        .ok_or_else(|| RespValue::error("ERR invalid cursor"))
}

/// Valkey's parseScanOptionsOrReply.
fn parse_opts(args: &[Bytes], start: usize, target: Target) -> Result<ScanOpts, RespValue> {
    let mut opts = ScanOpts {
        pattern: None,
        count: 10,
        type_filter: None,
        only_keys: false,
    };
    let mut i = start;
    while i < args.len() {
        let opt = args[i].as_ref();
        let has_value = i + 1 < args.len();
        if opt.eq_ignore_ascii_case(b"COUNT") && has_value {
            let n = super::parse::int(&args[i + 1])
                .ok_or_else(|| RespValue::error("ERR value is not an integer or out of range"))?;
            if n < 1 {
                return Err(RespValue::error("ERR syntax error"));
            }
            opts.count = n as usize;
            i += 2;
        } else if opt.eq_ignore_ascii_case(b"MATCH") && has_value {
            let pat = String::from_utf8_lossy(&args[i + 1]).to_string();
            opts.pattern = (pat != "*").then_some(pat);
            i += 2;
        } else if opt.eq_ignore_ascii_case(b"TYPE") && target == Target::Keys && has_value {
            let name = String::from_utf8_lossy(&args[i + 1]).to_string();
            if !TYPE_NAMES.iter().any(|t| t.eq_ignore_ascii_case(&name)) {
                return Err(RespValue::error(format!("ERR unknown type name '{name}'")));
            }
            opts.type_filter = Some(name.to_ascii_lowercase());
            i += 2;
        } else if opt.eq_ignore_ascii_case(b"NOVALUES") {
            if target != Target::Hash {
                return Err(RespValue::error(
                    "ERR NOVALUES option can only be used in HSCAN",
                ));
            }
            opts.only_keys = true;
            i += 1;
        } else if opt.eq_ignore_ascii_case(b"NOSCORES") {
            if target != Target::Zset {
                return Err(RespValue::error(
                    "ERR NOSCORES option can only be used in ZSCAN",
                ));
            }
            opts.only_keys = true;
            i += 1;
        } else {
            return Err(RespValue::error("ERR syntax error"));
        }
    }
    Ok(opts)
}

fn empty_scan() -> RespValue {
    RespValue::array(vec![
        RespValue::bulk_string(Bytes::from_static(b"0")),
        RespValue::array(vec![]),
    ])
}

fn scan_reply(cursor: u64, items: Vec<RespValue>) -> RespValue {
    RespValue::array(vec![
        RespValue::bulk_string(Bytes::from(cursor.to_string())),
        RespValue::array(items),
    ])
}

pub fn cmd_scan(ctx: &mut CommandContext) -> RespValue {
    let cursor = match parse_cursor(&ctx.args[1]) {
        Ok(c) => c,
        Err(e) => return e,
    };
    let opts = match parse_opts(&ctx.args, 2, Target::Keys) {
        Ok(o) => o,
        Err(e) => return e,
    };
    let (new_cursor, keys) = ctx.db().scan(
        cursor,
        opts.pattern.as_deref(),
        opts.count,
        opts.type_filter.as_deref(),
    );
    scan_reply(
        new_cursor as u64,
        keys.into_iter().map(RespValue::bulk_string).collect(),
    )
}

/// The collection-scan prologue: cursor, key lookup (a missing key is an
/// empty scan, whatever the options), type check, then the options.
fn collection_scan(
    ctx: &mut CommandContext,
    target: Target,
    scan: impl FnOnce(&RedisObject, usize, &ScanOpts) -> Option<RespValue>,
) -> RespValue {
    let cursor = match parse_cursor(&ctx.args[2]) {
        Ok(c) => c,
        Err(e) => return e,
    };
    let args = &ctx.args;
    let Some(obj) = ctx.store.db_mut(ctx.db_index).get(&args[1]) else {
        return empty_scan();
    };
    let type_ok = matches!(
        (target, obj),
        (Target::Set, RedisObject::Set(_))
            | (Target::Hash, RedisObject::Hash(_))
            | (Target::Zset, RedisObject::SortedSet(_))
    );
    if !type_ok {
        return RespValue::wrong_type();
    }
    let opts = match parse_opts(args, 3, target) {
        Ok(o) => o,
        Err(e) => return e,
    };
    scan(obj, cursor, &opts).unwrap_or_else(RespValue::wrong_type)
}

pub fn cmd_sscan(ctx: &mut CommandContext) -> RespValue {
    collection_scan(ctx, Target::Set, |obj, cursor, opts| {
        let RedisObject::Set(set) = obj else {
            return None;
        };
        let (next, items) = scan_collection(
            set.iter().map(|m| (m, ())),
            set.encoding() != "hashtable",
            cursor,
            opts.count,
            opts.pattern.as_deref(),
        );
        Some(scan_reply(
            next,
            items
                .into_iter()
                .map(|(b, _)| RespValue::bulk_string(b.clone()))
                .collect(),
        ))
    })
}

pub fn cmd_hscan(ctx: &mut CommandContext) -> RespValue {
    collection_scan(ctx, Target::Hash, |obj, cursor, opts| {
        let RedisObject::Hash(hash) = obj else {
            return None;
        };
        let (next, matched) = scan_collection(
            hash.live_iter(),
            hash.encoding() == "listpack",
            cursor,
            opts.count,
            opts.pattern.as_deref(),
        );
        let mut items = Vec::with_capacity(matched.len() * 2);
        for (k, v) in matched {
            items.push(RespValue::bulk_string(k.clone()));
            if !opts.only_keys {
                items.push(RespValue::bulk_string(v.clone()));
            }
        }
        Some(scan_reply(next, items))
    })
}

pub fn cmd_zscan(ctx: &mut CommandContext) -> RespValue {
    collection_scan(ctx, Target::Zset, |obj, cursor, opts| {
        let RedisObject::SortedSet(zset) = obj else {
            return None;
        };
        let compact = !zset.converted
            && crate::storage::encoding::zset_encoding(zset.hw_len, zset.hw_elem) == "listpack";
        let members: Box<dyn Iterator<Item = (&Bytes, &f64)>> = if compact {
            Box::new(zset.scores.iter().map(|k| (&k.member, &k.score)))
        } else {
            Box::new(zset.members.iter())
        };
        let (next, matched) = scan_collection(
            members,
            compact,
            cursor,
            opts.count,
            opts.pattern.as_deref(),
        );
        let mut items = Vec::with_capacity(matched.len() * 2);
        for (m, s) in matched {
            items.push(RespValue::bulk_string(m.clone()));
            if !opts.only_keys {
                items.push(RespValue::bulk_string(Bytes::from(
                    super::parse::format_double(*s),
                )));
            }
        }
        Some(scan_reply(next, items))
    })
}

/// Position of a member in the cursor space: a fixed hash, so the cursor
/// stays valid while the collection changes between calls.
fn cursor_hash(b: &[u8]) -> u64 {
    use std::hash::{Hash, Hasher};
    let mut h = std::collections::hash_map::DefaultHasher::new();
    b.hash(&mut h);
    // 63 bits, so "last + 1" never overflows.
    h.finish() >> 1
}

/// Scan a collection by hash order: return up to `count` elements whose hash
/// is at least `cursor` (plus any that share the last hash), and the cursor
/// to continue from (0 when done). Like Redis' SSCAN/HSCAN/ZSCAN, every
/// element present for the whole iteration is returned at least once even
/// if others are added or removed in between. MATCH filters after selection.
pub(crate) fn scan_collection<'a, T>(
    items: impl Iterator<Item = (&'a Bytes, T)>,
    compact: bool,
    cursor: usize,
    count: usize,
    pattern: Option<&str>,
) -> (u64, Vec<(&'a Bytes, T)>) {
    let matches = |m: &Bytes| match pattern {
        Some(p) => glob_match(p, &String::from_utf8_lossy(m)),
        None => true,
    };
    // A compact (listpack / intset) collection is returned whole, in its
    // own order, with cursor 0, as Valkey does.
    if compact {
        return (0, items.filter(|(m, _)| matches(m)).collect());
    }
    let cursor = cursor as u64;
    let mut cands: Vec<(u64, &'a Bytes, T)> = items
        .filter_map(|(m, v)| {
            let h = cursor_hash(m);
            (h >= cursor).then_some((h, m, v))
        })
        .collect();
    cands.sort_unstable_by_key(|c| c.0);
    let count = count.max(1);
    let mut take = cands.len().min(count);
    while take > 0 && take < cands.len() && cands[take].0 == cands[take - 1].0 {
        take += 1;
    }
    let next = if take < cands.len() {
        cands[take - 1].0 + 1
    } else {
        0
    };
    cands.truncate(take);
    let out = cands
        .into_iter()
        .filter(|(_, m, _)| matches(m))
        .map(|(_, m, v)| (m, v))
        .collect();
    (next, out)
}
