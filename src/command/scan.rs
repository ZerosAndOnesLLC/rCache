use super::registry::CommandContext;
use crate::protocol::RespValue;
use crate::storage::RedisObject;
use crate::storage::db::glob_match;
use bytes::Bytes;

pub fn cmd_scan(ctx: &mut CommandContext) -> RespValue {
    let cursor = match super::parse::usize_(&ctx.args[1]) {
        Some(v) => v,
        None => return RespValue::error("ERR value is not an integer or out of range"),
    };

    let mut pattern: Option<String> = None;
    let mut count = 10usize;
    let mut type_filter: Option<String> = None;

    let mut i = 2;
    while i < ctx.args.len() {
        let opt = String::from_utf8_lossy(&ctx.args[i]).to_uppercase();
        match opt.as_str() {
            "MATCH" => {
                i += 1;
                if i < ctx.args.len() {
                    pattern = Some(String::from_utf8_lossy(&ctx.args[i]).to_string());
                }
            }
            "COUNT" => {
                i += 1;
                if i < ctx.args.len() {
                    count = String::from_utf8_lossy(&ctx.args[i]).parse().unwrap_or(10);
                }
            }
            "TYPE" => {
                i += 1;
                if i < ctx.args.len() {
                    let name = String::from_utf8_lossy(&ctx.args[i]).to_string();
                    // Valkey's object type names (getObjectTypeByName), plus
                    // rCache's JSON documents.
                    const TYPES: &[&str] = &[
                        "string", "list", "set", "zset", "hash", "stream", "pathhash", "json",
                    ];
                    if !TYPES.iter().any(|t| t.eq_ignore_ascii_case(&name)) {
                        return RespValue::error(format!("ERR unknown type name '{name}'"));
                    }
                    type_filter = Some(name);
                }
            }
            _ => {}
        }
        i += 1;
    }

    let (new_cursor, keys) =
        ctx.db()
            .scan(cursor, pattern.as_deref(), count, type_filter.as_deref());

    RespValue::array(vec![
        RespValue::bulk_string(Bytes::from(new_cursor.to_string())),
        RespValue::array(keys.into_iter().map(RespValue::bulk_string).collect()),
    ])
}

pub fn cmd_sscan(ctx: &mut CommandContext) -> RespValue {
    let key = ctx.args[1].clone();
    let cursor = match super::parse::usize_(&ctx.args[2]) {
        Some(v) => v,
        None => return RespValue::error("ERR value is not an integer or out of range"),
    };

    let mut pattern: Option<String> = None;
    let mut count = 10usize;

    let mut i = 3;
    while i < ctx.args.len() {
        let opt = String::from_utf8_lossy(&ctx.args[i]).to_uppercase();
        match opt.as_str() {
            "MATCH" => {
                i += 1;
                if i < ctx.args.len() {
                    pattern = Some(String::from_utf8_lossy(&ctx.args[i]).to_string());
                }
            }
            "COUNT" => {
                i += 1;
                if i < ctx.args.len() {
                    count = String::from_utf8_lossy(&ctx.args[i]).parse().unwrap_or(10);
                }
            }
            _ => {}
        }
        i += 1;
    }

    let db = ctx.db();
    match db.get(&key) {
        Some(RedisObject::Set(set)) => {
            let (new_cursor, items) = scan_collection(
                set.iter().map(|m| (m, ())),
                cursor,
                count,
                pattern.as_deref(),
            );
            RespValue::array(vec![
                RespValue::bulk_string(Bytes::from(new_cursor.to_string())),
                RespValue::array(
                    items
                        .into_iter()
                        .map(|(b, _)| RespValue::bulk_string(b.clone()))
                        .collect(),
                ),
            ])
        }
        Some(_) => RespValue::wrong_type(),
        None => RespValue::array(vec![
            RespValue::bulk_string(Bytes::from("0")),
            RespValue::array(vec![]),
        ]),
    }
}

pub fn cmd_hscan(ctx: &mut CommandContext) -> RespValue {
    let key = ctx.args[1].clone();
    let cursor = match super::parse::usize_(&ctx.args[2]) {
        Some(v) => v,
        None => return RespValue::error("ERR value is not an integer or out of range"),
    };

    let mut pattern: Option<String> = None;
    let mut count = 10usize;

    let mut i = 3;
    while i < ctx.args.len() {
        let opt = String::from_utf8_lossy(&ctx.args[i]).to_uppercase();
        match opt.as_str() {
            "MATCH" => {
                i += 1;
                if i < ctx.args.len() {
                    pattern = Some(String::from_utf8_lossy(&ctx.args[i]).to_string());
                }
            }
            "COUNT" => {
                i += 1;
                if i < ctx.args.len() {
                    count = String::from_utf8_lossy(&ctx.args[i]).parse().unwrap_or(10);
                }
            }
            _ => {}
        }
        i += 1;
    }

    let db = ctx.db();
    match db.get(&key) {
        Some(RedisObject::Hash(hash)) => {
            let (new_cursor, matched) =
                scan_collection(hash.iter(), cursor, count, pattern.as_deref());
            let mut items = Vec::new();
            for (k, v) in matched {
                items.push(RespValue::bulk_string(k.clone()));
                items.push(RespValue::bulk_string(v.clone()));
            }
            RespValue::array(vec![
                RespValue::bulk_string(Bytes::from(new_cursor.to_string())),
                RespValue::array(items),
            ])
        }
        Some(_) => RespValue::wrong_type(),
        None => RespValue::array(vec![
            RespValue::bulk_string(Bytes::from("0")),
            RespValue::array(vec![]),
        ]),
    }
}

pub fn cmd_zscan(ctx: &mut CommandContext) -> RespValue {
    let key = ctx.args[1].clone();
    let cursor = match super::parse::usize_(&ctx.args[2]) {
        Some(v) => v,
        None => return RespValue::error("ERR value is not an integer or out of range"),
    };

    let mut pattern: Option<String> = None;
    let mut count = 10usize;

    let mut i = 3;
    while i < ctx.args.len() {
        let opt = String::from_utf8_lossy(&ctx.args[i]).to_uppercase();
        match opt.as_str() {
            "MATCH" => {
                i += 1;
                if i < ctx.args.len() {
                    pattern = Some(String::from_utf8_lossy(&ctx.args[i]).to_string());
                }
            }
            "COUNT" => {
                i += 1;
                if i < ctx.args.len() {
                    count = String::from_utf8_lossy(&ctx.args[i]).parse().unwrap_or(10);
                }
            }
            _ => {}
        }
        i += 1;
    }

    let db = ctx.db();
    match db.get(&key) {
        Some(RedisObject::SortedSet(zset)) => {
            let (new_cursor, matched) =
                scan_collection(zset.members.iter(), cursor, count, pattern.as_deref());
            let mut items = Vec::new();
            for (m, s) in matched {
                items.push(RespValue::bulk_string(m.clone()));
                items.push(RespValue::bulk_string(Bytes::from(
                    super::parse::format_double(*s),
                )));
            }
            RespValue::array(vec![
                RespValue::bulk_string(Bytes::from(new_cursor.to_string())),
                RespValue::array(items),
            ])
        }
        Some(_) => RespValue::wrong_type(),
        None => RespValue::array(vec![
            RespValue::bulk_string(Bytes::from("0")),
            RespValue::array(vec![]),
        ]),
    }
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
    cursor: usize,
    count: usize,
    pattern: Option<&str>,
) -> (u64, Vec<(&'a Bytes, T)>) {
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
        .filter(|(_, m, _)| match pattern {
            Some(p) => glob_match(p, &String::from_utf8_lossy(m)),
            None => true,
        })
        .map(|(_, m, v)| (m, v))
        .collect();
    (next, out)
}
