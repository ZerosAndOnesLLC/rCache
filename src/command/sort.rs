//! SORT / SORT_RO, following Redis' sort.c: BY patterns (including hash
//! fields via `->` and constant patterns that skip sorting), GET patterns
//! (including `#`), LIMIT, ASC/DESC, ALPHA and STORE.

use super::registry::CommandContext;
use crate::protocol::RespValue;
use crate::storage::{Database, ListValue, RedisObject};
use bytes::Bytes;
use std::cmp::Ordering;

pub fn cmd_sort(ctx: &mut CommandContext) -> RespValue {
    sort_generic(ctx, false)
}

pub fn cmd_sort_ro(ctx: &mut CommandContext) -> RespValue {
    sort_generic(ctx, true)
}

/// Resolve a BY/GET pattern for one element: `#` is the element itself;
/// otherwise the first `*` is replaced by the element and the result names
/// a string key, or with `->field` a hash field. Patterns without `*`
/// never resolve.
fn lookup_by_pattern(db: &mut Database, pattern: &[u8], subst: &Bytes) -> Option<Bytes> {
    if pattern == b"#" {
        return Some(subst.clone());
    }
    let star = pattern.iter().position(|&c| c == b'*')?;
    let after = &pattern[star + 1..];
    let (postfix, field) = match after.windows(2).position(|w| w == b"->") {
        Some(p) if p + 2 < after.len() => (&after[..p], Some(&after[p + 2..])),
        _ => (after, None),
    };
    let mut key = Vec::with_capacity(star + subst.len() + postfix.len());
    key.extend_from_slice(&pattern[..star]);
    key.extend_from_slice(subst);
    key.extend_from_slice(postfix);
    let key = Bytes::from(key);
    match (db.get(&key)?, field) {
        (RedisObject::String(v), None) => Some(v.clone()),
        (RedisObject::Hash(h), Some(f)) => h.get(f).cloned(),
        _ => None,
    }
}

/// `strtod` as SORT uses it: the whole string must be consumed (leading
/// whitespace allowed, empty means 0), and overflow or NaN is an error.
fn sort_score(b: &[u8]) -> Option<f64> {
    let s = std::str::from_utf8(b).ok()?;
    let t = s.trim_start();
    if t.is_empty() {
        return Some(0.0);
    }
    let v: f64 = t.parse().ok()?;
    if v.is_nan() {
        return None;
    }
    if v.is_infinite() {
        let lower = t.trim_start_matches(['+', '-']).to_ascii_lowercase();
        if lower != "inf" && lower != "infinity" {
            return None; // ERANGE
        }
    }
    Some(v)
}

struct Elem {
    obj: Bytes,
    score: f64,
    /// ALPHA + BY: the looked-up compare value (None if missing).
    cmp: Option<Bytes>,
}

fn sort_generic(ctx: &mut CommandContext, readonly: bool) -> RespValue {
    let mut desc = false;
    let mut alpha = false;
    let mut limit: Option<(i64, i64)> = None;
    let mut store: Option<Bytes> = None;
    let mut sortby: Option<Bytes> = None;
    let mut dontsort = false;
    let mut gets: Vec<Bytes> = Vec::new();

    let args = ctx.args.clone();
    let db = ctx.db_index;
    // BY / GET patterns read arbitrary keys: the user needs read access to
    // every key (computed once, when first needed).
    let mut full_read: Option<bool> = None;
    let mut may_read_all = || {
        *full_read.get_or_insert_with(|| crate::command::acl::current_unrestricted_read(&args, db))
    };
    let mut j = 2;
    while j < args.len() {
        let left = args.len() - j - 1;
        let a = &args[j];
        if a.eq_ignore_ascii_case(b"ASC") {
            desc = false;
        } else if a.eq_ignore_ascii_case(b"DESC") {
            desc = true;
        } else if a.eq_ignore_ascii_case(b"ALPHA") {
            alpha = true;
        } else if a.eq_ignore_ascii_case(b"LIMIT") && left >= 2 {
            match (
                super::parse::int(&args[j + 1]),
                super::parse::int(&args[j + 2]),
            ) {
                (Some(s), Some(c)) => limit = Some((s, c)),
                _ => return RespValue::error("ERR value is not an integer or out of range"),
            }
            j += 2;
        } else if !readonly && a.eq_ignore_ascii_case(b"STORE") && left >= 1 {
            store = Some(args[j + 1].clone());
            j += 1;
        } else if a.eq_ignore_ascii_case(b"BY") && left >= 1 {
            let p = args[j + 1].clone();
            dontsort = !p.contains(&b'*');
            if !dontsort && !may_read_all() {
                return RespValue::error(
                    "ERR BY option of SORT denied due to insufficient ACL permissions.",
                );
            }
            sortby = Some(p);
            j += 1;
        } else if a.eq_ignore_ascii_case(b"GET") && left >= 1 {
            if !may_read_all() {
                return RespValue::error(
                    "ERR GET option of SORT denied due to insufficient ACL permissions.",
                );
            }
            gets.push(args[j + 1].clone());
            j += 1;
        } else {
            return RespValue::error("ERR syntax error");
        }
        j += 1;
    }

    let key = args[1].clone();
    let db = ctx.db();
    enum Kind {
        List,
        Set,
        Zset,
    }
    // Elements in their native order (lists and sorted sets keep it when
    // nothing is sorted).
    let (kind, items): (Kind, Vec<Bytes>) = match db.get(&key) {
        Some(RedisObject::List(l)) => (Kind::List, l.iter().cloned().collect()),
        Some(RedisObject::Set(s)) => (Kind::Set, s.iter().cloned().collect()),
        Some(RedisObject::SortedSet(z)) => (
            Kind::Zset,
            z.scores.iter().map(|k| k.member.clone()).collect(),
        ),
        Some(_) => return RespValue::wrong_type(),
        None => (Kind::List, Vec::new()),
    };

    // A set has no order of its own: when storing, sort it alphabetically
    // so the result is deterministic.
    if dontsort && matches!(kind, Kind::Set) && store.is_some() {
        dontsort = false;
        alpha = true;
        sortby = None;
    }

    let len = items.len() as i64;
    let (limit_start, limit_count) = limit.unwrap_or((0, -1));
    let mut start = limit_start.max(0).min(len);
    let count = limit_count.max(-1).min(len);
    let mut end = if count < 0 {
        len - 1
    } else {
        start + count - 1
    };
    if start >= len {
        start = len - 1;
        end = len - 2;
    }
    if end >= len {
        end = len - 1;
    }

    let mut vector: Vec<Elem> = if dontsort && !matches!(kind, Kind::Set) {
        // Native order, honouring DESC, with LIMIT applied directly.
        let ordered: Box<dyn Iterator<Item = Bytes>> = if desc {
            Box::new(items.into_iter().rev())
        } else {
            Box::new(items.into_iter())
        };
        let picked: Vec<Elem> = if end >= start {
            ordered
                .skip(start as usize)
                .take((end - start + 1) as usize)
                .map(|obj| Elem {
                    obj,
                    score: 0.0,
                    cmp: None,
                })
                .collect()
        } else {
            Vec::new()
        };
        end -= start;
        start = 0;
        picked
    } else {
        items
            .into_iter()
            .map(|obj| Elem {
                obj,
                score: 0.0,
                cmp: None,
            })
            .collect()
    };

    let mut conversion_error = false;
    if !dontsort {
        for e in vector.iter_mut() {
            let byval = match &sortby {
                Some(p) => match lookup_by_pattern(db, p, &e.obj) {
                    Some(v) => v,
                    None => continue,
                },
                None => e.obj.clone(),
            };
            if alpha {
                if sortby.is_some() {
                    e.cmp = Some(byval);
                }
            } else {
                match sort_score(&byval) {
                    Some(v) => e.score = v,
                    None => conversion_error = true,
                }
            }
        }
        let by_pattern = sortby.is_some();
        vector.sort_by(|a, b| {
            let ord = if !alpha {
                a.score
                    .partial_cmp(&b.score)
                    .unwrap_or(Ordering::Equal)
                    .then_with(|| a.obj.cmp(&b.obj))
            } else if by_pattern {
                match (&a.cmp, &b.cmp) {
                    (Some(x), Some(y)) => x.cmp(y),
                    (None, None) => Ordering::Equal,
                    (None, _) => Ordering::Less,
                    (_, None) => Ordering::Greater,
                }
            } else {
                a.obj.cmp(&b.obj)
            };
            if desc { ord.reverse() } else { ord }
        });
    }

    if conversion_error {
        return RespValue::error("ERR One or more scores can't be converted into double");
    }

    let range = if end >= start && start >= 0 {
        &vector[start as usize..=end as usize]
    } else {
        &vector[0..0]
    };

    match store {
        None => {
            let mut out = Vec::with_capacity(range.len() * gets.len().max(1));
            for e in range {
                if gets.is_empty() {
                    out.push(RespValue::bulk_string(e.obj.clone()));
                }
                for g in &gets {
                    out.push(match lookup_by_pattern(db, g, &e.obj) {
                        Some(v) => RespValue::bulk_string(v),
                        None => RespValue::Null,
                    });
                }
            }
            RespValue::array(out)
        }
        Some(dest) => {
            let mut out: Vec<Bytes> = Vec::with_capacity(range.len() * gets.len().max(1));
            for e in range {
                if gets.is_empty() {
                    out.push(e.obj.clone());
                }
                for g in &gets {
                    out.push(lookup_by_pattern(db, g, &e.obj).unwrap_or_default());
                }
            }
            let n = out.len() as i64;
            db.store_result(
                dest,
                RedisObject::List(ListValue::from(out)),
                crate::notification::LIST,
                "sortstore",
            );
            RespValue::integer(n)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sort_scores_follow_strtod() {
        assert_eq!(sort_score(b""), Some(0.0));
        assert_eq!(sort_score(b" 1.5"), Some(1.5));
        assert_eq!(sort_score(b"-inf"), Some(f64::NEG_INFINITY));
        assert_eq!(sort_score(b"1e400"), None);
        assert_eq!(sort_score(b"nan"), None);
        assert_eq!(sort_score(b"1x"), None);
    }

    #[test]
    fn patterns_resolve_keys_and_hash_fields() {
        let mut db = Database::new();
        db.set(Bytes::from("w_1"), RedisObject::String(Bytes::from("10")));
        let mut h = crate::storage::HashValue::new();
        h.insert(Bytes::from("f"), Bytes::from("20"));
        db.set(Bytes::from("o_1"), RedisObject::Hash(h));
        let one = Bytes::from("1");
        assert_eq!(lookup_by_pattern(&mut db, b"#", &one), Some(one.clone()));
        assert_eq!(
            lookup_by_pattern(&mut db, b"w_*", &one),
            Some(Bytes::from("10"))
        );
        assert_eq!(
            lookup_by_pattern(&mut db, b"o_*->f", &one),
            Some(Bytes::from("20"))
        );
        assert_eq!(lookup_by_pattern(&mut db, b"o_*->g", &one), None);
        assert_eq!(lookup_by_pattern(&mut db, b"w_*->f", &one), None);
        assert_eq!(lookup_by_pattern(&mut db, b"const", &one), None);
    }
}
