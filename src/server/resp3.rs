//! RESP3 reply shaping.
//!
//! Command handlers produce RESP2-shaped replies (flat arrays, scores as bulk
//! strings). For clients that negotiated RESP3 via `HELLO 3`, this module
//! reshapes replies the way Redis 7 does: maps for field/value replies, sets
//! for set replies, doubles for scores, `[member, score]` pairs for
//! WITHSCORES, verbatim text for INFO, and `_` for every null.
//!
//! Applied only at the connection layer, so Lua scripts and the HTTP API keep
//! RESP2 shapes.

use bytes::Bytes;

use crate::protocol::RespValue;

/// What the shaping step needs to know about the command, captured before
/// the arguments are moved into the handler.
pub struct Hint {
    cmd: String,
    sub: String,
    withscores: bool,
    withvalues: bool,
    has_count: bool,
    incr: bool,
    byfloat: bool,
}

impl Hint {
    pub fn new(cmd: &str, args: &[Bytes]) -> Self {
        let has = |word: &[u8]| args.iter().skip(1).any(|a| a.eq_ignore_ascii_case(word));
        Self {
            cmd: cmd.to_string(),
            sub: args
                .get(1)
                .map(|a| String::from_utf8_lossy(a).to_ascii_uppercase())
                .unwrap_or_default(),
            withscores: has(b"WITHSCORES") || has(b"WITHSCORE"),
            withvalues: has(b"WITHVALUES"),
            // ZPOPMIN/ZPOPMAX key [count]: a count is the third argument.
            has_count: args.len() > 2,
            incr: has(b"INCR"),
            byfloat: cmd == "INCREX" && has(b"BYFLOAT"),
        }
    }

    /// Reshape a RESP2 reply for a RESP3 client.
    pub fn apply(&self, reply: RespValue) -> RespValue {
        if matches!(reply, RespValue::Error(_)) {
            return reply;
        }
        let shaped = match self.cmd.as_str() {
            "HGETALL" => flat_to_map(reply),
            "CONFIG" if self.sub == "GET" => flat_to_map(reply),
            "CONFIG" if self.sub == "INFO" => map_items(reply, flat_to_map),
            "HOTKEYS" if self.sub == "GET" => map_items(reply, flat_to_map),
            "ACL" if self.sub == "GETUSER" => flat_to_map(reply),
            "XINFO" => match self.sub.as_str() {
                "STREAM" => flat_to_map(reply),
                "GROUPS" | "CONSUMERS" => map_items(reply, flat_to_map),
                _ => reply,
            },
            "SMEMBERS" | "SINTER" | "SUNION" | "SDIFF" => match reply {
                RespValue::Array(items) => RespValue::RespSet(items),
                other => other,
            },
            "ZSCORE" | "ZINCRBY" => to_double(reply),
            "ZADD" if self.incr => to_double(reply),
            "INCREX" if self.byfloat => map_items(reply, to_double),
            "ZMSCORE" => map_items(reply, to_double),
            "ZRANGE" | "ZRANGEBYSCORE" | "ZREVRANGE" | "ZREVRANGEBYSCORE" | "ZUNION" | "ZINTER"
            | "ZDIFF" | "ZRANDMEMBER"
                if self.withscores =>
            {
                score_pairs(reply)
            }
            "ZRANK" | "ZREVRANK" if self.withscores => match reply {
                RespValue::Array(mut items) if items.len() == 2 => {
                    let score = items.pop().map(to_double).unwrap_or(RespValue::Null);
                    items.push(score);
                    RespValue::Array(items)
                }
                other => other,
            },
            // Without COUNT: a single [member, score]; with COUNT: pairs.
            "ZPOPMIN" | "ZPOPMAX" => {
                if self.has_count {
                    score_pairs(reply)
                } else {
                    match reply {
                        RespValue::Array(mut items) if items.len() == 2 => {
                            let score = items.pop().map(to_double).unwrap_or(RespValue::Null);
                            items.push(score);
                            RespValue::Array(items)
                        }
                        other => other,
                    }
                }
            }
            // [key, member, score]
            "BZPOPMIN" | "BZPOPMAX" => match reply {
                RespValue::Array(mut items) if items.len() == 3 => {
                    let score = items.pop().map(to_double).unwrap_or(RespValue::Null);
                    items.push(score);
                    RespValue::Array(items)
                }
                other => other,
            },
            // [key, [[member, score], ...]]
            "ZMPOP" | "BZMPOP" => match reply {
                RespValue::Array(mut items) if items.len() == 2 => {
                    let pairs = items.pop().map(|p| map_items(p, pair_score_to_double));
                    items.extend(pairs);
                    RespValue::Array(items)
                }
                other => other,
            },
            "HRANDFIELD" if self.withvalues => flat_pairs(reply),
            // Array of [stream, entries] -> map stream => entries.
            "XREAD" | "XREADGROUP" => match reply {
                RespValue::Array(streams) => RespValue::Map(
                    streams
                        .into_iter()
                        .filter_map(|s| match s {
                            RespValue::Array(mut kv) if kv.len() == 2 => {
                                let entries = kv.pop()?;
                                let key = kv.pop()?;
                                Some((key, entries))
                            }
                            _ => None,
                        })
                        .collect(),
                ),
                other => other,
            },
            "INFO" => match reply {
                RespValue::BulkString(text) => {
                    let mut v = Vec::with_capacity(text.len() + 4);
                    v.extend_from_slice(b"txt:");
                    v.extend_from_slice(&text);
                    RespValue::VerbatimString(Bytes::from(v))
                }
                other => other,
            },
            _ => reply,
        };
        nulls_to_resp3(shaped)
    }
}

/// Downgrade RESP3-only types for a RESP2 client, as Redis does: maps become
/// flat arrays, sets arrays, doubles bulk strings, booleans integers,
/// verbatim strings bulk strings (without the format prefix), `_` a null.
pub fn to_resp2(v: RespValue) -> RespValue {
    match v {
        RespValue::Map(entries) => RespValue::Array(
            entries
                .into_iter()
                .flat_map(|(k, v)| [to_resp2(k), to_resp2(v)])
                .collect(),
        ),
        RespValue::RespSet(items) | RespValue::Push(items) => {
            RespValue::Array(items.into_iter().map(to_resp2).collect())
        }
        RespValue::Array(items) => RespValue::Array(items.into_iter().map(to_resp2).collect()),
        RespValue::Double(d) => RespValue::bulk_string(Bytes::from(format_double(d))),
        RespValue::Boolean(b) => RespValue::integer(i64::from(b)),
        RespValue::VerbatimString(b) => RespValue::BulkString(if b.len() >= 4 && b[3] == b':' {
            b.slice(4..)
        } else {
            b
        }),
        RespValue::BigNumber(s) => RespValue::bulk_string(Bytes::from(s)),
        RespValue::BlobError(b) => RespValue::error(String::from_utf8_lossy(&b).to_string()),
        RespValue::Resp3Null => RespValue::Null,
        other => other,
    }
}

/// Redis's double formatting for RESP2 bulk replies.
fn format_double(d: f64) -> String {
    if d.is_infinite() {
        if d > 0.0 { "inf".into() } else { "-inf".into() }
    } else {
        format!("{}", d)
    }
}

/// Replace RESP2 nulls (`$-1`, `*-1`) with the RESP3 null (`_`) at any depth.
pub fn nulls_to_resp3(v: RespValue) -> RespValue {
    match v {
        RespValue::Null | RespValue::NullArray => RespValue::Resp3Null,
        RespValue::Array(items) => {
            RespValue::Array(items.into_iter().map(nulls_to_resp3).collect())
        }
        RespValue::RespSet(items) => {
            RespValue::RespSet(items.into_iter().map(nulls_to_resp3).collect())
        }
        RespValue::Map(entries) => RespValue::Map(
            entries
                .into_iter()
                .map(|(k, v)| (nulls_to_resp3(k), nulls_to_resp3(v)))
                .collect(),
        ),
        other => other,
    }
}

fn map_items(v: RespValue, f: fn(RespValue) -> RespValue) -> RespValue {
    match v {
        RespValue::Array(items) => RespValue::Array(items.into_iter().map(f).collect()),
        other => other,
    }
}

/// `[k1, v1, k2, v2]` -> `{k1: v1, k2: v2}`. Odd-length arrays are left as-is.
fn flat_to_map(v: RespValue) -> RespValue {
    match v {
        RespValue::Array(items) if items.len() % 2 == 0 => {
            let mut it = items.into_iter();
            let mut entries = Vec::new();
            while let (Some(k), Some(val)) = (it.next(), it.next()) {
                entries.push((k, val));
            }
            RespValue::Map(entries)
        }
        other => other,
    }
}

/// `[a, 1, b, 2]` -> `[[a, 1], [b, 2]]`.
fn flat_pairs(v: RespValue) -> RespValue {
    match v {
        RespValue::Array(items) if items.len() % 2 == 0 => {
            let mut it = items.into_iter();
            let mut pairs = Vec::new();
            while let (Some(a), Some(b)) = (it.next(), it.next()) {
                pairs.push(RespValue::Array(vec![a, b]));
            }
            RespValue::Array(pairs)
        }
        other => other,
    }
}

/// `[m, "1.5", ...]` -> `[[m, 1.5], ...]` with scores as doubles.
fn score_pairs(v: RespValue) -> RespValue {
    map_items(flat_pairs(v), pair_score_to_double)
}

fn pair_score_to_double(v: RespValue) -> RespValue {
    match v {
        RespValue::Array(mut pair) if pair.len() == 2 => {
            let score = pair.pop().map(to_double).unwrap_or(RespValue::Null);
            pair.push(score);
            RespValue::Array(pair)
        }
        other => other,
    }
}

/// Bulk-string score -> RESP3 double (`inf`/`-inf` included).
fn to_double(v: RespValue) -> RespValue {
    match &v {
        RespValue::BulkString(b) => match std::str::from_utf8(b)
            .ok()
            .and_then(|s| s.parse::<f64>().ok())
        {
            Some(d) => RespValue::Double(d),
            None => v,
        },
        _ => v,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn bulk(s: &str) -> RespValue {
        RespValue::bulk_string(Bytes::from(s.to_string()))
    }

    fn hint(parts: &[&str]) -> Hint {
        let args: Vec<Bytes> = parts.iter().map(|s| Bytes::from(s.to_string())).collect();
        Hint::new(&parts[0].to_ascii_uppercase(), &args)
    }

    #[test]
    fn hgetall_becomes_map() {
        let r = hint(&["HGETALL", "h"]).apply(RespValue::array(vec![bulk("f"), bulk("v")]));
        assert!(matches!(r, RespValue::Map(ref e) if e.len() == 1));
    }

    #[test]
    fn withscores_becomes_pairs_of_doubles() {
        let r = hint(&["ZRANGE", "z", "0", "-1", "WITHSCORES"]).apply(RespValue::array(vec![
            bulk("a"),
            bulk("1.5"),
            bulk("b"),
            bulk("inf"),
        ]));
        let RespValue::Array(pairs) = r else { panic!() };
        assert_eq!(pairs.len(), 2);
        assert!(
            matches!(&pairs[0], RespValue::Array(p) if matches!(p[1], RespValue::Double(d) if d == 1.5))
        );
        assert!(
            matches!(&pairs[1], RespValue::Array(p) if matches!(p[1], RespValue::Double(d) if d.is_infinite()))
        );
    }

    #[test]
    fn zrange_without_scores_is_untouched() {
        let r =
            hint(&["ZRANGE", "z", "0", "-1"]).apply(RespValue::array(vec![bulk("a"), bulk("b")]));
        assert!(
            matches!(r, RespValue::Array(ref v) if v.len() == 2 && matches!(v[0], RespValue::BulkString(_)))
        );
    }

    #[test]
    fn nested_nulls_become_resp3_null() {
        let r = hint(&["MGET", "a", "b"]).apply(RespValue::array(vec![bulk("x"), RespValue::Null]));
        assert!(matches!(r, RespValue::Array(ref v) if matches!(v[1], RespValue::Resp3Null)));
    }

    #[test]
    fn smembers_is_set_and_info_is_verbatim() {
        let r = hint(&["SMEMBERS", "s"]).apply(RespValue::array(vec![bulk("a")]));
        assert!(matches!(r, RespValue::RespSet(_)));
        let r = hint(&["INFO"]).apply(bulk("# Server\r\n"));
        assert!(matches!(r, RespValue::VerbatimString(ref b) if b.starts_with(b"txt:")));
    }

    #[test]
    fn xread_becomes_map() {
        let r =
            hint(&["XREAD", "STREAMS", "s", "0"]).apply(RespValue::array(vec![RespValue::array(
                vec![bulk("s"), RespValue::array(vec![])],
            )]));
        assert!(matches!(r, RespValue::Map(ref e) if e.len() == 1));
    }
}
