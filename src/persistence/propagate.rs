//! Translate executed write commands into the entries written to the AOF.
//!
//! The AOF is replayed through the normal command handlers, so every logged
//! entry must reproduce the runtime effect deterministically, regardless of
//! when the replay happens. Following Redis, this means:
//!
//! * relative expiries are logged as absolute `PEXPIREAT` timestamps;
//! * non-deterministic commands (`SPOP`, time-based rate limiting) are logged
//!   as their effect (`SREM` of the popped members, a state snapshot);
//! * scripts (`EVAL`, `EVALSHA`, `FCALL`) are logged as the write commands
//!   they executed, as Redis 7 does.
//!
//! Must be called with the store lock held, right after the command ran, and
//! never mutates the database (no lazy expiry, LRU touches or version bumps).

use bytes::Bytes;

use crate::protocol::RespValue;
use crate::storage::Database;

/// Commands whose successful execution must be propagated to the AOF.
pub fn is_write_command(cmd: &str) -> bool {
    matches!(
        cmd,
        // strings
        "SET" | "SETNX" | "SETEX" | "PSETEX" | "MSET" | "MSETNX" | "APPEND" | "SETRANGE"
            | "INCR" | "DECR" | "INCRBY" | "DECRBY" | "INCRBYFLOAT" | "GETSET" | "GETDEL"
            | "GETEX" | "MSETEX" | "DELEX" | "DELIFEQ" | "INCREX"
            // keyspace
            | "DEL" | "UNLINK" | "EXPIRE" | "PEXPIRE" | "EXPIREAT" | "PEXPIREAT" | "PERSIST"
            | "RENAME" | "RENAMENX" | "COPY" | "MOVE" | "RESTORE" | "RESTORE-ASKING" | "SORT"
            | "FLUSHDB" | "FLUSHALL" | "SWAPDB"
            // lists
            | "LPUSH" | "RPUSH" | "LPUSHX" | "RPUSHX" | "LPOP" | "RPOP" | "LSET" | "LINSERT"
            | "LREM" | "LTRIM" | "LMOVE" | "LMPOP" | "RPOPLPUSH" | "BLPOP" | "BRPOP"
            | "BLMOVE" | "BLMPOP" | "BRPOPLPUSH"
            // sets
            | "SADD" | "SREM" | "SPOP" | "SMOVE" | "SDIFFSTORE" | "SINTERSTORE" | "SUNIONSTORE"
            // hashes
            | "HSET" | "HMSET" | "HSETNX" | "HDEL" | "HINCRBY" | "HINCRBYFLOAT"
            // path hashes
            | "PHSET" | "PHMSET" | "PHDEL" | "PHPATHDEL"
            | "HSETEX" | "HGETEX" | "HGETDEL" | "HEXPIRE" | "HPEXPIRE" | "HEXPIREAT"
            | "HPEXPIREAT" | "HPERSIST"
            // sorted sets
            | "ZADD" | "ZREM" | "ZINCRBY" | "ZPOPMIN" | "ZPOPMAX" | "ZMPOP" | "BZPOPMIN"
            | "BZPOPMAX" | "BZMPOP" | "ZUNIONSTORE" | "ZINTERSTORE" | "ZDIFFSTORE"
            | "ZRANGESTORE" | "ZREMRANGEBYLEX" | "ZREMRANGEBYRANK" | "ZREMRANGEBYSCORE"
            // streams
            | "XADD" | "XDEL" | "XTRIM" | "XSETID" | "XGROUP" | "XREADGROUP" | "XACK"
            | "XCLAIM" | "XAUTOCLAIM" | "XDELEX" | "XACKDEL"
            // bitmaps, hyperloglog, geo
            | "SETBIT" | "BITOP" | "BITFIELD" | "PFADD" | "PFMERGE" | "GEOADD"
            | "GEOSEARCHSTORE" | "GEORADIUS" | "GEORADIUSBYMEMBER"
            // scripting
            | "EVAL" | "EVALSHA" | "FCALL" | "FUNCTION"
            // modules built in
            | "JSON.SET" | "JSON.DEL" | "JSON.NUMINCRBY" | "JSON.STRAPPEND" | "JSON.ARRAPPEND"
            | "JSON.ARRPOP" | "JSON.TOGGLE" | "JSON.NUMMULTBY" | "JSON.CLEAR" | "BF.ADD"
            | "BF.MADD" | "BF.RESERVE" | "CMS.INITBYDIM" | "CMS.INITBYPROB" | "CMS.INCRBY"
            | "CMS.MERGE" | "TOPK.RESERVE" | "TOPK.ADD" | "RATELIMIT.CHECK" | "RATELIMIT.RESET"
            | "RATELIMIT.ACQUIRE"
    )
}

fn b(s: &'static str) -> Bytes {
    Bytes::from_static(s.as_bytes())
}

fn upper(arg: &Bytes) -> String {
    String::from_utf8_lossy(arg).to_ascii_uppercase()
}

/// Entry that leaves `key`'s expiry exactly as it is now: `PEXPIREAT` with an
/// absolute time, `PERSIST`, or `DEL` if the command removed the key (an
/// expiry already in the past deletes it).
fn expiry_state(db: &Database, key: &Bytes) -> Option<Vec<Bytes>> {
    if db.peek(key).is_none() {
        return Some(vec![b("DEL"), key.clone()]);
    }
    Some(match db.get_expire(key) {
        Some(at) => vec![
            b("PEXPIREAT"),
            key.clone(),
            Bytes::from(crate::storage::clock::instant_to_unix_ms(at).to_string()),
        ],
        None => vec![b("PERSIST"), key.clone()],
    })
}

/// Entries that recreate `key` exactly (value + expiry), or delete it.
fn state_snapshot(db: &Database, key: &Bytes) -> Vec<Vec<Bytes>> {
    let Some(value) = db.peek(key) else {
        return vec![vec![b("DEL"), key.clone()]];
    };
    let Ok(payload) = super::dump::serialize(value) else {
        return vec![vec![b("DEL"), key.clone()]];
    };
    let mut out = vec![vec![
        b("RESTORE"),
        key.clone(),
        b("0"),
        Bytes::from(payload),
        b("REPLACE"),
    ]];
    out.extend(expiry_state(db, key));
    out
}

/// XADD/XTRIM as Redis propagates them: the ID actually generated replaces
/// `*`/`ms-*`, and an approximate trim (`~`, possibly with `LIMIT`) becomes
/// an exact `MAXLEN = <resulting length>`, since how much `~` trims depends
/// on the node layout at the time.
fn stream_trim_entry(args: &[Bytes], added_id: Option<&Bytes>, db: &Database) -> Vec<Bytes> {
    let key = &args[1];
    let mut out = vec![args[0].clone(), key.clone()];
    let mut trim: Option<(Bytes, Bytes, bool)> = None;
    let mut i = 2;
    while i < args.len() {
        if added_id.is_some() && args[i].as_ref() == b"*" {
            break;
        }
        match upper(&args[i]).as_str() {
            "NOMKSTREAM" if added_id.is_some() => out.push(args[i].clone()),
            "MAXLEN" | "MINID" if i + 1 < args.len() => {
                let mut j = i + 1;
                let approx = args[j].as_ref() == b"~";
                if (approx || args[j].as_ref() == b"=") && j + 1 < args.len() {
                    j += 1;
                }
                trim = Some((args[i].clone(), args[j].clone(), approx));
                i = j;
            }
            "LIMIT" if i + 1 < args.len() => i += 1,
            _ => break,
        }
        i += 1;
    }
    if let Some((strategy, threshold, approx)) = trim {
        if approx {
            let len = match db.peek(key) {
                Some(crate::storage::RedisObject::Stream(s)) => s.len(),
                _ => 0,
            };
            out.extend([b("MAXLEN"), b("="), Bytes::from(len.to_string())]);
        } else {
            out.extend([strategy, b("="), threshold]);
        }
    }
    if let Some(id) = added_id {
        out.push(id.clone());
        out.extend_from_slice(args.get(i + 1..).unwrap_or_default());
    }
    out
}

/// MSETEX with a relative or seconds expiry rewritten as `PXAT <ms>`.
fn msetex_entry(args: &[Bytes], db: &Database) -> Vec<Bytes> {
    let numkeys = std::str::from_utf8(&args[1])
        .ok()
        .and_then(|s| s.parse::<usize>().ok())
        .unwrap_or(0);
    let opts_start = (2 + numkeys * 2).min(args.len());
    let mut out = args[..opts_start].to_vec();
    let mut i = opts_start;
    while i < args.len() {
        match upper(&args[i]).as_str() {
            "EX" | "PX" | "EXAT" | "PXAT" if i + 1 < args.len() => i += 1,
            _ => out.push(args[i].clone()),
        }
        i += 1;
    }
    let first = &args[2.min(args.len() - 1)];
    if has_expiry_option(args, opts_start)
        && let Some(at) = db.get_expire(first)
    {
        out.push(b("PXAT"));
        out.push(Bytes::from(
            crate::storage::clock::instant_to_unix_ms(at).to_string(),
        ));
    }
    out
}

/// Entries that leave `fields` of the hash at `key` as they are now: HSET
/// of the present ones, HPEXPIREAT for those with an expiry, HDEL of the
/// absent ones; DEL if the key is gone.
fn hash_fields_state(db: &Database, key: &Bytes, fields: &[Bytes]) -> Vec<Vec<Bytes>> {
    let Some(crate::storage::RedisObject::Hash(h)) = db.peek(key) else {
        return vec![vec![b("DEL"), key.clone()]];
    };
    let mut hset = vec![b("HSET"), key.clone()];
    let mut hdel = vec![b("HDEL"), key.clone()];
    let mut expiries: Vec<(i64, Bytes)> = Vec::new();
    for f in fields {
        match h.get(f) {
            Some(v) => {
                hset.push(f.clone());
                hset.push(v.clone());
                if let Some(at) = h.field_expiry(f) {
                    expiries.push((at, f.clone()));
                }
            }
            None => hdel.push(f.clone()),
        }
    }
    let mut out = Vec::new();
    if hdel.len() > 2 {
        out.push(hdel);
    }
    if hset.len() > 2 {
        out.push(hset);
    }
    for (at, f) in expiries {
        out.push(vec![
            b("HPEXPIREAT"),
            key.clone(),
            Bytes::from(at.to_string()),
            b("FIELDS"),
            b("1"),
            f,
        ]);
    }
    out
}

fn has_expiry_option(args: &[Bytes], from: usize) -> bool {
    args.iter()
        .skip(from)
        .any(|a| matches!(upper(a).as_str(), "EX" | "PX" | "EXAT" | "PXAT" | "PERSIST"))
}

/// AOF entries for a write command that has just executed against `db`.
/// Returns nothing for failed commands.
pub fn aof_entries(
    cmd: &str,
    args: &[Bytes],
    result: &RespValue,
    db: &Database,
) -> Vec<Vec<Bytes>> {
    // Scripts are logged as the writes they performed (even if the script
    // failed after writing), never as the script itself.
    if matches!(cmd, "EVAL" | "EVALSHA" | "FCALL") {
        return crate::scripting_engine::take_effects();
    }
    if matches!(result, RespValue::Error(_)) || args.len() < 2 {
        return if matches!(result, RespValue::Error(_)) {
            Vec::new()
        } else {
            vec![args.to_vec()] // e.g. FLUSHALL
        };
    }
    let key = &args[1];

    // Pops and reads that found nothing changed nothing (e.g. each empty
    // attempt of a blocked BLPOP).
    if matches!(result, RespValue::Null | RespValue::NullArray)
        && matches!(
            cmd,
            "LPOP"
                | "RPOP"
                | "LMOVE"
                | "RPOPLPUSH"
                | "LMPOP"
                | "BLPOP"
                | "BRPOP"
                | "BLMOVE"
                | "BRPOPLPUSH"
                | "BLMPOP"
                | "ZPOPMIN"
                | "ZPOPMAX"
                | "ZMPOP"
                | "BZPOPMIN"
                | "BZPOPMAX"
                | "BZMPOP"
                | "XREADGROUP"
                | "GETDEL"
                | "SPOP"
        )
    {
        return Vec::new();
    }

    match cmd {
        // Expiry changes: log the resulting absolute state, or nothing if no-op.
        "EXPIRE" | "PEXPIRE" | "EXPIREAT" | "PEXPIREAT" | "PERSIST" => {
            if matches!(result, RespValue::Integer(0)) {
                return Vec::new();
            }
            expiry_state(db, key).into_iter().collect()
        }

        // Commands that may set a relative TTL: replay the command, then pin
        // the expiry to the absolute time it has now.
        "SETEX" | "PSETEX" => {
            let mut out = vec![args.to_vec()];
            out.extend(expiry_state(db, key));
            out
        }
        "SET" if has_expiry_option(args, 3) => {
            let mut out = vec![args.to_vec()];
            out.extend(expiry_state(db, key));
            out
        }
        // Logged as the absolute expiry the keys got (MSETEX numkeys ...
        // PXAT ms), like Valkey.
        "MSETEX" => {
            if !matches!(result, RespValue::Integer(1)) {
                return Vec::new();
            }
            vec![msetex_entry(args, db)]
        }
        // A conditional delete is logged as the DEL it performed.
        "DELEX" | "DELIFEQ" => {
            if matches!(result, RespValue::Integer(1)) {
                vec![vec![b("DEL"), key.clone()]]
            } else {
                Vec::new()
            }
        }
        // INCREX is logged as the value and expiry it left.
        "INCREX" => match db.peek(key) {
            Some(crate::storage::RedisObject::String(v)) => {
                let mut out = vec![vec![b("SET"), key.clone(), v.clone()]];
                out.extend(expiry_state(db, key));
                out
            }
            _ => vec![vec![b("DEL"), key.clone()]],
        },
        // Hash field expiration: log the resulting state of the fields the
        // command named (value + absolute expiry), so replay doesn't depend
        // on the time or on fields that had expired.
        "HINCRBY" | "HINCRBYFLOAT" => hash_fields_state(db, key, &args[2..3]),
        "HSETEX" | "HGETEX" | "HGETDEL" | "HEXPIRE" | "HPEXPIRE" | "HEXPIREAT" | "HPEXPIREAT"
        | "HPERSIST" => {
            let Some(fi) = args
                .iter()
                .skip(2)
                .position(|a| a.eq_ignore_ascii_case(b"FIELDS"))
                .map(|p| p + 2)
            else {
                return Vec::new();
            };
            if cmd == "HGETEX" && !has_expiry_option(&args[..fi], 2) {
                return Vec::new(); // plain HGETEX is a read
            }
            let fields: Vec<Bytes> = if cmd == "HSETEX" {
                args.iter().skip(fi + 2).step_by(2).cloned().collect()
            } else {
                args.iter().skip(fi + 2).cloned().collect()
            };
            hash_fields_state(db, key, &fields)
        }
        "GETEX" => {
            if !has_expiry_option(args, 2) {
                return Vec::new(); // plain GETEX is a read
            }
            expiry_state(db, key).into_iter().collect()
        }

        // RESTORE: drop the relative/absolute TTL argument so replay restores
        // the key even if that time has passed, then pin the expiry.
        "RESTORE" | "RESTORE-ASKING" if args.len() >= 4 => {
            let mut restore = vec![b("RESTORE"), key.clone(), b("0"), args[3].clone()];
            let mut i = 4;
            while i < args.len() {
                match upper(&args[i]).as_str() {
                    "REPLACE" => restore.push(b("REPLACE")),
                    "IDLETIME" | "FREQ" if i + 1 < args.len() => {
                        restore.push(args[i].clone());
                        restore.push(args[i + 1].clone());
                        i += 1;
                    }
                    _ => {}
                }
                i += 1;
            }
            let mut out = vec![restore];
            out.extend(expiry_state(db, key));
            out
        }

        // Random choice: log the members actually removed.
        "SPOP" => {
            let members: Vec<Bytes> = match result {
                RespValue::BulkString(m) => vec![m.clone()],
                RespValue::Array(items) => items
                    .iter()
                    .filter_map(|v| match v {
                        RespValue::BulkString(m) => Some(m.clone()),
                        _ => None,
                    })
                    .collect(),
                _ => Vec::new(),
            };
            if members.is_empty() {
                return Vec::new();
            }
            let mut srem = vec![b("SREM"), key.clone()];
            srem.extend(members);
            vec![srem]
        }

        // Depends on wall-clock time: log the resulting state.
        "RATELIMIT.CHECK" | "RATELIMIT.ACQUIRE" | "RATELIMIT.RESET" => state_snapshot(db, key),

        // Auto-generated IDs and approximate trims are not deterministic.
        "XADD" => match result {
            RespValue::BulkString(id) => vec![stream_trim_entry(args, Some(id), db)],
            _ => Vec::new(),
        },
        "XTRIM" => vec![stream_trim_entry(args, None, db)],

        // Only write when storing their result.
        "SORT" | "GEORADIUS" | "GEORADIUSBYMEMBER" => {
            if args
                .iter()
                .skip(2)
                .any(|a| matches!(upper(a).as_str(), "STORE" | "STOREDIST"))
            {
                vec![args.to_vec()]
            } else {
                Vec::new()
            }
        }

        // Only mutating FUNCTION subcommands are persisted.
        "FUNCTION" => match upper(key).as_str() {
            "LOAD" | "DELETE" | "FLUSH" | "RESTORE" => vec![args.to_vec()],
            _ => Vec::new(),
        },

        _ => vec![args.to_vec()],
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::RedisObject;
    use std::time::{Duration, Instant};

    fn args(parts: &[&str]) -> Vec<Bytes> {
        parts.iter().map(|s| Bytes::from(s.to_string())).collect()
    }

    fn names(entries: &[Vec<Bytes>]) -> Vec<String> {
        entries.iter().map(|e| upper(&e[0])).collect()
    }

    #[test]
    fn errors_are_not_logged() {
        let db = Database::new();
        assert!(
            aof_entries(
                "SET",
                &args(&["SET", "k", "v"]),
                &RespValue::error("ERR x"),
                &db
            )
            .is_empty()
        );
    }

    #[test]
    fn relative_expiry_becomes_absolute() {
        let mut db = Database::new();
        let key = Bytes::from("k");
        db.set(key.clone(), RedisObject::String(Bytes::from("v")));
        db.set_expire(&key, Instant::now() + Duration::from_secs(100));

        let e = aof_entries(
            "EXPIRE",
            &args(&["EXPIRE", "k", "100"]),
            &RespValue::integer(1),
            &db,
        );
        assert_eq!(names(&e), vec!["PEXPIREAT"]);
        let at: i64 = std::str::from_utf8(&e[0][2]).unwrap().parse().unwrap();
        let now = crate::storage::clock::now_unix_ms();
        assert!(at > now + 95_000 && at <= now + 100_000);

        let e = aof_entries(
            "SET",
            &args(&["SET", "k", "v", "EX", "100"]),
            &RespValue::ok(),
            &db,
        );
        assert_eq!(names(&e), vec!["SET", "PEXPIREAT"]);

        let e = aof_entries(
            "EXPIRE",
            &args(&["EXPIRE", "k", "1"]),
            &RespValue::integer(0),
            &db,
        );
        assert!(e.is_empty(), "no-op EXPIRE is not logged");
    }

    #[test]
    fn spop_logs_srem_of_popped_members() {
        let db = Database::new();
        let result = RespValue::array(vec![
            RespValue::bulk_string(Bytes::from("a")),
            RespValue::bulk_string(Bytes::from("b")),
        ]);
        let e = aof_entries("SPOP", &args(&["SPOP", "s", "2"]), &result, &db);
        assert_eq!(e, vec![args(&["SREM", "s", "a", "b"])]);
    }

    #[test]
    fn restore_ttl_is_normalized() {
        let mut db = Database::new();
        let key = Bytes::from("k");
        db.set(key.clone(), RedisObject::String(Bytes::from("v")));
        let e = aof_entries(
            "RESTORE",
            &args(&["RESTORE", "k", "999", "payload", "ABSTTL", "REPLACE"]),
            &RespValue::ok(),
            &db,
        );
        assert_eq!(e[0], args(&["RESTORE", "k", "0", "payload", "REPLACE"]));
        assert_eq!(e[1], args(&["PERSIST", "k"]));
    }

    fn stream_db(len: u64) -> Database {
        let mut db = Database::new();
        let mut s = crate::storage::types::StreamData::new();
        for ms in 1..=len {
            s.append(
                crate::storage::types::StreamId { ms, seq: 0 },
                vec![(Bytes::from("f"), Bytes::from("v"))],
            )
            .unwrap();
        }
        db.set(Bytes::from("x"), RedisObject::Stream(s));
        db
    }

    #[test]
    fn xadd_logs_generated_id_and_exact_trim() {
        let db = stream_db(3);
        let id = RespValue::bulk_string(Bytes::from("3-0"));
        let e = aof_entries(
            "XADD",
            &args(&["XADD", "x", "MAXLEN", "~", "1", "LIMIT", "5", "*", "f", "v"]),
            &id,
            &db,
        );
        assert_eq!(
            e,
            vec![args(&["XADD", "x", "MAXLEN", "=", "3", "3-0", "f", "v"])]
        );
        let e = aof_entries(
            "XADD",
            &args(&["XADD", "x", "NOMKSTREAM", "MINID", "2", "3-*", "f", "v"]),
            &id,
            &db,
        );
        assert_eq!(
            e,
            vec![args(&[
                "XADD",
                "x",
                "NOMKSTREAM",
                "MINID",
                "=",
                "2",
                "3-0",
                "f",
                "v"
            ])]
        );
    }

    #[test]
    fn approximate_xtrim_is_logged_as_exact_length() {
        let db = stream_db(2);
        let e = aof_entries(
            "XTRIM",
            &args(&["XTRIM", "x", "MINID", "~", "9"]),
            &RespValue::integer(0),
            &db,
        );
        assert_eq!(e, vec![args(&["XTRIM", "x", "MAXLEN", "=", "2"])]);
    }

    #[test]
    fn state_snapshot_deletes_missing_key() {
        let db = Database::new();
        let e = aof_entries(
            "RATELIMIT.RESET",
            &args(&["RATELIMIT.RESET", "rl"]),
            &RespValue::integer(1),
            &db,
        );
        assert_eq!(e, vec![args(&["DEL", "rl"])]);
    }
}
