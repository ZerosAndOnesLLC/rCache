// Transaction commands (MULTI/EXEC/DISCARD/WATCH/UNWATCH) are handled
// at the connection level in connection.rs.
// Registry stubs are in stubs.rs for COMMAND INFO visibility.

use bytes::Bytes;

use crate::storage::Database;
use crate::storage::types::RedisObject;

/// One EXEC condition (Valkey 9.2): `IFEQ key value`, `IFNE key value`,
/// `NX key`, `XX key`.
enum Condition<'a> {
    IfEq(&'a Bytes, &'a Bytes),
    IfNe(&'a Bytes, &'a Bytes),
    Nx(&'a Bytes),
    Xx(&'a Bytes),
}

/// Parse EXEC's arguments (after `EXEC`) into conditions; `None` on a
/// syntax error.
fn parse_conditions(args: &[Bytes]) -> Option<Vec<Condition<'_>>> {
    let mut out = Vec::new();
    let mut i = 0;
    while i < args.len() {
        let token = &args[i];
        let cond = if token.eq_ignore_ascii_case(b"IFEQ") && i + 2 < args.len() {
            Condition::IfEq(&args[i + 1], &args[i + 2])
        } else if token.eq_ignore_ascii_case(b"IFNE") && i + 2 < args.len() {
            Condition::IfNe(&args[i + 1], &args[i + 2])
        } else if token.eq_ignore_ascii_case(b"NX") && i + 1 < args.len() {
            Condition::Nx(&args[i + 1])
        } else if token.eq_ignore_ascii_case(b"XX") && i + 1 < args.len() {
            Condition::Xx(&args[i + 1])
        } else {
            return None;
        };
        i += match cond {
            Condition::IfEq(..) | Condition::IfNe(..) => 3,
            _ => 2,
        };
        out.push(cond);
    }
    Some(out)
}

/// Argument positions (in the whole EXEC command) of the keys its
/// conditions read, for ACL checks and COMMAND GETKEYS. Empty on a syntax
/// error.
pub fn exec_condition_key_positions(args: &[Bytes]) -> Vec<usize> {
    let Some(rest) = args.get(1..) else {
        return Vec::new();
    };
    if parse_conditions(rest).is_none() {
        return Vec::new();
    }
    let mut out = Vec::new();
    let mut i = 1;
    while i < args.len() {
        out.push(i + 1);
        i += if args[i].eq_ignore_ascii_case(b"IFEQ") || args[i].eq_ignore_ascii_case(b"IFNE") {
            3
        } else {
            2
        };
    }
    out
}

/// Whether every EXEC condition holds in `db` (Valkey's
/// checkExecConditions). `Err` is the reason the transaction is aborted:
/// a syntax error (checked before any key is read, so a malformed command
/// reveals nothing) or a non-string key compared with IFEQ / IFNE.
pub fn exec_conditions_hold(db: &mut Database, args: &[Bytes]) -> Result<bool, String> {
    let conditions = parse_conditions(args).ok_or("invalid check condition syntax")?;
    for cond in conditions {
        let key = match cond {
            Condition::IfEq(k, _) | Condition::IfNe(k, _) | Condition::Nx(k) | Condition::Xx(k) => {
                k
            }
        };
        // Like a read without touching the key or the keyspace stats;
        // an expired key counts as missing.
        db.expire_if_needed(key);
        let value = db.peek(key);
        let string = |v: Option<&RedisObject>| -> Result<Option<Bytes>, String> {
            match v {
                None => Ok(None),
                Some(RedisObject::String(s)) => Ok(Some(s.clone())),
                Some(_) => Err(
                    "WRONGTYPE Operation against a key holding the wrong kind of value".to_string(),
                ),
            }
        };
        let holds = match cond {
            Condition::IfEq(_, expected) => string(value)?.is_some_and(|v| v == *expected),
            Condition::IfNe(_, expected) => string(value)?.is_none_or(|v| v != *expected),
            Condition::Nx(_) => value.is_none(),
            Condition::Xx(_) => value.is_some(),
        };
        if !holds {
            return Ok(false);
        }
    }
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(parts: &[&str]) -> Vec<Bytes> {
        parts.iter().map(|p| Bytes::from(p.to_string())).collect()
    }

    #[test]
    fn conditions() {
        let mut db = Database::new();
        db.set(Bytes::from("s"), RedisObject::String(Bytes::from("v")));
        let check = |db: &mut Database, parts: &[&str]| exec_conditions_hold(db, &args(parts));
        assert_eq!(check(&mut db, &[]), Ok(true));
        assert_eq!(check(&mut db, &["IFEQ", "s", "v"]), Ok(true));
        assert_eq!(check(&mut db, &["ifeq", "s", "x"]), Ok(false));
        assert_eq!(check(&mut db, &["ifeq", "missing", "x"]), Ok(false));
        assert_eq!(check(&mut db, &["ifne", "s", "x"]), Ok(true));
        assert_eq!(check(&mut db, &["ifne", "missing", "x"]), Ok(true));
        assert_eq!(check(&mut db, &["ifne", "s", "v"]), Ok(false));
        assert_eq!(check(&mut db, &["nx", "missing", "xx", "s"]), Ok(true));
        assert_eq!(check(&mut db, &["nx", "s"]), Ok(false));
        assert_eq!(check(&mut db, &["xx", "missing"]), Ok(false));
        // Syntax is checked before any key is read.
        assert!(
            check(&mut db, &["nx", "missing", "ifeq", "s"])
                .unwrap_err()
                .contains("invalid check condition syntax")
        );
        assert!(check(&mut db, &["bogus", "s"]).is_err());
        db.set(Bytes::from("l"), RedisObject::List(Default::default()));
        assert!(
            check(&mut db, &["ifeq", "l", "x"])
                .unwrap_err()
                .starts_with("WRONGTYPE")
        );
        assert_eq!(check(&mut db, &["xx", "l"]), Ok(true));

        assert_eq!(
            exec_condition_key_positions(&args(&["EXEC", "ifeq", "a", "1", "nx", "b"])),
            vec![2, 5]
        );
        assert!(exec_condition_key_positions(&args(&["EXEC", "ifeq", "a"])).is_empty());
    }
}
