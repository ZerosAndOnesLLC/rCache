//! Path hash (`PH*`) commands end to end, including persistence across
//! restarts (RDB and AOF).

mod common;

use common::Server;
use redis::{Connection, Value};

fn cmd(c: &mut Connection, args: &[&str]) -> Value {
    let mut cmd = redis::cmd(args[0]);
    for a in &args[1..] {
        cmd.arg(*a);
    }
    cmd.query(c).unwrap_or_else(|e| panic!("{args:?}: {e}"))
}

fn strings(c: &mut Connection, args: &[&str]) -> Vec<Option<String>> {
    let mut cmd = redis::cmd(args[0]);
    for a in &args[1..] {
        cmd.arg(*a);
    }
    cmd.query(c).unwrap_or_else(|e| panic!("{args:?}: {e}"))
}

fn int(c: &mut Connection, args: &[&str]) -> i64 {
    let mut cmd = redis::cmd(args[0]);
    for a in &args[1..] {
        cmd.arg(*a);
    }
    cmd.query(c).unwrap_or_else(|e| panic!("{args:?}: {e}"))
}

fn error(c: &mut Connection, args: &[&str]) -> String {
    let mut cmd = redis::cmd(args[0]);
    for a in &args[1..] {
        cmd.arg(*a);
    }
    match cmd.query::<Value>(c) {
        Ok(v) => panic!("{args:?}: expected an error, got {v:?}"),
        Err(e) => e.to_string(),
    }
}

/// A small tree: "" -> root, a, ab (two fields), abc, b.
fn populate(c: &mut Connection) {
    assert_eq!(
        cmd(
            c,
            &[
                "PHMSET", "t", "", "FIELDS", "1", "f", "root", "a", "FIELDS", "1", "f", "a", "ab",
                "FIELDS", "2", "f", "ab", "g", "two", "abc", "FIELDS", "1", "f", "abc", "b",
                "FIELDS", "1", "f", "b",
            ]
        ),
        Value::Okay
    );
}

#[test]
fn core_operations() {
    let s = Server::spawn();
    let mut c = s.client().get_connection().unwrap();
    populate(&mut c);

    assert_eq!(
        cmd(&mut c, &["TYPE", "t"]),
        Value::SimpleString("pathhash".into())
    );
    assert_eq!(
        strings(&mut c, &["OBJECT", "ENCODING", "t"]),
        vec![Some("pathhash".into())]
    );
    assert_eq!(int(&mut c, &["PHPATHCOUNT", "t"]), 5);
    assert_eq!(int(&mut c, &["PHPATHCOUNT", "t", "PREFIX", "a"]), 3);
    assert_eq!(
        strings(&mut c, &["PHGET", "t", "ab", "g", "missing", "f"]),
        vec![Some("two".into()), None, Some("ab".into())]
    );
    assert_eq!(
        strings(&mut c, &["PHPREFIXES", "t", "abz"]),
        vec![Some("ab".into()), Some("a".into()), Some("".into())]
    );
    assert_eq!(
        strings(
            &mut c,
            &["PHPREFIXES", "t", "abc", "EXCLUDESELF", "COUNT", "1"]
        ),
        vec![Some("ab".into())]
    );

    // FXX is all-or-nothing and leaves the key untouched.
    assert_eq!(
        cmd(
            &mut c,
            &[
                "PHSET", "t", "a", "FXX", "FIELDS", "2", "f", "x", "new", "y"
            ]
        ),
        Value::Nil
    );
    assert_eq!(
        strings(&mut c, &["PHGET", "t", "a", "f"]),
        vec![Some("a".into())]
    );

    // Paths in byte order, resumable through the opaque cursor.
    let mut cursor = "0".to_string();
    let mut paths = Vec::new();
    loop {
        let (next, page): (String, Vec<String>) = redis::cmd("PHPATHSCAN")
            .arg("t")
            .arg(&cursor)
            .arg("COUNT")
            .arg(2)
            .query(&mut c)
            .unwrap();
        paths.extend(page);
        if next == "0" {
            break;
        }
        cursor = next;
    }
    assert_eq!(paths, ["", "a", "ab", "abc", "b"]);

    assert_eq!(int(&mut c, &["PHDEL", "t", "ab", "g", "missing"]), 1);
    assert_eq!(int(&mut c, &["PHPATHDEL", "t", "a", "WITHSUBPATHS"]), 3);
    assert_eq!(int(&mut c, &["PHPATHCOUNT", "t"]), 2);
    assert_eq!(int(&mut c, &["PHPATHDEL", "t", "", "WITHSUBPATHS"]), 2);
    assert_eq!(int(&mut c, &["EXISTS", "t"]), 0);

    let _: () = redis::cmd("SET").arg("s").arg("v").query(&mut c).unwrap();
    assert!(error(&mut c, &["PHGET", "s", "p", "f"]).contains("WRONGTYPE"));
    assert!(error(&mut c, &["PHSET", "t", "p", "FIELDS", "2", "f", "v"]).contains("syntax"));
    assert_eq!(int(&mut c, &["EXISTS", "t"]), 0);
}

#[test]
fn dump_restore_and_copy() {
    let s = Server::spawn();
    let mut c = s.client().get_connection().unwrap();
    populate(&mut c);
    let payload: Vec<u8> = redis::cmd("DUMP").arg("t").query(&mut c).unwrap();
    let _: () = redis::cmd("RESTORE")
        .arg("r")
        .arg(0)
        .arg(payload)
        .query(&mut c)
        .unwrap();
    assert_eq!(int(&mut c, &["COPY", "t", "c"]), 1);
    for key in ["r", "c"] {
        assert_eq!(
            strings(&mut c, &["PHPREFIXES", key, "abcd"]),
            vec![
                Some("abc".into()),
                Some("ab".into()),
                Some("a".into()),
                Some("".into())
            ]
        );
        assert_eq!(
            strings(&mut c, &["PHGET", key, "ab", "f", "g"]),
            vec![Some("ab".into()), Some("two".into())]
        );
    }
}

#[test]
fn survives_rdb_and_aof_restarts() {
    for persistence in [&["--appendonly", "no"][..], &["--appendonly", "yes"][..]] {
        let dir = std::env::temp_dir().join(format!(
            "rcache_it_path_hash_{}_{}",
            persistence[1],
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        {
            let s = Server::spawn_in(Some(&dir), persistence);
            let mut c = s.client().get_connection().unwrap();
            populate(&mut c);
            assert_eq!(int(&mut c, &["PHDEL", "t", "ab", "g"]), 1);
            assert_eq!(int(&mut c, &["PEXPIRE", "t", "600000"]), 1);
            if persistence[1] == "no" {
                assert_eq!(cmd(&mut c, &["SAVE"]), Value::Okay);
            }
        }
        let s = Server::spawn_in(Some(&dir), persistence);
        let mut c = s.client().get_connection().unwrap();
        assert_eq!(int(&mut c, &["PHPATHCOUNT", "t"]), 5, "{persistence:?}");
        assert_eq!(
            strings(&mut c, &["PHGET", "t", "ab", "f", "g"]),
            vec![Some("ab".into()), None]
        );
        assert!(int(&mut c, &["PTTL", "t"]) > 0);
        drop(s);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
