mod common;

use common::Server;
use redis::{Commands, Value};

fn resp3(s: &Server) -> redis::Connection {
    redis::Client::open(format!("redis://127.0.0.1:{}/?protocol=resp3", s.port))
        .unwrap()
        .get_connection()
        .unwrap()
}

fn q(c: &mut redis::Connection, parts: &[&str]) -> Value {
    let mut cmd = redis::cmd(parts[0]);
    for p in &parts[1..] {
        cmd.arg(*p);
    }
    cmd.query(c).unwrap()
}

#[test]
fn resp3_reply_shapes() {
    let s = Server::spawn();
    let mut c = resp3(&s);

    let _: () = c.hset_multiple("h", &[("f1", "v1"), ("f2", "v2")]).unwrap();
    assert!(matches!(q(&mut c, &["HGETALL", "h"]), Value::Map(ref m) if m.len() == 2));

    let _: () = c.sadd("s", &["a", "b"]).unwrap();
    assert!(matches!(q(&mut c, &["SMEMBERS", "s"]), Value::Set(ref v) if v.len() == 2));

    let _: () = c.zadd_multiple("z", &[(1.5, "a"), (2.0, "b")]).unwrap();
    assert_eq!(q(&mut c, &["ZSCORE", "z", "a"]), Value::Double(1.5));
    assert_eq!(q(&mut c, &["ZINCRBY", "z", "1", "a"]), Value::Double(2.5));

    match q(&mut c, &["ZRANGE", "z", "0", "-1", "WITHSCORES"]) {
        Value::Array(pairs) => {
            assert_eq!(pairs.len(), 2);
            assert!(matches!(&pairs[0], Value::Array(p) if p[1] == Value::Double(2.0)));
        }
        other => panic!("ZRANGE WITHSCORES: {other:?}"),
    }
    // Without WITHSCORES the reply stays a flat array of members.
    assert!(matches!(
        q(&mut c, &["ZRANGE", "z", "0", "-1"]),
        Value::Array(ref v) if matches!(v[0], Value::BulkString(_))
    ));

    match q(&mut c, &["ZPOPMIN", "z"]) {
        Value::Array(v) => assert_eq!(v[1], Value::Double(2.0)),
        other => panic!("ZPOPMIN: {other:?}"),
    }

    // Nested nulls are RESP3 nulls.
    match q(&mut c, &["MGET", "missing", "h"]) {
        Value::Array(v) => assert_eq!(v[0], Value::Nil),
        other => panic!("MGET: {other:?}"),
    }

    let _: String = redis::cmd("XADD")
        .arg("x")
        .arg("1-1")
        .arg("f")
        .arg("v")
        .query(&mut c)
        .unwrap();
    assert!(
        matches!(q(&mut c, &["XREAD", "STREAMS", "x", "0"]), Value::Map(ref m) if m.len() == 1)
    );
    assert!(matches!(
        q(&mut c, &["XINFO", "STREAM", "x"]),
        Value::Map(_)
    ));

    assert!(matches!(
        q(&mut c, &["CONFIG", "GET", "maxmemory"]),
        Value::Map(_)
    ));
    assert!(matches!(
        q(&mut c, &["INFO", "server"]),
        Value::VerbatimString { .. }
    ));

    // Transactions shape each queued reply.
    let r: Value = redis::pipe()
        .atomic()
        .cmd("HGETALL")
        .arg("h")
        .cmd("ZSCORE")
        .arg("z")
        .arg("b")
        .query(&mut c)
        .unwrap();
    match r {
        Value::Array(v) => {
            assert!(matches!(v[0], Value::Map(_)), "{v:?}");
        }
        other => panic!("EXEC: {other:?}"),
    }
}

#[test]
fn resp2_shapes_unchanged() {
    let s = Server::spawn();
    let mut c = s.client().get_connection().unwrap();
    let _: () = c.hset("h", "f", "v").unwrap();
    assert!(matches!(q(&mut c, &["HGETALL", "h"]), Value::Array(ref v) if v.len() == 2));
    let _: () = c.zadd("z", "a", 1.5).unwrap();
    assert_eq!(
        q(&mut c, &["ZSCORE", "z", "a"]),
        Value::BulkString(b"1.5".to_vec())
    );
}

#[test]
fn zmpop_replies_with_member_score_pairs() {
    let s = Server::spawn();
    let mut c = s.client().get_connection().unwrap();
    let _: () = c.zadd_multiple("z", &[(1.0, "a"), (2.0, "b")]).unwrap();
    match q(&mut c, &["ZMPOP", "1", "z", "MIN", "COUNT", "2"]) {
        Value::Array(v) => match &v[1] {
            Value::Array(pairs) => {
                assert_eq!(pairs.len(), 2);
                assert!(matches!(&pairs[0], Value::Array(p) if p.len() == 2));
            }
            other => panic!("{other:?}"),
        },
        other => panic!("{other:?}"),
    }
}
