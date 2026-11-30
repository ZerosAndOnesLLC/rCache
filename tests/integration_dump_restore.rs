mod common;

use common::Server;
use redis::Commands;

fn dump(c: &mut redis::Connection, key: &str) -> Option<Vec<u8>> {
    redis::cmd("DUMP").arg(key).query(c).unwrap()
}

#[test]
fn dump_missing_key_is_nil() {
    let s = Server::spawn();
    let mut c = s.client().get_connection().unwrap();
    assert!(dump(&mut c, "nope").is_none());
}

#[test]
fn dump_restore_roundtrip_types() {
    let s = Server::spawn();
    let mut c = s.client().get_connection().unwrap();

    let _: () = c.set("str", "hello").unwrap();
    let _: () = c.rpush("list", &["a", "b", "c"]).unwrap();
    let _: () = c
        .hset_multiple("hash", &[("f1", "v1"), ("f2", "v2")])
        .unwrap();
    let _: () = c.zadd_multiple("zset", &[(1.5, "x"), (2.5, "y")]).unwrap();

    for key in ["str", "list", "hash", "zset"] {
        let payload = dump(&mut c, key).expect("payload");
        let restored = format!("{key}:copy");
        let _: () = redis::cmd("RESTORE")
            .arg(&restored)
            .arg(0)
            .arg(&payload)
            .query(&mut c)
            .unwrap();
        let ttl: i64 = c.ttl(&restored).unwrap();
        assert_eq!(ttl, -1, "{key}: restored with ttl 0 must not expire");
    }

    let v: String = c.get("str:copy").unwrap();
    assert_eq!(v, "hello");
    let l: Vec<String> = c.lrange("list:copy", 0, -1).unwrap();
    assert_eq!(l, vec!["a", "b", "c"]);
    let h: String = c.hget("hash:copy", "f2").unwrap();
    assert_eq!(h, "v2");
    let z: Vec<(String, f64)> = c.zrange_withscores("zset:copy", 0, -1).unwrap();
    assert_eq!(z, vec![("x".into(), 1.5), ("y".into(), 2.5)]);
}

#[test]
fn restore_busykey_and_replace() {
    let s = Server::spawn();
    let mut c = s.client().get_connection().unwrap();

    let _: () = c.set("k", "one").unwrap();
    let payload = dump(&mut c, "k").unwrap();
    let _: () = c.set("k", "two").unwrap();

    let err = redis::cmd("RESTORE")
        .arg("k")
        .arg(0)
        .arg(&payload)
        .query::<()>(&mut c)
        .unwrap_err();
    assert!(err.to_string().contains("BUSYKEY"), "got: {err}");

    let _: () = redis::cmd("RESTORE")
        .arg("k")
        .arg(0)
        .arg(&payload)
        .arg("REPLACE")
        .query(&mut c)
        .unwrap();
    let v: String = c.get("k").unwrap();
    assert_eq!(v, "one");
}

#[test]
fn restore_ttl_and_absttl() {
    let s = Server::spawn();
    let mut c = s.client().get_connection().unwrap();

    let _: () = c.set("k", "v").unwrap();
    let payload = dump(&mut c, "k").unwrap();

    let _: () = redis::cmd("RESTORE")
        .arg("rel")
        .arg(100_000)
        .arg(&payload)
        .query(&mut c)
        .unwrap();
    let pttl: i64 = c.pttl("rel").unwrap();
    assert!(pttl > 90_000 && pttl <= 100_000, "pttl = {pttl}");

    // ABSTTL in the past: key is not created.
    let _: () = redis::cmd("RESTORE")
        .arg("past")
        .arg(1)
        .arg(&payload)
        .arg("ABSTTL")
        .query(&mut c)
        .unwrap();
    let exists: bool = c.exists("past").unwrap();
    assert!(!exists);
}

#[test]
fn restore_rejects_bad_input() {
    let s = Server::spawn();
    let mut c = s.client().get_connection().unwrap();

    let _: () = c.set("k", "v").unwrap();
    let mut payload = dump(&mut c, "k").unwrap();

    let err = redis::cmd("RESTORE")
        .arg("x")
        .arg(-1)
        .arg(&payload)
        .query::<()>(&mut c)
        .unwrap_err();
    assert!(err.to_string().contains("Invalid TTL"), "got: {err}");

    let err = redis::cmd("RESTORE")
        .arg("x")
        .arg(0)
        .arg(&payload)
        .arg("FREQ")
        .arg(300)
        .query::<()>(&mut c)
        .unwrap_err();
    assert!(err.to_string().contains("FREQ"), "got: {err}");

    payload[1] ^= 0xFF;
    let err = redis::cmd("RESTORE")
        .arg("x")
        .arg(0)
        .arg(&payload)
        .query::<()>(&mut c)
        .unwrap_err();
    assert!(err.to_string().contains("checksum"), "got: {err}");
}
