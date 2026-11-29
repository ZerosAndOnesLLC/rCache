mod common;

use common::Server;
use redis::Commands;

fn migrate(c: &mut redis::Connection, args: &[&str]) -> redis::RedisResult<String> {
    let mut cmd = redis::cmd("MIGRATE");
    for a in args {
        cmd.arg(*a);
    }
    cmd.query(c)
}

#[test]
fn migrate_single_key_moves_value_and_ttl() {
    let src = Server::spawn();
    let dst = Server::spawn();
    let mut s = src.client().get_connection().unwrap();
    let mut d = dst.client().get_connection().unwrap();
    let port = dst.port.to_string();

    let _: () = s.set_ex("k", "v", 100).unwrap();
    let r = migrate(&mut s, &["127.0.0.1", &port, "k", "0", "1000"]).unwrap();
    assert_eq!(r, "OK");

    let exists: bool = s.exists("k").unwrap();
    assert!(!exists, "source key must be removed");
    let v: String = d.get("k").unwrap();
    assert_eq!(v, "v");
    let ttl: i64 = d.ttl("k").unwrap();
    assert!(ttl > 90 && ttl <= 100, "ttl = {ttl}");
}

#[test]
fn migrate_copy_keys_and_dest_db() {
    let src = Server::spawn();
    let dst = Server::spawn();
    let mut s = src.client().get_connection().unwrap();
    let port = dst.port.to_string();

    let _: () = s.rpush("a", &["1", "2"]).unwrap();
    let _: () = s.set("b", "x").unwrap();
    let r = migrate(
        &mut s,
        &[
            "127.0.0.1",
            &port,
            "",
            "3",
            "1000",
            "COPY",
            "KEYS",
            "a",
            "b",
            "missing",
        ],
    )
    .unwrap();
    assert_eq!(r, "OK");

    // COPY keeps the source keys.
    let n: i64 = s.exists(&["a", "b"]).unwrap();
    assert_eq!(n, 2);

    let mut d = dst.client().get_connection().unwrap();
    let _: () = redis::cmd("SELECT").arg(3).query(&mut d).unwrap();
    let l: Vec<String> = d.lrange("a", 0, -1).unwrap();
    assert_eq!(l, vec!["1", "2"]);
    let b: String = d.get("b").unwrap();
    assert_eq!(b, "x");
}

#[test]
fn migrate_nokey_busykey_and_replace() {
    let src = Server::spawn();
    let dst = Server::spawn();
    let mut s = src.client().get_connection().unwrap();
    let mut d = dst.client().get_connection().unwrap();
    let port = dst.port.to_string();

    let r = migrate(&mut s, &["127.0.0.1", &port, "nope", "0", "1000"]).unwrap();
    assert_eq!(r, "NOKEY");

    let _: () = s.set("k", "new").unwrap();
    let _: () = d.set("k", "old").unwrap();
    let err = migrate(&mut s, &["127.0.0.1", &port, "k", "0", "1000"]).unwrap_err();
    assert!(err.to_string().contains("BUSYKEY"), "got: {err}");
    let still: bool = s.exists("k").unwrap();
    assert!(still, "failed transfer must not delete the source key");

    let r = migrate(&mut s, &["127.0.0.1", &port, "k", "0", "1000", "REPLACE"]).unwrap();
    assert_eq!(r, "OK");
    let v: String = d.get("k").unwrap();
    assert_eq!(v, "new");
}

#[test]
fn migrate_with_auth() {
    let src = Server::spawn();
    let dst = Server::spawn_with_args(&["--requirepass", "secret"]);
    let mut s = src.client().get_connection().unwrap();
    let port = dst.port.to_string();

    let _: () = s.set("k", "v").unwrap();
    let err = migrate(&mut s, &["127.0.0.1", &port, "k", "0", "1000"]).unwrap_err();
    assert!(err.to_string().contains("NOAUTH"), "got: {err}");

    let r = migrate(
        &mut s,
        &["127.0.0.1", &port, "k", "0", "1000", "AUTH", "secret"],
    )
    .unwrap();
    assert_eq!(r, "OK");
}

#[test]
fn migrate_unreachable_target_is_ioerr() {
    let src = Server::spawn();
    let mut s = src.client().get_connection().unwrap();
    let _: () = s.set("k", "v").unwrap();

    // Grab a free port and close it so nothing is listening.
    let port = {
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        l.local_addr().unwrap().port().to_string()
    };
    let err = migrate(&mut s, &["127.0.0.1", &port, "k", "0", "200"]).unwrap_err();
    assert!(err.to_string().contains("IOERR"), "got: {err}");
    let still: bool = s.exists("k").unwrap();
    assert!(still);
}
