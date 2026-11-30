//! AOF durability: every write path must survive a restart from the AOF with
//! identical state, and TTLs must not be extended by the restart.

mod common;

use common::Server;
use redis::{Commands, Connection, Value};
use std::collections::BTreeMap;
use std::time::Duration;

/// AOF file under target/ (only relative names are accepted), removed on drop
/// even if the test panics.
struct AofFile(String);

impl AofFile {
    fn new(tag: &str) -> Self {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        Self(format!(
            "target/aof-{}-{}-{}.aof",
            tag,
            std::process::id(),
            nanos
        ))
    }

    fn spawn(&self) -> Server {
        Server::spawn_with_args(&[
            "--appendonly",
            "yes",
            "--appendfsync",
            "always",
            "--appendfilename",
            &self.0,
        ])
    }
}

impl Drop for AofFile {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

fn select(c: &mut Connection, db: i64) {
    let _: () = redis::cmd("SELECT").arg(db).query(c).unwrap();
}

/// Canonical, order-independent rendering of every key in databases 0..4,
/// plus whether it has a TTL.
fn snapshot(c: &mut Connection) -> BTreeMap<String, String> {
    let mut out = BTreeMap::new();
    for db in 0..4 {
        select(c, db);
        let keys: Vec<String> = c.keys("*").unwrap();
        for key in keys {
            let ty: String = redis::cmd("TYPE").arg(&key).query(c).unwrap();
            let value = match ty.as_str() {
                "string" => {
                    let v: Vec<u8> = c.get(&key).unwrap();
                    format!("{v:?}")
                }
                "list" => format!("{:?}", c.lrange::<_, Vec<String>>(&key, 0, -1).unwrap()),
                "set" => {
                    let mut m: Vec<String> = c.smembers(&key).unwrap();
                    m.sort();
                    format!("{m:?}")
                }
                "hash" => {
                    let m: BTreeMap<String, String> = c.hgetall(&key).unwrap();
                    format!("{m:?}")
                }
                "zset" => format!(
                    "{:?}",
                    c.zrange_withscores::<_, Vec<(String, f64)>>(&key, 0, -1)
                        .unwrap()
                ),
                "stream" => {
                    let v: Value = redis::cmd("XRANGE")
                        .arg(&key)
                        .arg("-")
                        .arg("+")
                        .query(c)
                        .unwrap();
                    format!("{v:?}")
                }
                "json" => {
                    let v: String = redis::cmd("JSON.GET").arg(&key).query(c).unwrap();
                    v
                }
                other => format!("<{other}>"),
            };
            let pttl: i64 = c.pttl(&key).unwrap();
            let ttl = if pttl > 0 { "ttl" } else { "persistent" };
            out.insert(format!("{db}:{key}"), format!("{ty} {ttl} {value}"));
        }
    }
    select(c, 0);
    out
}

/// Exercise a wide range of write commands across several databases.
fn run_workload(c: &mut Connection) {
    // strings
    let _: () = c.set("s", "hello").unwrap();
    let _: () = c.append("s", " world").unwrap();
    let _: () = c.set("n", 10).unwrap();
    let _: i64 = c.incr("n", 5).unwrap();
    let _: i64 = c.decr("n", 2).unwrap();
    let _: f64 = redis::cmd("INCRBYFLOAT")
        .arg("f")
        .arg("1.5")
        .query(c)
        .unwrap();
    let _: () = c.mset(&[("m1", "a"), ("m2", "b")]).unwrap();
    let _: i64 = redis::cmd("SETRANGE")
        .arg("s")
        .arg(0)
        .arg("J")
        .query(c)
        .unwrap();
    let _: Option<String> = redis::cmd("GETDEL").arg("m2").query(c).unwrap();
    let _: () = c.rename("m1", "m1renamed").unwrap();
    let _: bool = redis::cmd("COPY").arg("s").arg("s-copy").query(c).unwrap();
    let _: () = c.set("gone", "x").unwrap();
    let _: i64 = c.del("gone").unwrap();

    // lists
    let _: () = c.rpush("l", &["a", "b", "c", "d"]).unwrap();
    let _: () = c.lpush("l", "z").unwrap();
    let _: Option<String> = c.lpop("l", None).unwrap();
    let _: () = c.lset("l", 0, "A").unwrap();
    let _: () = c.ltrim("l", 0, 2).unwrap();
    let _: Option<String> = redis::cmd("LMOVE")
        .arg("l")
        .arg("l2")
        .arg("RIGHT")
        .arg("LEFT")
        .query(c)
        .unwrap();

    // sets (SPOP is random: must be logged as its effect)
    let _: () = c.sadd("st", &["1", "2", "3", "4", "5"]).unwrap();
    let _: () = c.srem("st", "1").unwrap();
    let _: Vec<String> = redis::cmd("SPOP").arg("st").arg(2).query(c).unwrap();
    let _: () = c.sadd("st2", &["4", "9"]).unwrap();
    let _: i64 = redis::cmd("SINTERSTORE")
        .arg("st3")
        .arg("st")
        .arg("st2")
        .query(c)
        .unwrap();

    // hashes
    let _: () = c
        .hset_multiple("h", &[("a", "1"), ("b", "2"), ("c", "3")])
        .unwrap();
    let _: () = c.hdel("h", "b").unwrap();
    let _: i64 = c.hincr("h", "a", 41).unwrap();

    // sorted sets
    let _: () = c
        .zadd_multiple("z", &[(1.0, "a"), (2.0, "b"), (3.0, "c"), (4.0, "d")])
        .unwrap();
    let _: f64 = c.zincr("z", "a", 10.0).unwrap();
    let _: () = c.zrem("z", "b").unwrap();
    let _: Value = redis::cmd("ZPOPMIN").arg("z").query(c).unwrap();
    let _: i64 = redis::cmd("ZREMRANGEBYSCORE")
        .arg("z")
        .arg(100)
        .arg(200)
        .query(c)
        .unwrap();

    // streams, json, hyperloglog, bitmaps
    let _: String = redis::cmd("XADD")
        .arg("x")
        .arg("1-1")
        .arg("f")
        .arg("v")
        .query(c)
        .unwrap();
    let _: String = redis::cmd("XADD")
        .arg("x")
        .arg("2-1")
        .arg("f")
        .arg("w")
        .query(c)
        .unwrap();
    let _: i64 = redis::cmd("XDEL").arg("x").arg("1-1").query(c).unwrap();
    let _: () = redis::cmd("JSON.SET")
        .arg("j")
        .arg("$")
        .arg(r#"{"a":1,"b":[1,2]}"#)
        .query(c)
        .unwrap();
    let _: Value = redis::cmd("JSON.NUMINCRBY")
        .arg("j")
        .arg("$.a")
        .arg(5)
        .query(c)
        .unwrap();
    let _: i64 = redis::cmd("SETBIT")
        .arg("bits")
        .arg(7)
        .arg(1)
        .query(c)
        .unwrap();

    // scripting: EVALSHA must be logged as EVAL (script cache is not persisted)
    let sha: String = redis::cmd("SCRIPT")
        .arg("LOAD")
        .arg("return redis.call('SET', KEYS[1], ARGV[1])")
        .query(c)
        .unwrap();
    let _: Value = redis::cmd("EVALSHA")
        .arg(&sha)
        .arg(1)
        .arg("by-script")
        .arg("ok")
        .query(c)
        .unwrap();

    // other databases, including SELECT inside a transaction
    select(c, 2);
    let _: () = c.set("db2key", "two").unwrap();
    let _: Value = redis::pipe()
        .atomic()
        .cmd("SET")
        .arg("tx-a")
        .arg("1")
        .cmd("SELECT")
        .arg(3)
        .cmd("SET")
        .arg("tx-b")
        .arg("3")
        .query(c)
        .unwrap();
    select(c, 0);
    let _: bool = redis::cmd("MOVE").arg("s-copy").arg(1).query(c).unwrap();

    // keys with long TTLs set via several commands
    let _: () = c.set_ex("ttl-setex", "v", 1000).unwrap();
    let _: () = redis::cmd("SET")
        .arg("ttl-set")
        .arg("v")
        .arg("EX")
        .arg(1000)
        .query(c)
        .unwrap();
    let _: () = c.set("ttl-expire", "v").unwrap();
    let _: bool = c.expire("ttl-expire", 1000).unwrap();
    let _: () = c.set("ttl-persist", "v").unwrap();
    let _: bool = c.expire("ttl-persist", 1000).unwrap();
    let _: bool = c.persist("ttl-persist").unwrap();
}

#[test]
fn every_write_path_survives_restart() {
    let aof = AofFile::new("workload");
    let before = {
        let s = aof.spawn();
        let mut c = s.client().get_connection().unwrap();
        run_workload(&mut c);
        snapshot(&mut c)
    };
    assert!(
        before.len() >= 20,
        "workload produced too few keys: {before:?}"
    );

    let after = {
        let s = aof.spawn();
        let mut c = s.client().get_connection().unwrap();
        snapshot(&mut c)
    };
    assert_eq!(before, after);
}

#[test]
fn bgrewriteaof_compacts_and_keeps_appending() {
    let aof = AofFile::new("rewrite");
    let before = {
        let s = aof.spawn();
        let mut c = s.client().get_connection().unwrap();
        run_workload(&mut c);
        let len_before = std::fs::metadata(&aof.0).unwrap().len();
        let r: String = redis::cmd("BGREWRITEAOF").query(&mut c).unwrap();
        assert!(r.contains("rewriting"), "got: {r}");
        // Writes after the rewrite must land in the new file.
        let _: () = c.set("after-rewrite", "yes").unwrap();
        select(&mut c, 3);
        let _: () = c.rpush("after-rewrite-db3", "x").unwrap();
        select(&mut c, 0);
        let len_after = std::fs::metadata(&aof.0).unwrap().len();
        assert!(
            len_after < len_before,
            "rewrite did not compact: {len_before} -> {len_after}"
        );
        snapshot(&mut c)
    };

    let after = {
        let s = aof.spawn();
        let mut c = s.client().get_connection().unwrap();
        snapshot(&mut c)
    };
    assert_eq!(before, after);
}

#[test]
fn restart_does_not_extend_ttls() {
    let aof = AofFile::new("ttl");
    {
        let s = aof.spawn();
        let mut c = s.client().get_connection().unwrap();
        // Short TTL that elapses during the restart.
        let _: () = redis::cmd("SET")
            .arg("short")
            .arg("v")
            .arg("PX")
            .arg(1500)
            .query(&mut c)
            .unwrap();
        let _: () = c.set("short2", "v").unwrap();
        let _: bool = redis::cmd("PEXPIRE")
            .arg("short2")
            .arg(1500)
            .query(&mut c)
            .unwrap();
        // Long TTL must be preserved, not reset.
        let _: () = c.set_ex("long", "v", 1000).unwrap();
        std::thread::sleep(Duration::from_millis(2000));
    }

    let s = aof.spawn();
    let mut c = s.client().get_connection().unwrap();
    let n: i64 = c.exists(&["short", "short2"]).unwrap();
    assert_eq!(n, 0, "expired keys were resurrected with a fresh TTL");
    let ttl: i64 = c.ttl("long").unwrap();
    assert!(ttl > 900 && ttl < 999, "long TTL not preserved: {ttl}");
}

#[test]
fn lazily_expired_key_recreated_at_runtime_replays_correctly() {
    let aof = AofFile::new("lazy");
    {
        let s = aof.spawn();
        let mut c = s.client().get_connection().unwrap();
        let _: () = redis::cmd("SET")
            .arg("k")
            .arg("old")
            .arg("PX")
            .arg(200)
            .query(&mut c)
            .unwrap();
        std::thread::sleep(Duration::from_millis(400));
        // At runtime the key has expired, so SETNX succeeds.
        let set: bool = c.set_nx("k", "new").unwrap();
        assert!(set);
    }

    let s = aof.spawn();
    let mut c = s.client().get_connection().unwrap();
    let v: Option<String> = c.get("k").unwrap();
    assert_eq!(v.as_deref(), Some("new"));
}

#[test]
fn incomplete_transaction_and_truncated_tail_are_dropped() {
    use std::io::Write;
    let aof = AofFile::new("trunc");
    {
        let s = aof.spawn();
        let mut c = s.client().get_connection().unwrap();
        let _: () = c.set("kept", "1").unwrap();
    }
    // Simulate a crash mid-transaction followed by a partial command.
    let mut f = std::fs::OpenOptions::new()
        .append(true)
        .open(&aof.0)
        .unwrap();
    f.write_all(b"*1\r\n$5\r\nMULTI\r\n*3\r\n$3\r\nSET\r\n$4\r\nhalf\r\n$1\r\n1\r\n")
        .unwrap();
    f.write_all(b"*3\r\n$3\r\nSET\r\n$3\r\nzzz").unwrap();
    drop(f);

    let s = aof.spawn();
    let mut c = s.client().get_connection().unwrap();
    let kept: Option<String> = c.get("kept").unwrap();
    assert_eq!(
        kept.as_deref(),
        Some("1"),
        "data before the damage must load"
    );
    let half: bool = c.exists("half").unwrap();
    assert!(
        !half,
        "commands from an unfinished MULTI must not be applied"
    );
}

/// Minimal HTTP/1.1 request; returns the status line.
fn http(port: u16, method: &str, path: &str, body: &str) -> String {
    use std::io::{Read, Write};
    let mut s = std::net::TcpStream::connect(("127.0.0.1", port)).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    write!(
        s,
        "{method} {path} HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    )
    .unwrap();
    let mut resp = String::new();
    s.read_to_string(&mut resp).unwrap();
    resp.lines().next().unwrap_or_default().to_string()
}

#[test]
fn http_api_writes_are_logged() {
    let aof = AofFile::new("http");
    let http_port = {
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        l.local_addr().unwrap().port()
    };
    let args = |port: &str| {
        vec![
            "--appendonly".to_string(),
            "yes".into(),
            "--appendfsync".into(),
            "always".into(),
            "--appendfilename".into(),
            aof.0.clone(),
            "--http-port".into(),
            port.to_string(),
        ]
    };
    {
        let a = args(&http_port.to_string());
        let a: Vec<&str> = a.iter().map(String::as_str).collect();
        let _s = Server::spawn_with_args(&a);
        // The HTTP listener starts alongside RESP; retry briefly.
        let mut status = String::new();
        for _ in 0..50 {
            if std::net::TcpStream::connect(("127.0.0.1", http_port)).is_ok() {
                status = http(http_port, "PUT", "/api/v1/via-put", "put-value");
                break;
            }
            std::thread::sleep(Duration::from_millis(100));
        }
        assert!(status.contains("200"), "PUT failed: {status}");
        let st = http(
            http_port,
            "POST",
            "/api/v1/command",
            r#"{"command":["RPUSH","via-cmd","a","b"]}"#,
        );
        assert!(st.contains("200"), "command failed: {st}");
        let st = http(http_port, "PUT", "/api/v1/to-delete", "x");
        assert!(st.contains("200"));
        let st = http(http_port, "DELETE", "/api/v1/to-delete", "");
        assert!(st.contains("200"));
    }

    let s = aof.spawn();
    let mut c = s.client().get_connection().unwrap();
    let v: Option<String> = c.get("via-put").unwrap();
    assert_eq!(v.as_deref(), Some("put-value"));
    let l: Vec<String> = c.lrange("via-cmd", 0, -1).unwrap();
    assert_eq!(l, vec!["a", "b"]);
    let gone: bool = c.exists("to-delete").unwrap();
    assert!(!gone);
}

#[test]
fn bgrewriteaof_requires_aof() {
    let s = Server::spawn();
    let mut c = s.client().get_connection().unwrap();
    let err = redis::cmd("BGREWRITEAOF")
        .query::<String>(&mut c)
        .unwrap_err();
    assert!(err.to_string().contains("AOF is not enabled"), "got: {err}");
}

#[test]
fn bgrewriteaof_keeps_function_libraries() {
    const LIB: &str = "#!lua name=aoflib\n\
        redis.register_function('setx', function(keys, args) \
        return redis.call('SET', keys[1], args[1]) end)\n\
        redis.register_function{function_name='getx', \
        callback=function(keys) return redis.call('GET', keys[1]) end, \
        flags={'no-writes'}}\n";
    let aof = AofFile::new("functions");
    {
        let s = aof.spawn();
        let mut c = s.client().get_connection().unwrap();
        let name: String = redis::cmd("FUNCTION")
            .arg("LOAD")
            .arg(LIB)
            .query(&mut c)
            .unwrap();
        assert_eq!(name, "aoflib");
        let _: () = redis::cmd("FCALL")
            .arg("setx")
            .arg(1)
            .arg("k")
            .arg("before")
            .query(&mut c)
            .unwrap();
        let r: String = redis::cmd("BGREWRITEAOF").query(&mut c).unwrap();
        assert!(r.contains("rewriting"), "got: {r}");
        // Like Redis's rewriteFunctions: libraries come before the data.
        let text = std::fs::read(&aof.0).unwrap();
        let expected = format!(
            "*3\r\n$8\r\nFUNCTION\r\n$4\r\nLOAD\r\n${}\r\n{}\r\n",
            LIB.len(),
            LIB
        );
        assert!(
            text.starts_with(expected.as_bytes()),
            "rewritten AOF must start with FUNCTION LOAD"
        );
        let _: () = redis::cmd("FCALL")
            .arg("setx")
            .arg(1)
            .arg("k2")
            .arg("after")
            .query(&mut c)
            .unwrap();
    }

    let s = aof.spawn();
    let mut c = s.client().get_connection().unwrap();
    let libs: Value = redis::cmd("FUNCTION").arg("LIST").query(&mut c).unwrap();
    assert!(format!("{libs:?}").contains("aoflib"), "got: {libs:?}");
    for (key, want) in [("k", "before"), ("k2", "after")] {
        let got: String = redis::cmd("FCALL_RO")
            .arg("getx")
            .arg(1)
            .arg(key)
            .query(&mut c)
            .unwrap();
        assert_eq!(got, want);
    }
    let _: () = redis::cmd("FCALL")
        .arg("setx")
        .arg(1)
        .arg("k3")
        .arg("restarted")
        .query(&mut c)
        .unwrap();
    let v: String = c.get("k3").unwrap();
    assert_eq!(v, "restarted");
}
