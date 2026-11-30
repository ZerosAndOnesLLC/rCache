mod common;

use common::Server;
use redis::Commands;

#[test]
fn multi_exec_atomic_commit() {
    let s = Server::spawn();
    let mut c = s.client().get_connection().unwrap();

    let (a, b): (i64, i64) = redis::pipe()
        .atomic()
        .incr("counter", 3)
        .incr("counter", 4)
        .query(&mut c)
        .unwrap();
    assert_eq!((a, b), (3, 7));
    let final_val: i64 = c.get("counter").unwrap();
    assert_eq!(final_val, 7);
}

#[test]
fn watch_aborts_on_mutation() {
    let s = Server::spawn();
    let mut tx = s.client().get_connection().unwrap();
    let mut other = s.client().get_connection().unwrap();

    let _: () = tx.set("balance", 100i64).unwrap();

    // WATCH balance, then read it
    let _: () = redis::cmd("WATCH").arg("balance").query(&mut tx).unwrap();
    let v: i64 = tx.get("balance").unwrap();
    assert_eq!(v, 100);

    // Another connection mutates the watched key
    let _: () = other.set("balance", 200i64).unwrap();

    // MULTI/EXEC must report abort (nil reply)
    let res: redis::Value = redis::pipe()
        .atomic()
        .cmd("SET")
        .arg("balance")
        .arg(v + 10)
        .query(&mut tx)
        .unwrap();
    assert!(
        matches!(res, redis::Value::Nil),
        "expected nil from aborted EXEC, got {:?}",
        res
    );

    let final_val: i64 = other.get("balance").unwrap();
    assert_eq!(final_val, 200, "watched mutation should be preserved");
}

#[test]
fn watch_does_not_abort_without_mutation() {
    let s = Server::spawn();
    let mut tx = s.client().get_connection().unwrap();

    let _: () = tx.set("x", 1i64).unwrap();
    let _: () = redis::cmd("WATCH").arg("x").query(&mut tx).unwrap();
    let v: i64 = tx.get("x").unwrap();

    let res: redis::Value = redis::pipe()
        .atomic()
        .cmd("SET")
        .arg("x")
        .arg(v + 1)
        .query(&mut tx)
        .unwrap();
    assert!(!matches!(res, redis::Value::Nil), "EXEC should succeed");

    let final_val: i64 = tx.get("x").unwrap();
    assert_eq!(final_val, 2);
}

#[test]
fn exec_writes_are_logged_to_aof_and_survive_restart() {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let aof = format!("target/exec-aof-{}-{}.aof", std::process::id(), nanos);
    // Removes the AOF even if an assertion panics.
    struct Cleanup<'a>(&'a str);
    impl Drop for Cleanup<'_> {
        fn drop(&mut self) {
            let _ = std::fs::remove_file(self.0);
        }
    }
    let _cleanup = Cleanup(&aof);
    let args = [
        "--appendonly",
        "yes",
        "--appendfsync",
        "always",
        "--appendfilename",
        aof.as_str(),
    ];

    {
        let s = Server::spawn_with_args(&args);
        let mut c = s.client().get_connection().unwrap();
        let (_, _): ((), i64) = redis::pipe()
            .atomic()
            .set("tx:str", "v")
            .rpush("tx:list", &["a", "b"])
            .query(&mut c)
            .unwrap();
        // A failing command inside the transaction must not be logged.
        let _: redis::RedisResult<Vec<redis::Value>> = redis::pipe()
            .atomic()
            .cmd("LPUSH")
            .arg("tx:str")
            .arg("x")
            .query(&mut c);
        let acks: Vec<i64> = redis::cmd("WAITAOF")
            .arg(1)
            .arg(0)
            .arg(0)
            .query(&mut c)
            .unwrap();
        assert_eq!(acks, vec![1, 0]);
    }

    let log = std::fs::read_to_string(&aof).unwrap();
    assert!(log.contains("MULTI") && log.contains("EXEC"), "aof: {log}");
    assert!(!log.contains("LPUSH"), "failed command was logged: {log}");

    {
        let s = Server::spawn_with_args(&args);
        let mut c = s.client().get_connection().unwrap();
        let v: String = c.get("tx:str").unwrap();
        assert_eq!(v, "v");
        let l: Vec<String> = c.lrange("tx:list", 0, -1).unwrap();
        assert_eq!(l, vec!["a", "b"]);
    }
}
