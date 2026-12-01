//! BGSAVE end to end: the save runs in the background while clients are
//! served, writes the data of the moment BGSAVE ran, and can be cancelled
//! or scheduled (Valkey 9.2 semantics).

mod common;

use common::Server;
use redis::{Connection, Value};
use std::path::PathBuf;
use std::time::{Duration, Instant};

struct Dir(PathBuf);

impl Dir {
    fn new(tag: &str) -> Self {
        let p = std::env::temp_dir().join(format!("rcache_it_bgsave_{tag}_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&p);
        std::fs::create_dir_all(&p).unwrap();
        Dir(p)
    }

    fn spawn(&self, extra: &[&str]) -> Server {
        let mut args = vec![
            "--dbfilename",
            "dump.rdb",
            "--forkless-infrastructure-enabled",
            "yes",
        ];
        args.extend_from_slice(extra);
        Server::spawn_in(Some(&self.0), &args)
    }

    fn files(&self) -> Vec<String> {
        let mut v: Vec<String> = std::fs::read_dir(&self.0)
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        v.sort();
        v
    }
}

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn info_field(c: &mut Connection, section: &str, field: &str) -> String {
    let info: String = redis::cmd("INFO").arg(section).query(c).unwrap();
    info.lines()
        .find_map(|l| l.strip_prefix(&format!("{field}:")).map(str::to_string))
        .unwrap_or_default()
}

fn wait_for_save(c: &mut Connection) {
    let until = Instant::now() + Duration::from_secs(20);
    while info_field(c, "persistence", "rdb_bgsave_in_progress") == "1" {
        assert!(Instant::now() < until, "background save did not finish");
        std::thread::sleep(Duration::from_millis(20));
    }
}

fn cfg(c: &mut Connection, name: &str, value: &str) {
    let _: () = redis::cmd("CONFIG")
        .arg("SET")
        .arg(name)
        .arg(value)
        .query(c)
        .unwrap();
}

#[test]
fn bgsave_writes_the_snapshot_point_while_serving_writes() {
    let dir = Dir::new("snapshot");
    let server = dir.spawn(&[]);
    let mut c = server.client().get_connection().unwrap();
    for i in 0..300 {
        let _: () = redis::cmd("SET")
            .arg(format!("k{i}"))
            .arg(i)
            .query(&mut c)
            .unwrap();
    }
    let _: () = redis::cmd("HSET")
        .arg("h")
        .arg("f")
        .arg("v")
        .query(&mut c)
        .unwrap();
    let _: Value = redis::cmd("FUNCTION")
        .arg("LOAD")
        .arg("#!lua name=lib\nserver.register_function('f1', function() return 1 end)")
        .query(&mut c)
        .unwrap();
    cfg(&mut c, "rdb-key-save-delay", "2000");
    let started: String = redis::cmd("BGSAVE").query(&mut c).unwrap();
    assert_eq!(started, "Background saving started");
    let again = redis::cmd("BGSAVE").query::<String>(&mut c).unwrap_err();
    assert!(
        again
            .to_string()
            .contains("Background save already in progress"),
        "{again}"
    );
    let save = redis::cmd("SAVE").query::<String>(&mut c).unwrap_err();
    assert!(
        save.to_string()
            .contains("Background save already in progress"),
        "{save}"
    );
    assert_eq!(
        info_field(&mut c, "persistence", "rdb_bgsave_in_progress"),
        "1"
    );
    assert_eq!(
        info_field(&mut c, "persistence", "rdb_current_bgsave_type"),
        "forkless"
    );

    // Clients are served during the save; none of this is in the file.
    let t = Instant::now();
    for i in 0..300 {
        let _: () = redis::cmd("SET")
            .arg(format!("k{i}"))
            .arg("changed")
            .query(&mut c)
            .unwrap();
        let _: () = redis::cmd("SET")
            .arg(format!("new{i}"))
            .arg(1)
            .query(&mut c)
            .unwrap();
    }
    let _: i64 = redis::cmd("DEL").arg("h").query(&mut c).unwrap();
    assert!(
        t.elapsed() < Duration::from_millis(500),
        "writes stalled: {:?}",
        t.elapsed()
    );
    assert_eq!(
        info_field(&mut c, "persistence", "rdb_bgsave_in_progress"),
        "1"
    );
    let estimate: i64 = info_field(
        &mut c,
        "persistence",
        "forkless_estimated_seconds_remaining",
    )
    .parse()
    .unwrap();
    assert!(estimate >= 0);
    cfg(&mut c, "rdb-key-save-delay", "0");
    wait_for_save(&mut c);
    assert_eq!(
        info_field(&mut c, "persistence", "rdb_last_bgsave_status"),
        "ok"
    );
    assert_eq!(
        info_field(&mut c, "debug", "forkless_current_item_ms"),
        "-1"
    );
    let lastsave: i64 = redis::cmd("LASTSAVE").query(&mut c).unwrap();
    assert!(lastsave > 0);
    // The writes made during the save are still unsaved changes.
    let dirty: i64 = info_field(&mut c, "persistence", "rdb_changes_since_last_save")
        .parse()
        .unwrap();
    assert!(dirty >= 600, "{dirty}");
    assert_eq!(dir.files(), vec!["dump.rdb".to_string()]);
    drop(c);
    drop(server);

    // Restart from the file: exactly the data of the snapshot point.
    let server = dir.spawn(&[]);
    let mut c = server.client().get_connection().unwrap();
    let n: i64 = redis::cmd("DBSIZE").query(&mut c).unwrap();
    assert_eq!(n, 301);
    let v: String = redis::cmd("GET").arg("k7").query(&mut c).unwrap();
    assert_eq!(v, "7");
    let f: String = redis::cmd("HGET").arg("h").arg("f").query(&mut c).unwrap();
    assert_eq!(f, "v");
    let r: i64 = redis::cmd("FCALL").arg("f1").arg(0).query(&mut c).unwrap();
    assert_eq!(r, 1);
}

#[test]
fn bgsave_cancel_and_schedule() {
    let dir = Dir::new("cancel");
    let server = dir.spawn(&[]);
    let mut c = server.client().get_connection().unwrap();
    let err = redis::cmd("BGSAVE")
        .arg("CANCEL")
        .query::<String>(&mut c)
        .unwrap_err();
    assert!(
        err.to_string().contains("not in progress or scheduled"),
        "{err}"
    );
    for i in 0..50 {
        let _: () = redis::cmd("SET")
            .arg(format!("k{i}"))
            .arg(i)
            .query(&mut c)
            .unwrap();
    }
    cfg(&mut c, "rdb-key-save-delay", "100000");
    let _: String = redis::cmd("BGSAVE").query(&mut c).unwrap();
    std::thread::sleep(Duration::from_millis(150));
    let r: String = redis::cmd("BGSAVE").arg("CANCEL").query(&mut c).unwrap();
    assert_eq!(r, "Background saving cancelled");
    assert_eq!(
        info_field(&mut c, "persistence", "rdb_bgsave_in_progress"),
        "0"
    );
    std::thread::sleep(Duration::from_millis(200));
    assert!(dir.files().is_empty(), "{:?}", dir.files());

    // Inside a transaction BGSAVE is scheduled for after it.
    cfg(&mut c, "rdb-key-save-delay", "0");
    let replies: Vec<String> = redis::pipe()
        .atomic()
        .cmd("BGSAVE")
        .cmd("BGSAVE")
        .arg("CANCEL")
        .query(&mut c)
        .unwrap();
    assert_eq!(
        replies,
        vec![
            "Background saving scheduled",
            "Scheduled background saving cancelled"
        ]
    );
    assert_eq!(
        info_field(&mut c, "persistence", "rdb_bgsave_in_progress"),
        "0"
    );
    let replies: Vec<Value> = redis::pipe()
        .atomic()
        .cmd("BGSAVE")
        .cmd("SET")
        .arg("in-tx")
        .arg(1)
        .query(&mut c)
        .unwrap();
    assert_eq!(
        replies[0],
        Value::SimpleString("Background saving scheduled".into())
    );
    std::thread::sleep(Duration::from_millis(100));
    wait_for_save(&mut c);
    assert_eq!(dir.files(), vec!["dump.rdb".to_string()]);
    drop(c);
    drop(server);
    let server = dir.spawn(&[]);
    let mut c = server.client().get_connection().unwrap();
    let v: String = redis::cmd("GET").arg("in-tx").query(&mut c).unwrap();
    assert_eq!(v, "1");
}

#[test]
fn flushall_cancels_and_aof_rewrite_waits_for_the_save() {
    let dir = Dir::new("flush");
    let server = dir.spawn(&["--appendonly", "yes"]);
    let mut c = server.client().get_connection().unwrap();
    for i in 0..50 {
        let _: () = redis::cmd("SET")
            .arg(format!("k{i}"))
            .arg(i)
            .query(&mut c)
            .unwrap();
    }
    cfg(&mut c, "rdb-key-save-delay", "20000");
    let _: String = redis::cmd("BGSAVE").query(&mut c).unwrap();
    let r: String = redis::cmd("BGREWRITEAOF").query(&mut c).unwrap();
    assert_eq!(r, "Background append only file rewriting scheduled");
    assert_eq!(
        info_field(&mut c, "persistence", "aof_rewrite_scheduled"),
        "1"
    );
    let _: () = redis::cmd("FLUSHALL").query(&mut c).unwrap();
    wait_for_save(&mut c);
    // Cancelled, not failed.
    assert_eq!(
        info_field(&mut c, "persistence", "rdb_last_bgsave_status"),
        "ok"
    );
    assert!(
        !dir.files().iter().any(|f| f.starts_with("dump.rdb")),
        "{:?}",
        dir.files()
    );
    let until = Instant::now() + Duration::from_secs(5);
    while info_field(&mut c, "persistence", "aof_rewrite_scheduled") != "0" {
        assert!(Instant::now() < until, "scheduled rewrite did not run");
        std::thread::sleep(Duration::from_millis(20));
    }
}

#[test]
fn forkless_policy_needs_the_infrastructure() {
    let server = Server::spawn();
    let mut c = server.client().get_connection().unwrap();
    let err = redis::cmd("CONFIG")
        .arg("SET")
        .arg("forkless-policy")
        .arg("prefer-forkless")
        .query::<String>(&mut c)
        .unwrap_err();
    assert!(
        err.to_string()
            .contains("forkless-infrastructure-enabled yes"),
        "{err}"
    );
    let stats: Value = redis::cmd("MEMORY").arg("STATS").query(&mut c).unwrap();
    let Value::Array(items) = stats else {
        panic!("{stats:?}")
    };
    let names: Vec<String> = items
        .iter()
        .step_by(2)
        .filter_map(|v| match v {
            Value::BulkString(b) => Some(String::from_utf8_lossy(b).into_owned()),
            _ => None,
        })
        .collect();
    for field in [
        "overhead.db.hashtable.lut",
        "overhead.db.hashtable.rehashing",
        "db.dict.rehashing.count",
        "keys.count",
    ] {
        assert!(
            names.iter().any(|n| n == field),
            "{field} missing: {names:?}"
        );
    }
}
