mod common;

use common::Server;
use redis::Commands;
use std::time::{Duration, Instant};

/// AOF file under target/ (relative paths only are accepted), removed on drop.
struct AofFile(String);

impl AofFile {
    fn new(tag: &str) -> Self {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        Self(format!(
            "target/waitaof-{}-{}-{}.aof",
            tag,
            std::process::id(),
            nanos
        ))
    }
}

impl Drop for AofFile {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

fn spawn_aof(fsync: &str, file: &AofFile) -> Server {
    Server::spawn_with_args(&[
        "--appendonly",
        "yes",
        "--appendfsync",
        fsync,
        "--appendfilename",
        &file.0,
    ])
}

fn waitaof(
    c: &mut redis::Connection,
    local: i64,
    replicas: i64,
    timeout: i64,
) -> redis::RedisResult<Vec<i64>> {
    redis::cmd("WAITAOF")
        .arg(local)
        .arg(replicas)
        .arg(timeout)
        .query(c)
}

#[test]
fn waitaof_requires_appendonly_for_numlocal() {
    let s = Server::spawn();
    let mut c = s.client().get_connection().unwrap();
    let err = waitaof(&mut c, 1, 0, 0).unwrap_err();
    assert!(
        err.to_string().contains("appendonly is disabled"),
        "got: {err}"
    );
    assert_eq!(waitaof(&mut c, 0, 0, 0).unwrap(), vec![0, 0]);
}

#[test]
fn waitaof_acks_for_every_fsync_policy() {
    for policy in ["always", "everysec", "no"] {
        let file = AofFile::new(policy);
        let s = spawn_aof(policy, &file);
        let mut c = s.client().get_connection().unwrap();
        let _: () = c.set("k", "v").unwrap();

        let start = Instant::now();
        let r = waitaof(&mut c, 1, 0, 3000).unwrap();
        assert_eq!(r, vec![1, 0], "policy {policy}");
        // everysec is satisfied by the background fsync within ~1s.
        assert!(
            start.elapsed() < Duration::from_millis(2500),
            "policy {policy}"
        );
    }
}

#[test]
fn waitaof_with_replicas_times_out_with_local_ack() {
    let file = AofFile::new("replicas");
    let s = spawn_aof("always", &file);
    let mut c = s.client().get_connection().unwrap();
    let _: () = c.set("k", "v").unwrap();

    let start = Instant::now();
    let r = waitaof(&mut c, 1, 1, 300).unwrap();
    assert_eq!(r, vec![1, 0]);
    assert!(start.elapsed() >= Duration::from_millis(280));
}

#[test]
fn waitaof_rejects_bad_args() {
    let file = AofFile::new("args");
    let s = spawn_aof("always", &file);
    let mut c = s.client().get_connection().unwrap();
    assert!(waitaof(&mut c, -1, 0, 0).is_err());
    let err = waitaof(&mut c, 1, 0, -5).unwrap_err();
    assert!(err.to_string().contains("negative"), "got: {err}");
}

#[test]
fn waitaof_everysec_relies_on_background_fsync() {
    let file = AofFile::new("bg");
    let s = spawn_aof("everysec", &file);
    let mut c = s.client().get_connection().unwrap();
    // The first write may fsync inline (>1s since open); the second, issued
    // immediately after, cannot, so only the background ticker can ack it.
    let _: () = c.set("a", "1").unwrap();
    let _: () = c.set("b", "2").unwrap();

    let start = Instant::now();
    assert_eq!(waitaof(&mut c, 1, 0, 3000).unwrap(), vec![1, 0]);
    assert!(start.elapsed() < Duration::from_millis(1500));
}
