//! Background save tests: the file a background save writes must hold
//! exactly the data of its snapshot point, whatever happens meanwhile.

use super::*;
use crate::command::{CommandContext, CommandRegistry};
use crate::persistence::rdb_value::{self, Reader};
use crate::protocol::RespValue;
use bytes::Bytes;
use std::collections::BTreeMap;
use std::sync::Arc;

/// `CONTROL` is global: tests that run a whole save take turns.
static SERIAL: LazyLock<tokio::sync::Mutex<()>> = LazyLock::new(|| tokio::sync::Mutex::new(()));

fn run(reg: &CommandRegistry, store: &mut Store, db: usize, parts: &[&str]) -> RespValue {
    let mut ctx = CommandContext {
        store,
        db_index: db,
        args: parts.iter().map(|p| Bytes::from(p.to_string())).collect(),
        start_time: Instant::now(),
    };
    reg.execute(&mut ctx)
}

/// Deterministic xorshift, so a failure reproduces.
struct Rng(u64);

impl Rng {
    fn next(&mut self, n: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % n
    }
}

const KEYS: usize = 3000;

/// Every type and encoding, in two databases, some keys with TTLs.
fn populate(reg: &CommandRegistry, store: &mut Store, keys: usize) {
    for i in 0..keys {
        let k = format!("k:{i}");
        run(reg, store, 0, &["SET", &k, &format!("value-{i}")]);
        if i % 7 == 0 {
            run(reg, store, 0, &["EXPIRE", &k, &(10_000 + i).to_string()]);
        }
    }
    let r = |store: &mut Store, parts: &[&str]| {
        run(reg, store, 0, parts);
    };
    r(store, &["SET", "s:int", "12345"]);
    r(store, &["SET", "s:long", &"x".repeat(5000)]);
    r(store, &["APPEND", "s:raw", "abc"]);
    r(store, &["RPUSH", "list:small", "a", "b", "c"]);
    for i in 0..400 {
        r(
            store,
            &[
                "RPUSH",
                "list:big",
                &format!("element-{i}-{}", "y".repeat(40)),
            ],
        );
    }
    r(store, &["SADD", "set:int", "1", "2", "3"]);
    r(store, &["SADD", "set:small", "a", "b"]);
    for i in 0..300 {
        r(store, &["SADD", "set:big", &format!("member-{i}")]);
    }
    r(store, &["HSET", "hash:small", "f1", "v1", "f2", "v2"]);
    for i in 0..600 {
        r(
            store,
            &["HSET", "hash:big", &format!("f{i}"), &format!("v{i}")],
        );
    }
    r(store, &["HSET", "hash:ttl", "a", "1", "b", "2", "c", "3"]);
    r(
        store,
        &["HEXPIRE", "hash:ttl", "90000", "FIELDS", "2", "a", "b"],
    );
    r(store, &["ZADD", "zset:small", "1", "a", "2.5", "b"]);
    for i in 0..300 {
        r(
            store,
            &["ZADD", "zset:big", &i.to_string(), &format!("m{i}")],
        );
    }
    r(store, &["XADD", "stream", "1-1", "f", "v"]);
    r(store, &["XADD", "stream", "2-1", "g", "w"]);
    r(store, &["XGROUP", "CREATE", "stream", "grp", "0"]);
    r(
        store,
        &["JSON.SET", "json", "$", r#"{"a":[1,2,{"b":"c"}]}"#],
    );
    r(store, &["PHSET", "tree", "", "FIELDS", "1", "root", "v"]);
    r(
        store,
        &["PHSET", "tree", "a/b", "FIELDS", "2", "x", "1", "y", "2"],
    );
    for i in 0..50 {
        run(reg, store, 3, &["SET", &format!("db3:{i}"), "v"]);
    }
    run(reg, store, 3, &["PEXPIRE", "db3:0", "99999999"]);
}

/// One random write (or delete, expiry, eviction, ...) through the command
/// layer, as clients would do while a save runs.
fn mutate(reg: &CommandRegistry, store: &mut Store, rng: &mut Rng) {
    let k = format!("k:{}", rng.next(KEYS as u64 + 300));
    let other = format!("k:{}", rng.next(KEYS as u64 + 300));
    let n = rng.next(1000).to_string();
    match rng.next(22) {
        0 => {
            run(reg, store, 0, &["SET", &k, "changed"]);
        }
        1 => {
            run(reg, store, 0, &["DEL", &k]);
        }
        2 => {
            run(reg, store, 0, &["EXPIRE", &k, "5000"]);
        }
        3 => {
            run(reg, store, 0, &["PERSIST", &k]);
        }
        4 => {
            run(reg, store, 0, &["RENAME", &k, &other]);
        }
        5 => {
            run(reg, store, 0, &["COPY", &k, &other, "REPLACE"]);
        }
        6 => {
            run(reg, store, 0, &["APPEND", &k, "+"]);
        }
        7 => {
            run(
                reg,
                store,
                0,
                &["HSET", "hash:big", &format!("f{n}"), "new"],
            );
        }
        8 => {
            run(
                reg,
                store,
                0,
                &["HEXPIRE", "hash:ttl", "70000", "FIELDS", "1", "c"],
            );
        }
        9 => {
            run(reg, store, 0, &["LPUSH", "list:big", "front"]);
            run(reg, store, 0, &["RPOP", "list:small"]);
        }
        10 => {
            run(reg, store, 0, &["SADD", "set:big", &n]);
            run(reg, store, 0, &["SREM", "set:int", "1"]);
        }
        11 => {
            run(reg, store, 0, &["ZADD", "zset:big", "7", &format!("m{n}")]);
        }
        12 => {
            run(reg, store, 0, &["XADD", "stream", "*", "f", "x"]);
        }
        13 => {
            run(reg, store, 0, &["MOVE", &k, "3"]);
        }
        14 => {
            run(reg, store, 0, &["SWAPDB", "0", "5"]);
        }
        15 => {
            // An expiry time in the past deletes the key as expired.
            run(reg, store, 0, &["PEXPIREAT", &k, "1"]);
        }
        16 => store.db_mut(0).evict(&Bytes::from(k)),
        17 => {
            run(
                reg,
                store,
                0,
                &["PHSET", "tree", "a/b", "FIELDS", "1", "x", &n],
            );
        }
        18 => {
            // An empty database: nothing of the snapshot is flushed.
            run(reg, store, 9, &["FLUSHDB"]);
        }
        19 => {
            run(reg, store, 3, &["DEL", &format!("db3:{}", rng.next(50))]);
        }
        20 => {
            run(reg, store, 0, &["JSON.SET", "json", "$.a[0]", &n]);
        }
        _ => {
            run(reg, store, 0, &["SET", &format!("new:{n}"), "v"]);
        }
    }
}

/// An RDB image's entries by (database, key): expiry and the raw type+value
/// bytes. Checks the checksum and that no key appears twice.
type Entries = BTreeMap<(u64, Bytes), (Option<i64>, Vec<u8>)>;

fn entries(image: &[u8]) -> (Vec<u8>, Entries) {
    let (body, tail) = image.split_at(image.len() - 8);
    let stored = u64::from_le_bytes(tail.try_into().unwrap());
    assert_eq!(stored, crc64(body), "checksum");
    let mut r = Reader::new(body, 9);
    let mut db = 0;
    let mut expire = None;
    let mut out = Entries::new();
    loop {
        let t = r.u8().unwrap();
        match t {
            252 => {
                expire = Some(r.millis().unwrap());
                continue;
            }
            255 => break,
            254 => {
                db = r.length().unwrap();
                continue;
            }
            251 => {
                r.length().unwrap();
                r.length().unwrap();
                continue;
            }
            250 => {
                r.string().unwrap();
                r.string().unwrap();
                continue;
            }
            245 => {
                r.string().unwrap();
                continue;
            }
            _ => {}
        }
        let key = r.string().unwrap();
        let start = r.pos();
        rdb_value::read_object(&mut r, t).unwrap();
        let mut raw = vec![t];
        raw.extend_from_slice(&body[start..r.pos()]);
        let dup = out.insert((db, key.clone()), (expire.take(), raw));
        assert!(dup.is_none(), "{key:?} written twice");
    }
    assert_eq!(r.pos(), body.len(), "data after EOF");
    (body[..9].to_vec(), out)
}

fn temp_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("rcache_bgsave_{name}_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

/// The synchronous save of the store as it is now.
fn sync_image(store: &Store, dir: &Path) -> Vec<u8> {
    let path = dir.join("sync.rdb");
    rdb::save(store, &path).unwrap();
    std::fs::read(&path).unwrap()
}

/// Walk a snapshot with tiny batches, mutating between batches, and
/// assemble the file as `drive` does.
fn interleaved_image(
    store: &mut Store,
    reg: &CommandRegistry,
    seed: u64,
    per_step: usize,
) -> Vec<u8> {
    let id = 1_000_000 + seed;
    let start = store.snapshot_begin(id);
    let mut image = start.header;
    let budget = StepBudget {
        max_keys: 5,
        max_bytes: usize::MAX,
        max_time: Duration::MAX,
    };
    let mut rng = Rng(seed);
    let flags = loop {
        let step = store.snapshot_step(id, budget, &mut image);
        match step.state {
            StepState::Running => {}
            StepState::Done { flags } => break flags,
            other => panic!("save ended with {other:?}"),
        }
        for _ in 0..per_step {
            mutate(reg, store, &mut rng);
        }
    };
    assert_eq!(store.snapshot_id(), None);
    image.push(rdb::RDB_EOF);
    let (magic, crc) = settle(crc64(&image), image.len() as u64, flags);
    image[..rdb::MAGIC_LEN].copy_from_slice(&magic);
    image.extend_from_slice(&crc.to_le_bytes());
    image
}

#[test]
fn snapshot_equals_state_at_snapshot_point_despite_writes() {
    let reg = CommandRegistry::new();
    let dir = temp_dir("interleaved");
    for seed in [7u64, 12345, 0xfeed_beef] {
        let mut store = Store::new(16);
        populate(&reg, &mut store, KEYS);
        let expected = sync_image(&store, &dir);
        let got = interleaved_image(&mut store, &reg, seed, 4);
        let (magic_a, a) = entries(&expected);
        let (magic_b, b) = entries(&got);
        // Path hash: Valkey's RDB 81, so the magic was rewritten.
        assert_eq!(&magic_b[..], b"VALKEY081");
        assert_eq!(magic_a, magic_b);
        assert_eq!(a.len(), b.len());
        for (k, v) in &a {
            assert_eq!(b.get(k), Some(v), "entry {k:?} (seed {seed})");
        }
        // And the file loads.
        let loaded = rdb::load_bytes(&got, 16).unwrap();
        assert_eq!((0..16).map(|i| loaded.db(i).len()).sum::<usize>(), a.len());
    }
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn magic_follows_content() {
    let reg = CommandRegistry::new();
    // Plain types: a Redis 7.2 file, nothing to rewrite.
    let mut store = Store::new(16);
    run(&reg, &mut store, 0, &["SET", "a", "1"]);
    let image = interleaved_image(&mut store, &reg, 3, 0);
    assert_eq!(&entries(&image).0[..], b"REDIS0011");
    // A hash with field TTLs: Valkey's RDB 80.
    let mut store = Store::new(16);
    run(&reg, &mut store, 0, &["HSET", "h", "f", "v"]);
    run(
        &reg,
        &mut store,
        0,
        &["HEXPIRE", "h", "1000", "FIELDS", "1", "f"],
    );
    let image = interleaved_image(&mut store, &reg, 3, 0);
    assert_eq!(&entries(&image).0[..], b"VALKEY080");
    assert!(rdb::load_bytes(&image, 16).is_ok());
    // A hash whose TTL fields are deleted during the save is still written
    // as it was at the snapshot point.
    let mut store = Store::new(16);
    run(&reg, &mut store, 0, &["HSET", "h", "f", "v", "g", "w"]);
    run(
        &reg,
        &mut store,
        0,
        &["HEXPIRE", "h", "1000", "FIELDS", "1", "f"],
    );
    let id = 77;
    let start = store.snapshot_begin(id);
    run(&reg, &mut store, 0, &["HDEL", "h", "f"]);
    let mut image = start.header;
    let budget = super::budget(0);
    let flags = loop {
        match store.snapshot_step(id, budget, &mut image).state {
            StepState::Running => {}
            StepState::Done { flags } => break flags,
            other => panic!("{other:?}"),
        }
    };
    assert_eq!(rdb::magic(flags), *b"VALKEY080");
}

#[test]
fn every_type_round_trips_through_the_background_path() {
    let reg = CommandRegistry::new();
    let mut store = Store::new(16);
    populate(&reg, &mut store, 20);
    let image = interleaved_image(&mut store, &reg, 1, 0);
    let mut loaded = rdb::load_bytes(&image, 16).unwrap();
    let dir = temp_dir("roundtrip");
    // Saving the loaded store gives the same entries again.
    let (_, a) = entries(&sync_image(&store, &dir));
    let (_, b) = entries(&sync_image(&loaded, &dir));
    assert_eq!(a.keys().collect::<Vec<_>>(), b.keys().collect::<Vec<_>>());
    for key in [
        "list:big", "set:int", "set:big", "hash:big", "zset:big", "stream", "json",
    ] {
        let k = (0, Bytes::from(key));
        assert_eq!(a[&k], b[&k], "{key}");
    }
    let ttl = run(
        &reg,
        &mut loaded,
        0,
        &["HTTL", "hash:ttl", "FIELDS", "3", "a", "b", "c"],
    );
    match ttl {
        RespValue::Array(v) => {
            assert!(matches!(v[0], RespValue::Integer(t) if t > 80_000));
            assert!(matches!(v[2], RespValue::Integer(-1)));
        }
        other => panic!("{other:?}"),
    }
    let tree = run(&reg, &mut loaded, 0, &["PHGET", "tree", "a/b", "y"]);
    assert_eq!(
        tree,
        RespValue::Array(vec![RespValue::BulkString(Bytes::from("2"))])
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn flush_of_snapshot_data_cancels() {
    let reg = CommandRegistry::new();
    let mut store = Store::new(16);
    populate(&reg, &mut store, 100);
    let id = 5;
    let mut out = Vec::new();
    store.snapshot_begin(id);
    // Flushing a database outside the snapshot changes nothing.
    run(&reg, &mut store, 9, &["FLUSHDB"]);
    let budget = StepBudget {
        max_keys: 1,
        max_bytes: usize::MAX,
        max_time: Duration::MAX,
    };
    assert_eq!(
        store.snapshot_step(id, budget, &mut out).state,
        StepState::Running
    );
    run(&reg, &mut store, 0, &["FLUSHALL"]);
    assert_eq!(
        store.snapshot_step(id, budget, &mut out).state,
        StepState::Cancelled
    );
    assert_eq!(store.snapshot_id(), None);
    // Writes no longer copy anything.
    run(&reg, &mut store, 0, &["SET", "x", "1"]);
    assert!(!store.db(0).snapshot_active());
}

fn set_delay(us: i64) {
    crate::runtime_config::get()
        .set(&[("rdb-key-save-delay".to_string(), us.to_string())])
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn background_save_under_concurrent_clients() {
    let _serial = SERIAL.lock().await;
    let reg = Arc::new(CommandRegistry::new());
    let dir = temp_dir("drive");
    let path = dir.join("dump.rdb");
    let store = Arc::new(crate::storage::StoreLock::new(Store::new(16)));
    let (expected, job) = {
        let mut s = store.lock().await;
        populate(&reg, &mut s, 400);
        let expected = sync_image(&s, &dir);
        (expected, begin_to(&mut s, path.clone()).unwrap())
    };
    assert!(in_progress());
    set_delay(100);
    let saver = {
        let store = Arc::clone(&store);
        tokio::spawn(async move { drive(&store, job).await })
    };
    let writer = {
        let (store, reg) = (Arc::clone(&store), Arc::clone(&reg));
        tokio::spawn(async move {
            let mut rng = Rng(99);
            let mut rounds = 0u64;
            while in_progress() {
                {
                    let mut s = store.lock().await;
                    for _ in 0..3 {
                        mutate(&reg, &mut s, &mut rng);
                    }
                }
                rounds += 1;
                tokio::task::yield_now().await;
            }
            rounds
        })
    };
    // Progress is visible while the save runs.
    tokio::time::sleep(Duration::from_millis(50)).await;
    let mut info = String::new();
    info_debug(&mut info);
    assert!(
        info.contains("forkless_queue_length_target:1\r\n"),
        "{info}"
    );
    assert!(
        !info.contains("forkless_dbentries_processed:0\r\n"),
        "{info}"
    );
    let mut info = String::new();
    info_persistence(&mut info, 0, 0);
    assert!(info.contains("rdb_bgsave_in_progress:1\r\n"), "{info}");

    assert_eq!(saver.await.unwrap(), Outcome::Saved);
    set_delay(0);
    let rounds = writer.await.unwrap();
    assert!(
        rounds > 10,
        "writes were not served during the save ({rounds})"
    );
    assert!(!in_progress());
    let mut info = String::new();
    info_debug(&mut info);
    assert!(info.contains("forkless_current_item_ms:-1\r\n"), "{info}");
    assert!(info.contains("forkless_dbentries_queued:0\r\n"), "{info}");
    let mut info = String::new();
    info_persistence(&mut info, 0, 0);
    assert!(info.contains("rdb_last_bgsave_status:ok\r\n"), "{info}");
    assert!(info.contains("rdb_last_bgsave_type:forkless\r\n"), "{info}");

    let got = std::fs::read(&path).unwrap();
    let (magic_a, a) = entries(&expected);
    let (magic_b, b) = entries(&got);
    assert_eq!(magic_a, magic_b);
    assert_eq!(a, b);
    // Only the temp file's rename produced the file.
    assert_eq!(std::fs::read_dir(&dir).unwrap().count(), 2);
    // Changes made during the save stay counted.
    assert!(store.lock().await.dirty() > 0);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancel_removes_the_temp_file() {
    let _serial = SERIAL.lock().await;
    let reg = CommandRegistry::new();
    let dir = temp_dir("cancel");
    let path = dir.join("dump.rdb");
    let store = Arc::new(crate::storage::StoreLock::new(Store::new(16)));
    let job = {
        let mut s = store.lock().await;
        populate(&reg, &mut s, 200);
        begin_to(&mut s, path.clone()).unwrap()
    };
    set_delay(20_000);
    let saver = {
        let store = Arc::clone(&store);
        tokio::spawn(async move { drive(&store, job).await })
    };
    tokio::time::sleep(Duration::from_millis(60)).await;
    {
        let mut s = store.lock().await;
        assert_eq!(cancel(&mut s), Cancelled::Running);
        assert_eq!(s.snapshot_id(), None);
        assert_eq!(cancel(&mut s), Cancelled::Nothing);
    }
    assert!(!in_progress());
    // The sleeping save wakes up and stops.
    let outcome = tokio::time::timeout(Duration::from_secs(2), saver).await;
    assert_eq!(outcome.unwrap().unwrap(), Outcome::Cancelled);
    set_delay(0);
    assert_eq!(
        std::fs::read_dir(&dir).unwrap().count(),
        0,
        "temp file left behind"
    );
    let mut info = String::new();
    info_persistence(&mut info, 0, 0);
    assert!(info.contains("rdb_bgsave_in_progress:0\r\n"), "{info}");
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn scheduled_save_runs_or_is_cancelled() {
    let _serial = SERIAL.lock().await;
    let reg = CommandRegistry::new();
    let mut store = Store::new(16);
    run(&reg, &mut store, 0, &["SET", "a", "1"]);
    // No runner is installed in unit tests: schedule() only records it.
    schedule();
    assert!(!in_progress());
    assert_eq!(cancel(&mut store), Cancelled::Scheduled);
    assert!(begin_scheduled(&mut store).is_none());

    let dir = temp_dir("scheduled");
    schedule();
    let job = {
        let mut c = control();
        assert!(c.scheduled);
        c.scheduled = false;
        drop(c);
        begin_to(&mut store, dir.join("dump.rdb")).unwrap()
    };
    // A second save cannot start meanwhile.
    assert!(matches!(begin(&mut store), Err(StartError::InProgress)));
    let store = crate::storage::StoreLock::new(store);
    assert_eq!(drive(&store, job).await, Outcome::Saved);
    let (_, e) = entries(&std::fs::read(dir.join("dump.rdb")).unwrap());
    assert_eq!(e.len(), 1);
    let _ = std::fs::remove_dir_all(&dir);
}
