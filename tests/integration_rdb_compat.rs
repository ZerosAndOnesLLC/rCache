//! Redis RDB-format compatibility, checked against golden data captured from
//! a real Redis 7.2.17 (no Redis binary needed at test time).
//!
//! Fixtures in `tests/fixtures/rdb/`:
//! * `redis72_dump_payloads.json` — `DUMP` payloads produced by Redis 7.2 for
//!   every type and encoding (listpack/intset/hashtable/quicklist/skiplist,
//!   integer- and LZF-encoded strings, streams with consumer groups), each
//!   with the value Redis reported and whether rCache's own `DUMP` of the
//!   restored value is byte-identical to Redis's.
//! * `redis72.rdb` — Redis 7.2 `SAVE` of the same dataset (plus a key in db 3).
//! * `encodings.rdb`, `hash-zipmap.rdb`, `hash-ziplist.rdb`,
//!   `list-quicklist.rdb`, `zset-ziplist.rdb` — legacy-encoding RDB files from
//!   the Redis test suite (`tests/assets`, BSD-3-Clause), with the contents
//!   Redis 7.2 reports after loading them (`*.rdb.json`).
//! * `redis72_functions.rdb` — Redis 7.2 `SAVE` with two function libraries.
//! * `rcache012.rdb`, `rcache012_dump_payloads.json` — snapshot and payloads
//!   written by rCache 0.12 in its former private format.

mod common;

use common::Server;
use serde_json::{Value as Json, json};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU32, Ordering};

const FIXTURES: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/rdb");

fn fixture(name: &str) -> PathBuf {
    Path::new(FIXTURES).join(name)
}

fn load_json(name: &str) -> Json {
    let text = std::fs::read_to_string(fixture(name)).expect("fixture");
    serde_json::from_str(&text).expect("fixture json")
}

fn unhex(s: &str) -> Vec<u8> {
    (0..s.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&s[i..i + 2], 16).expect("hex"))
        .collect()
}

fn hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}

/// A fresh, empty scratch directory for one test.
fn scratch_dir(tag: &str) -> PathBuf {
    static N: AtomicU32 = AtomicU32::new(0);
    let dir = std::env::temp_dir().join(format!(
        "rcache-rdbcompat-{}-{}-{}",
        std::process::id(),
        tag,
        N.fetch_add(1, Ordering::Relaxed)
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("scratch dir");
    dir
}

type Conn = redis::Connection;

fn q(c: &mut Conn, args: &[&[u8]]) -> redis::Value {
    let mut cmd = redis::cmd(std::str::from_utf8(args[0]).unwrap());
    for a in &args[1..] {
        cmd.arg(*a);
    }
    cmd.query(c)
        .unwrap_or_else(|e| panic!("{:?}: {e}", String::from_utf8_lossy(args[0])))
}

fn bytes_of(v: &redis::Value) -> Vec<u8> {
    match v {
        redis::Value::BulkString(b) => b.clone(),
        redis::Value::SimpleString(s) => s.clone().into_bytes(),
        redis::Value::Okay => b"OK".to_vec(),
        redis::Value::Int(i) => i.to_string().into_bytes(),
        other => panic!("not a string: {other:?}"),
    }
}

fn text_of(v: &redis::Value) -> String {
    String::from_utf8(bytes_of(v)).unwrap()
}

fn array_of(v: redis::Value) -> Vec<redis::Value> {
    match v {
        redis::Value::Array(a) => a,
        redis::Value::Set(a) => a,
        redis::Value::Map(m) => m.into_iter().flat_map(|(k, v)| [k, v]).collect(),
        redis::Value::Nil => Vec::new(),
        other => panic!("not an array: {other:?}"),
    }
}

fn int_or_null(v: &redis::Value) -> Json {
    match v {
        redis::Value::Int(i) => json!(i),
        redis::Value::Nil => Json::Null,
        other => panic!("not an int: {other:?}"),
    }
}

/// Field lookup in a flat `[k1, v1, k2, v2, ...]` reply.
fn field<'a>(pairs: &'a [redis::Value], name: &str) -> &'a redis::Value {
    pairs
        .chunks(2)
        .find(|kv| bytes_of(&kv[0]) == name.as_bytes())
        .map(|kv| &kv[1])
        .unwrap_or_else(|| panic!("missing field {name}"))
}

fn norm_score(s: &str) -> String {
    format!("{:?}", s.parse::<f64>().expect("score"))
}

/// The same canonical form the capture script computed against Redis.
fn canonical(c: &mut Conn, key: &[u8]) -> Json {
    let t = text_of(&q(c, &[b"TYPE", key]));
    let value = match t.as_str() {
        "string" => json!(hex(&bytes_of(&q(c, &[b"GET", key])))),
        "list" => {
            let items = array_of(q(c, &[b"LRANGE", key, b"0", b"-1"]));
            json!(items.iter().map(|v| hex(&bytes_of(v))).collect::<Vec<_>>())
        }
        "set" => {
            let mut items: Vec<String> = array_of(q(c, &[b"SMEMBERS", key]))
                .iter()
                .map(|v| hex(&bytes_of(v)))
                .collect();
            items.sort();
            json!(items)
        }
        "zset" => {
            let r = array_of(q(c, &[b"ZRANGE", key, b"0", b"-1", b"WITHSCORES"]));
            json!(
                r.chunks(2)
                    .map(|p| json!([hex(&bytes_of(&p[0])), norm_score(&text_of(&p[1]))]))
                    .collect::<Vec<_>>()
            )
        }
        "hash" => {
            let r = array_of(q(c, &[b"HGETALL", key]));
            let mut pairs: Vec<(String, String)> = r
                .chunks(2)
                .map(|p| (hex(&bytes_of(&p[0])), hex(&bytes_of(&p[1]))))
                .collect();
            pairs.sort();
            json!(
                pairs
                    .into_iter()
                    .map(|(f, v)| json!([f, v]))
                    .collect::<Vec<_>>()
            )
        }
        "stream" => stream_canonical(c, key),
        "json" | "ReJSON-RL" => json!(text_of(&q(c, &[b"JSON.GET", key]))),
        other => panic!("unexpected type {other}"),
    };
    let pttl = match q(c, &[b"PTTL", key]) {
        redis::Value::Int(i) => i,
        other => panic!("PTTL: {other:?}"),
    };
    json!({"type": t, "value": value, "has_ttl": pttl > 0})
}

fn stream_canonical(c: &mut Conn, key: &[u8]) -> Json {
    let entries: Vec<Json> = array_of(q(c, &[b"XRANGE", key, b"-", b"+"]))
        .into_iter()
        .map(|e| {
            let e = array_of(e);
            let fields: Vec<String> = array_of(e[1].clone())
                .iter()
                .map(|v| hex(&bytes_of(v)))
                .collect();
            json!([text_of(&e[0]), fields])
        })
        .collect();
    let info = array_of(q(c, &[b"XINFO", b"STREAM", key]));
    let mut groups = Vec::new();
    for g in array_of(q(c, &[b"XINFO", b"GROUPS", key])) {
        let g = array_of(g);
        let name = bytes_of(field(&g, "name"));
        let pel: Vec<Json> = array_of(q(c, &[b"XPENDING", key, &name, b"-", b"+", b"1000000"]))
            .into_iter()
            .map(|p| {
                let p = array_of(p);
                json!([text_of(&p[0]), hex(&bytes_of(&p[1])), int_or_null(&p[3])])
            })
            .collect();
        let consumers: Vec<Json> = array_of(q(c, &[b"XINFO", b"CONSUMERS", key, &name]))
            .into_iter()
            .map(|cons| {
                let cons = array_of(cons);
                json!([
                    hex(&bytes_of(field(&cons, "name"))),
                    int_or_null(field(&cons, "pending"))
                ])
            })
            .collect();
        groups.push(json!({
            "name": hex(&name),
            "last-delivered-id": text_of(field(&g, "last-delivered-id")),
            "entries-read": int_or_null(field(&g, "entries-read")),
            "lag": int_or_null(field(&g, "lag")),
            "pel": pel,
            "consumers": consumers,
        }));
    }
    json!({
        "entries": entries,
        "length": int_or_null(field(&info, "length")),
        "last-generated-id": text_of(field(&info, "last-generated-id")),
        "max-deleted-entry-id": text_of(field(&info, "max-deleted-entry-id")),
        "entries-added": int_or_null(field(&info, "entries-added")),
        "recorded-first-entry-id": text_of(field(&info, "recorded-first-entry-id")),
        "groups": groups,
    })
}

/// Normalize zset scores in captured expectations (`repr(float)` strings).
fn normalize_expect(mut e: Json) -> Json {
    if e["type"] == "zset"
        && let Some(items) = e["value"].as_array_mut()
    {
        for item in items {
            let s = item[1].as_str().expect("score").to_string();
            item[1] = json!(norm_score(&s));
        }
    }
    e
}

fn assert_matches(c: &mut Conn, key: &[u8], expect: &Json, ctx: &str) {
    let got = canonical(c, key);
    let expect = normalize_expect(expect.clone());
    assert_eq!(
        got,
        expect,
        "{ctx}: key {:?} differs",
        String::from_utf8_lossy(key)
    );
}

fn restore(c: &mut Conn, key: &[u8], payload: &[u8]) -> redis::RedisResult<redis::Value> {
    redis::cmd("RESTORE")
        .arg(key)
        .arg(0)
        .arg(payload)
        .arg("REPLACE")
        .query(c)
}

#[test]
fn restores_redis72_dump_payloads() {
    let s = Server::spawn();
    let mut c = s.client().get_connection().unwrap();
    let fixtures = load_json("redis72_dump_payloads.json");
    let fixtures = fixtures.as_array().unwrap();
    assert!(fixtures.len() >= 25);
    for f in fixtures {
        let key = unhex(f["key"].as_str().unwrap());
        let payload = unhex(f["payload"].as_str().unwrap());
        restore(&mut c, &key, &payload)
            .unwrap_or_else(|e| panic!("RESTORE {:?}: {e}", String::from_utf8_lossy(&key)));
        let mut expect = f["expect"].clone();
        // RESTORE with ttl 0 drops the source key's TTL.
        expect["has_ttl"] = json!(false);
        assert_matches(&mut c, &key, &expect, "redis72 payload");

        // Where Redis's layout is deterministic (no hash-table ordering, no
        // stream tombstones), rCache must produce the very same bytes.
        if f["identical_dump"].as_bool() == Some(true) {
            let ours: Vec<u8> = redis::cmd("DUMP").arg(&key).query(&mut c).unwrap();
            assert_eq!(
                hex(&ours),
                hex(&payload),
                "DUMP of {:?} differs from Redis",
                String::from_utf8_lossy(&key)
            );
        }
    }
}

#[test]
fn own_dump_payloads_roundtrip_every_fixture_type() {
    let s = Server::spawn();
    let mut c = s.client().get_connection().unwrap();
    let fixtures = load_json("redis72_dump_payloads.json");
    for f in fixtures.as_array().unwrap() {
        let key = unhex(f["key"].as_str().unwrap());
        restore(&mut c, &key, &unhex(f["payload"].as_str().unwrap())).unwrap();
        let before = canonical(&mut c, &key);
        let ours: Vec<u8> = redis::cmd("DUMP").arg(&key).query(&mut c).unwrap();
        // RDB version 11 footer.
        assert_eq!(&ours[ours.len() - 10..ours.len() - 8], &[11, 0]);
        let copy = [&key[..], b":copy"].concat();
        restore(&mut c, &copy, &ours).unwrap();
        let mut after = canonical(&mut c, &copy);
        after["has_ttl"] = before["has_ttl"].clone();
        assert_eq!(before, after, "{:?}", String::from_utf8_lossy(&key));
    }
}

#[test]
fn restores_legacy_stream_payloads_from_redis_5_and_7_0() {
    // Payloads from the Redis test suite (stream-cgroups.tcl): a v5 DUMP
    // (RDB_TYPE_STREAM_LISTPACKS, rdb_ver 9) and a v7.0 one
    // (RDB_TYPE_STREAM_LISTPACKS_2, rdb_ver 10).
    let v5 = unhex(concat!(
        "0f011000000000000000010000000000000000c3404a405716570000002300020104010101846461",
        "746105000103010020010381610204200a0001400a0062600a0002400a0063600a4022018164200a",
        "4039200a0065600a0005400a0066200a00ff02060002026731050004000000000000000100000000",
        "000000003ef783437a01000001000000000000000200000000000000003ef783437a010000010000",
        "00000000000400000000000000003ef783437a01000001000000000000000500000000000000003e",
        "f783437a0100000101036331313ef783437a01000004000000000000000100000000000000000000",
        "00000000000200000000000000000000000000000004000000000000000000000000000000050000",
        "0000000000000267320000000009003d52ef6867521dfa",
    ));
    let s = Server::spawn();
    let mut c = s.client().get_connection().unwrap();
    restore(&mut c, b"x", &v5).unwrap();
    let info = array_of(q(&mut c, &[b"XINFO", b"STREAM", b"x", b"FULL"]));
    assert_eq!(text_of(field(&info, "max-deleted-entry-id")), "0-0");
    assert_eq!(int_or_null(field(&info, "entries-added")), json!(2));
    let groups = array_of(field(&info, "groups").clone());
    let g1 = array_of(groups[0].clone());
    assert_eq!(int_or_null(field(&g1, "entries-read")), json!(1));
    assert_eq!(int_or_null(field(&g1, "lag")), json!(1));
    let g2 = array_of(groups[1].clone());
    assert_eq!(int_or_null(field(&g2, "entries-read")), json!(0));
    assert_eq!(int_or_null(field(&g2, "lag")), json!(2));

    let v7 = unhex(concat!(
        "130110000000000000000100000000000000011d1d0000000a000101000101018166020001020100",
        "0100018176020401ff01010101010000010101670101010100000000000000010000000000000001",
        "f55a71c784010000010105416c696365f55a71c78401000001000000000000000100000000000000",
        "010b00a7a914a527ff9b9b",
    ));
    restore(&mut c, b"x", &v7).unwrap();
    let info = array_of(q(&mut c, &[b"XINFO", b"STREAM", b"x", b"FULL"]));
    let groups = array_of(field(&info, "groups").clone());
    let g = array_of(groups[0].clone());
    let consumers = array_of(field(&g, "consumers").clone());
    let alice = array_of(consumers[0].clone());
    assert_eq!(
        int_or_null(field(&alice, "seen-time")),
        int_or_null(field(&alice, "active-time"))
    );
}

#[test]
fn restore_error_messages_match_redis() {
    let s = Server::spawn();
    let mut c = s.client().get_connection().unwrap();
    let mut payload: Vec<u8> = {
        let _: () = redis::cmd("SET")
            .arg("k")
            .arg("hello")
            .query(&mut c)
            .unwrap();
        redis::cmd("DUMP").arg("k").query(&mut c).unwrap()
    };
    // Newer RDB version than 11.
    let n = payload.len();
    payload[n - 10] = 12;
    let err = restore(&mut c, b"n", &payload).unwrap_err();
    assert!(
        err.to_string()
            .contains("DUMP payload version or checksum are wrong"),
        "{err}"
    );
    // Valid footer, garbage body: "Bad data format". Type 0 with a length
    // that runs past the end of the body.
    let mut bad = vec![0u8, 0x3f, b'a'];
    bad.extend_from_slice(&[11, 0]);
    bad.extend_from_slice(&redis_crc64(&bad).to_le_bytes());
    let err = restore(&mut c, b"n", &bad).unwrap_err();
    assert!(err.to_string().contains("Bad data format"), "{err}");
}

/// Redis's CRC-64 (Jones, reflected), bitwise — independent of the server's
/// table-driven implementation.
fn redis_crc64(data: &[u8]) -> u64 {
    const POLY: u64 = 0x95ac_9329_ac4b_c9b5;
    let mut crc = 0u64;
    for &b in data {
        crc ^= b as u64;
        for _ in 0..8 {
            crc = if crc & 1 == 1 {
                (crc >> 1) ^ POLY
            } else {
                crc >> 1
            };
        }
    }
    crc
}

#[test]
fn crc64_check_value() {
    assert_eq!(redis_crc64(b"123456789"), 0xe9c6_d914_c4b8_d9ca);
}

fn spawn_with_rdb(src: &Path, tag: &str) -> (Server, PathBuf) {
    let dir = scratch_dir(tag);
    std::fs::copy(src, dir.join("dump.rdb")).expect("copy rdb");
    let server = Server::spawn_in(Some(&dir), &["--dbfilename", "dump.rdb"]);
    (server, dir)
}

fn select(c: &mut Conn, db: &str) {
    let _: () = redis::cmd("SELECT").arg(db).query(c).unwrap();
}

#[test]
fn loads_redis72_rdb_file() {
    let (s, dir) = spawn_with_rdb(&fixture("redis72.rdb"), "redis72");
    let mut c = s.client().get_connection().unwrap();
    let fixtures = load_json("redis72_dump_payloads.json");
    let fixtures = fixtures.as_array().unwrap();
    let dbsize: i64 = redis::cmd("DBSIZE").query(&mut c).unwrap();
    assert_eq!(dbsize as usize, fixtures.len());
    for f in fixtures {
        let key = unhex(f["key"].as_str().unwrap());
        assert_matches(&mut c, &key, &f["expect"], "redis72.rdb");
    }
    select(&mut c, "3");
    let v: String = redis::cmd("GET").arg("db3:key").query(&mut c).unwrap();
    assert_eq!(v, "in db 3");
    drop(s);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn saved_rdb_is_redis_format_and_reloads() {
    let (s, dir) = spawn_with_rdb(&fixture("redis72.rdb"), "resave");
    let mut c = s.client().get_connection().unwrap();
    let fixtures = load_json("redis72_dump_payloads.json");
    let keys: Vec<Vec<u8>> = fixtures
        .as_array()
        .unwrap()
        .iter()
        .map(|f| unhex(f["key"].as_str().unwrap()))
        .collect();
    let before: Vec<Json> = keys.iter().map(|k| canonical(&mut c, k)).collect();
    let _: () = redis::cmd("SAVE").query(&mut c).unwrap();
    drop(c);
    drop(s);

    let data = std::fs::read(dir.join("dump.rdb")).unwrap();
    assert!(data.starts_with(b"REDIS0011"));
    let crc_at = data.len() - 8;
    assert_eq!(data[crc_at - 1], 0xFF, "EOF opcode before the checksum");
    assert_eq!(
        redis_crc64(&data[..crc_at]).to_le_bytes(),
        data[crc_at..],
        "file checksum"
    );
    assert!(
        data.windows(10).filter(|w| w == b"rcache-ver").count()
            == data.windows(14).filter(|w| w == b"rcache-version").count(),
        "new files must not carry the legacy marker"
    );

    let s = Server::spawn_in(Some(&dir), &["--dbfilename", "dump.rdb"]);
    let mut c = s.client().get_connection().unwrap();
    for (k, b) in keys.iter().zip(&before) {
        assert_eq!(&canonical(&mut c, k), b, "{:?}", String::from_utf8_lossy(k));
    }
    select(&mut c, "3");
    let v: String = redis::cmd("GET").arg("db3:key").query(&mut c).unwrap();
    assert_eq!(v, "in db 3");
    drop(s);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn loads_legacy_encoding_rdb_assets() {
    for name in [
        "encodings.rdb",
        "hash-zipmap.rdb",
        "hash-ziplist.rdb",
        "list-quicklist.rdb",
        "zset-ziplist.rdb",
    ] {
        let (s, dir) = spawn_with_rdb(&fixture(name), "asset");
        let mut c = s.client().get_connection().unwrap();
        let expect = load_json(&format!("{name}.json"));
        let mut total = 0;
        for (db, keys) in expect.as_object().unwrap() {
            select(&mut c, db);
            let dbsize: i64 = redis::cmd("DBSIZE").query(&mut c).unwrap();
            let keys = keys.as_object().unwrap();
            assert_eq!(dbsize as usize, keys.len(), "{name} db {db}");
            for (key, e) in keys {
                assert_matches(&mut c, &unhex(key), e, name);
                total += 1;
            }
        }
        assert!(total > 0, "{name}: no keys");
        drop(s);
        let _ = std::fs::remove_dir_all(dir);
    }
}

#[test]
fn loads_legacy_rcache_snapshot() {
    let (s, dir) = spawn_with_rdb(&fixture("rcache012.rdb"), "legacy");
    let mut c = s.client().get_connection().unwrap();
    let fixtures = load_json("rcache012_dump_payloads.json");
    for f in fixtures.as_array().unwrap() {
        let key = unhex(f["key"].as_str().unwrap());
        assert_matches(&mut c, &key, &f["expect"], "rcache012.rdb");
    }
    select(&mut c, "2");
    let v: String = redis::cmd("GET").arg("db2").query(&mut c).unwrap();
    assert_eq!(v, "two");
    drop(s);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn restores_legacy_rcache_payloads() {
    // Rewritten AOF files from rCache 0.12 hold RESTORE commands with these
    // payloads; they must keep loading.
    let s = Server::spawn();
    let mut c = s.client().get_connection().unwrap();
    let fixtures = load_json("rcache012_dump_payloads.json");
    for f in fixtures.as_array().unwrap() {
        let key = unhex(f["key"].as_str().unwrap());
        restore(&mut c, &key, &unhex(f["payload"].as_str().unwrap())).unwrap();
        let mut expect = f["expect"].clone();
        expect["has_ttl"] = json!(false);
        assert_matches(&mut c, &key, &expect, "rcache012 payload");
    }
}

/// Library code and names reported by FUNCTION LIST WITHCODE, sorted.
fn function_libraries(c: &mut Conn) -> Vec<(String, Vec<u8>)> {
    let mut libs: Vec<(String, Vec<u8>)> = array_of(q(c, &[b"FUNCTION", b"LIST", b"WITHCODE"]))
        .into_iter()
        .map(|lib| {
            let lib = array_of(lib);
            (
                text_of(field(&lib, "library_name")),
                bytes_of(field(&lib, "library_code")),
            )
        })
        .collect();
    libs.sort();
    libs
}

fn exercise_functions(c: &mut Conn, ctx: &str) {
    let n: i64 = redis::cmd("FCALL")
        .arg("hset_now")
        .arg(1)
        .arg("h")
        .arg(ctx)
        .arg("v")
        .query(c)
        .unwrap();
    assert_eq!(n, 1, "{ctx}");
    let echo: String = redis::cmd("FCALL_RO")
        .arg("echo_ro")
        .arg(0)
        .arg("hi")
        .query(c)
        .unwrap();
    assert_eq!(echo, "hi", "{ctx}");
    let sum: i64 = redis::cmd("FCALL")
        .arg("add2")
        .arg(0)
        .arg(40)
        .query(c)
        .unwrap();
    assert_eq!(sum, 42, "{ctx}");
}

#[test]
fn loads_and_saves_function_libraries() {
    // `redis72_functions.rdb`: Redis 7.2.17 SAVE after FUNCTION LOAD of two
    // libraries (`mylib`, and `other` whose code Redis stored LZF-compressed)
    // plus one key.
    let (s, dir) = spawn_with_rdb(&fixture("redis72_functions.rdb"), "functions");
    let mut c = s.client().get_connection().unwrap();
    let v: String = redis::cmd("GET").arg("plain").query(&mut c).unwrap();
    assert_eq!(v, "key");
    let libs = function_libraries(&mut c);
    let names: Vec<&str> = libs.iter().map(|(n, _)| n.as_str()).collect();
    assert_eq!(names, ["mylib", "other"]);
    assert!(libs[1].1.starts_with(b"#!lua name=other\n"));
    exercise_functions(&mut c, "loaded from Redis RDB");

    // SAVE writes the libraries back (RDB_OPCODE_FUNCTION2 before the
    // databases) and they survive a restart.
    let _: () = redis::cmd("SAVE").query(&mut c).unwrap();
    drop(c);
    drop(s);
    let data = std::fs::read(dir.join("dump.rdb")).unwrap();
    assert!(functions_before_databases(&data), "FUNCTION2 opcode");
    let s = Server::spawn_in(Some(&dir), &["--dbfilename", "dump.rdb"]);
    let mut c = s.client().get_connection().unwrap();
    assert_eq!(function_libraries(&mut c), libs);
    exercise_functions(&mut c, "reloaded");
    drop(s);
    let _ = std::fs::remove_dir_all(dir);
}

/// Walk the records before the first database (AUX fields, functions) and
/// report whether a FUNCTION2 record is among them. Parsing instead of
/// searching for the SELECTDB byte: AUX values such as `ctime` can contain it.
fn functions_before_databases(data: &[u8]) -> bool {
    // A length-encoded string: returns the position after it.
    fn skip_string(data: &[u8], mut i: usize) -> usize {
        let first = data[i];
        i += 1;
        match first >> 6 {
            0 => i + (first & 0x3F) as usize,
            1 => i + 1 + (((first & 0x3F) as usize) << 8 | data[i] as usize),
            2 => {
                let len = if first == 0x80 {
                    let n = u32::from_be_bytes(data[i..i + 4].try_into().unwrap()) as usize;
                    i += 4;
                    n
                } else {
                    let n = u64::from_be_bytes(data[i..i + 8].try_into().unwrap()) as usize;
                    i += 8;
                    n
                };
                i + len
            }
            _ => match first & 0x3F {
                0 => i + 1,
                1 => i + 2,
                2 => i + 4,
                3 => {
                    // LZF: compressed length, original length, data.
                    let (clen, j) = read_len(data, i);
                    let (_, j) = read_len(data, j);
                    j + clen
                }
                other => panic!("unknown string encoding {other}"),
            },
        }
    }
    fn read_len(data: &[u8], i: usize) -> (usize, usize) {
        let first = data[i];
        match first >> 6 {
            0 => ((first & 0x3F) as usize, i + 1),
            1 => (
                (((first & 0x3F) as usize) << 8) | data[i + 1] as usize,
                i + 2,
            ),
            _ if first == 0x80 => (
                u32::from_be_bytes(data[i + 1..i + 5].try_into().unwrap()) as usize,
                i + 5,
            ),
            _ => (
                u64::from_be_bytes(data[i + 1..i + 9].try_into().unwrap()) as usize,
                i + 9,
            ),
        }
    }
    let mut i = 9; // "REDIS0011" / "VALKEY081"
    let mut found = false;
    while i < data.len() {
        match data[i] {
            0xFA => i = skip_string(data, skip_string(data, i + 1)), // AUX key, value
            0xF5 => {
                found = true;
                i = skip_string(data, i + 1); // FUNCTION2 library code
            }
            _ => break, // SELECTDB, EOF, ...
        }
    }
    found
}

#[test]
fn rdb_with_broken_library_fails_to_load() {
    // A library that does not compile makes Redis abort the load; rCache
    // refuses the file too (and starts empty) rather than half-loading it.
    let code = b"#!lua name=bad\nthis is not lua";
    let mut body = b"REDIS0011".to_vec();
    body.push(245);
    body.push(code.len() as u8);
    body.extend_from_slice(code);
    body.extend_from_slice(&[0xFE, 0x00, 0x00, 0x01, b'k', 0x01, b'v', 0xFF]);
    let crc = redis_crc64(&body);
    body.extend_from_slice(&crc.to_le_bytes());
    let dir = scratch_dir("badlib");
    std::fs::write(dir.join("dump.rdb"), &body).unwrap();
    let s = Server::spawn_in(Some(&dir), &["--dbfilename", "dump.rdb"]);
    let mut c = s.client().get_connection().unwrap();
    let dbsize: i64 = redis::cmd("DBSIZE").query(&mut c).unwrap();
    assert_eq!(dbsize, 0);
    assert!(function_libraries(&mut c).is_empty());
    drop(s);
    let _ = std::fs::remove_dir_all(dir);
}
