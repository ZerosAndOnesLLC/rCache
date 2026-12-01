//! RDB snapshot files in the Redis format (`REDIS0011`, as written by Redis
//! 7.2), so `dump.rdb` files move freely between Redis and rCache. A
//! snapshot holding a path hash (a Valkey 9.2 type) is written as Valkey 9.2
//! writes it (`VALKEY081`); Valkey 9.x snapshots load as well.
//!
//! Layout: `REDIS<4-digit version>`, AUX fields, then per database a
//! `SELECTDB` + `RESIZEDB` header followed by key/value pairs (each optionally
//! preceded by `EXPIRETIME_MS`), `EOF`, and an 8-byte CRC-64 of everything
//! before it. Values use the codec in [`super::rdb_value`].
//!
//! Snapshots written by older rCache versions (a private layout tagged with
//! the `rcache-ver` AUX field) are still loaded through
//! [`super::rdb_legacy`].

use bytes::Bytes;
use std::io::{self, BufWriter, Write};
use std::path::Path;

use super::crc64::{crc64, crc64_update};
use super::rdb_value::{self, RDB_VERSION, RDB_VERSION_PATH_HASH, Reader};
use crate::storage::Store;
use crate::storage::clock;

// Opcodes (rdb.h).
const RDB_OPCODE_FUNCTION2: u8 = 245;
const RDB_OPCODE_FUNCTION_PRE_GA: u8 = 246;
const RDB_OPCODE_MODULE_AUX: u8 = 247;
const RDB_OPCODE_IDLE: u8 = 248;
const RDB_OPCODE_FREQ: u8 = 249;
const RDB_OPCODE_AUX: u8 = 250;
const RDB_OPCODE_RESIZEDB: u8 = 251;
const RDB_OPCODE_EXPIRETIME_MS: u8 = 252;
const RDB_OPCODE_EXPIRETIME: u8 = 253;
const RDB_OPCODE_SELECTDB: u8 = 254;
const RDB_OPCODE_EOF: u8 = 255;

/// Version reported in the `redis-ver` AUX field.
const REDIS_VER: &str = "7.2.0";

/// Writer that keeps a running CRC-64 of everything written.
struct CrcWriter<W: Write> {
    inner: W,
    crc: u64,
}

impl<W: Write> CrcWriter<W> {
    fn put(&mut self, data: &[u8]) -> io::Result<()> {
        self.crc = crc64_update(self.crc, data);
        self.inner.write_all(data)
    }
}

fn aux_field(buf: &mut Vec<u8>, key: &str, value: &[u8]) {
    buf.push(RDB_OPCODE_AUX);
    rdb_value::write_string(buf, key.as_bytes());
    rdb_value::write_string(buf, value);
}

/// Content flag: the snapshot holds a path hash (Valkey 9.2, RDB 81).
pub(crate) const HAS_PATH_HASH: u8 = 1;
/// Content flag: the snapshot holds a hash with field TTLs (Valkey 9.0,
/// RDB 80).
pub(crate) const HAS_FIELD_TTLS: u8 = 2;

/// Length of the magic (`REDIS0011`, `VALKEY081`, ...).
pub(crate) const MAGIC_LEN: usize = 9;

/// The file magic for a snapshot with the given content flags. Path hashes
/// and hashes with field TTLs are types Valkey only accepts under its own
/// magic; other snapshots stay Redis 7.2 files. All magics have the same
/// length, so a background save can settle it once the content is known.
pub(crate) fn magic(flags: u8) -> [u8; MAGIC_LEN] {
    let text = if flags & HAS_PATH_HASH != 0 {
        format!("VALKEY{:03}", RDB_VERSION_PATH_HASH)
    } else if flags & HAS_FIELD_TTLS != 0 {
        format!("VALKEY{:03}", rdb_value::RDB_VERSION_HASH_2)
    } else {
        format!("REDIS{:04}", RDB_VERSION)
    };
    let mut out = [0u8; MAGIC_LEN];
    out.copy_from_slice(text.as_bytes());
    out
}

/// The content flag an entry of RDB type `t` contributes.
fn content_flag(t: u8) -> u8 {
    match t {
        rdb_value::RDB_TYPE_PATH_HASH => HAS_PATH_HASH,
        rdb_value::RDB_TYPE_HASH_2 => HAS_FIELD_TTLS,
        _ => 0,
    }
}

/// Magic, AUX fields and function libraries: everything before the first
/// database.
pub(crate) fn write_preamble(buf: &mut Vec<u8>, magic: &[u8; MAGIC_LEN], used_mem: usize) {
    buf.extend_from_slice(magic);
    let now_secs = (clock::now_unix_ms() / 1000).to_string();
    aux_field(buf, "redis-ver", REDIS_VER.as_bytes());
    aux_field(buf, "redis-bits", b"64");
    aux_field(buf, "ctime", now_secs.as_bytes());
    aux_field(buf, "used-mem", used_mem.to_string().as_bytes());
    aux_field(buf, "aof-base", b"0");
    aux_field(buf, "rcache-version", env!("CARGO_PKG_VERSION").as_bytes());
    // Function libraries precede the databases, as in `rdbSaveRio`.
    for code in crate::scripting_engine::functions::library_codes() {
        buf.push(RDB_OPCODE_FUNCTION2);
        rdb_value::write_string(buf, &code);
    }
}

/// `SELECTDB`: the following entries belong to database `index`.
pub(crate) fn write_select_db(buf: &mut Vec<u8>, index: usize) {
    buf.push(RDB_OPCODE_SELECTDB);
    rdb_value::write_len(buf, index as u64);
}

/// `SELECTDB` + `RESIZEDB` size hints for database `index`.
pub(crate) fn write_db_header(buf: &mut Vec<u8>, index: usize, keys: usize, expires: usize) {
    write_select_db(buf, index);
    buf.push(RDB_OPCODE_RESIZEDB);
    rdb_value::write_len(buf, keys as u64);
    rdb_value::write_len(buf, expires as u64);
}

/// One key/value pair (preceded by its expiry, if any). Returns the content
/// flags of the value (see `magic`).
pub(crate) fn write_entry(
    buf: &mut Vec<u8>,
    encoder: &rdb_value::Encoder,
    key: &[u8],
    value: &crate::storage::RedisObject,
    expire: Option<std::time::Instant>,
) -> io::Result<u8> {
    if let Some(at) = expire {
        buf.push(RDB_OPCODE_EXPIRETIME_MS);
        rdb_value::write_millis(buf, clock::instant_to_unix_ms(at));
    }
    let type_at = buf.len();
    encoder.write_key_value(buf, key, value)?;
    Ok(content_flag(buf[type_at]))
}

/// `EOF`: the end of the data, before the checksum.
pub(crate) const RDB_EOF: u8 = RDB_OPCODE_EOF;

/// Save the entire store to an RDB file at the given path (atomically, via
/// a temp file and rename).
pub fn save(store: &Store, path: &Path) -> io::Result<()> {
    let (file, temp_path) = crate::persistence::util::create_temp_file(path)?;
    let result = (|| -> io::Result<()> {
        let mut w = CrcWriter {
            inner: BufWriter::with_capacity(1 << 16, file),
            crc: 0,
        };
        let mut buf: Vec<u8> = Vec::with_capacity(1 << 12);
        let has_path_hash = (0..store.db_count()).any(|i| {
            store
                .db(i)
                .iter()
                .any(|(_, v)| matches!(v, crate::storage::RedisObject::PathHash(_)))
        });
        let has_field_ttls =
            (0..store.db_count()).any(|i| store.db(i).keys_with_volatile_items() > 0);
        let flags = if has_path_hash { HAS_PATH_HASH } else { 0 }
            | if has_field_ttls { HAS_FIELD_TTLS } else { 0 };
        write_preamble(&mut buf, &magic(flags), store.total_used_memory());
        w.put(&buf)?;

        let encoder = rdb_value::Encoder::new();
        for db_index in 0..store.db_count() {
            let db = store.db(db_index);
            if db.is_empty() {
                continue;
            }
            buf.clear();
            write_db_header(&mut buf, db_index, db.len(), db.expires_len());
            w.put(&buf)?;

            for (key, value) in db.iter() {
                buf.clear();
                write_entry(&mut buf, &encoder, key, value, db.get_expire(key))?;
                w.put(&buf)?;
            }
        }

        w.put(&[RDB_OPCODE_EOF])?;
        let crc = w.crc;
        let mut inner = w.inner;
        inner.write_all(&crc.to_le_bytes())?;
        let file = inner.into_inner().map_err(|e| e.into_error())?;
        file.sync_all()?;
        Ok(())
    })();
    match result {
        // A failed rename (e.g. a directory in the way) must not leave the
        // temporary file behind.
        Ok(()) => std::fs::rename(&temp_path, path).inspect_err(|_| {
            let _ = std::fs::remove_file(&temp_path);
        }),
        Err(e) => {
            let _ = std::fs::remove_file(&temp_path);
            Err(e)
        }
    }
}

/// Redis's CRC-64, under the name other modules (FUNCTION DUMP/RESTORE)
/// use.
pub(crate) fn crc64_compute(data: &[u8]) -> u64 {
    crc64(data)
}

/// Load an RDB file into a new Store.
pub fn load(path: &Path, num_databases: usize) -> io::Result<Store> {
    let data = std::fs::read(path)?;
    load_bytes(&data, num_databases)
}

fn invalid(msg: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, msg.into())
}

/// Load a Redis-format RDB image (or a legacy rCache snapshot).
pub fn load_bytes(data: &[u8], num_databases: usize) -> io::Result<Store> {
    // `REDIS0011` (Redis, Valkey before 9.0) or `VALKEY081` (Valkey 9.x).
    let (digits, valkey) = match data.get(..9) {
        Some(h) if h.starts_with(b"REDIS") => (&h[5..9], false),
        Some(h) if h.starts_with(b"VALKEY") => (&h[6..9], true),
        _ => return Err(invalid("Wrong signature trying to load DB from file")),
    };
    let version: u16 = std::str::from_utf8(digits)
        .ok()
        .and_then(|v| v.parse().ok())
        .ok_or_else(|| invalid("Wrong signature trying to load DB from file"))?;
    let accepted = if valkey {
        rdb_value::VALKEY_RDB_VERSIONS.contains(&version)
    } else {
        (1..=RDB_VERSION).contains(&version)
    };
    if !accepted {
        return Err(invalid(format!(
            "Can't handle RDB format version {version}"
        )));
    }
    if super::rdb_legacy::is_legacy_rdb(data) {
        tracing::info!("Loading legacy rCache-format RDB snapshot");
        return super::rdb_legacy::load(data, num_databases);
    }

    let mut store = Store::new(num_databases);
    let mut r = Reader::new(data, 9);
    let mut db_index = 0usize;
    let now_ms = clock::now_unix_ms();
    let mut expire_ms: Option<i64> = None;
    let mut lfu: Option<u8> = None;
    let mut functions: Vec<Bytes> = Vec::new();

    loop {
        let t = r.u8()?;
        match t {
            RDB_OPCODE_EXPIRETIME_MS => {
                expire_ms = Some(r.millis()?);
                continue;
            }
            RDB_OPCODE_EXPIRETIME => {
                expire_ms = Some(r.i32_le()? as i64 * 1000);
                continue;
            }
            RDB_OPCODE_FREQ => {
                lfu = Some(r.u8()?);
                continue;
            }
            RDB_OPCODE_IDLE => {
                // LRU idle time: rCache's LRU is not clock based.
                r.length()?;
                continue;
            }
            RDB_OPCODE_EOF => break,
            RDB_OPCODE_SELECTDB => {
                let id = r.length()?;
                if id >= num_databases as u64 {
                    return Err(invalid(format!(
                        "Data file was created with a server configured to handle more than {num_databases} databases"
                    )));
                }
                db_index = id as usize;
                continue;
            }
            RDB_OPCODE_RESIZEDB => {
                r.length()?;
                r.length()?;
                continue;
            }
            RDB_OPCODE_AUX => {
                let key = r.string()?;
                let value = r.string()?;
                tracing::debug!(
                    "RDB aux {}={}",
                    String::from_utf8_lossy(&key),
                    String::from_utf8_lossy(&value)
                );
                continue;
            }
            RDB_OPCODE_MODULE_AUX => {
                return Err(invalid(
                    "The RDB file contains module AUX data, which rCache cannot load",
                ));
            }
            RDB_OPCODE_FUNCTION2 => {
                // Library code; compiled once the whole file has loaded.
                functions.push(r.string()?);
                continue;
            }
            RDB_OPCODE_FUNCTION_PRE_GA => {
                return Err(invalid("Pre-release function format not supported"));
            }
            t if rdb_value::is_object_type(t) => {}
            other => {
                return Err(invalid(format!("Unknown RDB opcode or type: {other}")));
            }
        }

        let key = r.string()?;
        let value = rdb_value::read_object(&mut r, t)?;
        let expire = expire_ms.take();
        let freq = lfu.take();
        let Some(value) = value else {
            // Empty collections are skipped, like Redis does.
            continue;
        };
        if expire.is_some_and(|at| at <= now_ms) {
            continue;
        }
        let db = store.db_mut(db_index);
        db.set_raw(key.clone(), value);
        if let Some(at) = expire {
            db.set_expire_raw(key.clone(), clock::unix_ms_to_instant(at));
        }
        if let Some(f) = freq {
            db.set_lfu(&key, f);
        }
    }

    if version >= 5 {
        let end = r.pos();
        let stored = r.take(8)?;
        let stored = u64::from_le_bytes(stored.try_into().unwrap_or_default());
        if stored != 0 {
            let computed = crc64(&data[..end]);
            if stored != computed {
                return Err(invalid(format!(
                    "Wrong RDB checksum: stored={stored:#x}, computed={computed:#x}"
                )));
            }
        }
    }
    if !functions.is_empty() {
        let count = functions.len();
        crate::scripting_engine::functions::load_rdb_libraries(functions)
            .map_err(|e| invalid(format!("Failed loading library, {e}")))?;
        tracing::info!("Loaded {count} function libraries from RDB");
    }
    Ok(store)
}
#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::types::{RedisObject, SortedSetData};
    use bytes::Bytes;
    use std::collections::{HashMap, HashSet, VecDeque};
    use std::time::{Duration, Instant};

    #[test]
    fn test_rdb_save_load_strings() {
        let dir = std::env::temp_dir().join("rcache_test_rdb_strings");
        let _ = std::fs::create_dir_all(&dir);
        let path = dir.join("test.rdb");

        let mut store = Store::new(16);
        store.db_mut(0).set_raw(
            Bytes::from("hello"),
            RedisObject::String(Bytes::from("world")),
        );
        store
            .db_mut(0)
            .set_raw(Bytes::from("foo"), RedisObject::String(Bytes::from("bar")));

        save(&store, &path).unwrap();

        let loaded = load(&path, 16).unwrap();
        assert_eq!(loaded.db(0).len(), 2);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_rdb_save_load_list() {
        let dir = std::env::temp_dir().join("rcache_test_rdb_list");
        let _ = std::fs::create_dir_all(&dir);
        let path = dir.join("test.rdb");

        let mut store = Store::new(16);
        let mut list = VecDeque::new();
        list.push_back(Bytes::from("a"));
        list.push_back(Bytes::from("b"));
        list.push_back(Bytes::from("c"));
        store
            .db_mut(0)
            .set_raw(Bytes::from("mylist"), RedisObject::List(list.into()));

        save(&store, &path).unwrap();

        let loaded = load(&path, 16).unwrap();
        assert_eq!(loaded.db(0).len(), 1);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_rdb_save_load_set() {
        let dir = std::env::temp_dir().join("rcache_test_rdb_set");
        let _ = std::fs::create_dir_all(&dir);
        let path = dir.join("test.rdb");

        let mut store = Store::new(16);
        let mut set = HashSet::new();
        set.insert(Bytes::from("x"));
        set.insert(Bytes::from("y"));
        store
            .db_mut(0)
            .set_raw(Bytes::from("myset"), RedisObject::Set(set.into()));

        save(&store, &path).unwrap();

        let loaded = load(&path, 16).unwrap();
        assert_eq!(loaded.db(0).len(), 1);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_rdb_save_load_hash() {
        let dir = std::env::temp_dir().join("rcache_test_rdb_hash");
        let _ = std::fs::create_dir_all(&dir);
        let path = dir.join("test.rdb");

        let mut store = Store::new(16);
        let mut hash = HashMap::new();
        hash.insert(Bytes::from("field1"), Bytes::from("val1"));
        hash.insert(Bytes::from("field2"), Bytes::from("val2"));
        store
            .db_mut(0)
            .set_raw(Bytes::from("myhash"), RedisObject::Hash(hash.into()));

        save(&store, &path).unwrap();

        let loaded = load(&path, 16).unwrap();
        assert_eq!(loaded.db(0).len(), 1);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_rdb_save_load_sorted_set() {
        let dir = std::env::temp_dir().join("rcache_test_rdb_zset");
        let _ = std::fs::create_dir_all(&dir);
        let path = dir.join("test.rdb");

        let mut store = Store::new(16);
        let mut zset = SortedSetData::new();
        zset.insert(Bytes::from("alice"), 1.0);
        zset.insert(Bytes::from("bob"), 2.5);
        store
            .db_mut(0)
            .set_raw(Bytes::from("myzset"), RedisObject::SortedSet(zset));

        save(&store, &path).unwrap();

        let loaded = load(&path, 16).unwrap();
        assert_eq!(loaded.db(0).len(), 1);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_rdb_save_load_with_expiry() {
        let dir = std::env::temp_dir().join("rcache_test_rdb_expiry");
        let _ = std::fs::create_dir_all(&dir);
        let path = dir.join("test.rdb");

        let mut store = Store::new(16);
        store.db_mut(0).set_raw(
            Bytes::from("key1"),
            RedisObject::String(Bytes::from("val1")),
        );
        // Set an expiry 1 hour in the future
        store.db_mut(0).set_expire_raw(
            Bytes::from("key1"),
            Instant::now() + Duration::from_secs(3600),
        );
        store.db_mut(0).set_raw(
            Bytes::from("key2"),
            RedisObject::String(Bytes::from("val2")),
        );

        save(&store, &path).unwrap();

        let loaded = load(&path, 16).unwrap();
        assert_eq!(loaded.db(0).len(), 2);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_rdb_save_load_path_hash() {
        let dir = std::env::temp_dir().join("rcache_test_rdb_path_hash");
        let _ = std::fs::create_dir_all(&dir);
        let path = dir.join("test.rdb");

        let mut tree = crate::storage::PathHashValue::new();
        tree.set(&Bytes::from(""), Bytes::from("root"), Bytes::from("value"));
        let binary = Bytes::from_static(b"\x00\x01\x02\xff");
        tree.set(
            &binary,
            Bytes::from("field"),
            Bytes::from_static(b"v\x00al\xff"),
        );
        for i in 0..600 {
            tree.set(
                &Bytes::from("big"),
                Bytes::from(format!("field:{i}")),
                Bytes::from(format!("value:{i}")),
            );
        }
        let mut store = Store::new(16);
        store
            .db_mut(0)
            .set_raw(Bytes::from("tree"), RedisObject::PathHash(tree));
        store
            .db_mut(0)
            .set_raw(Bytes::from("s"), RedisObject::String(Bytes::from("v")));

        save(&store, &path).unwrap();
        // Path hashes need Valkey's RDB 81 and magic.
        assert_eq!(&std::fs::read(&path).unwrap()[..9], b"VALKEY081");

        let mut loaded = load(&path, 16).unwrap();
        assert_eq!(loaded.db(0).len(), 2);
        match loaded.db_mut(0).get(&Bytes::from("tree")) {
            Some(RedisObject::PathHash(t)) => {
                assert_eq!(t.path_count(), 3);
                assert_eq!(t.field_count(), 602);
                assert_eq!(&t.get(&binary).unwrap()[&b"field"[..]][..], b"v\x00al\xff");
                assert_eq!(&t.get(b"big").unwrap()[&b"field:599"[..]][..], b"value:599");
                assert_eq!(t.get(b"big").unwrap().encoding(), "hashtable");
                assert_eq!(t.get(b"").unwrap().encoding(), "listpack");
            }
            _ => panic!("path hash not restored"),
        }

        // Without path hashes the file stays a Redis 7.2 snapshot.
        loaded.db_mut(0).remove(&Bytes::from("tree"));
        save(&loaded, &path).unwrap();
        assert_eq!(&std::fs::read(&path).unwrap()[..9], b"REDIS0011");

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_rdb_rejects_foreign_valkey_versions() {
        for header in [&b"VALKEY011"[..], b"VALKEY082", b"REDIS0080"] {
            let mut data = header.to_vec();
            data.push(RDB_OPCODE_EOF);
            let crc = crc64(&data);
            data.extend_from_slice(&crc.to_le_bytes());
            assert!(load_bytes(&data, 16).is_err(), "{header:?}");
        }
    }

    #[test]
    fn test_rdb_save_load_multi_db() {
        let dir = std::env::temp_dir().join("rcache_test_rdb_multidb");
        let _ = std::fs::create_dir_all(&dir);
        let path = dir.join("test.rdb");

        let mut store = Store::new(16);
        store
            .db_mut(0)
            .set_raw(Bytes::from("k0"), RedisObject::String(Bytes::from("v0")));
        store
            .db_mut(3)
            .set_raw(Bytes::from("k3"), RedisObject::String(Bytes::from("v3")));

        save(&store, &path).unwrap();

        let loaded = load(&path, 16).unwrap();
        assert_eq!(loaded.db(0).len(), 1);
        assert_eq!(loaded.db(1).len(), 0);
        assert_eq!(loaded.db(3).len(), 1);

        let _ = std::fs::remove_dir_all(&dir);
    }
}
