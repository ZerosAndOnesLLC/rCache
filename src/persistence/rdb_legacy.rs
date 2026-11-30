//! Reader for the pre-0.13 rCache-private snapshot and DUMP encoding.
//!
//! Older rCache versions wrote `REDIS0011` files whose body used u32
//! little-endian lengths instead of Redis's length encoding, and a
//! non-standard CRC-64. Those files are recognised by their `rcache-ver` AUX
//! field (see [`is_legacy_rdb`]); DUMP payloads from those versions (found in
//! rewritten AOF files as `RESTORE` arguments) are recognised by their
//! checksum. Nothing writes this format any more.

use bytes::Bytes;
use std::collections::{HashMap, HashSet, VecDeque};
use std::io;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use crate::storage::Store;
use crate::storage::types::{RedisObject, SortedSetData, StreamData, StreamId};

/// RDB file magic header.
const RDB_MAGIC: &[u8] = b"REDIS0011";

// RDB opcodes
const RDB_OPCODE_AUX: u8 = 0xFA;
const RDB_OPCODE_SELECTDB: u8 = 0xFE;
const RDB_OPCODE_EXPIRETIME_MS: u8 = 0xFC;
const RDB_OPCODE_EOF: u8 = 0xFF;

/// Hard cap on per-entry collection size when loading. A corrupt or
/// adversarial RDB file declaring `u32::MAX` items would otherwise allocate
/// gigabytes before failing. Matches Redis's own multibulk ceiling.
const MAX_RDB_COLLECTION_SIZE: u32 = 1_048_576 * 16;

fn read_bounded_count(data: &[u8], cursor: usize, field: &str) -> io::Result<(u32, usize)> {
    let (count, c) = read_u32_le(data, cursor)?;
    if count > MAX_RDB_COLLECTION_SIZE {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "RDB {} count {} exceeds maximum {}",
                field, count, MAX_RDB_COLLECTION_SIZE
            ),
        ));
    }
    Ok((count, c))
}

// Type bytes
const RDB_TYPE_STRING: u8 = 0;
const RDB_TYPE_LIST: u8 = 1;
const RDB_TYPE_SET: u8 = 2;
const RDB_TYPE_SORTEDSET: u8 = 3;
const RDB_TYPE_HASH: u8 = 4;
const RDB_TYPE_STREAM: u8 = 5;
const RDB_TYPE_JSON: u8 = 6;

/// True when `data` is a legacy rCache snapshot: a `REDIS0011` header
/// followed by AUX fields in the legacy u32-length layout, one of which is
/// `rcache-ver`.
pub fn is_legacy_rdb(data: &[u8]) -> bool {
    if !data.starts_with(RDB_MAGIC) {
        return false;
    }
    let mut cursor = RDB_MAGIC.len();
    while data.get(cursor) == Some(&RDB_OPCODE_AUX) {
        let Ok((key, c)) = read_bytes(data, cursor + 1) else {
            return false;
        };
        let Ok((_, c)) = read_bytes(data, c) else {
            return false;
        };
        if &key[..] == b"rcache-ver" {
            return true;
        }
        cursor = c;
    }
    false
}

/// Load a legacy rCache snapshot (already read into memory).
pub fn load(data: &[u8], num_databases: usize) -> io::Result<Store> {
    if data.len() < RDB_MAGIC.len() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "RDB file too short",
        ));
    }

    if &data[..RDB_MAGIC.len()] != RDB_MAGIC {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "Invalid RDB magic header",
        ));
    }

    let mut store = Store::new(num_databases);
    let mut cursor = RDB_MAGIC.len();
    let mut current_db: usize = 0;

    let now_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64;

    loop {
        if cursor >= data.len() {
            break;
        }

        let opcode = data[cursor];
        cursor += 1;

        match opcode {
            RDB_OPCODE_AUX => {
                // Read auxiliary key and value, skip them
                let (_, c1) = read_bytes(data, cursor)?;
                cursor = c1;
                let (_, c2) = read_bytes(data, cursor)?;
                cursor = c2;
            }
            RDB_OPCODE_SELECTDB => {
                let (db_idx, c) = read_u32_le(data, cursor)?;
                cursor = c;
                current_db = db_idx as usize;
                if current_db >= num_databases {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!("DB index {} out of range", current_db),
                    ));
                }
            }
            RDB_OPCODE_EOF => {
                // Verify CRC64 if present (8 bytes after EOF marker)
                if cursor + 8 <= data.len() {
                    let stored_crc =
                        u64::from_le_bytes(data[cursor..cursor + 8].try_into().unwrap());
                    // A stored CRC of 0 means checksums were disabled when the
                    // file was written; only enforce when a checksum is present.
                    if stored_crc != 0 {
                        // Compute CRC64 of everything up to (but not including) the CRC bytes
                        // cursor points to right after the EOF opcode, so data[..cursor] includes EOF
                        let computed_crc = legacy_crc64(&data[..cursor]);
                        if stored_crc != computed_crc {
                            // Refuse to load a corrupt/tampered snapshot rather
                            // than silently trusting mismatched data.
                            return Err(io::Error::new(
                                io::ErrorKind::InvalidData,
                                format!(
                                    "RDB CRC64 mismatch: stored={:#x}, computed={:#x}",
                                    stored_crc, computed_crc
                                ),
                            ));
                        }
                    }
                }
                break;
            }
            RDB_OPCODE_EXPIRETIME_MS => {
                // Read expiry timestamp, then the type byte and entry
                if cursor + 8 > data.len() {
                    return Err(io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        "truncated expiry",
                    ));
                }
                let expire_ms = u64::from_le_bytes(data[cursor..cursor + 8].try_into().unwrap());
                cursor += 8;

                // Now read the actual type + key + value
                if cursor >= data.len() {
                    return Err(io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        "truncated entry after expiry",
                    ));
                }
                let type_byte = data[cursor];
                cursor += 1;

                let (key, value, new_cursor) = read_entry(data, cursor, type_byte)?;
                cursor = new_cursor;

                let db = store.db_mut(current_db);
                db.set_raw(key.clone(), value);

                // Set expiry if it's still in the future
                if expire_ms > now_ms {
                    let remaining = Duration::from_millis(expire_ms - now_ms);
                    db.set_expire_raw(key, Instant::now() + remaining);
                } else {
                    // Key has expired, remove it
                    db.remove(&key);
                }
            }
            type_byte @ (RDB_TYPE_STRING | RDB_TYPE_LIST | RDB_TYPE_SET | RDB_TYPE_SORTEDSET
            | RDB_TYPE_HASH | RDB_TYPE_STREAM | RDB_TYPE_JSON) => {
                let (key, value, new_cursor) = read_entry(data, cursor, type_byte)?;
                cursor = new_cursor;
                store.db_mut(current_db).set_raw(key, value);
            }
            unknown => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("Unknown RDB opcode: 0x{:02X}", unknown),
                ));
            }
        }
    }

    Ok(store)
}

/// Read a single key-value entry from the data buffer.
fn read_entry(
    data: &[u8],
    cursor: usize,
    type_byte: u8,
) -> io::Result<(Bytes, RedisObject, usize)> {
    let (key, cursor) = read_bytes(data, cursor)?;
    let (value, cursor) = read_value(data, cursor, type_byte)?;
    Ok((key, value, cursor))
}

/// Decode a value body written by older rCache versions for the given type byte.
pub fn read_value(
    data: &[u8],
    mut cursor: usize,
    type_byte: u8,
) -> io::Result<(RedisObject, usize)> {
    let value = match type_byte {
        RDB_TYPE_STRING => {
            let (val, c) = read_bytes(data, cursor)?;
            cursor = c;
            RedisObject::String(val)
        }
        RDB_TYPE_LIST => {
            let (count, c) = read_bounded_count(data, cursor, "list")?;
            cursor = c;
            let mut list = VecDeque::with_capacity(count as usize);
            for _ in 0..count {
                let (item, c) = read_bytes(data, cursor)?;
                cursor = c;
                list.push_back(item);
            }
            RedisObject::List(list.into())
        }
        RDB_TYPE_SET => {
            let (count, c) = read_bounded_count(data, cursor, "set")?;
            cursor = c;
            let mut set = HashSet::with_capacity(count as usize);
            for _ in 0..count {
                let (member, c) = read_bytes(data, cursor)?;
                cursor = c;
                set.insert(member);
            }
            RedisObject::Set(set.into())
        }
        RDB_TYPE_SORTEDSET => {
            let (count, c) = read_bounded_count(data, cursor, "sortedset")?;
            cursor = c;
            let mut zset = SortedSetData::new();
            for _ in 0..count {
                let (member, c) = read_bytes(data, cursor)?;
                cursor = c;
                if cursor + 8 > data.len() {
                    return Err(io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        "truncated score",
                    ));
                }
                let score = f64::from_le_bytes(data[cursor..cursor + 8].try_into().unwrap());
                cursor += 8;
                zset.insert(member, score);
            }
            RedisObject::SortedSet(zset)
        }
        RDB_TYPE_HASH => {
            let (count, c) = read_bounded_count(data, cursor, "hash")?;
            cursor = c;
            let mut hash = HashMap::with_capacity(count as usize);
            for _ in 0..count {
                let (field, c) = read_bytes(data, cursor)?;
                cursor = c;
                let (val, c) = read_bytes(data, cursor)?;
                cursor = c;
                hash.insert(field, val);
            }
            RedisObject::Hash(hash.into())
        }
        RDB_TYPE_STREAM => {
            // Read last_id
            if cursor + 16 > data.len() {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "truncated stream last_id",
                ));
            }
            let last_ms = u64::from_le_bytes(data[cursor..cursor + 8].try_into().unwrap());
            cursor += 8;
            let last_seq = u64::from_le_bytes(data[cursor..cursor + 8].try_into().unwrap());
            cursor += 8;

            let mut stream = StreamData::new();
            stream.last_id = StreamId {
                ms: last_ms,
                seq: last_seq,
            };

            // Read entries
            let (entry_count, c) = read_bounded_count(data, cursor, "stream entries")?;
            cursor = c;
            for _ in 0..entry_count {
                if cursor + 16 > data.len() {
                    return Err(io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        "truncated stream entry id",
                    ));
                }
                let ms = u64::from_le_bytes(data[cursor..cursor + 8].try_into().unwrap());
                cursor += 8;
                let seq = u64::from_le_bytes(data[cursor..cursor + 8].try_into().unwrap());
                cursor += 8;
                let (field_count, c) = read_bounded_count(data, cursor, "stream fields")?;
                cursor = c;
                let mut fields = Vec::with_capacity(field_count as usize);
                for _ in 0..field_count {
                    let (k, c) = read_bytes(data, cursor)?;
                    cursor = c;
                    let (v, c) = read_bytes(data, cursor)?;
                    cursor = c;
                    fields.push((k, v));
                }
                stream.load_entry(StreamId { ms, seq }, fields);
            }
            // The counters are not persisted: assume no entry was deleted.
            stream.entries_added = stream.len() as u64;

            // Read consumer groups
            let (group_count, c) = read_bounded_count(data, cursor, "stream groups")?;
            cursor = c;
            for _ in 0..group_count {
                let (name, c) = read_bytes(data, cursor)?;
                cursor = c;
                if cursor + 16 > data.len() {
                    return Err(io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        "truncated group last_delivered",
                    ));
                }
                let ld_ms = u64::from_le_bytes(data[cursor..cursor + 8].try_into().unwrap());
                cursor += 8;
                let ld_seq = u64::from_le_bytes(data[cursor..cursor + 8].try_into().unwrap());
                cursor += 8;
                // Skip PEL entries
                let (pel_count, c) = read_u32_le(data, cursor)?;
                cursor = c;
                let _ = pel_count; // PEL entries not persisted, just skip count
                // Skip consumer entries
                let (consumer_count, c) = read_u32_le(data, cursor)?;
                cursor = c;
                let _ = consumer_count;

                let group = crate::storage::types::ConsumerGroup::new(StreamId {
                    ms: ld_ms,
                    seq: ld_seq,
                });
                stream.groups.insert(name, group);
            }

            RedisObject::Stream(stream)
        }
        RDB_TYPE_JSON => {
            let (json_bytes, c) = read_bytes(data, cursor)?;
            cursor = c;
            let json_str = std::str::from_utf8(&json_bytes)
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
            let value: serde_json::Value = serde_json::from_str(json_str)
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
            RedisObject::Json(value)
        }
        _ => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("Unknown type byte: {}", type_byte),
            ));
        }
    };

    Ok((value, cursor))
}

fn read_bytes(data: &[u8], cursor: usize) -> io::Result<(Bytes, usize)> {
    let (len, cursor) = read_u32_le(data, cursor)?;
    let len = len as usize;
    if cursor + len > data.len() {
        return Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            "truncated bytes",
        ));
    }
    let bytes = Bytes::copy_from_slice(&data[cursor..cursor + len]);
    Ok((bytes, cursor + len))
}

fn read_u32_le(data: &[u8], cursor: usize) -> io::Result<(u32, usize)> {
    if cursor + 4 > data.len() {
        return Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            "truncated u32",
        ));
    }
    let val = u32::from_le_bytes(data[cursor..cursor + 4].try_into().unwrap());
    Ok((val, cursor + 4))
}

/// The bitwise CRC-64 variant older rCache versions computed (it is not
/// Redis's CRC-64); used only to validate legacy files and payloads.
pub fn legacy_crc64(data: &[u8]) -> u64 {
    const POLY: u64 = 0xad93d23594c935a9;
    let mut crc: u64 = 0;
    for &byte in data {
        crc ^= byte as u64;
        for _ in 0..8 {
            if crc & 1 == 1 {
                crc = (crc >> 1) ^ POLY;
            } else {
                crc >>= 1;
            }
        }
    }
    crc
}
