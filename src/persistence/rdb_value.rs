//! Redis RDB value codec (port of the object serialization in Redis 7.2
//! `rdb.c`). Shared by RDB files and DUMP/RESTORE payloads.
//!
//! Reading accepts every value type Redis 2.x–7.2 can emit (RDB versions
//! ≤ 11): plain and LZF/integer-encoded strings, lists (linked list, ziplist,
//! quicklist of ziplists, quicklist of listpacks/plain nodes), sets
//! (hashtable, intset, listpack), sorted sets (string or binary doubles,
//! ziplist, listpack), hashes (hashtable, zipmap, ziplist, listpack) and
//! streams (listpack formats 1–3 with consumer groups).
//!
//! Writing produces exactly the types Redis 7.2 writes (RDB version 11).

use bytes::Bytes;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::io;

use super::listpack::{self, ListpackBuilder, LpEntry};
use super::{lzf, ziplist};
use crate::storage::types::{
    ConsumerData, ConsumerGroup, INVALID_ENTRIES_READ, PendingEntry, RedisObject, SortedSetData,
    StreamData, StreamId, StreamNode,
};
use crate::storage::{HashValue, PathHashValue};

/// RDB format version written by this implementation (Redis 7.2).
pub const RDB_VERSION: u16 = 11;

// Value types (rdb.h).
pub const RDB_TYPE_STRING: u8 = 0;
pub const RDB_TYPE_LIST: u8 = 1;
pub const RDB_TYPE_SET: u8 = 2;
pub const RDB_TYPE_ZSET: u8 = 3;
pub const RDB_TYPE_HASH: u8 = 4;
pub const RDB_TYPE_ZSET_2: u8 = 5;
pub const RDB_TYPE_MODULE_PRE_GA: u8 = 6;
pub const RDB_TYPE_MODULE_2: u8 = 7;
pub const RDB_TYPE_HASH_ZIPMAP: u8 = 9;
pub const RDB_TYPE_LIST_ZIPLIST: u8 = 10;
pub const RDB_TYPE_SET_INTSET: u8 = 11;
pub const RDB_TYPE_ZSET_ZIPLIST: u8 = 12;
pub const RDB_TYPE_HASH_ZIPLIST: u8 = 13;
pub const RDB_TYPE_LIST_QUICKLIST: u8 = 14;
pub const RDB_TYPE_STREAM_LISTPACKS: u8 = 15;
pub const RDB_TYPE_HASH_LISTPACK: u8 = 16;
pub const RDB_TYPE_ZSET_LISTPACK: u8 = 17;
pub const RDB_TYPE_LIST_QUICKLIST_2: u8 = 18;
pub const RDB_TYPE_STREAM_LISTPACKS_2: u8 = 19;
pub const RDB_TYPE_SET_LISTPACK: u8 = 20;
pub const RDB_TYPE_STREAM_LISTPACKS_3: u8 = 21;
/// Hash with field expiration (Valkey 9, RDB 80): length, then
/// (field, value, expiry ms as 8-byte LE, -1 for none) triplets.
pub const RDB_TYPE_HASH_2: u8 = 22;
/// RDB version Valkey introduced `RDB_TYPE_HASH_2` with.
pub const RDB_VERSION_HASH_2: u16 = 80;

/// Valkey 9.2 path hash (RDB 81): path count, then per path its name, field
/// count and field/value strings.
pub const RDB_TYPE_PATH_HASH: u8 = 23;

/// First RDB version that can hold a path hash (Valkey 9.2). Values of that
/// type are dumped with this version, and snapshots holding one use it
/// (with Valkey's `VALKEY` magic).
pub const RDB_VERSION_PATH_HASH: u16 = 81;
/// Valkey's own RDB versions (9.0 and later) that this codec reads.
pub const VALKEY_RDB_VERSIONS: std::ops::RangeInclusive<u16> = 80..=RDB_VERSION_PATH_HASH;

/// rCache-private value type for JSON documents (RedisJSON-like `JSON.*`
/// commands). Redis assigns types 0–21 (7.4 adds 22–25 for hashes with field
/// TTLs) and uses 245–255 as opcodes; 200 is far from both. Redis cannot load
/// a value of this type (it reports a bad data format), which is expected
/// since it has no JSON type. Body: one RDB string holding the serialized
/// JSON text.
pub const RCACHE_TYPE_JSON: u8 = 200;

/// True when `t` is a value type this codec can decode.
pub fn is_object_type(t: u8) -> bool {
    matches!(t, 0..=7 | 9..=22 | RDB_TYPE_PATH_HASH | RCACHE_TYPE_JSON)
}

const RDB_ENCVAL: u8 = 3;
const RDB_ENC_INT8: u8 = 0;
const RDB_ENC_INT16: u8 = 1;
const RDB_ENC_INT32: u8 = 2;
const RDB_ENC_LZF: u8 = 3;

const QUICKLIST_NODE_CONTAINER_PLAIN: u64 = 1;
const QUICKLIST_NODE_CONTAINER_PACKED: u64 = 2;

const STREAM_ITEM_FLAG_DELETED: i64 = 1 << 0;
const STREAM_ITEM_FLAG_SAMEFIELDS: i64 = 1 << 1;

/// Cap on speculative pre-allocation from declared lengths; the real size
/// is bounded by the input since every element consumes bytes.
const PREALLOC_CAP: usize = 4096;

fn invalid(msg: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, msg.into())
}

fn cap(n: u64) -> usize {
    (n as usize).min(PREALLOC_CAP)
}

// ---------------------------------------------------------------------------
// Reader
// ---------------------------------------------------------------------------

/// Cursor over an in-memory RDB stream.
pub struct Reader<'a> {
    data: &'a [u8],
    pos: usize,
}

impl<'a> Reader<'a> {
    pub fn new(data: &'a [u8], pos: usize) -> Self {
        Self { data, pos }
    }

    pub fn pos(&self) -> usize {
        self.pos
    }

    pub fn take(&mut self, n: usize) -> io::Result<&'a [u8]> {
        let end = self
            .pos
            .checked_add(n)
            .filter(|&e| e <= self.data.len())
            .ok_or_else(|| io::Error::new(io::ErrorKind::UnexpectedEof, "unexpected end of RDB"))?;
        let s = &self.data[self.pos..end];
        self.pos = end;
        Ok(s)
    }

    pub fn u8(&mut self) -> io::Result<u8> {
        Ok(self.take(1)?[0])
    }

    fn array<const N: usize>(&mut self) -> io::Result<[u8; N]> {
        let mut a = [0u8; N];
        a.copy_from_slice(self.take(N)?);
        Ok(a)
    }

    pub fn i32_le(&mut self) -> io::Result<i32> {
        Ok(i32::from_le_bytes(self.array()?))
    }

    /// `rdbLoadMillisecondTime`: 8-byte little-endian signed integer.
    pub fn millis(&mut self) -> io::Result<i64> {
        Ok(i64::from_le_bytes(self.array()?))
    }

    /// `rdbLoadLenByRef`: returns the length and whether it is a special
    /// encoding marker (`RDB_ENCVAL`).
    pub fn len_or_enc(&mut self) -> io::Result<(u64, bool)> {
        let b = self.u8()?;
        match b >> 6 {
            0 => Ok(((b & 0x3f) as u64, false)),
            1 => {
                let b2 = self.u8()?;
                Ok(((((b & 0x3f) as u64) << 8) | b2 as u64, false))
            }
            RDB_ENCVAL => Ok(((b & 0x3f) as u64, true)),
            _ => match b {
                0x80 => Ok((u32::from_be_bytes(self.array()?) as u64, false)),
                0x81 => Ok((u64::from_be_bytes(self.array()?), false)),
                _ => Err(invalid(format!("unknown length encoding {b:#x}"))),
            },
        }
    }

    /// `rdbLoadLen` (a plain length; encoded values are an error).
    pub fn length(&mut self) -> io::Result<u64> {
        match self.len_or_enc()? {
            (n, false) => Ok(n),
            (_, true) => Err(invalid("unexpected encoded length")),
        }
    }

    fn usize_len(&mut self) -> io::Result<usize> {
        usize::try_from(self.length()?).map_err(|_| invalid("length overflow"))
    }

    /// `rdbGenericLoadStringObject`: raw, integer-encoded or LZF string.
    pub fn string(&mut self) -> io::Result<Bytes> {
        let (len, encoded) = self.len_or_enc()?;
        if !encoded {
            let n = usize::try_from(len).map_err(|_| invalid("length overflow"))?;
            return Ok(Bytes::copy_from_slice(self.take(n)?));
        }
        match len as u8 {
            RDB_ENC_INT8 => Ok(Bytes::from((self.u8()? as i8).to_string())),
            RDB_ENC_INT16 => Ok(Bytes::from(i16::from_le_bytes(self.array()?).to_string())),
            RDB_ENC_INT32 => Ok(Bytes::from(i32::from_le_bytes(self.array()?).to_string())),
            RDB_ENC_LZF => {
                let clen = self.usize_len()?;
                let ulen = self.usize_len()?;
                let compressed = self.take(clen)?;
                // An LZF stream expands at most ~256x per input byte; reject
                // absurd declared sizes before allocating.
                if ulen > clen.saturating_mul(264) + 32 {
                    return Err(invalid("invalid LZF length"));
                }
                lzf::decompress(compressed, ulen)
                    .map(Bytes::from)
                    .ok_or_else(|| invalid("invalid LZF compressed string"))
            }
            other => Err(invalid(format!("unknown string encoding {other}"))),
        }
    }

    /// `rdbLoadDoubleValue`: the pre-RDB-8 textual double encoding.
    pub fn string_double(&mut self) -> io::Result<f64> {
        match self.u8()? {
            253 => Ok(f64::NAN),
            254 => Ok(f64::INFINITY),
            255 => Ok(f64::NEG_INFINITY),
            n => {
                let s = self.take(n as usize)?;
                parse_double(s).ok_or_else(|| invalid("invalid double"))
            }
        }
    }

    /// `rdbLoadBinaryDoubleValue`.
    pub fn binary_double(&mut self) -> io::Result<f64> {
        Ok(f64::from_le_bytes(self.array()?))
    }

    /// A raw 128-bit stream ID (big-endian ms then seq).
    fn raw_stream_id(&mut self) -> io::Result<StreamId> {
        let raw: [u8; 16] = self.array()?;
        Ok(decode_stream_id(&raw))
    }
}

fn decode_stream_id(raw: &[u8; 16]) -> StreamId {
    let mut ms = [0u8; 8];
    let mut seq = [0u8; 8];
    ms.copy_from_slice(&raw[..8]);
    seq.copy_from_slice(&raw[8..]);
    StreamId {
        ms: u64::from_be_bytes(ms),
        seq: u64::from_be_bytes(seq),
    }
}

fn encode_stream_id(id: &StreamId) -> [u8; 16] {
    let mut raw = [0u8; 16];
    raw[..8].copy_from_slice(&id.ms.to_be_bytes());
    raw[8..].copy_from_slice(&id.seq.to_be_bytes());
    raw
}

/// `strtod`-like parse accepting Redis's spellings of infinities.
fn parse_double(s: &[u8]) -> Option<f64> {
    let text = std::str::from_utf8(s).ok()?.trim();
    match text.to_ascii_lowercase().as_str() {
        "inf" | "+inf" | "infinity" | "+infinity" => Some(f64::INFINITY),
        "-inf" | "-infinity" => Some(f64::NEG_INFINITY),
        "nan" | "-nan" => Some(f64::NAN),
        _ => text.parse().ok(),
    }
}

// ---------------------------------------------------------------------------
// Object decoding
// ---------------------------------------------------------------------------

/// Decode a value of RDB type `rdbtype` (`rdbLoadObject`).
///
/// Returns `Ok(None)` for an empty collection, which Redis reports as
/// `RDB_LOAD_ERR_EMPTY_KEY` (skipped when loading a file, an error for
/// RESTORE).
pub fn read_object(r: &mut Reader<'_>, rdbtype: u8) -> io::Result<Option<RedisObject>> {
    let obj = match rdbtype {
        RDB_TYPE_STRING => RedisObject::String(r.string()?),
        RDB_TYPE_LIST => {
            let n = r.length()?;
            let mut list = VecDeque::with_capacity(cap(n));
            for _ in 0..n {
                list.push_back(r.string()?);
            }
            RedisObject::List(list.into())
        }
        RDB_TYPE_LIST_ZIPLIST => {
            let blob = r.string()?;
            let items = ziplist::parse_ziplist(&blob).ok_or_else(|| invalid("bad ziplist"))?;
            RedisObject::List(VecDeque::from(items).into())
        }
        RDB_TYPE_LIST_QUICKLIST | RDB_TYPE_LIST_QUICKLIST_2 => read_quicklist(r, rdbtype)?,
        RDB_TYPE_SET => {
            let n = r.length()?;
            let mut set = indexmap::IndexSet::with_capacity(cap(n));
            for _ in 0..n {
                if !set.insert(r.string()?) {
                    return Err(invalid("duplicate set members detected"));
                }
            }
            RedisObject::Set(set.into_iter().collect())
        }
        RDB_TYPE_SET_INTSET => {
            let blob = r.string()?;
            let ints = ziplist::parse_intset(&blob).ok_or_else(|| invalid("bad intset"))?;
            RedisObject::Set(
                ints.into_iter()
                    .map(|v| Bytes::from(v.to_string()))
                    .collect(),
            )
        }
        RDB_TYPE_SET_LISTPACK => {
            let blob = r.string()?;
            let entries = listpack::parse(&blob).ok_or_else(|| invalid("bad set listpack"))?;
            let mut set = indexmap::IndexSet::with_capacity(entries.len());
            for e in entries {
                if !set.insert(e.to_bytes()) {
                    return Err(invalid("duplicate set members detected"));
                }
            }
            RedisObject::Set(set.into_iter().collect())
        }
        RDB_TYPE_ZSET | RDB_TYPE_ZSET_2 => {
            let n = r.length()?;
            let mut zset = SortedSetData::new();
            for _ in 0..n {
                let member = r.string()?;
                let score = if rdbtype == RDB_TYPE_ZSET_2 {
                    r.binary_double()?
                } else {
                    r.string_double()?
                };
                if score.is_nan() {
                    return Err(invalid("zset with NAN score detected"));
                }
                if !zset.insert(member, score) {
                    return Err(invalid("duplicate zset fields detected"));
                }
            }
            RedisObject::SortedSet(zset)
        }
        RDB_TYPE_ZSET_ZIPLIST | RDB_TYPE_ZSET_LISTPACK => {
            let blob = r.string()?;
            let items: Vec<Bytes> = if rdbtype == RDB_TYPE_ZSET_ZIPLIST {
                ziplist::parse_ziplist(&blob).ok_or_else(|| invalid("bad zset ziplist"))?
            } else {
                listpack::parse(&blob)
                    .ok_or_else(|| invalid("bad zset listpack"))?
                    .into_iter()
                    .map(LpEntry::to_bytes)
                    .collect()
            };
            if !items.len().is_multiple_of(2) {
                return Err(invalid("odd zset listpack length"));
            }
            let mut zset = SortedSetData::new();
            for pair in items.as_chunks::<2>().0 {
                let score = parse_double(&pair[1])
                    .filter(|s| !s.is_nan())
                    .ok_or_else(|| invalid("bad zset score"))?;
                if !zset.insert(pair[0].clone(), score) {
                    return Err(invalid("duplicate zset fields detected"));
                }
            }
            RedisObject::SortedSet(zset)
        }
        RDB_TYPE_HASH => {
            let n = r.length()?;
            let mut hash = indexmap::IndexMap::with_capacity(cap(n));
            for _ in 0..n {
                let field = r.string()?;
                let value = r.string()?;
                if hash.insert(field, value).is_some() {
                    return Err(invalid("duplicate hash fields detected"));
                }
            }
            RedisObject::Hash(hash.into_iter().collect())
        }
        RDB_TYPE_HASH_2 => {
            let n = r.length()?;
            let mut pairs = Vec::with_capacity(cap(n));
            let mut expiries = Vec::new();
            for _ in 0..n {
                let field = r.string()?;
                let value = r.string()?;
                let at = r.millis()?;
                if at != -1 {
                    expiries.push((field.clone(), at));
                }
                pairs.push((field, value));
            }
            let RedisObject::Hash(mut hash) = hash_from_pairs(pairs)? else {
                unreachable!("hash_from_pairs builds a hash");
            };
            for (field, at) in expiries {
                hash.load_field_expiry(field, at);
            }
            RedisObject::Hash(hash)
        }
        RDB_TYPE_HASH_ZIPMAP => {
            let blob = r.string()?;
            let pairs = ziplist::parse_zipmap(&blob).ok_or_else(|| invalid("bad zipmap"))?;
            hash_from_pairs(pairs)?
        }
        RDB_TYPE_HASH_ZIPLIST | RDB_TYPE_HASH_LISTPACK => {
            let blob = r.string()?;
            let items: Vec<Bytes> = if rdbtype == RDB_TYPE_HASH_ZIPLIST {
                ziplist::parse_ziplist(&blob).ok_or_else(|| invalid("bad hash ziplist"))?
            } else {
                listpack::parse(&blob)
                    .ok_or_else(|| invalid("bad hash listpack"))?
                    .into_iter()
                    .map(LpEntry::to_bytes)
                    .collect()
            };
            if !items.len().is_multiple_of(2) {
                return Err(invalid("odd hash listpack length"));
            }
            let pairs = items
                .as_chunks::<2>()
                .0
                .iter()
                .map(|p| (p[0].clone(), p[1].clone()))
                .collect();
            hash_from_pairs(pairs)?
        }
        RDB_TYPE_STREAM_LISTPACKS | RDB_TYPE_STREAM_LISTPACKS_2 | RDB_TYPE_STREAM_LISTPACKS_3 => {
            return read_stream(r, rdbtype).map(|s| Some(RedisObject::Stream(s)));
        }
        RDB_TYPE_PATH_HASH => return read_path_hash(r),
        RCACHE_TYPE_JSON => {
            let text = r.string()?;
            let value: serde_json::Value =
                serde_json::from_slice(&text).map_err(|e| invalid(e.to_string()))?;
            return Ok(Some(RedisObject::Json(value)));
        }
        RDB_TYPE_MODULE_PRE_GA | RDB_TYPE_MODULE_2 => {
            return Err(invalid("module data types are not supported"));
        }
        other => return Err(invalid(format!("unknown RDB value type {other}"))),
    };
    let empty = match &obj {
        RedisObject::List(l) => l.is_empty(),
        RedisObject::Set(s) => s.is_empty(),
        RedisObject::SortedSet(z) => z.is_empty(),
        RedisObject::Hash(h) => h.is_empty(),
        _ => false,
    };
    Ok((!empty).then_some(obj))
}

/// A path hash body (`RDB_TYPE_PATH_HASH`). Duplicate paths or fields and
/// empty payloads are corrupt, as in Valkey; no paths is an empty key.
fn read_path_hash(r: &mut Reader<'_>) -> io::Result<Option<RedisObject>> {
    let paths = r.length()?;
    let mut tree = PathHashValue::new();
    for _ in 0..paths {
        let path = r.string()?;
        let fields = r.length()?;
        if fields == 0 {
            return Err(invalid("Path hash path with empty payload"));
        }
        let mut payload = HashValue::new();
        for _ in 0..fields {
            let field = r.string()?;
            let value = r.string()?;
            if payload.insert(field, value).is_some() {
                return Err(invalid("Duplicate pathhash payload field"));
            }
        }
        if !tree.insert_payload(path, payload) {
            return Err(invalid("Duplicate pathhash path"));
        }
    }
    Ok((!tree.is_empty()).then_some(RedisObject::PathHash(tree)))
}

fn hash_from_pairs(pairs: Vec<(Bytes, Bytes)>) -> io::Result<RedisObject> {
    let mut hash = indexmap::IndexMap::with_capacity(pairs.len());
    for (f, v) in pairs {
        if hash.insert(f, v).is_some() {
            return Err(invalid("duplicate hash fields detected"));
        }
    }
    Ok(RedisObject::Hash(hash.into_iter().collect()))
}

fn read_quicklist(r: &mut Reader<'_>, rdbtype: u8) -> io::Result<RedisObject> {
    let nodes = r.length()?;
    let mut list = VecDeque::new();
    for _ in 0..nodes {
        let container = if rdbtype == RDB_TYPE_LIST_QUICKLIST_2 {
            let c = r.length()?;
            if c != QUICKLIST_NODE_CONTAINER_PLAIN && c != QUICKLIST_NODE_CONTAINER_PACKED {
                return Err(invalid(format!(
                    "quicklist integrity check failed: container {c}"
                )));
            }
            c
        } else {
            QUICKLIST_NODE_CONTAINER_PACKED
        };
        let blob = r.string()?;
        if container == QUICKLIST_NODE_CONTAINER_PLAIN {
            list.push_back(blob);
            continue;
        }
        if rdbtype == RDB_TYPE_LIST_QUICKLIST_2 {
            let entries =
                listpack::parse(&blob).ok_or_else(|| invalid("bad quicklist listpack"))?;
            list.extend(entries.into_iter().map(LpEntry::to_bytes));
        } else {
            let items = ziplist::parse_ziplist(&blob).ok_or_else(|| invalid("bad ziplist"))?;
            list.extend(items);
        }
    }
    Ok(RedisObject::List(list.into()))
}

fn read_stream(r: &mut Reader<'_>, rdbtype: u8) -> io::Result<StreamData> {
    let mut s = StreamData::new();
    let nodes = r.length()?;
    let mut last_parsed: Option<StreamId> = None;
    for _ in 0..nodes {
        let nodekey = r.string()?;
        let raw: [u8; 16] = nodekey[..]
            .try_into()
            .map_err(|_| invalid("stream node key entry is not the size of a stream ID"))?;
        let master = decode_stream_id(&raw);
        let lp = r.string()?;
        let node = load_stream_node(&mut s, &master, &lp)?;
        if let Some(prev) = &last_parsed
            && master <= *prev
        {
            return Err(invalid("stream nodes out of order"));
        }
        last_parsed = Some(node.last_id.clone());
        if s.nodes.insert(master, node).is_some() {
            return Err(invalid("listpack re-added with existing key"));
        }
    }

    let length = r.length()?;
    s.last_id = StreamId {
        ms: r.length()?,
        seq: r.length()?,
    };
    if rdbtype >= RDB_TYPE_STREAM_LISTPACKS_2 {
        s.first_id = StreamId {
            ms: r.length()?,
            seq: r.length()?,
        };
        s.max_deleted_entry_id = StreamId {
            ms: r.length()?,
            seq: r.length()?,
        };
        s.entries_added = r.length()?;
    } else {
        s.max_deleted_entry_id = StreamId::zero();
        s.entries_added = length;
        s.first_id = s
            .entries
            .keys()
            .next()
            .cloned()
            .unwrap_or_else(StreamId::zero);
    }
    if length != s.entries.len() as u64 {
        return Err(invalid("stream length inconsistent with listpack entries"));
    }

    let ngroups = r.length()?;
    for _ in 0..ngroups {
        let name = r.string()?;
        let last_id = StreamId {
            ms: r.length()?,
            seq: r.length()?,
        };
        let entries_read = if rdbtype >= RDB_TYPE_STREAM_LISTPACKS_2 {
            r.length()? as i64
        } else {
            s.estimate_distance_from_first_ever_entry(&last_id)
                .map(|v| v as i64)
                .unwrap_or(INVALID_ENTRIES_READ)
        };
        let mut group = ConsumerGroup::with_entries_read(last_id, entries_read);

        let pel_size = r.length()?;
        for _ in 0..pel_size {
            let id = r.raw_stream_id()?;
            let delivery_time = r.millis()?;
            let delivery_count = r.length()?;
            let nack = PendingEntry {
                consumer: Bytes::new(),
                delivery_time: delivery_time as u64,
                delivery_count,
            };
            if group.pel.insert(id, nack).is_some() {
                return Err(invalid("duplicated global PEL entry"));
            }
        }

        let nconsumers = r.length()?;
        let mut owned = 0usize;
        for _ in 0..nconsumers {
            let cname = r.string()?;
            let seen_time = r.millis()?;
            let active_time = if rdbtype >= RDB_TYPE_STREAM_LISTPACKS_3 {
                r.millis()?
            } else {
                seen_time
            };
            let mut consumer = ConsumerData {
                pel: BTreeSet::new(),
                seen_time: seen_time as u64,
                active_time,
            };
            let pel_size = r.length()?;
            for _ in 0..pel_size {
                let id = r.raw_stream_id()?;
                let nack = group
                    .pel
                    .get_mut(&id)
                    .ok_or_else(|| invalid("consumer entry not found in group global PEL"))?;
                if !nack.consumer.is_empty() || consumer.pel.contains(&id) {
                    return Err(invalid("stream consumer PEL entry already has a consumer"));
                }
                nack.consumer = cname.clone();
                consumer.pel.insert(id);
                owned += 1;
            }
            if group.consumers.insert(cname, consumer).is_some() {
                return Err(invalid("duplicate stream consumer detected"));
            }
        }
        // Every pending entry must belong to a consumer (an empty consumer
        // name is legal, so count assignments rather than names).
        if owned != group.pel.len() {
            return Err(invalid("stream CG PEL entry without consumer"));
        }
        if s.groups.insert(name, group).is_some() {
            return Err(invalid("duplicated consumer group name"));
        }
    }
    Ok(s)
}

/// Parse one stream listpack node (layout in `t_stream.c`), adding its live
/// entries to `s` and returning the node's bookkeeping.
fn load_stream_node(s: &mut StreamData, master: &StreamId, lp: &[u8]) -> io::Result<StreamNode> {
    let bad = || invalid("stream listpack integrity check failed");
    let entries = listpack::parse(lp).ok_or_else(bad)?;
    if entries.is_empty() {
        return Err(invalid("empty listpack inside stream"));
    }
    let int_at = |i: usize| entries.get(i).and_then(|e| e.as_int()).ok_or_else(bad);
    let count = int_at(0)?;
    let deleted = int_at(1)?;
    let nmaster = usize::try_from(int_at(2)?).map_err(|_| bad())?;
    let master_fields: Vec<Bytes> = entries
        .get(3..3 + nmaster)
        .ok_or_else(bad)?
        .iter()
        .map(|e| e.to_bytes())
        .collect();
    if int_at(3 + nmaster)? != 0 {
        return Err(bad());
    }
    let mut i = 4 + nmaster;
    let entries_start = i;
    let mut live = 0i64;
    let mut dead = 0i64;
    let mut last_id = master.clone();
    while i < entries.len() {
        let flags = int_at(i)?;
        let id = StreamId {
            ms: master.ms.wrapping_add(int_at(i + 1)? as u64),
            seq: master.seq.wrapping_add(int_at(i + 2)? as u64),
        };
        i += 3;
        let mut fields = Vec::new();
        if flags & STREAM_ITEM_FLAG_SAMEFIELDS != 0 {
            let values = entries.get(i..i + nmaster).ok_or_else(bad)?;
            for (f, v) in master_fields.iter().zip(values) {
                fields.push((f.clone(), v.to_bytes()));
            }
            i += nmaster;
        } else {
            let nf = usize::try_from(int_at(i)?).map_err(|_| bad())?;
            i += 1;
            let kv = entries.get(i..i + nf * 2).ok_or_else(bad)?;
            for pair in kv.as_chunks::<2>().0 {
                fields.push((pair[0].to_bytes(), pair[1].to_bytes()));
            }
            i += nf * 2;
        }
        // lp-count
        int_at(i)?;
        i += 1;
        if id < last_id && (live + dead) > 0 {
            return Err(bad());
        }
        last_id = id.clone();
        if flags & STREAM_ITEM_FLAG_DELETED != 0 {
            dead += 1;
        } else {
            live += 1;
            s.entries.insert(id, fields);
        }
    }
    if live != count || dead != deleted {
        return Err(bad());
    }
    Ok(StreamNode {
        master_fields,
        live: live as u64,
        deleted: dead as u64,
        entries_bytes: stream_entries_bytes(lp, entries_start),
        last_id,
    })
}

/// Encoded bytes of the listpack after the master entry (everything from
/// element `first` to the terminator).
fn stream_entries_bytes(lp: &[u8], first: usize) -> usize {
    let mut offsets = Vec::new();
    let mut p = 6;
    while p < lp.len() && lp[p] != 0xFF {
        offsets.push(p);
        match listpack::entry_size(lp, p) {
            Some(sz) => p += sz,
            None => return 0,
        }
    }
    offsets
        .get(first)
        .map(|&start| (lp.len() - 1).saturating_sub(start))
        .unwrap_or(0)
}

// ---------------------------------------------------------------------------
// Writer
// ---------------------------------------------------------------------------

/// `rdbSaveLen`.
pub fn write_len(buf: &mut Vec<u8>, len: u64) {
    if len < (1 << 6) {
        buf.push(len as u8);
    } else if len < (1 << 14) {
        buf.push(((len >> 8) as u8) | 0x40);
        buf.push((len & 0xff) as u8);
    } else if len <= u32::MAX as u64 {
        buf.push(0x80);
        buf.extend_from_slice(&(len as u32).to_be_bytes());
    } else {
        buf.push(0x81);
        buf.extend_from_slice(&len.to_be_bytes());
    }
}

/// `rdbEncodeInteger`: the compact integer form, when `v` fits in 32 bits.
fn write_encoded_int(buf: &mut Vec<u8>, v: i64) -> bool {
    if (i8::MIN as i64..=i8::MAX as i64).contains(&v) {
        buf.push((RDB_ENCVAL << 6) | RDB_ENC_INT8);
        buf.push(v as i8 as u8);
    } else if (i16::MIN as i64..=i16::MAX as i64).contains(&v) {
        buf.push((RDB_ENCVAL << 6) | RDB_ENC_INT16);
        buf.extend_from_slice(&(v as i16).to_le_bytes());
    } else if (i32::MIN as i64..=i32::MAX as i64).contains(&v) {
        buf.push((RDB_ENCVAL << 6) | RDB_ENC_INT32);
        buf.extend_from_slice(&(v as i32).to_le_bytes());
    } else {
        return false;
    }
    true
}

/// `rdbSaveRawString`: integer encoding for short numeric strings, LZF for
/// strings longer than 20 bytes when it saves at least 4 bytes, raw
/// otherwise.
pub fn write_string(buf: &mut Vec<u8>, s: &[u8]) {
    if s.len() <= 11
        && let Some(v) = listpack::string_to_i64(s)
        && write_encoded_int(buf, v)
    {
        return;
    }
    if s.len() > 20
        && let Some(c) = lzf::compress(s, s.len() - 4)
    {
        buf.push((RDB_ENCVAL << 6) | RDB_ENC_LZF);
        write_len(buf, c.len() as u64);
        write_len(buf, s.len() as u64);
        buf.extend_from_slice(&c);
        return;
    }
    write_len(buf, s.len() as u64);
    buf.extend_from_slice(s);
}

/// `rdbSaveMillisecondTime`.
pub fn write_millis(buf: &mut Vec<u8>, ms: i64) {
    buf.extend_from_slice(&ms.to_le_bytes());
}

/// Configuration captured once per snapshot (reading the runtime
/// configuration per key would be costly).
#[derive(Clone, Copy)]
struct Limits {
    list_fill: i64,
}

impl Limits {
    fn current() -> Self {
        Self {
            list_fill: crate::runtime_config::get().int("list-max-listpack-size"),
        }
    }
}

/// The RDB type byte Redis 7.2 would use for `value` (`rdbSaveObjectType`),
/// following the value's current encoding as `OBJECT ENCODING` reports it.
fn object_type_with(value: &RedisObject) -> u8 {
    match value {
        RedisObject::String(_) => RDB_TYPE_STRING,
        RedisObject::List(_) => RDB_TYPE_LIST_QUICKLIST_2,
        RedisObject::Set(set) => match set.encoding() {
            "intset" => RDB_TYPE_SET_INTSET,
            "listpack" => RDB_TYPE_SET_LISTPACK,
            _ => RDB_TYPE_SET,
        },
        RedisObject::SortedSet(z) => {
            if !z.converted
                && crate::storage::encoding::zset_encoding(z.hw_len, z.hw_elem) == "listpack"
            {
                RDB_TYPE_ZSET_LISTPACK
            } else {
                RDB_TYPE_ZSET_2
            }
        }
        RedisObject::Hash(h) => {
            if h.has_volatile() {
                RDB_TYPE_HASH_2
            } else if h.encoding() == "listpack" {
                RDB_TYPE_HASH_LISTPACK
            } else {
                RDB_TYPE_HASH
            }
        }
        RedisObject::Stream(_) => RDB_TYPE_STREAM_LISTPACKS_3,
        RedisObject::Json(_) => RCACHE_TYPE_JSON,
        RedisObject::PathHash(_) => RDB_TYPE_PATH_HASH,
    }
}

/// Serializes values into the Redis RDB encoding.
#[derive(Clone)]
pub struct Encoder {
    limits: Limits,
}

impl Default for Encoder {
    fn default() -> Self {
        Self::new()
    }
}

impl Encoder {
    pub fn new() -> Self {
        Self {
            limits: Limits::current(),
        }
    }

    /// Write the type byte followed by the value body (a DUMP payload body).
    pub fn write_typed_object(&self, buf: &mut Vec<u8>, value: &RedisObject) -> io::Result<()> {
        let t = object_type_with(value);
        buf.push(t);
        write_object(buf, value, t, &self.limits)
    }

    /// Write `<type><key><value>`, the RDB file layout of a key/value pair.
    pub fn write_key_value(
        &self,
        buf: &mut Vec<u8>,
        key: &[u8],
        value: &RedisObject,
    ) -> io::Result<()> {
        let t = object_type_with(value);
        buf.push(t);
        write_string(buf, key);
        write_object(buf, value, t, &self.limits)
    }
}

/// Port of Redis's `d2string` (util.c), used for scores stored in zset
/// listpacks: `inf`/`-inf`/`-0`/`0`, integers when the value is integral and
/// within ±`LLONG_MAX/2`, otherwise the shortest round-trip digits laid out
/// like `fpconv_dtoa`.
pub fn d2string(value: f64) -> String {
    if value.is_nan() {
        return "nan".into();
    }
    if value.is_infinite() {
        return if value < 0.0 { "-inf" } else { "inf" }.into();
    }
    if value == 0.0 {
        return if value.is_sign_negative() { "-0" } else { "0" }.into();
    }
    let half = (i64::MAX / 2) as f64;
    if (-half..=half).contains(&value) && value == value.trunc() {
        return (value as i64).to_string();
    }
    fpconv_dtoa(value)
}

/// `fpconv_dtoa` layout over Rust's shortest round-trip digits.
fn fpconv_dtoa(value: f64) -> String {
    let neg = value.is_sign_negative();
    // "d.ddddde<exp>" with the shortest digits that round-trip.
    let sci = format!("{:e}", value.abs());
    let (mantissa, exp10) = sci.split_once('e').unwrap_or((&sci, "0"));
    let exp10: i32 = exp10.parse().unwrap_or(0);
    let digits: String = mantissa.chars().filter(|c| c.is_ascii_digit()).collect();
    let ndigits = digits.len() as i32;
    // value = digits * 10^k
    let k = exp10 - (ndigits - 1);
    let exp = (k + ndigits - 1).abs();
    let mut out = String::with_capacity(24);
    if neg {
        out.push('-');
    }
    if k >= 0 && exp < ndigits + 7 {
        out.push_str(&digits);
        out.extend(std::iter::repeat_n('0', k as usize));
        return out;
    }
    if k < 0 && (k > -7 || exp < 4) {
        let offset = ndigits - k.abs();
        if offset <= 0 {
            out.push_str("0.");
            out.extend(std::iter::repeat_n('0', (-offset) as usize));
            out.push_str(&digits);
        } else {
            out.push_str(&digits[..offset as usize]);
            out.push('.');
            out.push_str(&digits[offset as usize..]);
        }
        return out;
    }
    let nd = ndigits.min(18 - neg as i32) as usize;
    out.push_str(&digits[..1]);
    if nd > 1 {
        out.push('.');
        out.push_str(&digits[1..nd]);
    }
    out.push('e');
    out.push(if k + ndigits - 1 < 0 { '-' } else { '+' });
    out.push_str(&exp.to_string());
    out
}

/// `quicklistNodeExceedsLimit`: would a node of `sz` bytes and `count`
/// entries exceed the `list-max-listpack-size` (`fill`) limit? Negative
/// fills select a byte budget, positive ones an entry count (with an 8KB
/// safety cap).
fn quicklist_exceeds_limit(fill: i64, sz: usize, count: usize) -> bool {
    const OPTIMIZATION_LEVEL: [usize; 5] = [4096, 8192, 16384, 32768, 65536];
    const SIZE_SAFETY_LIMIT: usize = 8192;
    if fill < 0 {
        let offset = ((-fill) as usize - 1).min(OPTIMIZATION_LEVEL.len() - 1);
        sz > OPTIMIZATION_LEVEL[offset]
    } else {
        sz > SIZE_SAFETY_LIMIT || count > (fill as usize).max(1)
    }
}

/// Bytes `quicklistNodeAllowInsert` adds to its estimate per element.
const SIZE_ESTIMATE_OVERHEAD: usize = 8;

/// Elements at least this large go into a plain quicklist node
/// (`packed_threshold`, 1GB by default).
const PACKED_THRESHOLD: usize = 1 << 30;

fn write_object(buf: &mut Vec<u8>, value: &RedisObject, t: u8, limits: &Limits) -> io::Result<()> {
    match value {
        RedisObject::String(s) => write_string(buf, s),
        RedisObject::List(list) => {
            // A listpack-encoded list is one node; a quicklist reproduces
            // the layout Redis builds by pushing: elements go to the tail
            // node while `_quicklistNodeAllowInsert` allows it.
            enum Node {
                Packed(Vec<u8>),
                Plain(Bytes),
            }
            let fill = limits.list_fill;
            let single = list.encoding() == "listpack";
            let mut nodes: Vec<Node> = Vec::new();
            let mut lp = ListpackBuilder::new();
            for item in list {
                if item.len() >= PACKED_THRESHOLD {
                    if !lp.is_empty() {
                        nodes.push(Node::Packed(std::mem::take(&mut lp).finish()));
                    }
                    nodes.push(Node::Plain(item.clone()));
                    continue;
                }
                if !single
                    && !lp.is_empty()
                    && quicklist_exceeds_limit(
                        fill,
                        lp.bytes() + item.len() + SIZE_ESTIMATE_OVERHEAD,
                        lp.len() + 1,
                    )
                {
                    nodes.push(Node::Packed(std::mem::take(&mut lp).finish()));
                }
                lp.push_str(item);
            }
            if !lp.is_empty() {
                nodes.push(Node::Packed(lp.finish()));
            }
            write_len(buf, nodes.len() as u64);
            for node in nodes {
                match node {
                    Node::Packed(blob) => {
                        write_len(buf, QUICKLIST_NODE_CONTAINER_PACKED);
                        write_string(buf, &blob);
                    }
                    Node::Plain(item) => {
                        write_len(buf, QUICKLIST_NODE_CONTAINER_PLAIN);
                        write_string(buf, &item);
                    }
                }
            }
        }
        RedisObject::Set(set) => match t {
            RDB_TYPE_SET_INTSET => {
                let mut ints: Vec<i64> = set
                    .iter()
                    .filter_map(|m| listpack::string_to_i64(m))
                    .collect();
                ints.sort_unstable();
                write_string(buf, &ziplist::build_intset(&ints));
            }
            RDB_TYPE_SET_LISTPACK => {
                let mut lp = ListpackBuilder::new();
                for m in set {
                    lp.push_str(m);
                }
                write_string(buf, &lp.finish());
            }
            _ => {
                write_len(buf, set.len() as u64);
                for m in set {
                    write_string(buf, m);
                }
            }
        },
        RedisObject::SortedSet(z) => {
            if t == RDB_TYPE_ZSET_LISTPACK {
                let mut lp = ListpackBuilder::new();
                for sk in &z.scores {
                    lp.push_str(&sk.member);
                    lp.push_str(d2string(sk.score).as_bytes());
                }
                write_string(buf, &lp.finish());
            } else {
                // Redis saves skiplists from the tail so loading can insert
                // at the head.
                write_len(buf, z.len() as u64);
                for sk in z.scores.iter().rev() {
                    write_string(buf, &sk.member);
                    buf.extend_from_slice(&sk.score.to_le_bytes());
                }
            }
        }
        RedisObject::Hash(h) => {
            if t == RDB_TYPE_HASH_2 {
                write_len(buf, h.len() as u64);
                for (f, v) in h {
                    write_string(buf, f);
                    write_string(buf, v);
                    write_millis(buf, h.field_expiry(f).unwrap_or(-1));
                }
            } else if t == RDB_TYPE_HASH_LISTPACK {
                let mut lp = ListpackBuilder::new();
                for (f, v) in h {
                    lp.push_str(f);
                    lp.push_str(v);
                }
                write_string(buf, &lp.finish());
            } else {
                write_len(buf, h.len() as u64);
                for (f, v) in h {
                    write_string(buf, f);
                    write_string(buf, v);
                }
            }
        }
        RedisObject::Stream(s) => write_stream(buf, s),
        RedisObject::Json(v) => {
            let text = serde_json::to_vec(v).map_err(|e| invalid(e.to_string()))?;
            write_string(buf, &text);
        }
        RedisObject::PathHash(tree) => {
            write_len(buf, tree.path_count() as u64);
            for (path, payload) in tree.iter() {
                write_string(buf, path);
                write_len(buf, payload.len() as u64);
                for (f, v) in payload {
                    write_string(buf, f);
                    write_string(buf, v);
                }
            }
        }
    }
    Ok(())
}

/// A borrowed stream entry: its ID and field/value pairs.
type EntryRef<'a> = (&'a StreamId, &'a Vec<(Bytes, Bytes)>);

fn write_stream(buf: &mut Vec<u8>, s: &StreamData) {
    // Group live entries by the node that holds them, mirroring Redis's
    // radix tree of listpacks. Entries not covered by a node (should not
    // happen) start a node of their own.
    let mut nodes: BTreeMap<StreamId, Vec<EntryRef<'_>>> = BTreeMap::new();
    let mut current: Option<StreamId> = None;
    for (id, fields) in &s.entries {
        let key = s
            .nodes
            .range(..=id)
            .next_back()
            .map(|(k, _)| k.clone())
            .or_else(|| current.clone())
            .unwrap_or_else(|| id.clone());
        current = Some(key.clone());
        nodes.entry(key).or_default().push((id, fields));
    }

    write_len(buf, nodes.len() as u64);
    for (master, entries) in &nodes {
        let master_fields: Vec<Bytes> = match s.nodes.get(master) {
            Some(node) => node.master_fields.clone(),
            None => entries[0].1.iter().map(|(f, _)| f.clone()).collect(),
        };
        let mut lp = ListpackBuilder::new();
        lp.push_int(entries.len() as i64);
        lp.push_int(0);
        lp.push_int(master_fields.len() as i64);
        for f in &master_fields {
            lp.push_str(f);
        }
        lp.push_int(0);
        for (id, fields) in entries {
            let same = fields.len() == master_fields.len()
                && fields.iter().zip(&master_fields).all(|((f, _), m)| f == m);
            let flags = if same { STREAM_ITEM_FLAG_SAMEFIELDS } else { 0 };
            lp.push_int(flags);
            lp.push_int(id.ms.wrapping_sub(master.ms) as i64);
            lp.push_int(id.seq.wrapping_sub(master.seq) as i64);
            if same {
                for (_, v) in fields.iter() {
                    lp.push_str(v);
                }
            } else {
                lp.push_int(fields.len() as i64);
                for (f, v) in fields.iter() {
                    lp.push_str(f);
                    lp.push_str(v);
                }
            }
            let nf = fields.len() as i64;
            lp.push_int(if same { nf + 3 } else { nf * 2 + 4 });
        }
        write_string(buf, &encode_stream_id(master));
        write_string(buf, &lp.finish());
    }

    write_len(buf, s.entries.len() as u64);
    write_len(buf, s.last_id.ms);
    write_len(buf, s.last_id.seq);
    let first = if s.entries.is_empty() {
        StreamId::zero()
    } else {
        s.first_id.clone()
    };
    write_len(buf, first.ms);
    write_len(buf, first.seq);
    write_len(buf, s.max_deleted_entry_id.ms);
    write_len(buf, s.max_deleted_entry_id.seq);
    write_len(buf, s.entries_added);

    write_len(buf, s.groups.len() as u64);
    for (name, g) in &s.groups {
        write_string(buf, name);
        write_len(buf, g.last_delivered.ms);
        write_len(buf, g.last_delivered.seq);
        write_len(buf, g.entries_read as u64);
        write_len(buf, g.pel.len() as u64);
        for (id, nack) in &g.pel {
            buf.extend_from_slice(&encode_stream_id(id));
            write_millis(buf, nack.delivery_time as i64);
            write_len(buf, nack.delivery_count);
        }
        write_len(buf, g.consumers.len() as u64);
        for (cname, c) in &g.consumers {
            write_string(buf, cname);
            write_millis(buf, c.seen_time as i64);
            write_millis(buf, c.active_time);
            write_len(buf, c.pel.len() as u64);
            for id in &c.pel {
                buf.extend_from_slice(&encode_stream_id(id));
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rt(value: &RedisObject) -> RedisObject {
        let mut buf = Vec::new();
        Encoder::new().write_typed_object(&mut buf, value).unwrap();
        let mut r = Reader::new(&buf, 1);
        let out = read_object(&mut r, buf[0]).unwrap().unwrap();
        assert_eq!(r.pos(), buf.len());
        out
    }

    #[test]
    fn lengths_roundtrip() {
        for n in [
            0u64,
            63,
            64,
            16383,
            16384,
            u32::MAX as u64,
            u32::MAX as u64 + 1,
            u64::MAX,
        ] {
            let mut buf = Vec::new();
            write_len(&mut buf, n);
            assert_eq!(Reader::new(&buf, 0).length().unwrap(), n);
        }
    }

    #[test]
    fn strings_roundtrip() {
        for s in [
            &b""[..],
            b"0",
            b"-128",
            b"32767",
            b"-2147483648",
            b"12345678901",
            b"007",
            b"hello",
        ] {
            let mut buf = Vec::new();
            write_string(&mut buf, s);
            assert_eq!(&Reader::new(&buf, 0).string().unwrap()[..], s);
        }
        let big = vec![b'z'; 5000];
        let mut buf = Vec::new();
        write_string(&mut buf, &big);
        assert!(buf.len() < 200, "expected LZF compression");
        assert_eq!(&Reader::new(&buf, 0).string().unwrap()[..], &big[..]);
    }

    #[test]
    fn zset_scores_roundtrip() {
        let mut z = SortedSetData::new();
        for (i, s) in [
            1.5,
            -0.0,
            3.0,
            f64::INFINITY,
            f64::NEG_INFINITY,
            1e300,
            0.1,
            -7.25e-9,
        ]
        .iter()
        .enumerate()
        {
            z.insert(Bytes::from(format!("m{i}")), *s);
        }
        match rt(&RedisObject::SortedSet(z.clone())) {
            RedisObject::SortedSet(out) => {
                for (m, s) in &z.members {
                    assert_eq!(out.members[m].to_bits(), s.to_bits(), "{m:?}");
                }
            }
            _ => panic!(),
        }
    }

    #[test]
    fn d2string_matches_redis() {
        for (v, want) in [
            (1.5, "1.5"),
            (2.0, "2"),
            (-0.0, "-0"),
            (1e300, "1e+300"),
            (0.1, "0.1"),
            (0.000123, "0.000123"),
            (-7.25e-9, "-7.25e-9"),
            (1.5e-7, "1.5e-7"),
            (123456789012.0, "123456789012"),
            (1.0e30, "1e+30"),
            (f64::INFINITY, "inf"),
            (f64::NEG_INFINITY, "-inf"),
        ] {
            assert_eq!(d2string(v), want);
            assert_eq!(
                parse_double(want.as_bytes()).unwrap().to_bits(),
                v.to_bits()
            );
        }
    }

    #[test]
    fn big_list_splits_nodes() {
        let list: VecDeque<Bytes> = (0..10_000)
            .map(|i| Bytes::from(format!("item-{i}")))
            .collect();
        match rt(&RedisObject::List(list.clone().into())) {
            RedisObject::List(out) => assert_eq!(out.into_items(), list),
            _ => panic!(),
        }
    }

    #[test]
    fn empty_collections_are_reported() {
        let mut buf = Vec::new();
        write_len(&mut buf, 0);
        assert!(
            read_object(&mut Reader::new(&buf, 0), RDB_TYPE_SET)
                .unwrap()
                .is_none()
        );
    }
}
