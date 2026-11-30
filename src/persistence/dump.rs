//! DUMP/RESTORE payload codec, byte-compatible with Redis.
//!
//! ```text
//! [type byte][value body][RDB version: u16 LE][crc64: u64 LE]
//! ```
//!
//! The body uses the Redis RDB value encoding ([`super::rdb_value`]), so a
//! payload produced by `DUMP` here can be `RESTORE`d by Redis 7.2 (and the
//! reverse for Redis 2.x–7.2 payloads, RDB versions ≤ 11). The CRC-64 covers
//! everything before it, version included.
//!
//! Payloads produced by older rCache versions (private body encoding,
//! non-standard checksum — they can appear in rewritten AOF files) are still
//! accepted through [`super::rdb_legacy`].

use std::io;

use super::crc64::crc64;
use super::rdb_legacy;
use super::rdb_value::{self, RDB_VERSION, Reader};
use crate::storage::types::RedisObject;

/// Trailer size: 2-byte version + 8-byte CRC64.
const TRAILER_LEN: usize = 2 + 8;

/// Why a payload could not be restored, mapped to Redis's two RESTORE
/// errors.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PayloadError {
    /// "DUMP payload version or checksum are wrong".
    VersionOrChecksum,
    /// "Bad data format".
    BadData,
}

impl PayloadError {
    pub fn message(self) -> &'static str {
        match self {
            PayloadError::VersionOrChecksum => "ERR DUMP payload version or checksum are wrong",
            PayloadError::BadData => "ERR Bad data format",
        }
    }
}

/// Serialize a value into a DUMP payload (`createDumpPayload`).
pub fn serialize(value: &RedisObject) -> io::Result<Vec<u8>> {
    let mut buf = Vec::with_capacity(value.estimate_memory() / 2 + 16);
    rdb_value::Encoder::new().write_typed_object(&mut buf, value)?;
    // Plain values stay loadable by Redis 7.2 / Valkey 8 (RDB 11); a hash
    // with field TTLs or a path hash needs the Valkey version that
    // introduced its type.
    let version = match value {
        RedisObject::PathHash(_) => rdb_value::RDB_VERSION_PATH_HASH,
        _ if buf.first() == Some(&rdb_value::RDB_TYPE_HASH_2) => rdb_value::RDB_VERSION_HASH_2,
        _ => RDB_VERSION,
    };
    buf.extend_from_slice(&version.to_le_bytes());
    let crc = crc64(&buf);
    buf.extend_from_slice(&crc.to_le_bytes());
    Ok(buf)
}

/// Validate and deserialize a DUMP payload (`verifyDumpPayload` followed by
/// `rdbLoadObject`).
pub fn deserialize(payload: &[u8]) -> Result<RedisObject, PayloadError> {
    if payload.len() < TRAILER_LEN {
        return Err(PayloadError::VersionOrChecksum);
    }
    let crc_start = payload.len() - 8;
    let ver_start = crc_start - 2;
    let version = u16::from_le_bytes([payload[ver_start], payload[ver_start + 1]]);
    let mut stored = [0u8; 8];
    stored.copy_from_slice(&payload[crc_start..]);
    let stored = u64::from_le_bytes(stored);
    let body = &payload[..ver_start];

    if version_accepted(version) && crc64(&payload[..crc_start]) == stored {
        return decode_redis(body);
    }
    if rdb_legacy::legacy_crc64(&payload[..crc_start]) == stored
        && let Some(value) = decode_legacy(body)
    {
        return Ok(value);
    }
    Err(PayloadError::VersionOrChecksum)
}

/// Newest RDB version (Valkey 9.2) whose DUMP payloads RESTORE accepts.
const VALKEY_RDB_VERSION: u16 = 81;

/// Valkey's `rdbIsVersionAccepted` for DUMP payloads: with
/// `rdb-version-check strict` (the default) neither future versions nor the
/// range reserved for foreign (non-OSS Redis) formats are accepted.
fn version_accepted(version: u16) -> bool {
    if version < 1 {
        return false;
    }
    let relaxed = crate::runtime_config::get()
        .value("rdb-version-check")
        .is_some_and(|v| v == "relaxed");
    relaxed || (version <= VALKEY_RDB_VERSION.max(RDB_VERSION) && !(12..=79).contains(&version))
}

fn decode_redis(body: &[u8]) -> Result<RedisObject, PayloadError> {
    let Some(&rdbtype) = body.first() else {
        return Err(PayloadError::BadData);
    };
    let mut r = Reader::new(body, 1);
    match rdb_value::read_object(&mut r, rdbtype) {
        Ok(Some(value)) => Ok(value),
        _ => Err(PayloadError::BadData),
    }
}

fn decode_legacy(body: &[u8]) -> Option<RedisObject> {
    let (&t, _) = body.split_first()?;
    let (value, consumed) = rdb_legacy::read_value(body, 1, t).ok()?;
    (consumed == body.len()).then_some(value)
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;
    use std::collections::{HashMap, HashSet, VecDeque};

    fn roundtrip(value: RedisObject) -> RedisObject {
        let payload = serialize(&value).expect("serialize");
        deserialize(&payload).expect("deserialize")
    }

    #[test]
    fn roundtrip_string() {
        match roundtrip(RedisObject::String(Bytes::from("hello"))) {
            RedisObject::String(s) => assert_eq!(s, Bytes::from("hello")),
            _ => panic!("wrong type"),
        }
    }

    #[test]
    fn redis_string_payload_layout() {
        // DUMP of SET k hello in Redis 7.2.
        let payload = serialize(&RedisObject::String(Bytes::from("hello"))).unwrap();
        assert_eq!(&payload[..7], b"\x00\x05hello");
        assert_eq!(&payload[7..9], &[11, 0]);
    }

    #[test]
    fn roundtrip_collections() {
        let list: VecDeque<Bytes> = ["a", "b", "c"].iter().map(|s| Bytes::from(*s)).collect();
        match roundtrip(RedisObject::List(list.clone().into())) {
            RedisObject::List(l) => assert_eq!(l.into_items(), list),
            _ => panic!("wrong type"),
        }

        let set: HashSet<Bytes> = ["x", "y"].iter().map(|s| Bytes::from(*s)).collect();
        match roundtrip(RedisObject::Set(set.clone().into())) {
            RedisObject::Set(s) => assert_eq!(s.into_items(), set),
            _ => panic!("wrong type"),
        }

        let mut hash = HashMap::new();
        hash.insert(Bytes::from("f"), Bytes::from("v"));
        match roundtrip(RedisObject::Hash(hash.clone().into())) {
            RedisObject::Hash(h) => assert_eq!(h.into_items(), hash),
            _ => panic!("wrong type"),
        }
    }

    #[test]
    fn roundtrip_json() {
        let v = serde_json::json!({"a": [1, 2, {"b": null}]});
        match roundtrip(RedisObject::Json(v.clone())) {
            RedisObject::Json(j) => assert_eq!(j, v),
            _ => panic!("wrong type"),
        }
    }

    #[test]
    fn rejects_corrupted_payload() {
        let mut payload = serialize(&RedisObject::String(Bytes::from("hello"))).unwrap();
        payload[2] ^= 0xFF;
        assert_eq!(
            deserialize(&payload).unwrap_err(),
            PayloadError::VersionOrChecksum
        );
    }

    #[test]
    fn rejects_truncated_and_empty_payloads() {
        let payload = serialize(&RedisObject::String(Bytes::from("hello"))).unwrap();
        assert!(deserialize(&payload[..payload.len() - 1]).is_err());
        assert!(deserialize(&[]).is_err());
        assert!(deserialize(&[0u8; TRAILER_LEN]).is_err());
    }

    #[test]
    fn rejects_newer_version() {
        let mut payload = serialize(&RedisObject::String(Bytes::from("hi"))).unwrap();
        let ver_start = payload.len() - TRAILER_LEN;
        payload[ver_start..ver_start + 2].copy_from_slice(&12u16.to_le_bytes());
        let crc_start = payload.len() - 8;
        let crc = crc64(&payload[..crc_start]);
        payload[crc_start..].copy_from_slice(&crc.to_le_bytes());
        assert_eq!(
            deserialize(&payload).unwrap_err(),
            PayloadError::VersionOrChecksum
        );
    }

    #[test]
    fn bad_body_with_valid_checksum_is_bad_data() {
        let mut payload = vec![0u8, 0x05, b'a'];
        payload.extend_from_slice(&RDB_VERSION.to_le_bytes());
        let crc = crc64(&payload);
        payload.extend_from_slice(&crc.to_le_bytes());
        assert_eq!(deserialize(&payload).unwrap_err(), PayloadError::BadData);
    }

    fn path_hash() -> crate::storage::PathHashValue {
        let mut tree = crate::storage::PathHashValue::new();
        tree.set(&Bytes::from(""), Bytes::from("root"), Bytes::from("value"));
        tree.set(&Bytes::from("abc"), Bytes::from("f1"), Bytes::from("v1"));
        tree.set(&Bytes::from("abc"), Bytes::from("f2"), Bytes::from("v2"));
        tree
    }

    /// A DUMP body with a valid trailer of the given version.
    fn with_trailer(mut body: Vec<u8>, version: u16) -> Vec<u8> {
        body.extend_from_slice(&version.to_le_bytes());
        let crc = crc64(&body);
        body.extend_from_slice(&crc.to_le_bytes());
        body
    }

    #[test]
    fn path_hash_payload_matches_valkey() {
        // DUMP in Valkey 9.2.1 after PHSET t "" FIELDS 1 root value and
        // PHSET t abc FIELDS 2 f1 v1 f2 v2.
        let payload = serialize(&RedisObject::PathHash(path_hash())).unwrap();
        let body = b"\x17\x02\x00\x01\x04root\x05value\x03abc\x02\x02f1\x02v1\x02f2\x02v2";
        assert_eq!(&payload[..body.len()], body);
        assert_eq!(&payload[body.len()..body.len() + 2], &[81, 0]);
        match deserialize(&payload).unwrap() {
            RedisObject::PathHash(t) => {
                assert_eq!(t.path_count(), 2);
                assert_eq!(t.field_count(), 3);
                let paths: Vec<&[u8]> = t.iter().map(|(p, _)| p.as_ref()).collect();
                assert_eq!(paths, vec![&b""[..], b"abc"]);
                assert_eq!(&t.get(b"abc").unwrap()[&b"f2"[..]][..], b"v2");
            }
            _ => panic!("wrong type"),
        }
    }

    #[test]
    fn malformed_path_hash_is_bad_data() {
        let cases: [&[u8]; 4] = [
            // No paths: an empty key.
            b"\x17\x00",
            // A path with an empty payload.
            b"\x17\x01\x01p\x00",
            // Duplicate path.
            b"\x17\x02\x01a\x01\x01f\x01x\x01a\x01\x01f\x01y",
            // Duplicate field.
            b"\x17\x01\x01p\x02\x01a\x01x\x01a\x01y",
        ];
        for body in cases {
            let payload = with_trailer(body.to_vec(), 81);
            assert_eq!(deserialize(&payload).unwrap_err(), PayloadError::BadData);
        }
    }

    #[test]
    fn accepts_valkey_versions_only() {
        let body = b"\x00\x02hi".to_vec();
        for version in [11, 80, 81] {
            assert!(deserialize(&with_trailer(body.clone(), version)).is_ok());
        }
        for version in [12, 79, 82] {
            assert_eq!(
                deserialize(&with_trailer(body.clone(), version)).unwrap_err(),
                PayloadError::VersionOrChecksum
            );
        }
    }

    #[test]
    fn accepts_legacy_rcache_payload() {
        // String "hi" in the pre-0.13 rCache encoding: type 0, u32 LE len.
        let mut payload = vec![0u8, 2, 0, 0, 0, b'h', b'i'];
        payload.extend_from_slice(&11u16.to_le_bytes());
        let crc = rdb_legacy::legacy_crc64(&payload);
        payload.extend_from_slice(&crc.to_le_bytes());
        match deserialize(&payload).unwrap() {
            RedisObject::String(s) => assert_eq!(&s[..], b"hi"),
            _ => panic!("wrong type"),
        }
    }
}
