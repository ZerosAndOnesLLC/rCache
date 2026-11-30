//! DUMP/RESTORE payload codec.
//!
//! Layout mirrors Redis's framing so payloads are self-validating:
//!
//! ```text
//! [type byte][value body][version: u16 LE][crc64: u64 LE]
//! ```
//!
//! The value body uses rCache's RDB value encoding (see `rdb::write_value`),
//! so payloads are portable between rCache instances but not to/from Redis.

use std::io;

use crate::persistence::rdb;
use crate::storage::types::RedisObject;

/// Payload format version. Bump when the value encoding changes incompatibly.
const DUMP_VERSION: u16 = 11;

/// Trailer size: 2-byte version + 8-byte CRC64.
const TRAILER_LEN: usize = 2 + 8;

/// Serialize a value into a DUMP payload.
pub fn serialize(value: &RedisObject) -> io::Result<Vec<u8>> {
    let mut buf = Vec::with_capacity(value.estimate_memory() + 1 + TRAILER_LEN);
    buf.push(rdb::type_byte(value));
    rdb::write_value(&mut buf, value)?;
    buf.extend_from_slice(&DUMP_VERSION.to_le_bytes());
    let crc = rdb::crc64_compute(&buf);
    buf.extend_from_slice(&crc.to_le_bytes());
    Ok(buf)
}

/// Validate and deserialize a DUMP payload.
///
/// Returns `None` for any malformed, truncated, wrong-version, or
/// checksum-mismatched payload.
pub fn deserialize(payload: &[u8]) -> Option<RedisObject> {
    if payload.len() < 1 + TRAILER_LEN {
        return None;
    }
    let crc_start = payload.len() - 8;
    let stored_crc = u64::from_le_bytes(payload[crc_start..].try_into().ok()?);
    if rdb::crc64_compute(&payload[..crc_start]) != stored_crc {
        return None;
    }
    let ver_start = crc_start - 2;
    let version = u16::from_le_bytes(payload[ver_start..crc_start].try_into().ok()?);
    if version != DUMP_VERSION {
        return None;
    }

    let body = &payload[..ver_start];
    let (value, consumed) = rdb::read_value(body, 1, body[0]).ok()?;
    // Reject trailing garbage between the value body and the trailer.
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
        assert!(deserialize(&payload).is_none());
    }

    #[test]
    fn rejects_truncated_and_empty_payloads() {
        let payload = serialize(&RedisObject::String(Bytes::from("hello"))).unwrap();
        assert!(deserialize(&payload[..payload.len() - 1]).is_none());
        assert!(deserialize(&[]).is_none());
        assert!(deserialize(&[0u8; TRAILER_LEN]).is_none());
    }

    #[test]
    fn rejects_wrong_version() {
        let mut payload = serialize(&RedisObject::String(Bytes::from("hi"))).unwrap();
        let ver_start = payload.len() - TRAILER_LEN;
        payload[ver_start..ver_start + 2].copy_from_slice(&99u16.to_le_bytes());
        let crc_start = payload.len() - 8;
        let crc = rdb::crc64_compute(&payload[..crc_start]);
        payload[crc_start..].copy_from_slice(&crc.to_le_bytes());
        assert!(deserialize(&payload).is_none());
    }
}
