//! MIGRATE: transfer keys to another rCache instance.
//!
//! The command is handled at the connection layer because it performs network
//! I/O. The store lock is never held across that I/O: keys are dumped under the
//! lock, the lock is released while talking to the target, and successfully
//! transferred keys are deleted afterwards only if they were not modified in
//! the meantime (key-version check).

use std::time::Duration;

use bytes::{Bytes, BytesMut};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::time::timeout;

use crate::protocol::parser::ParseError;
use crate::protocol::{Parser, RespValue};

/// Default I/O timeout when the caller passes a non-positive timeout (Redis behavior).
const DEFAULT_TIMEOUT_MS: u64 = 1000;

/// Upper bound on buffered reply bytes from the target, to bound memory if a
/// misbehaving target streams garbage. Replies to RESTORE are tiny.
const MAX_REPLY_BUF: usize = 1024 * 1024;

/// Parsed `MIGRATE` arguments.
#[derive(Debug)]
pub struct MigrateRequest {
    pub host: String,
    pub port: u16,
    pub dest_db: u64,
    pub timeout: Duration,
    pub copy: bool,
    pub replace: bool,
    /// `(username, password)`; username is `None` for the legacy `AUTH password` form.
    pub auth: Option<(Option<Bytes>, Bytes)>,
    pub keys: Vec<Bytes>,
}

/// A key serialized under the store lock, ready to send.
pub struct DumpedKey {
    pub key: Bytes,
    pub payload: Bytes,
    /// Remaining TTL in ms; 0 means no expiry.
    pub ttl_ms: u64,
    /// Key version at dump time, used to avoid deleting a key that changed.
    pub version: Option<u64>,
}

/// Outcome of the network transfer.
pub struct TransferResult {
    /// Per-key success flags, parallel to the input slice.
    pub restored: Vec<bool>,
    /// First error encountered, already formatted as a client error message.
    pub error: Option<String>,
}

/// Parse `MIGRATE host port key|"" destination-db timeout [COPY] [REPLACE]
/// [AUTH password] [AUTH2 username password] [KEYS key [key ...]]`.
pub fn parse(args: &[Bytes]) -> Result<MigrateRequest, RespValue> {
    if args.len() < 6 {
        return Err(RespValue::wrong_arity("migrate"));
    }
    let not_int = || RespValue::error("ERR value is not an integer or out of range");

    let host = String::from_utf8_lossy(&args[1]).to_string();
    let port: u16 = std::str::from_utf8(&args[2])
        .ok()
        .and_then(|s| s.parse().ok())
        .ok_or_else(not_int)?;
    let dest_db: u64 = std::str::from_utf8(&args[4])
        .ok()
        .and_then(|s| s.parse().ok())
        .ok_or_else(not_int)?;
    let timeout_ms: i64 = std::str::from_utf8(&args[5])
        .ok()
        .and_then(|s| s.parse().ok())
        .ok_or_else(not_int)?;
    let timeout = Duration::from_millis(if timeout_ms <= 0 {
        DEFAULT_TIMEOUT_MS
    } else {
        timeout_ms as u64
    });

    let mut req = MigrateRequest {
        host,
        port,
        dest_db,
        timeout,
        copy: false,
        replace: false,
        auth: None,
        keys: Vec::new(),
    };

    let mut i = 6;
    while i < args.len() {
        let opt = String::from_utf8_lossy(&args[i]).to_ascii_uppercase();
        match opt.as_str() {
            "COPY" => req.copy = true,
            "REPLACE" => req.replace = true,
            "AUTH" if i + 1 < args.len() => {
                req.auth = Some((None, args[i + 1].clone()));
                i += 1;
            }
            "AUTH2" if i + 2 < args.len() => {
                req.auth = Some((Some(args[i + 1].clone()), args[i + 2].clone()));
                i += 2;
            }
            "KEYS" => {
                if !args[3].is_empty() {
                    return Err(RespValue::error(
                        "ERR When using MIGRATE KEYS option, the key argument must be set to the empty string",
                    ));
                }
                req.keys = args[i + 1..].to_vec();
                break;
            }
            _ => return Err(RespValue::error("ERR syntax error")),
        }
        i += 1;
    }

    if req.keys.is_empty() {
        if args[3].is_empty() {
            return Err(RespValue::error("ERR syntax error"));
        }
        req.keys.push(args[3].clone());
    }
    Ok(req)
}

/// Keys named by a `MIGRATE` command, for ACL key-pattern checks.
pub fn command_keys(args: &[Bytes]) -> Vec<&Bytes> {
    let keys_pos = args
        .iter()
        .skip(6)
        .position(|a| a.eq_ignore_ascii_case(b"KEYS"))
        .map(|p| p + 6);
    match keys_pos {
        Some(p) => args.iter().skip(p + 1).collect(),
        None => args.get(3).filter(|k| !k.is_empty()).into_iter().collect(),
    }
}

fn encode_command(buf: &mut BytesMut, parts: Vec<Bytes>) {
    RespValue::array(parts.into_iter().map(RespValue::bulk_string).collect()).write_to(buf);
}

/// Send the dumped keys to the target and collect per-key results.
pub async fn transfer(req: &MigrateRequest, items: &[DumpedKey]) -> TransferResult {
    let fail_all = |msg: &str| TransferResult {
        restored: vec![false; items.len()],
        error: Some(msg.to_string()),
    };

    let addr = format!("{}:{}", req.host, req.port);
    let mut stream = match timeout(req.timeout, TcpStream::connect(&addr)).await {
        Ok(Ok(s)) => s,
        _ => return fail_all("IOERR error or timeout connecting to the client"),
    };
    let _ = stream.set_nodelay(true);

    // Pipeline: [AUTH] SELECT RESTORE-ASKING...
    let mut out = BytesMut::new();
    let mut preamble = 0usize;
    if let Some((user, pass)) = &req.auth {
        let mut parts = vec![Bytes::from_static(b"AUTH")];
        if let Some(u) = user {
            parts.push(u.clone());
        }
        parts.push(pass.clone());
        encode_command(&mut out, parts);
        preamble += 1;
    }
    encode_command(
        &mut out,
        vec![
            Bytes::from_static(b"SELECT"),
            Bytes::from(req.dest_db.to_string()),
        ],
    );
    preamble += 1;
    for item in items {
        let mut parts = vec![
            Bytes::from_static(b"RESTORE-ASKING"),
            item.key.clone(),
            Bytes::from(item.ttl_ms.to_string()),
            item.payload.clone(),
        ];
        if req.replace {
            parts.push(Bytes::from_static(b"REPLACE"));
        }
        encode_command(&mut out, parts);
    }

    match timeout(req.timeout, stream.write_all(&out)).await {
        Ok(Ok(())) => {}
        _ => return fail_all("IOERR error or timeout writing to target instance"),
    }

    let mut buf = BytesMut::with_capacity(256);
    let mut restored = Vec::with_capacity(items.len());
    let mut error = None;
    for idx in 0..preamble + items.len() {
        let reply = match read_reply(&mut stream, &mut buf, req.timeout).await {
            Some(r) => r,
            None => {
                restored.resize(items.len(), false);
                return TransferResult {
                    restored,
                    error: Some("IOERR error or timeout reading to target instance".into()),
                };
            }
        };
        let err = match reply {
            RespValue::Error(e) => Some(e),
            _ => None,
        };
        if idx < preamble {
            if let Some(e) = err {
                return fail_all(&format!("ERR Target instance replied with error: {}", e));
            }
            continue;
        }
        if let Some(e) = &err
            && error.is_none()
        {
            error = Some(format!("ERR Target instance replied with error: {}", e));
        }
        restored.push(err.is_none());
    }
    TransferResult { restored, error }
}

async fn read_reply(
    stream: &mut TcpStream,
    buf: &mut BytesMut,
    io_timeout: Duration,
) -> Option<RespValue> {
    loop {
        match Parser::parse(buf) {
            Ok((value, consumed)) => {
                let _ = buf.split_to(consumed);
                return Some(value);
            }
            Err(ParseError::Incomplete) => {}
            Err(ParseError::Invalid(e)) => {
                tracing::debug!("MIGRATE: malformed reply from target: {}", e);
                return None;
            }
        }
        if buf.len() >= MAX_REPLY_BUF {
            return None;
        }
        match timeout(io_timeout, stream.read_buf(buf)).await {
            Ok(Ok(n)) if n > 0 => {}
            _ => return None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(parts: &[&str]) -> Vec<Bytes> {
        parts.iter().map(|s| Bytes::from(s.to_string())).collect()
    }

    #[test]
    fn parse_single_key() {
        let req = parse(&args(&[
            "MIGRATE", "h", "7000", "k", "2", "500", "COPY", "REPLACE",
        ]))
        .unwrap();
        assert_eq!(req.port, 7000);
        assert_eq!(req.dest_db, 2);
        assert_eq!(req.timeout, Duration::from_millis(500));
        assert!(req.copy && req.replace);
        assert_eq!(req.keys, vec![Bytes::from("k")]);
    }

    #[test]
    fn parse_keys_and_auth2() {
        let req = parse(&args(&[
            "MIGRATE", "h", "1", "", "0", "0", "AUTH2", "u", "p", "KEYS", "a", "b",
        ]))
        .unwrap();
        assert_eq!(req.timeout, Duration::from_millis(DEFAULT_TIMEOUT_MS));
        assert_eq!(req.auth, Some((Some(Bytes::from("u")), Bytes::from("p"))));
        assert_eq!(req.keys, vec![Bytes::from("a"), Bytes::from("b")]);
    }

    #[test]
    fn parse_rejects_bad_input() {
        assert!(parse(&args(&["MIGRATE", "h", "1", "k", "0"])).is_err());
        assert!(parse(&args(&["MIGRATE", "h", "x", "k", "0", "0"])).is_err());
        assert!(parse(&args(&["MIGRATE", "h", "1", "k", "0", "0", "KEYS", "a"])).is_err());
        assert!(parse(&args(&["MIGRATE", "h", "1", "", "0", "0"])).is_err());
        assert!(parse(&args(&["MIGRATE", "h", "1", "k", "0", "0", "BOGUS"])).is_err());
    }

    #[test]
    fn acl_keys() {
        let a = args(&["MIGRATE", "h", "1", "k", "0", "0"]);
        assert_eq!(command_keys(&a), vec![&Bytes::from("k")]);
        let a = args(&["MIGRATE", "h", "1", "", "0", "0", "COPY", "KEYS", "x", "y"]);
        assert_eq!(command_keys(&a), vec![&Bytes::from("x"), &Bytes::from("y")]);
    }
}
