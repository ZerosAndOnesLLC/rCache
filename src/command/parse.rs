//! Lightweight argument parsers shared across command handlers.
//!
//! Replaces the common `String::from_utf8_lossy(&bytes).parse()` chain — which
//! allocates a Cow + an owned String per call and silently accepts malformed
//! UTF-8 — with strict `std::str::from_utf8` followed by `.parse()`. Errors are
//! surfaced as `None` so callers can attach a command-specific RESP error.

use bytes::Bytes;

#[inline]
pub fn int(b: &Bytes) -> Option<i64> {
    std::str::from_utf8(b).ok()?.parse().ok()
}

#[inline]
pub fn u64_(b: &Bytes) -> Option<u64> {
    std::str::from_utf8(b).ok()?.parse().ok()
}

#[inline]
pub fn usize_(b: &Bytes) -> Option<usize> {
    std::str::from_utf8(b).ok()?.parse().ok()
}

#[inline]
pub fn float(b: &Bytes) -> Option<f64> {
    std::str::from_utf8(b).ok()?.parse().ok()
}

/// Parse an expiry argument the way Redis's `getExpireMillisecondsOrReply`
/// does and return an absolute Unix time in milliseconds.
///
/// * `seconds`: the value is in seconds (EX/EXAT) rather than ms (PX/PXAT)
/// * `relative`: the value is relative to now (EX/PX) rather than absolute
///
/// Non-integers fail with "value is not an integer"; zero, negative or
/// overflowing values fail with "invalid expire time in '<cmd>' command".
/// Absolute times in the past are accepted (the caller expires the key).
pub fn expire_at_ms(
    arg: &Bytes,
    seconds: bool,
    relative: bool,
    cmd: &str,
) -> Result<i64, crate::protocol::RespValue> {
    use crate::protocol::RespValue;
    let invalid = || RespValue::error(format!("ERR invalid expire time in '{}' command", cmd));
    let mut ms =
        int(arg).ok_or_else(|| RespValue::error("ERR value is not an integer or out of range"))?;
    if ms <= 0 || (seconds && ms > i64::MAX / 1000) {
        return Err(invalid());
    }
    if seconds {
        ms *= 1000;
    }
    if relative {
        let now = crate::storage::clock::now_unix_ms();
        if ms > i64::MAX - now {
            return Err(invalid());
        }
        ms += now;
    }
    Ok(ms)
}

/// Parse a `numkeys` argument at `args[idx]` and return the key slice bounds
/// (`idx + 1 .. idx + 1 + numkeys`), with Redis's error messages.
pub fn numkeys(
    args: &[Bytes],
    idx: usize,
) -> Result<std::ops::Range<usize>, crate::protocol::RespValue> {
    use crate::protocol::RespValue;
    let n = match args.get(idx).and_then(int) {
        Some(n) if n > 0 => n as usize,
        _ => return Err(RespValue::error("ERR numkeys should be greater than 0")),
    };
    let first = idx + 1;
    if n > args.len().saturating_sub(first) {
        return Err(RespValue::error(
            "ERR Number of keys can't be greater than number of args",
        ));
    }
    Ok(first..first + n)
}
