//! Conversions between Unix-epoch milliseconds (the unit Redis uses for every
//! expiry) and `Instant` deadlines (what the keyspace stores).
//!
//! All conversions go through one anchor pair captured on first use, so a
//! round trip is exact: `EXPIREAT k t` followed by `EXPIRETIME k` returns `t`.

use std::sync::LazyLock;
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

static ANCHOR: LazyLock<(Instant, i64)> = LazyLock::new(|| {
    let unix_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64;
    (Instant::now(), unix_ms)
});

/// Current time in Unix milliseconds, consistent with the other conversions.
pub fn now_unix_ms() -> i64 {
    instant_to_unix_ms(Instant::now())
}

/// Convert a deadline to Unix milliseconds.
pub fn instant_to_unix_ms(at: Instant) -> i64 {
    let (anchor, anchor_ms) = *ANCHOR;
    if at >= anchor {
        anchor_ms.saturating_add((at - anchor).as_millis().min(i64::MAX as u128) as i64)
    } else {
        anchor_ms.saturating_sub((anchor - at).as_millis().min(i64::MAX as u128) as i64)
    }
}

/// Convert Unix milliseconds to a deadline. Times before the monotonic clock's
/// origin (far in the past) saturate to the earliest representable instant,
/// which is already expired.
pub fn unix_ms_to_instant(ms: i64) -> Instant {
    let (anchor, anchor_ms) = *ANCHOR;
    if ms >= anchor_ms {
        let delta = Duration::from_millis((ms - anchor_ms) as u64);
        anchor
            .checked_add(delta)
            // Beyond the monotonic clock's range: effectively never expires.
            .unwrap_or_else(|| anchor + Duration::from_secs(u32::MAX as u64 * 1000))
    } else {
        let delta = Duration::from_millis(anchor_ms.abs_diff(ms));
        // The anchor itself is in the past, so it is a valid "already expired".
        anchor.checked_sub(delta).unwrap_or(anchor)
    }
}

/// Redis rounds remaining seconds to the nearest second.
pub fn ms_to_rounded_secs(ms: i64) -> i64 {
    (ms + 500) / 1000
}

/// Cached Unix-ms clock for LRU access times (like Redis' `server.lruclock`):
/// refreshed by the periodic expiry cycle, so touching a key on every read
/// costs an atomic load instead of a clock call.
static LRU_CLOCK_MS: AtomicI64 = AtomicI64::new(0);

/// The cached LRU clock (initialised on first use).
pub fn lru_clock_ms() -> i64 {
    match LRU_CLOCK_MS.load(Ordering::Relaxed) {
        0 => refresh_lru_clock(),
        ms => ms,
    }
}

/// Refresh the cached LRU clock; returns the new value.
pub fn refresh_lru_clock() -> i64 {
    let now = now_unix_ms();
    LRU_CLOCK_MS.store(now, Ordering::Relaxed);
    now
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trip_is_exact() {
        for ms in [
            now_unix_ms() + 1,
            now_unix_ms() + 123_456,
            now_unix_ms() + 86_400_000,
            9_223_372_036_854_770_000,
        ] {
            assert_eq!(instant_to_unix_ms(unix_ms_to_instant(ms)), ms);
        }
    }

    #[test]
    fn past_times_are_expired() {
        assert!(unix_ms_to_instant(now_unix_ms() - 10_000) <= Instant::now());
        assert!(unix_ms_to_instant(i64::MIN / 2) <= Instant::now());
    }

    #[test]
    fn rounding() {
        assert_eq!(ms_to_rounded_secs(4_499), 4);
        assert_eq!(ms_to_rounded_secs(4_500), 5);
    }
}
