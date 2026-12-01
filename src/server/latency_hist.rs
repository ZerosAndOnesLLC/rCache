//! Per-command latency histograms for INFO latencystats.
//!
//! Log-linear buckets (8 per power of two, ~12% resolution) over
//! microseconds; recording is a couple of integer operations, and the
//! bucket array is only allocated for commands that are called.

/// Linear buckets below this, then 8 sub-buckets per power of two.
const LINEAR: u64 = 8;
const SUB_BITS: u32 = 3;
/// Enough buckets for any u64 value.
const BUCKETS: usize = LINEAR as usize + (64 - SUB_BITS as usize) * 8;

#[derive(Debug, Clone, Default)]
pub struct Histogram {
    counts: Vec<u64>,
    total: u64,
}

fn bucket(us: u64) -> usize {
    if us < LINEAR {
        return us as usize;
    }
    let exp = 63 - us.leading_zeros(); // >= SUB_BITS
    let sub = (us >> (exp - SUB_BITS)) & (LINEAR - 1);
    LINEAR as usize + (exp - SUB_BITS) as usize * LINEAR as usize + sub as usize
}

/// Largest value that falls in bucket `i`.
fn bucket_max(i: usize) -> u64 {
    if i < LINEAR as usize {
        return i as u64;
    }
    let j = i - LINEAR as usize;
    let exp = (j / LINEAR as usize) as u32 + SUB_BITS;
    let sub = (j % LINEAR as usize) as u64;
    let base = (LINEAR + sub) << (exp - SUB_BITS);
    base + (1u64 << (exp - SUB_BITS)) - 1
}

impl Histogram {
    pub fn record(&mut self, us: u64) {
        if self.counts.is_empty() {
            self.counts = vec![0; BUCKETS];
        }
        self.counts[bucket(us)] += 1;
        self.total += 1;
    }

    pub fn is_empty(&self) -> bool {
        self.total == 0
    }

    /// Add another histogram's samples.
    pub fn merge(&mut self, other: &Histogram) {
        if other.counts.is_empty() {
            return;
        }
        if self.counts.is_empty() {
            self.counts = vec![0; BUCKETS];
        }
        for (a, b) in self.counts.iter_mut().zip(&other.counts) {
            *a += b;
        }
        self.total += other.total;
    }

    /// The value at percentile `p` (0-100), in microseconds.
    pub fn percentile(&self, p: f64) -> f64 {
        if self.total == 0 {
            return 0.0;
        }
        let rank = ((p / 100.0) * self.total as f64).ceil().max(1.0) as u64;
        let mut seen = 0;
        for (i, c) in self.counts.iter().enumerate() {
            seen += c;
            if seen >= rank {
                return bucket_max(i) as f64;
            }
        }
        bucket_max(BUCKETS - 1) as f64
    }
}

impl super::LatencyStats {
    /// Add another shard's statistics for the same command.
    pub fn merge(&mut self, other: &Self) {
        self.count += other.count;
        self.total_us += other.total_us;
        self.failed += other.failed;
        self.rejected += other.rejected;
        if other.min_us != 0 && (self.min_us == 0 || other.min_us < self.min_us) {
            self.min_us = other.min_us;
        }
        self.max_us = self.max_us.max(other.max_us);
        self.histogram.merge(&other.histogram);
    }

    /// Count a call that ran for `us` microseconds.
    pub fn record_call(&mut self, us: u64, failed: bool, histogram: bool) {
        self.count += 1;
        self.total_us += us;
        if failed {
            self.failed += 1;
        }
        if self.min_us == 0 || us < self.min_us {
            self.min_us = us;
        }
        self.max_us = self.max_us.max(us);
        if histogram {
            self.histogram.record(us);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn buckets_and_percentiles() {
        for v in [0u64, 1, 7, 8, 9, 15, 16, 100, 1000, 123_456, u64::MAX / 2] {
            let b = bucket(v);
            assert!(bucket_max(b) >= v, "{v}");
            assert!(b == 0 || bucket_max(b - 1) < v, "{v}");
        }
        let mut h = Histogram::default();
        for v in 1..=100 {
            h.record(v);
        }
        assert!(h.percentile(50.0) >= 50.0 && h.percentile(50.0) < 57.0);
        assert!(h.percentile(100.0) >= 100.0);
        assert_eq!(h.percentile(0.0), 1.0);
    }
}
