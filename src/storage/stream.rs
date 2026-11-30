//! Stream storage operations modelled on Redis's `t_stream.c`.
//!
//! Redis stores a stream as a radix tree of listpack nodes. Whole-node
//! behaviour is observable (approximate `MAXLEN ~`/`MINID ~` trimming only
//! drops whole nodes, `LIMIT` counts node entries, `XINFO STREAM` reports
//! the node count), so alongside the live entries we keep a model of the
//! nodes: which entries each node holds, its live/deleted counters and its
//! listpack size in bytes, computed with the same encoding rules Redis uses.

use bytes::Bytes;

use super::types::{StreamData, StreamId, StreamNode};

/// `STREAM_LISTPACK_MAX_SIZE`
const STREAM_LISTPACK_MAX_SIZE: usize = 1 << 30;
/// Listpack header (total bytes + element count) plus the end byte.
const LP_OVERHEAD: usize = 6 + 1;

const FLAG_SAMEFIELDS: i64 = 2;

/// Error from [`StreamData::append`].
#[derive(Debug, PartialEq, Eq)]
pub enum AppendError {
    /// The ID is not greater than the stream top item (`EDOM`).
    IdTooSmall,
    /// The fields/values are too large for a listpack (`ERANGE`).
    TooLarge,
}

/// How to trim a stream (`streamAddTrimArgs`).
#[derive(Debug, Clone)]
pub enum TrimStrategy {
    MaxLen(u64),
    MinId(StreamId),
}

#[derive(Debug, Clone)]
pub struct TrimArgs {
    pub strategy: TrimStrategy,
    /// Only remove whole nodes.
    pub approx: bool,
    /// Maximum number of entries to remove (0 = unlimited).
    pub limit: u64,
}

impl StreamId {
    /// `streamIncrID`: the successor ID, or `None` after the maximum ID.
    pub fn incr(&self) -> Option<StreamId> {
        if self.seq == u64::MAX {
            if self.ms == u64::MAX {
                None
            } else {
                Some(StreamId {
                    ms: self.ms + 1,
                    seq: 0,
                })
            }
        } else {
            Some(StreamId {
                ms: self.ms,
                seq: self.seq + 1,
            })
        }
    }

    /// `streamDecrID`: the predecessor ID, or `None` before 0-0.
    pub fn decr(&self) -> Option<StreamId> {
        if self.seq == 0 {
            if self.ms == 0 {
                None
            } else {
                Some(StreamId {
                    ms: self.ms - 1,
                    seq: u64::MAX,
                })
            }
        } else {
            Some(StreamId {
                ms: self.ms,
                seq: self.seq - 1,
            })
        }
    }

    pub fn is_zero(&self) -> bool {
        self.ms == 0 && self.seq == 0
    }
}

// --- listpack size model -------------------------------------------------

fn lp_backlen_size(len: usize) -> usize {
    if len <= 127 {
        1
    } else if len < 16383 {
        2
    } else if len < 2097151 {
        3
    } else if len < 268435455 {
        4
    } else {
        5
    }
}

fn lp_int_encoded(v: i64) -> usize {
    if (0..=127).contains(&v) {
        1
    } else if (-4096..=4095).contains(&v) {
        2
    } else if (-32768..=32767).contains(&v) {
        3
    } else if (-8388608..=8388607).contains(&v) {
        4
    } else if (-2147483648..=2147483647).contains(&v) {
        5
    } else {
        9
    }
}

fn lp_int_size(v: i64) -> usize {
    let enc = lp_int_encoded(v);
    enc + lp_backlen_size(enc)
}

fn lp_str_size(s: &[u8]) -> usize {
    // Listpack stores strings that look like canonical integers as integers.
    if !s.is_empty()
        && s.len() < 21
        && let Ok(text) = std::str::from_utf8(s)
        && let Ok(v) = text.parse::<i64>()
        && v.to_string() == text
    {
        return lp_int_size(v);
    }
    let enc = if s.len() < 64 {
        1 + s.len()
    } else if s.len() < 4096 {
        2 + s.len()
    } else {
        5 + s.len()
    };
    enc + lp_backlen_size(enc)
}

impl StreamNode {
    /// Total listpack bytes of this node (`lpBytes`).
    fn lp_bytes(&self) -> usize {
        LP_OVERHEAD
            + lp_int_size(self.live as i64)
            + lp_int_size(self.deleted as i64)
            + lp_int_size(self.master_fields.len() as i64)
            + self
                .master_fields
                .iter()
                .map(|f| lp_str_size(f))
                .sum::<usize>()
            + lp_int_size(0)
            + self.entries_bytes
    }
}

fn node_limits() -> (usize, u64) {
    let cfg = crate::runtime_config::get();
    let mut max_bytes = cfg.int("stream-node-max-bytes").max(0) as usize;
    if max_bytes == 0 || max_bytes > STREAM_LISTPACK_MAX_SIZE {
        max_bytes = STREAM_LISTPACK_MAX_SIZE;
    }
    (max_bytes, cfg.int("stream-node-max-entries").max(0) as u64)
}

impl StreamData {
    /// `streamNextID`
    pub fn next_auto_id(&self, now_ms: u64) -> Option<StreamId> {
        if now_ms > self.last_id.ms {
            Some(StreamId { ms: now_ms, seq: 0 })
        } else {
            self.last_id.incr()
        }
    }

    /// Key of the node holding `id`.
    fn node_key_of(&self, id: &StreamId) -> Option<StreamId> {
        self.nodes.range(..=id).next_back().map(|(k, _)| k.clone())
    }

    /// `streamAppendItem`: add an entry with an already-resolved ID.
    pub fn append(
        &mut self,
        id: StreamId,
        fields: Vec<(Bytes, Bytes)>,
    ) -> Result<StreamId, AppendError> {
        if id <= self.last_id {
            return Err(AppendError::IdTooSmall);
        }
        let totelelen: usize = fields.iter().map(|(f, v)| f.len() + v.len()).sum();
        if totelelen > STREAM_LISTPACK_MAX_SIZE {
            return Err(AppendError::TooLarge);
        }
        self.push_entry(id.clone(), fields, totelelen);
        self.entries_added += 1;
        self.last_id = id.clone();
        if self.entries.len() == 1 {
            self.first_id = id.clone();
        }
        Ok(id)
    }

    /// Append an entry loaded from persistence (no counters touched other
    /// than the node model and `first_id`).
    pub fn load_entry(&mut self, id: StreamId, fields: Vec<(Bytes, Bytes)>) {
        let totelelen: usize = fields.iter().map(|(f, v)| f.len() + v.len()).sum();
        self.push_entry(id, fields, totelelen);
        if let Some(first) = self.entries.keys().next() {
            self.first_id = first.clone();
        }
    }

    fn push_entry(&mut self, id: StreamId, fields: Vec<(Bytes, Bytes)>, totelelen: usize) {
        let (max_bytes, max_entries) = node_limits();
        let tail = self.nodes.iter_mut().next_back();
        let (master_key, same_fields) = match tail {
            Some((key, node))
                if node.lp_bytes() + totelelen < max_bytes
                    && (max_entries == 0 || node.live + node.deleted < max_entries) =>
            {
                let same = node.master_fields.len() == fields.len()
                    && node
                        .master_fields
                        .iter()
                        .zip(fields.iter())
                        .all(|(m, (f, _))| m == f);
                (key.clone(), same)
            }
            _ => {
                self.nodes.insert(
                    id.clone(),
                    StreamNode {
                        master_fields: fields.iter().map(|(f, _)| f.clone()).collect(),
                        live: 0,
                        deleted: 0,
                        entries_bytes: 0,
                        last_id: id.clone(),
                    },
                );
                (id.clone(), true)
            }
        };

        let numfields = fields.len() as i64;
        let mut bytes = lp_int_size(if same_fields { FLAG_SAMEFIELDS } else { 0 })
            + lp_int_size(id.ms.wrapping_sub(master_key.ms) as i64)
            + lp_int_size(id.seq.wrapping_sub(master_key.seq) as i64);
        if !same_fields {
            bytes += lp_int_size(numfields);
        }
        for (f, v) in &fields {
            if !same_fields {
                bytes += lp_str_size(f);
            }
            bytes += lp_str_size(v);
        }
        let lp_count = numfields + 3 + if same_fields { 0 } else { numfields + 1 };
        bytes += lp_int_size(lp_count);

        if let Some(node) = self.nodes.get_mut(&master_key) {
            node.live += 1;
            node.entries_bytes += bytes;
            node.last_id = id.clone();
        }
        self.entries.insert(id, fields);
    }

    /// `streamDeleteItem`: remove a live entry. Returns false if missing.
    pub fn delete_entry(&mut self, id: &StreamId) -> bool {
        if self.entries.remove(id).is_none() {
            return false;
        }
        if let Some(key) = self.node_key_of(id) {
            let remove = match self.nodes.get_mut(&key) {
                Some(node) if node.live <= 1 => true,
                Some(node) => {
                    node.live -= 1;
                    node.deleted += 1;
                    false
                }
                None => false,
            };
            if remove {
                self.nodes.remove(&key);
            }
        }
        true
    }

    /// `streamTrim`: returns the number of entries removed.
    pub fn trim(&mut self, args: &TrimArgs) -> u64 {
        let mut deleted: u64 = 0;
        let keys: Vec<StreamId> = self.nodes.keys().cloned().collect();
        for (idx, key) in keys.iter().enumerate() {
            if let TrimStrategy::MaxLen(maxlen) = args.strategy
                && self.entries.len() as u64 <= maxlen
            {
                break;
            }
            let Some(node) = self.nodes.get(key) else {
                continue;
            };
            let entries = node.live;
            if args.limit != 0 && deleted + entries > args.limit {
                break;
            }
            let remove_node = match &args.strategy {
                TrimStrategy::MaxLen(maxlen) => self.entries.len() as u64 - entries >= *maxlen,
                TrimStrategy::MinId(minid) => node.last_id < *minid,
            };
            let next_key = keys.get(idx + 1).cloned();
            let node_ids: Vec<StreamId> = match &next_key {
                Some(next) => self
                    .entries
                    .range(key.clone()..next.clone())
                    .map(|(k, _)| k.clone())
                    .collect(),
                None => self
                    .entries
                    .range(key.clone()..)
                    .map(|(k, _)| k.clone())
                    .collect(),
            };

            if remove_node {
                for id in &node_ids {
                    self.entries.remove(id);
                }
                self.nodes.remove(key);
                deleted += entries;
                continue;
            }
            if args.approx {
                break;
            }

            // Trim entries from within this node, marking them deleted.
            let mut deleted_from_node = 0;
            for id in &node_ids {
                let stop = match &args.strategy {
                    TrimStrategy::MaxLen(maxlen) => self.entries.len() as u64 <= *maxlen,
                    TrimStrategy::MinId(minid) => id >= minid,
                };
                if stop {
                    break;
                }
                self.entries.remove(id);
                deleted_from_node += 1;
            }
            if let Some(node) = self.nodes.get_mut(key) {
                node.live -= deleted_from_node;
                node.deleted += deleted_from_node;
            }
            deleted += deleted_from_node;
            break;
        }

        if self.entries.is_empty() {
            self.first_id = StreamId::zero();
        } else if deleted > 0
            && let Some(first) = self.entries.keys().next()
        {
            self.first_id = first.clone();
        }
        deleted
    }

    /// `streamRangeHasTombstones`
    pub fn range_has_tombstones(&self, start: Option<&StreamId>, end: Option<&StreamId>) -> bool {
        if self.entries.is_empty() || self.max_deleted_entry_id.is_zero() {
            return false;
        }
        let start = start.cloned().unwrap_or_else(StreamId::zero);
        let end = end.cloned().unwrap_or_else(StreamId::max);
        start <= self.max_deleted_entry_id && self.max_deleted_entry_id <= end
    }

    /// `streamEstimateDistanceFromFirstEverEntry`: the logical read counter
    /// of `id`, or `None` when it cannot be known.
    pub fn estimate_distance_from_first_ever_entry(&self, id: &StreamId) -> Option<u64> {
        if self.entries_added == 0 {
            return Some(0);
        }
        if self.entries.is_empty() && *id <= self.last_id {
            return Some(self.entries_added);
        }
        if !id.is_zero() && *id < self.max_deleted_entry_id {
            return None;
        }
        match id.cmp(&self.last_id) {
            std::cmp::Ordering::Equal => return Some(self.entries_added),
            std::cmp::Ordering::Greater => return None,
            std::cmp::Ordering::Less => {}
        }
        if self.max_deleted_entry_id.is_zero() || self.max_deleted_entry_id < self.first_id {
            let len = self.entries.len() as u64;
            match id.cmp(&self.first_id) {
                std::cmp::Ordering::Less => return Some(self.entries_added - len),
                std::cmp::Ordering::Equal => return Some(self.entries_added - len + 1),
                std::cmp::Ordering::Greater => {}
            }
        }
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn id(ms: u64, seq: u64) -> StreamId {
        StreamId { ms, seq }
    }

    fn fields(f: &str, v: &str) -> Vec<(Bytes, Bytes)> {
        vec![(Bytes::from(f.to_string()), Bytes::from(v.to_string()))]
    }

    #[test]
    fn listpack_sizes_follow_redis_encoding() {
        assert_eq!(lp_int_size(5), 2);
        assert_eq!(lp_int_size(200), 3);
        assert_eq!(lp_str_size(b"123"), lp_int_size(123));
        assert_eq!(lp_str_size(b"0123"), 6);
        assert_eq!(lp_str_size(b"abc"), 5);
    }

    #[test]
    fn delete_last_live_entry_removes_node() {
        let mut s = StreamData::new();
        s.append(id(1, 0), fields("a", "1")).unwrap();
        s.append(id(2, 0), fields("a", "2")).unwrap();
        assert_eq!(s.nodes.len(), 1);
        assert!(s.delete_entry(&id(1, 0)));
        assert_eq!(s.nodes.len(), 1);
        assert!(s.delete_entry(&id(2, 0)));
        assert!(s.nodes.is_empty());
    }

    #[test]
    fn ids_must_increase() {
        let mut s = StreamData::new();
        s.append(id(5, 0), fields("a", "1")).unwrap();
        assert_eq!(
            s.append(id(5, 0), fields("a", "1")),
            Err(AppendError::IdTooSmall)
        );
    }
}
