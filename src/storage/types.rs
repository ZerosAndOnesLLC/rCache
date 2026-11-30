use bytes::Bytes;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::fmt;

/// Internal Redis data types.
#[derive(Debug, Clone)]
pub enum RedisObject {
    String(Bytes),
    List(VecDeque<Bytes>),
    Set(HashSet<Bytes>),
    Hash(HashMap<Bytes, Bytes>),
    SortedSet(SortedSetData),
    Stream(StreamData),
    Json(serde_json::Value),
}

impl RedisObject {
    pub fn type_name(&self) -> &'static str {
        match self {
            RedisObject::String(_) => "string",
            RedisObject::List(_) => "list",
            RedisObject::Set(_) => "set",
            RedisObject::Hash(_) => "hash",
            RedisObject::SortedSet(_) => "zset",
            RedisObject::Stream(_) => "stream",
            RedisObject::Json(_) => "json",
        }
    }

    pub fn encoding_name(&self) -> &'static str {
        match self {
            RedisObject::String(b) => {
                if std::str::from_utf8(b)
                    .ok()
                    .and_then(|s| s.parse::<i64>().ok())
                    .is_some()
                {
                    "int"
                } else if b.len() <= 44 {
                    "embstr"
                } else {
                    "raw"
                }
            }
            RedisObject::List(l) => {
                if l.len() <= 128 {
                    "listpack"
                } else {
                    "quicklist"
                }
            }
            RedisObject::Set(s) => {
                let all_ints = s.iter().all(|v| {
                    std::str::from_utf8(v)
                        .ok()
                        .and_then(|s| s.parse::<i64>().ok())
                        .is_some()
                });
                if all_ints && s.len() <= 512 {
                    "intset"
                } else if s.len() <= 128 {
                    "listpack"
                } else {
                    "hashtable"
                }
            }
            RedisObject::Hash(h) => {
                if h.len() <= 128 {
                    "listpack"
                } else {
                    "hashtable"
                }
            }
            RedisObject::SortedSet(z) => {
                if z.members.len() <= 128 {
                    "listpack"
                } else {
                    "skiplist"
                }
            }
            RedisObject::Stream(_) => "stream",
            RedisObject::Json(_) => "json",
        }
    }
}

impl RedisObject {
    /// Estimate the memory usage of this value in bytes.
    pub fn estimate_memory(&self) -> usize {
        match self {
            RedisObject::String(b) => b.len() + 32,
            RedisObject::List(l) => {
                let items: usize = l.iter().map(|v| v.len() + 24).sum();
                items + 64
            }
            RedisObject::Set(s) => {
                let items: usize = s.iter().map(|v| v.len() + 32).sum();
                items + 64
            }
            RedisObject::Hash(h) => {
                let items: usize = h.iter().map(|(k, v)| k.len() + v.len() + 48).sum();
                items + 64
            }
            RedisObject::SortedSet(z) => {
                let items: usize = z.members.keys().map(|k| k.len() + 56).sum();
                items + 64
            }
            RedisObject::Stream(s) => {
                let entries: usize = s
                    .entries
                    .values()
                    .map(|fields| {
                        let field_size: usize =
                            fields.iter().map(|(k, v)| k.len() + v.len() + 48).sum();
                        field_size + 32
                    })
                    .sum();
                let groups: usize = s.groups.len() * 128;
                entries + groups + 64
            }
            RedisObject::Json(v) => {
                // Rough estimate without serializing
                estimate_json_size(v)
            }
        }
    }
}

fn estimate_json_size(v: &serde_json::Value) -> usize {
    match v {
        serde_json::Value::Null => 8,
        serde_json::Value::Bool(_) => 8,
        serde_json::Value::Number(_) => 16,
        serde_json::Value::String(s) => s.len() + 24,
        serde_json::Value::Array(arr) => 24 + arr.iter().map(estimate_json_size).sum::<usize>(),
        serde_json::Value::Object(obj) => {
            48 + obj
                .iter()
                .map(|(k, v)| k.len() + 24 + estimate_json_size(v))
                .sum::<usize>()
        }
    }
}

/// Sorted set data: member->score mapping + score-ordered index.
#[derive(Debug, Clone)]
pub struct SortedSetData {
    pub members: HashMap<Bytes, f64>,
    pub scores: BTreeSet<ScoreKey>,
}

/// A key for the score-ordered BTreeSet: (score, member) for unique ordering.
#[derive(Debug, Clone)]
pub struct ScoreKey {
    pub score: f64,
    pub member: Bytes,
}

impl PartialEq for ScoreKey {
    fn eq(&self, other: &Self) -> bool {
        self.score == other.score && self.member == other.member
    }
}

impl Eq for ScoreKey {}

impl PartialOrd for ScoreKey {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for ScoreKey {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.score
            .partial_cmp(&other.score)
            .unwrap_or(std::cmp::Ordering::Equal)
            .then_with(|| self.member.cmp(&other.member))
    }
}

impl SortedSetData {
    pub fn new() -> Self {
        Self {
            members: HashMap::new(),
            scores: BTreeSet::new(),
        }
    }

    /// Add or update a member. Returns true if the member was newly inserted.
    pub fn insert(&mut self, member: Bytes, score: f64) -> bool {
        if let Some(old_score) = self.members.insert(member.clone(), score) {
            self.scores.remove(&ScoreKey {
                score: old_score,
                member: member.clone(),
            });
            self.scores.insert(ScoreKey { score, member });
            false
        } else {
            self.scores.insert(ScoreKey { score, member });
            true
        }
    }

    pub fn remove(&mut self, member: &Bytes) -> bool {
        if let Some(score) = self.members.remove(member) {
            self.scores.remove(&ScoreKey {
                score,
                member: member.clone(),
            });
            true
        } else {
            false
        }
    }

    pub fn score(&self, member: &Bytes) -> Option<f64> {
        self.members.get(member).copied()
    }

    pub fn len(&self) -> usize {
        self.members.len()
    }

    pub fn is_empty(&self) -> bool {
        self.members.is_empty()
    }

    /// Get the rank (0-based position) of a member.
    pub fn rank(&self, member: &Bytes) -> Option<usize> {
        let score = self.members.get(member)?;
        let key = ScoreKey {
            score: *score,
            member: member.clone(),
        };
        Some(self.scores.range(..&key).count())
    }

    /// Get the reverse rank.
    pub fn rev_rank(&self, member: &Bytes) -> Option<usize> {
        let rank = self.rank(member)?;
        Some(self.len() - 1 - rank)
    }

    /// Range by index (inclusive start/end).
    pub fn range_by_index(&self, start: i64, stop: i64) -> Vec<(Bytes, f64)> {
        let len = self.len() as i64;
        let start = if start < 0 {
            (len + start).max(0)
        } else {
            start.min(len)
        } as usize;
        let stop = if stop < 0 {
            (len + stop).max(0)
        } else {
            stop.min(len - 1)
        } as usize;

        if start > stop {
            return vec![];
        }

        self.scores
            .iter()
            .skip(start)
            .take(stop - start + 1)
            .map(|k| (k.member.clone(), k.score))
            .collect()
    }

    /// Range by score with inclusive/exclusive bounds.
    pub fn range_by_score_bounded(
        &self,
        min: f64,
        min_inclusive: bool,
        max: f64,
        max_inclusive: bool,
    ) -> Vec<(Bytes, f64)> {
        use std::ops::Bound;
        let min_bound = if min == f64::NEG_INFINITY {
            Bound::Unbounded
        } else {
            // Use empty member for inclusive lower bound (sorts before all members)
            Bound::Included(ScoreKey {
                score: min,
                member: Bytes::new(),
            })
        };
        let max_bound = if max == f64::INFINITY {
            Bound::Unbounded
        } else {
            // Use Unbounded-like upper: include everything up to score, then filter
            Bound::Unbounded
        };

        self.scores
            .range((min_bound, max_bound))
            .take_while(|k| {
                if max_inclusive {
                    k.score <= max
                } else {
                    k.score < max
                }
            })
            .filter_map(|k| {
                let in_min = if min_inclusive {
                    k.score >= min
                } else {
                    k.score > min
                };
                if in_min {
                    Some((k.member.clone(), k.score))
                } else {
                    None
                }
            })
            .collect()
    }

    /// Range by score (inclusive min/max) - convenience wrapper.
    pub fn range_by_score(&self, min: f64, max: f64) -> Vec<(Bytes, f64)> {
        self.range_by_score_bounded(min, true, max, true)
    }

    /// Pop the member with the minimum score.
    pub fn pop_min(&mut self) -> Option<(Bytes, f64)> {
        let key = self.scores.iter().next()?.clone();
        self.scores.remove(&key);
        self.members.remove(&key.member);
        Some((key.member, key.score))
    }

    /// Pop the member with the maximum score.
    pub fn pop_max(&mut self) -> Option<(Bytes, f64)> {
        let key = self.scores.iter().next_back()?.clone();
        self.scores.remove(&key);
        self.members.remove(&key.member);
        Some((key.member, key.score))
    }

    /// Get a random member.
    pub fn random_member(&self) -> Option<(&Bytes, f64)> {
        use rand::seq::IteratorRandom;
        let mut rng = rand::rng();
        self.members.iter().choose(&mut rng).map(|(k, &v)| (k, v))
    }
}

// === Stream types ===

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct StreamId {
    pub ms: u64,
    pub seq: u64,
}

impl StreamId {
    pub fn zero() -> Self {
        Self { ms: 0, seq: 0 }
    }

    pub fn min() -> Self {
        Self { ms: 0, seq: 0 }
    }

    pub fn max() -> Self {
        Self {
            ms: u64::MAX,
            seq: u64::MAX,
        }
    }
}

impl fmt::Display for StreamId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}-{}", self.ms, self.seq)
    }
}

/// A stream. Entries live in `entries` (live entries only); `nodes` mirrors
/// Redis's radix tree of listpack nodes so that node-granular behaviour
/// (approximate trimming, `XINFO` node counts) matches Redis.
#[derive(Debug, Clone)]
pub struct StreamData {
    pub entries: BTreeMap<StreamId, Vec<(Bytes, Bytes)>>,
    pub last_id: StreamId,
    pub groups: BTreeMap<Bytes, ConsumerGroup>,
    /// Number of entries ever added to the stream.
    pub entries_added: u64,
    /// Largest ID ever deleted with XDEL (tombstone).
    pub max_deleted_entry_id: StreamId,
    /// First live entry ID as recorded by Redis (0-0 when empty).
    pub first_id: StreamId,
    /// Listpack nodes keyed by their master entry ID.
    pub nodes: BTreeMap<StreamId, StreamNode>,
}

/// Bookkeeping for one listpack node of a stream.
#[derive(Debug, Clone)]
pub struct StreamNode {
    /// Fields of the master entry (the first entry added to the node).
    pub master_fields: Vec<Bytes>,
    /// Live entries in the node.
    pub live: u64,
    /// Entries flagged as deleted but still physically in the node.
    pub deleted: u64,
    /// Encoded size of all entries appended to the node (listpack bytes).
    pub entries_bytes: usize,
    /// ID of the last entry appended to the node (live or deleted).
    pub last_id: StreamId,
}

impl StreamData {
    pub fn new() -> Self {
        Self {
            entries: BTreeMap::new(),
            last_id: StreamId::zero(),
            groups: BTreeMap::new(),
            entries_added: 0,
            max_deleted_entry_id: StreamId::zero(),
            first_id: StreamId::zero(),
            nodes: BTreeMap::new(),
        }
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub fn first_id(&self) -> Option<&StreamId> {
        self.entries.keys().next()
    }

    pub fn last_entry_id(&self) -> Option<&StreamId> {
        self.entries.keys().next_back()
    }
}

/// `SCG_INVALID_ENTRIES_READ`: the group's read counter is unknown.
pub const INVALID_ENTRIES_READ: i64 = -1;

#[derive(Debug, Clone)]
pub struct ConsumerGroup {
    pub last_delivered: StreamId,
    /// Logical read counter (`entries_read`), or [`INVALID_ENTRIES_READ`].
    pub entries_read: i64,
    pub pel: BTreeMap<StreamId, PendingEntry>,
    pub consumers: BTreeMap<Bytes, ConsumerData>,
}

impl ConsumerGroup {
    pub fn new(last_delivered: StreamId) -> Self {
        Self::with_entries_read(last_delivered, INVALID_ENTRIES_READ)
    }

    pub fn with_entries_read(last_delivered: StreamId, entries_read: i64) -> Self {
        Self {
            last_delivered,
            entries_read,
            pel: BTreeMap::new(),
            consumers: BTreeMap::new(),
        }
    }
}

#[derive(Debug, Clone)]
pub struct PendingEntry {
    pub consumer: Bytes,
    pub delivery_time: u64,
    pub delivery_count: u64,
}

#[derive(Debug, Clone)]
pub struct ConsumerData {
    pub pel: BTreeSet<StreamId>,
    /// Last time the consumer attempted an interaction (ms).
    pub seen_time: u64,
    /// Last successful interaction (ms), or -1 if never.
    pub active_time: i64,
}

impl ConsumerData {
    pub fn new(now: u64) -> Self {
        Self {
            pel: BTreeSet::new(),
            seen_time: now,
            active_time: -1,
        }
    }
}
