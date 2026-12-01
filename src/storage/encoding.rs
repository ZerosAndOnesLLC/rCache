//! Collection wrappers that remember just enough history to answer
//! `OBJECT ENCODING` the way Redis 7.2 would.
//!
//! rCache stores every collection in one in-memory representation, but Redis
//! picks a compact encoding (listpack / intset) for small collections and
//! converts to a full one (quicklist / hashtable / skiplist) once a size or
//! element-length threshold is crossed. Clients and the Redis test suite
//! observe this through `OBJECT ENCODING`, including its history: a hash that
//! once grew past the threshold stays `hashtable` after it shrinks.
//!
//! Reading the thresholds on every write would cost a config lookup per
//! mutation, so the wrappers instead keep O(1) summaries of the history that
//! are independent of the thresholds, and the thresholds are only consulted
//! when `OBJECT ENCODING` asks:
//!
//! * hash / zset: one-way conversion when length > entries or an element is
//!   longer than value. The largest length and element ever seen decide it.
//! * set: intset -> listpack -> hashtable, tracked per phase.
//! * list: listpack <-> quicklist with hysteresis. For a fixed limit `T`, the
//!   set of limits under which the list is a quicklist is always `[0, b)`:
//!   growing to size `s` converts every `T < s`, and shrinking to size `s`
//!   converts back every `T >= 2s`. So one bound per limit kind (count and
//!   bytes) captures the whole history.
//!
//! The summaries are exact as long as the thresholds do not change during a
//! key's lifetime.

use bytes::Bytes;
use indexmap::{IndexMap, IndexSet};
use std::collections::{HashMap, HashSet, VecDeque};
use std::ops::Deref;

/// Size limits selected by negative `list-max-listpack-size` values.
const LIST_SIZE_LEVELS: [u64; 5] = [4096, 8192, 16384, 32768, 65536];
/// Count-limited quicklist nodes are still capped at this many bytes.
const LIST_SIZE_SAFETY_LIMIT: u64 = 8192;
/// Listpack header (total bytes + element count) plus the end marker.
const LP_OVERHEAD: u64 = 7;

fn cfg(name: &str) -> i64 {
    crate::runtime_config::get().int(name)
}

/// Parse `b` as an integer the way Redis' `string2ll` does: canonical
/// decimal only (no sign prefix `+`, no leading zeros, no `-0`), at most 20
/// bytes, within the i64 range.
pub fn redis_int(b: &[u8]) -> Option<i64> {
    if b.is_empty() || b.len() > 20 {
        return None;
    }
    if b == b"0" {
        return Some(0);
    }
    let (neg, digits) = match b[0] {
        b'-' => (true, &b[1..]),
        _ => (false, b),
    };
    match digits.first() {
        Some(b'1'..=b'9') => {}
        _ => return None,
    }
    let mut v: i64 = 0;
    for &c in digits {
        if !c.is_ascii_digit() {
            return None;
        }
        let d = (c - b'0') as i64;
        v = if neg {
            v.checked_mul(10)?.checked_sub(d)?
        } else {
            v.checked_mul(10)?.checked_add(d)?
        };
    }
    Some(v)
}

/// Bytes one element occupies inside a listpack.
pub fn lp_entry_size(b: &[u8]) -> u64 {
    let enc_len: u64 = if let Some(v) = redis_int(b) {
        match v {
            0..=127 => 1,
            -4096..=4095 => 2,
            -32768..=32767 => 3,
            -8_388_608..=8_388_607 => 4,
            -2_147_483_648..=2_147_483_647 => 5,
            _ => 9,
        }
    } else {
        let len = b.len() as u64;
        len + if len < 64 {
            1
        } else if len < 4096 {
            2
        } else {
            5
        }
    };
    let backlen = if enc_len <= 127 {
        1
    } else if enc_len < 16383 {
        2
    } else if enc_len < 2_097_151 {
        3
    } else if enc_len < 268_435_455 {
        4
    } else {
        5
    };
    enc_len + backlen
}

fn clamp_u32(n: usize) -> u32 {
    u32::try_from(n).unwrap_or(u32::MAX)
}

// ---------------------------------------------------------------------------
// List
// ---------------------------------------------------------------------------

/// A Redis list. Mutations go through the methods below so the listpack size
/// estimate stays exact; reads go through `Deref` to the `VecDeque`.
#[derive(Debug, Clone, Default)]
pub struct ListValue {
    items: VecDeque<Bytes>,
    /// Sum of `lp_entry_size` over all items.
    entry_bytes: u64,
    /// Quicklist under count limit `c` iff `c < q_count`.
    q_count: u64,
    /// Quicklist under byte limit `b` iff `b < q_bytes`.
    q_bytes: u64,
}

impl Deref for ListValue {
    type Target = VecDeque<Bytes>;
    fn deref(&self) -> &VecDeque<Bytes> {
        &self.items
    }
}

impl<'a> IntoIterator for &'a ListValue {
    type Item = &'a Bytes;
    type IntoIter = std::collections::vec_deque::Iter<'a, Bytes>;
    fn into_iter(self) -> Self::IntoIter {
        self.items.iter()
    }
}

impl PartialEq for ListValue {
    fn eq(&self, other: &Self) -> bool {
        self.items == other.items
    }
}

impl From<VecDeque<Bytes>> for ListValue {
    /// Build a list from content alone (RDB load, RESTORE, SORT STORE): it
    /// is a listpack iff it fits within the limit.
    fn from(items: VecDeque<Bytes>) -> Self {
        let entry_bytes = items.iter().map(|b| lp_entry_size(b)).sum();
        let mut list = ListValue {
            items,
            entry_bytes,
            q_count: 0,
            q_bytes: 0,
        };
        let (n, z) = (list.items.len() as u64, list.lp_bytes());
        list.record_grow(n, z);
        list
    }
}

impl From<Vec<Bytes>> for ListValue {
    fn from(items: Vec<Bytes>) -> Self {
        ListValue::from(VecDeque::from(items))
    }
}

impl ListValue {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn into_items(self) -> VecDeque<Bytes> {
        self.items
    }

    fn lp_bytes(&self) -> u64 {
        LP_OVERHEAD + self.entry_bytes
    }

    fn record_grow(&mut self, n: u64, z: u64) {
        self.q_bytes = self.q_bytes.max(z);
        self.q_count = if z > LIST_SIZE_SAFETY_LIMIT {
            u64::MAX
        } else {
            self.q_count.max(n)
        };
    }

    /// Redis' growing conversion check, done before adding `added`: the
    /// current listpack size plus the raw length of the new elements.
    pub fn grow_check<'a, I: IntoIterator<Item = &'a Bytes>>(&mut self, added: I) {
        let (mut n, mut raw) = (0u64, 0u64);
        for b in added {
            n += 1;
            raw += b.len() as u64;
        }
        let total_n = self.items.len() as u64 + n;
        let total_z = self.lp_bytes() + raw;
        self.record_grow(total_n, total_z);
    }

    /// Redis' shrinking conversion check, done after removing elements: back
    /// to listpack once below half the limit.
    pub fn shrink_check(&mut self) {
        let n2 = (self.items.len() as u64).saturating_mul(2);
        let z2 = self.lp_bytes().saturating_mul(2);
        self.q_count = self.q_count.min(n2);
        self.q_bytes = self.q_bytes.min(z2);
    }

    pub fn push_front(&mut self, v: Bytes) {
        self.entry_bytes += lp_entry_size(&v);
        self.items.push_front(v);
    }

    pub fn push_back(&mut self, v: Bytes) {
        self.entry_bytes += lp_entry_size(&v);
        self.items.push_back(v);
    }

    pub fn pop_front(&mut self) -> Option<Bytes> {
        let v = self.items.pop_front()?;
        self.entry_bytes -= lp_entry_size(&v);
        Some(v)
    }

    pub fn pop_back(&mut self) -> Option<Bytes> {
        let v = self.items.pop_back()?;
        self.entry_bytes -= lp_entry_size(&v);
        Some(v)
    }

    pub fn insert(&mut self, idx: usize, v: Bytes) {
        self.entry_bytes += lp_entry_size(&v);
        self.items.insert(idx, v);
    }

    /// Replace the element at `idx`, returning the old one.
    pub fn replace(&mut self, idx: usize, v: Bytes) -> Bytes {
        self.entry_bytes += lp_entry_size(&v);
        let old = std::mem::replace(&mut self.items[idx], v);
        self.entry_bytes -= lp_entry_size(&old);
        old
    }

    /// Keep only the elements for which `keep` returns true.
    pub fn retain_indexed<F: FnMut(usize, &Bytes) -> bool>(&mut self, mut keep: F) {
        let mut idx = 0;
        let mut removed = 0u64;
        self.items.retain(|v| {
            let k = keep(idx, v);
            idx += 1;
            if !k {
                removed += lp_entry_size(v);
            }
            k
        });
        self.entry_bytes -= removed;
    }

    /// Keep only the inclusive index range `start..=end`.
    pub fn keep_range(&mut self, start: usize, end: usize) {
        if start > end || start >= self.items.len() {
            self.items.clear();
            self.entry_bytes = 0;
            return;
        }
        let end = end.min(self.items.len() - 1);
        let mut removed = 0u64;
        for v in self.items.drain(end + 1..) {
            removed += lp_entry_size(&v);
        }
        for v in self.items.drain(..start) {
            removed += lp_entry_size(&v);
        }
        self.entry_bytes -= removed;
    }

    /// The encoding Redis would report under the current configuration.
    pub fn encoding(&self) -> &'static str {
        let fill = cfg("list-max-listpack-size");
        let quick = if fill >= 0 {
            (fill.max(1) as u64) < self.q_count
        } else {
            let level = ((-fill - 1) as usize).min(LIST_SIZE_LEVELS.len() - 1);
            LIST_SIZE_LEVELS[level] < self.q_bytes
        };
        if quick { "quicklist" } else { "listpack" }
    }
}

// ---------------------------------------------------------------------------
// Set
// ---------------------------------------------------------------------------

/// Default thresholds: a collection within all of them is compact (listpack
/// or intset) under the default configuration, so removals can keep the
/// element order without consulting the configuration.
const DEFAULT_LP_ENTRIES: u32 = 128;
const DEFAULT_LP_VALUE: u32 = 64;
const DEFAULT_INTSET_ENTRIES: u32 = 512;
/// Above this size removals never preserve order (O(1) swap-remove): only
/// the compact encodings, bounded by configuration, have an order.
const ORDERED_REMOVE_MAX: usize = 1024;

/// A Redis set: intset while every member is an integer, then listpack, then
/// hashtable. Members iterate like Redis: sorted numerically while an intset,
/// in insertion order while a listpack.
#[derive(Debug, Clone, Default)]
pub struct SetValue {
    items: IndexSet<Bytes>,
    /// A non-integer member was ever added (the set left the intset phase).
    nonint: bool,
    /// Members are kept in numeric order (intset phase, bounded size).
    int_sorted: bool,
    /// Largest cardinality while still all-integer.
    hw_len_int: u32,
    /// Largest cardinality since leaving the intset phase.
    hw_len_any: u32,
    /// Longest member ever added.
    hw_elem: u32,
}

impl Deref for SetValue {
    type Target = IndexSet<Bytes>;
    fn deref(&self) -> &IndexSet<Bytes> {
        &self.items
    }
}

impl<'a> IntoIterator for &'a SetValue {
    type Item = &'a Bytes;
    type IntoIter = indexmap::set::Iter<'a, Bytes>;
    fn into_iter(self) -> Self::IntoIter {
        self.items.iter()
    }
}

impl PartialEq for SetValue {
    fn eq(&self, other: &Self) -> bool {
        self.items == other.items
    }
}

impl FromIterator<Bytes> for SetValue {
    /// Build a set from content alone (RDB load, RESTORE, *STORE results),
    /// keeping the given order (sorted if it is an intset).
    fn from_iter<I: IntoIterator<Item = Bytes>>(iter: I) -> Self {
        let mut items: IndexSet<Bytes> = iter.into_iter().collect();
        let nonint = items.iter().any(|m| redis_int(m).is_none());
        let int_sorted = !nonint && items.len() <= DEFAULT_INTSET_ENTRIES as usize;
        if int_sorted {
            items.sort_by_cached_key(|m| redis_int(m).unwrap_or(0));
        }
        let len = clamp_u32(items.len());
        let hw_elem = clamp_u32(items.iter().map(|m| m.len()).max().unwrap_or(0));
        SetValue {
            items,
            nonint,
            int_sorted,
            hw_len_int: if nonint { 0 } else { len },
            hw_len_any: if nonint { len } else { 0 },
            hw_elem,
        }
    }
}

impl From<HashSet<Bytes>> for SetValue {
    fn from(items: HashSet<Bytes>) -> Self {
        items.into_iter().collect()
    }
}

impl SetValue {
    pub fn new() -> Self {
        SetValue {
            int_sorted: true,
            ..Self::default()
        }
    }

    pub fn into_items(self) -> HashSet<Bytes> {
        self.items.into_iter().collect()
    }

    fn record_len(&mut self, len: usize) {
        let len = clamp_u32(len);
        if self.nonint {
            self.hw_len_any = self.hw_len_any.max(len);
        } else {
            self.hw_len_int = self.hw_len_int.max(len);
        }
    }

    /// SADD's size hint (number of members in the command), applied before
    /// the members are added. A new set starts as an intset only if the
    /// first member is an integer.
    pub fn size_hint(&mut self, first: &[u8], hint: usize) {
        if self.items.is_empty() && redis_int(first).is_none() {
            self.nonint = true;
            self.int_sorted = false;
        }
        self.record_len(hint);
    }

    /// Add a member, returning true if it was not present.
    pub fn insert(&mut self, member: Bytes) -> bool {
        if self.items.contains(&member) {
            return false;
        }
        let len = member.len();
        let int = redis_int(&member);
        if int.is_none() {
            self.nonint = true;
            self.int_sorted = false;
        }
        if self.int_sorted && self.items.len() >= DEFAULT_INTSET_ENTRIES as usize {
            self.int_sorted = false;
        }
        match int {
            Some(v) if self.int_sorted => {
                let pos = self
                    .items
                    .binary_search_by_key(&v, |m| redis_int(m).unwrap_or(0))
                    .unwrap_or_else(|p| p);
                self.items.shift_insert(pos, member);
            }
            _ => {
                self.items.insert(member);
            }
        }
        self.hw_elem = self.hw_elem.max(clamp_u32(len));
        self.record_len(self.items.len());
        true
    }

    /// Whether the set may still be compact (and so ordered).
    fn may_be_ordered(&self) -> bool {
        if self.items.len() > ORDERED_REMOVE_MAX {
            return false;
        }
        if self.int_sorted
            || (self.hw_len_int <= DEFAULT_INTSET_ENTRIES
                && self.hw_len_any <= DEFAULT_LP_ENTRIES
                && self.hw_elem <= DEFAULT_LP_VALUE)
        {
            return true;
        }
        self.encoding() != "hashtable"
    }

    /// Remove a member, returning true if it was present. Compact sets keep
    /// their order; large ones use an O(1) swap-remove.
    pub fn remove(&mut self, member: &[u8]) -> bool {
        if self.may_be_ordered() {
            self.items.shift_remove(member)
        } else {
            self.items.swap_remove(member)
        }
    }

    pub fn encoding(&self) -> &'static str {
        let intset_max = cfg("set-max-intset-entries").min(1 << 30) as u64;
        if !self.nonint {
            return if self.hw_len_int as u64 > intset_max {
                "hashtable"
            } else {
                "intset"
            };
        }
        let lp_entries = cfg("set-max-listpack-entries") as u64;
        let lp_value = cfg("set-max-listpack-value") as u64;
        if self.hw_len_int as u64 > intset_max
            || self.hw_len_any as u64 > lp_entries
            || self.hw_elem as u64 > lp_value
        {
            "hashtable"
        } else {
            "listpack"
        }
    }
}

// ---------------------------------------------------------------------------
// Hash
// ---------------------------------------------------------------------------

/// A Redis hash: listpack until it ever exceeds the entry or value limits.
/// Fields iterate in insertion order while compact, like a listpack.
#[derive(Debug, Clone, Default)]
pub struct HashValue {
    pub(super) items: IndexMap<Bytes, Bytes>,
    hw_len: u32,
    hw_elem: u32,
    /// Per-field expiry (hash field expiration); None while no field has
    /// one, so plain hashes pay a single branch for it.
    pub(super) ttl: Option<Box<super::hash_ttl::FieldTtl>>,
}

impl Deref for HashValue {
    type Target = IndexMap<Bytes, Bytes>;
    fn deref(&self) -> &IndexMap<Bytes, Bytes> {
        &self.items
    }
}

impl<'a> IntoIterator for &'a HashValue {
    type Item = (&'a Bytes, &'a Bytes);
    type IntoIter = indexmap::map::Iter<'a, Bytes, Bytes>;
    fn into_iter(self) -> Self::IntoIter {
        self.items.iter()
    }
}

impl PartialEq for HashValue {
    fn eq(&self, other: &Self) -> bool {
        self.items == other.items && self.ttl == other.ttl
    }
}

impl FromIterator<(Bytes, Bytes)> for HashValue {
    /// Build a hash from content alone (RDB load, RESTORE), keeping order.
    fn from_iter<I: IntoIterator<Item = (Bytes, Bytes)>>(iter: I) -> Self {
        let items: IndexMap<Bytes, Bytes> = iter.into_iter().collect();
        let hw_elem = items
            .iter()
            .map(|(k, v)| k.len().max(v.len()))
            .max()
            .unwrap_or(0);
        HashValue {
            hw_len: clamp_u32(items.len()),
            hw_elem: clamp_u32(hw_elem),
            items,
            ttl: None,
        }
    }
}

impl From<HashMap<Bytes, Bytes>> for HashValue {
    fn from(items: HashMap<Bytes, Bytes>) -> Self {
        items.into_iter().collect()
    }
}

impl HashValue {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn into_items(self) -> HashMap<Bytes, Bytes> {
        self.items.into_iter().collect()
    }

    /// Record element lengths Redis checks before a write (all fields and
    /// values in the command, whether or not they end up stored).
    pub fn note_elem_len(&mut self, len: usize) {
        self.hw_elem = self.hw_elem.max(clamp_u32(len));
    }

    /// Insert or overwrite a field (keeping its position), returning the
    /// previous value. The field loses any expiry it had.
    pub fn insert(&mut self, field: Bytes, value: Bytes) -> Option<Bytes> {
        self.note_elem_len(field.len().max(value.len()));
        if self.ttl.is_some() {
            self.clear_field_ttl(&field);
        }
        let old = self.items.insert(field, value);
        self.hw_len = self.hw_len.max(clamp_u32(self.items.len()));
        old
    }

    fn may_be_ordered(&self) -> bool {
        if self.items.len() > ORDERED_REMOVE_MAX {
            return false;
        }
        (self.hw_len <= DEFAULT_LP_ENTRIES && self.hw_elem <= DEFAULT_LP_VALUE)
            || self.encoding() == "listpack"
    }

    /// Remove a field, returning its value. Compact hashes keep their order;
    /// large ones use an O(1) swap-remove.
    pub fn remove(&mut self, field: &[u8]) -> Option<Bytes> {
        if self.ttl.is_some() {
            self.clear_field_ttl(field);
        }
        if self.may_be_ordered() {
            self.items.shift_remove(field)
        } else {
            self.items.swap_remove(field)
        }
    }

    pub fn encoding(&self) -> &'static str {
        let entries = cfg("hash-max-listpack-entries") as u64;
        let value = cfg("hash-max-listpack-value") as u64;
        if self.hw_len as u64 > entries || self.hw_elem as u64 > value {
            "hashtable"
        } else {
            "listpack"
        }
    }
}

/// Sorted-set encoding from its history (see `SortedSetData`). Valkey 9
/// reports its non-listpack encoding as `btree`.
pub fn zset_encoding(hw_len: u32, hw_elem: u32) -> &'static str {
    let entries = cfg("zset-max-listpack-entries") as u64;
    let value = cfg("zset-max-listpack-value") as u64;
    if hw_len as u64 > entries || hw_elem as u64 > value {
        "btree"
    } else {
        "listpack"
    }
}

/// String encoding: `raw_flag` is set when the value was last written by a
/// command that leaves Redis' string unencoded (APPEND, SETRANGE, ...).
pub fn string_encoding(b: &[u8], raw_flag: bool) -> &'static str {
    if raw_flag {
        "raw"
    } else if redis_int(b).is_some() {
        "int"
    } else if b.len() <= 44 {
        "embstr"
    } else {
        "raw"
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn redis_int_is_canonical() {
        assert_eq!(redis_int(b"0"), Some(0));
        assert_eq!(redis_int(b"-12"), Some(-12));
        assert_eq!(redis_int(b"9223372036854775807"), Some(i64::MAX));
        assert_eq!(redis_int(b"-9223372036854775808"), Some(i64::MIN));
        for bad in [
            &b""[..],
            b"-0",
            b"+1",
            b"01",
            b" 1",
            b"1a",
            b"9223372036854775808",
            b"-",
        ] {
            assert_eq!(redis_int(bad), None, "{:?}", bad);
        }
    }

    #[test]
    fn list_size_tracks_mutations() {
        let mut l = ListValue::new();
        l.push_back(Bytes::from_static(b"a"));
        l.push_front(Bytes::from_static(b"12"));
        l.insert(1, Bytes::from(vec![b'x'; 100]));
        let fresh = ListValue::from(l.items.clone());
        assert_eq!(l.entry_bytes, fresh.entry_bytes);
        l.replace(0, Bytes::from_static(b"zz"));
        l.retain_indexed(|i, _| i != 1);
        l.pop_back();
        let fresh = ListValue::from(l.items.clone());
        assert_eq!(l.entry_bytes, fresh.entry_bytes);
        assert_eq!(l.len(), 1);
    }

    #[test]
    fn list_keep_range() {
        let mut l = ListValue::from(
            (0..10)
                .map(|i| Bytes::from(i.to_string()))
                .collect::<Vec<_>>(),
        );
        l.keep_range(2, 4);
        let v: Vec<_> = l.iter().cloned().collect();
        assert_eq!(v, vec!["2", "3", "4"]);
        assert_eq!(l.entry_bytes, ListValue::from(l.items.clone()).entry_bytes);
        l.keep_range(5, 1);
        assert!(l.is_empty());
        assert_eq!(l.entry_bytes, 0);
    }

    #[test]
    fn list_hysteresis_bounds() {
        let mut l = ListValue::new();
        let items: Vec<Bytes> = (0..4).map(|i| Bytes::from(i.to_string())).collect();
        for it in &items {
            l.grow_check(std::iter::once(it));
            l.push_back(it.clone());
        }
        // Count limit 3: quicklist once a 4th element was added.
        assert!(3 < l.q_count);
        l.pop_back();
        l.shrink_check();
        assert!(3 < l.q_count, "3 elements is not below half of 3");
        l.pop_back();
        l.pop_back();
        l.shrink_check();
        assert!(3 >= l.q_count, "1 element is below half of 3");
    }

    #[test]
    fn set_phases() {
        let mut s = SetValue::new();
        s.insert(Bytes::from_static(b"1"));
        s.insert(Bytes::from_static(b"2"));
        assert!(!s.nonint);
        s.insert(Bytes::from_static(b"a"));
        s.remove(&Bytes::from_static(b"a"));
        assert!(s.nonint);
        assert_eq!(s.hw_len_any, 3);
    }

    fn strs<'a>(it: impl Iterator<Item = &'a Bytes>) -> Vec<String> {
        it.map(|b| String::from_utf8_lossy(b).to_string()).collect()
    }

    #[test]
    fn set_iteration_order_matches_redis() {
        let mut s = SetValue::new();
        for m in ["10", "-3", "7", "100"] {
            s.insert(Bytes::from(m));
        }
        // intset: numeric order
        assert_eq!(strs(s.iter()), ["-3", "7", "10", "100"]);
        // listpack after conversion: intset order, then insertion order
        s.insert(Bytes::from("b"));
        s.insert(Bytes::from("a"));
        s.remove(b"7");
        assert_eq!(strs(s.iter()), ["-3", "10", "100", "b", "a"]);
    }

    #[test]
    fn hash_iteration_order_matches_redis() {
        let mut h = HashValue::new();
        for f in ["z", "a", "m"] {
            h.insert(Bytes::from(f), Bytes::from("v"));
        }
        h.insert(Bytes::from("a"), Bytes::from("w"));
        h.remove(b"z");
        h.insert(Bytes::from("z"), Bytes::from("v"));
        assert_eq!(strs(h.keys()), ["a", "m", "z"]);
    }
}
