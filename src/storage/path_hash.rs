//! Path hash (Valkey 9.2): a keyed tree of binary paths, each holding a
//! field/value map (a hash payload).
//!
//! Valkey indexes the paths in a radix tree. Here they live in a `BTreeMap`
//! ordered by bytes, which gives the same lexicographic traversal and keeps
//! every operation proportional to what it returns:
//!
//! * exact lookups are O(log n);
//! * prefix counting, subtree deletion and path scans are range walks over
//!   the matching paths only;
//! * ancestor lookups ([`PathHashValue::prefixes`]) jump between candidate
//!   prefixes with predecessor searches instead of probing every length of
//!   the query, and stop as soon as `COUNT` deepest matches are found.
//!
//! Paths are `Bytes`, so holding a path while deleting (or replying) never
//! copies it.

use super::encoding::HashValue;
use bytes::Bytes;
use std::collections::BTreeMap;
use std::ops::Bound;

/// Bookkeeping estimate per stored path (tree node + payload header).
const PATH_OVERHEAD: usize = 64;
/// Bookkeeping estimate per payload field.
const FIELD_OVERHEAD: usize = 48;

/// One match of [`PathHashValue::prefixes`]: the length of the stored path
/// (a prefix of the query) and its payload.
pub type PrefixMatch<'a> = (usize, &'a HashValue);

#[derive(Debug, Clone, Default)]
pub struct PathHashValue {
    paths: BTreeMap<Bytes, HashValue>,
    /// Number of fields over all payloads.
    num_fields: usize,
    /// Running estimate of the bytes held (see `estimate_memory`).
    bytes: usize,
}

fn field_size(field: &[u8], value: &[u8]) -> usize {
    field.len() + value.len() + FIELD_OVERHEAD
}

fn payload_size(path: &[u8], payload: &HashValue) -> usize {
    path.len() + PATH_OVERHEAD + payload.iter().map(|(f, v)| field_size(f, v)).sum::<usize>()
}

impl PathHashValue {
    pub fn new() -> Self {
        Self::default()
    }

    /// Number of stored paths.
    pub fn path_count(&self) -> usize {
        self.paths.len()
    }

    /// Number of fields over all paths.
    pub fn field_count(&self) -> usize {
        self.num_fields
    }

    pub fn is_empty(&self) -> bool {
        self.paths.is_empty()
    }

    /// The payload stored at exactly `path`.
    pub fn get(&self, path: &[u8]) -> Option<&HashValue> {
        self.paths.get(path)
    }

    /// Paths and payloads in byte order.
    pub fn iter(&self) -> std::collections::btree_map::Iter<'_, Bytes, HashValue> {
        self.paths.iter()
    }

    /// Set `field` to `value` at `path`, creating the path if needed.
    /// Returns true if the field is new.
    pub fn set(&mut self, path: &Bytes, field: Bytes, value: Bytes) -> bool {
        let payload = match self.paths.get_mut(path.as_ref()) {
            Some(p) => p,
            None => {
                self.bytes += path.len() + PATH_OVERHEAD;
                self.paths.entry(path.clone()).or_default()
            }
        };
        let added = field_size(&field, &value);
        let value_len = value.len();
        match payload.insert(field, value) {
            Some(old) => {
                // The field name is unchanged; only the value size moves.
                self.bytes = (self.bytes + value_len).saturating_sub(old.len());
                false
            }
            None => {
                self.bytes += added;
                self.num_fields += 1;
                true
            }
        }
    }

    /// Store a whole payload at a new path (RDB load / RESTORE). Returns
    /// false if the path already exists or the payload is empty.
    pub fn insert_payload(&mut self, path: Bytes, payload: HashValue) -> bool {
        if payload.is_empty() || self.paths.contains_key(path.as_ref()) {
            return false;
        }
        self.bytes += payload_size(&path, &payload);
        self.num_fields += payload.len();
        self.paths.insert(path, payload);
        true
    }

    fn account_removed(&mut self, path: &[u8], payload: &HashValue) {
        self.bytes = self.bytes.saturating_sub(payload_size(path, payload));
        self.num_fields -= payload.len();
    }

    /// Remove exactly `path` and its payload. Returns true if it existed.
    pub fn remove_path(&mut self, path: &[u8]) -> bool {
        match self.paths.remove_entry(path) {
            Some((path, payload)) => {
                self.account_removed(&path, &payload);
                true
            }
            None => false,
        }
    }

    /// Delete `fields` from the payload at `path`, removing the path once
    /// its payload is empty. Returns the number of fields deleted.
    pub fn remove_fields(&mut self, path: &[u8], fields: &[Bytes]) -> usize {
        let Some(payload) = self.paths.get_mut(path) else {
            return 0;
        };
        let mut deleted = 0;
        let mut freed = 0;
        for field in fields {
            if let Some(value) = payload.remove(field) {
                deleted += 1;
                freed += field_size(field, &value);
            }
        }
        let empty = payload.is_empty();
        self.num_fields -= deleted;
        self.bytes = self.bytes.saturating_sub(freed);
        if empty {
            self.remove_path(path);
        }
        deleted
    }

    /// Stored paths starting with `prefix`, in byte order.
    pub fn with_prefix<'a>(
        &'a self,
        prefix: &'a [u8],
    ) -> impl Iterator<Item = (&'a Bytes, &'a HashValue)> + 'a {
        self.paths
            .range::<[u8], _>((Bound::Included(prefix), Bound::Unbounded))
            .take_while(move |(path, _)| path.starts_with(prefix))
    }

    /// Whether any stored path starts with `prefix`.
    pub fn has_prefix(&self, prefix: &[u8]) -> bool {
        self.with_prefix(prefix).next().is_some()
    }

    /// Number of stored paths starting with `prefix` (all paths when empty).
    pub fn count_prefix(&self, prefix: &[u8]) -> usize {
        if prefix.is_empty() {
            return self.paths.len();
        }
        self.with_prefix(prefix).count()
    }

    /// Delete every path starting with `prefix`. Returns how many paths were
    /// deleted.
    pub fn remove_subtree(&mut self, prefix: &[u8]) -> usize {
        if prefix.is_empty() {
            let n = self.paths.len();
            *self = Self::new();
            return n;
        }
        // Collecting the keys clones `Bytes` handles, not the path bytes.
        let doomed: Vec<Bytes> = self.with_prefix(prefix).map(|(p, _)| p.clone()).collect();
        for path in &doomed {
            self.remove_path(path);
        }
        doomed.len()
    }

    /// Up to `count` paths in byte order, after `after` (exclusive) when
    /// resuming, restricted to `prefix`. Also reports whether more matching
    /// paths follow.
    pub fn scan_paths(
        &self,
        after: Option<&[u8]>,
        prefix: Option<&[u8]>,
        count: usize,
    ) -> (Vec<Bytes>, bool) {
        let start = match (after, prefix) {
            (Some(after), _) => Bound::Excluded(after),
            (None, Some(prefix)) => Bound::Included(prefix),
            (None, None) => Bound::Unbounded,
        };
        let mut iter = self
            .paths
            .range::<[u8], _>((start, Bound::Unbounded))
            .map(|(p, _)| p)
            .take_while(|p| prefix.is_none_or(|prefix| p.starts_with(prefix)));
        let paths: Vec<Bytes> = iter.by_ref().take(count).cloned().collect();
        // Look one path ahead so a traversal ending exactly at COUNT reports
        // completion now rather than on an extra empty call.
        let more = paths.len() == count && iter.next().is_some();
        (paths, more)
    }

    /// Stored paths that are byte prefixes of `query` (the query itself
    /// included) and at most `max_len` long, deepest first, at most `limit`.
    ///
    /// Each step finds the greatest stored path `p <= q` for the current
    /// bound `q` (initially the query). If `p` is a prefix of `q` it is a
    /// match and the search continues below it; otherwise no stored path
    /// longer than their common prefix can be a prefix of `q` (it would sort
    /// between `p` and `q`), so `q` shrinks to that common prefix.
    pub fn prefixes(&self, query: &[u8], max_len: usize, limit: usize) -> Vec<PrefixMatch<'_>> {
        let mut out = Vec::new();
        let mut q = &query[..query.len().min(max_len)];
        while out.len() < limit {
            let Some((path, payload)) = self
                .paths
                .range::<[u8], _>((Bound::Unbounded, Bound::Included(q)))
                .next_back()
            else {
                break;
            };
            if q.starts_with(path) {
                out.push((path.len(), payload));
                if path.is_empty() {
                    break;
                }
                q = &q[..path.len() - 1];
            } else {
                let common = path.iter().zip(q).take_while(|(a, b)| a == b).count();
                q = &q[..common];
            }
        }
        out
    }

    /// Estimated memory held by the value, in bytes.
    pub fn estimate_memory(&self) -> usize {
        self.bytes + 64
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn b(s: &str) -> Bytes {
        Bytes::copy_from_slice(s.as_bytes())
    }

    fn tree(paths: &[&str]) -> PathHashValue {
        let mut t = PathHashValue::new();
        for p in paths {
            t.set(&b(p), b("f"), b(p));
        }
        t
    }

    fn lengths(t: &PathHashValue, query: &str, max_len: usize, limit: usize) -> Vec<usize> {
        t.prefixes(query.as_bytes(), max_len, limit)
            .into_iter()
            .map(|(len, _)| len)
            .collect()
    }

    #[test]
    fn set_get_and_field_counts() {
        let mut t = PathHashValue::new();
        assert!(t.set(&b("a"), b("f1"), b("v1")));
        assert!(t.set(&b("a"), b("f2"), b("v2")));
        assert!(!t.set(&b("a"), b("f1"), b("v3")));
        assert!(t.set(&b(""), b("root"), b("r")));
        assert_eq!(t.path_count(), 2);
        assert_eq!(t.field_count(), 3);
        assert_eq!(t.get(b"a").unwrap().get(&b("f1")[..]).unwrap(), &b("v3"));
        assert!(t.get(b"ab").is_none());
    }

    #[test]
    fn remove_fields_prunes_empty_paths() {
        let mut t = PathHashValue::new();
        t.set(&b("a"), b("f1"), b("v1"));
        t.set(&b("a"), b("f2"), b("v2"));
        t.set(&b("ab"), b("f"), b("child"));
        assert_eq!(t.remove_fields(b"a", &[b("missing"), b("f1"), b("f1")]), 1);
        assert_eq!(t.remove_fields(b"a", &[b("f2")]), 1);
        assert!(t.get(b"a").is_none());
        assert_eq!(t.path_count(), 1);
        assert_eq!(t.field_count(), 1);
        assert!(t.remove_path(b"ab"));
        assert!(t.is_empty());
        assert_eq!(t.estimate_memory(), 64);
    }

    #[test]
    fn prefix_count_and_subtree_delete() {
        let mut t = tree(&["", "a", "ab", "abc", "abcd", "abx", "b"]);
        assert_eq!(t.count_prefix(b""), 7);
        assert_eq!(t.count_prefix(b"a"), 5);
        assert_eq!(t.count_prefix(b"ab"), 4);
        assert_eq!(t.count_prefix(b"z"), 0);
        assert_eq!(t.remove_subtree(b"ab"), 4);
        let left: Vec<&[u8]> = t.iter().map(|(p, _)| p.as_ref()).collect();
        assert_eq!(left, vec![&b""[..], b"a", b"b"]);
        assert_eq!(t.remove_subtree(b""), 3);
        assert!(t.is_empty());
    }

    #[test]
    fn prefixes_deepest_first_with_limits() {
        let t = tree(&["", "a", "ab", "abc", "abcd"]);
        assert_eq!(
            lengths(&t, "abcde", usize::MAX, usize::MAX),
            [4, 3, 2, 1, 0]
        );
        assert_eq!(lengths(&t, "abcde", 3, 2), [3, 2]);
        assert_eq!(lengths(&t, "abc", 2, usize::MAX), [2, 1, 0]);
        assert_eq!(lengths(&t, "zzz", usize::MAX, usize::MAX), [0]);
        assert_eq!(lengths(&t, "abzz", usize::MAX, 1), [2]);
        let t = tree(&["abc", "abd", "b"]);
        assert_eq!(
            lengths(&t, "abe", usize::MAX, usize::MAX),
            Vec::<usize>::new()
        );
        assert_eq!(lengths(&t, "abdx", usize::MAX, usize::MAX), [3]);
        // Binary paths, with bytes sorting around the query's.
        let mut t = PathHashValue::new();
        for p in [&b"\x00"[..], b"\x00a", b"\x00a\x00\xff", b"\x00b"] {
            t.set(&Bytes::copy_from_slice(p), b("f"), b("v"));
        }
        let got: Vec<usize> = t
            .prefixes(b"\x00a\x00\xffz", usize::MAX, usize::MAX)
            .into_iter()
            .map(|(l, _)| l)
            .collect();
        assert_eq!(got, [4, 2, 1]);
    }

    #[test]
    fn prefixes_match_brute_force() {
        let paths = ["", "a", "aa", "ab", "aba", "abab", "b", "ba", "bab", "abb"];
        let t = tree(&paths);
        for query in ["", "a", "abab", "ababz", "abz", "bab", "c", "aab", "abba"] {
            let mut want: Vec<usize> = paths
                .iter()
                .filter(|p| query.starts_with(*p))
                .map(|p| p.len())
                .collect();
            want.sort_unstable_by(|a, b| b.cmp(a));
            assert_eq!(lengths(&t, query, usize::MAX, usize::MAX), want, "{query}");
        }
    }

    #[test]
    fn scan_paths_resumes_and_stops_at_prefix() {
        let t = tree(&["", "a", "aa", "ab", "b", "c"]);
        let (page, more) = t.scan_paths(None, None, 2);
        assert_eq!(page, vec![b(""), b("a")]);
        assert!(more);
        let (page, more) = t.scan_paths(Some(b"a"), None, 4);
        assert_eq!(page, vec![b("aa"), b("ab"), b("b"), b("c")]);
        assert!(!more);
        let (page, more) = t.scan_paths(None, Some(b"a"), 3);
        assert_eq!(page, vec![b("a"), b("aa"), b("ab")]);
        assert!(!more);
        let (page, more) = t.scan_paths(Some(b"aa"), Some(b"a"), 1);
        assert_eq!(page, vec![b("ab")]);
        assert!(!more);
    }
}
