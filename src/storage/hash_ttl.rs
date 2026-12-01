//! Hash field expiration (Valkey 9): per-field absolute expiry times.
//!
//! A hash with no volatile field carries no TTL state at all (`ttl` is
//! `None`), so plain hashes pay one branch on reads. A volatile hash keeps
//! field -> expiry plus an ordered (expiry, field) index, so finding expired
//! fields is O(log n) per field and never scans the hash.
//!
//! As in Valkey, an expired field that has not been reclaimed yet is
//! invisible to reads (and to conditional writes), but still counts in
//! HLEN; it is deleted by the active expiry cycle or overwritten by a write.
//! Times are Unix milliseconds. Visibility follows `timestampIsExpired`
//! (expired once now > expiry); writes that set a time use
//! `checkAlreadyExpired` (expiry <= now deletes at once).

use bytes::Bytes;
use std::collections::{BTreeSet, HashMap};

use super::encoding::HashValue;

/// Expiry state of the volatile fields of one hash.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct FieldTtl {
    at: HashMap<Bytes, i64>,
    order: BTreeSet<(i64, Bytes)>,
}

/// HEXPIRE-family per-field results (Valkey's expiryModificationResult).
pub const FIELD_NOT_EXIST: i64 = -2;
pub const FIELD_NO_EXPIRY: i64 = -1;
pub const FIELD_CONDITION_FAILED: i64 = 0;
pub const FIELD_UPDATED: i64 = 1;
pub const FIELD_EXPIRED_NOW: i64 = 2;

/// NX / XX / GT / LT conditions of the HEXPIRE family.
#[derive(Clone, Copy, Default)]
pub struct ExpireCond {
    pub nx: bool,
    pub xx: bool,
    pub gt: bool,
    pub lt: bool,
}

/// What `set_field` did to the field it wrote.
pub struct SetOutcome {
    /// The field existed (and was visible) before.
    pub updated: bool,
    /// The field existed but had expired: it was overwritten as if it had
    /// been reclaimed first (counts as an expired field).
    pub expired_overwritten: bool,
}

#[inline]
fn now_ms() -> i64 {
    super::clock::now_unix_ms()
}

impl HashValue {
    /// Whether any field has an expiry.
    #[inline]
    pub fn has_volatile(&self) -> bool {
        self.ttl.is_some()
    }

    /// Number of fields with an expiry.
    pub fn volatile_len(&self) -> usize {
        self.ttl.as_ref().map_or(0, |t| t.at.len())
    }

    /// The stored expiry of a field, expired or not.
    #[inline]
    pub fn field_expiry(&self, field: &[u8]) -> Option<i64> {
        self.ttl.as_ref()?.at.get(field).copied()
    }

    /// Fields with an expiry, with their expiry (for persistence).
    pub fn field_expiries(&self) -> impl Iterator<Item = (&Bytes, i64)> + '_ {
        self.ttl
            .iter()
            .flat_map(|t| t.at.iter().map(|(f, &at)| (f, at)))
    }

    /// Earliest field expiry.
    pub fn next_field_expiry(&self) -> Option<i64> {
        self.ttl.as_ref()?.order.first().map(|(at, _)| *at)
    }

    #[inline]
    fn expired_at(&self, field: &[u8], now: i64) -> bool {
        match &self.ttl {
            Some(t) => t.at.get(field).is_some_and(|&at| now > at),
            None => false,
        }
    }

    /// The value of a field unless it is missing or expired.
    #[inline]
    pub fn get_live(&self, field: &[u8]) -> Option<&Bytes> {
        let v = self.items.get(field)?;
        if self.ttl.is_some() && self.expired_at(field, now_ms()) {
            return None;
        }
        Some(v)
    }

    /// Whether a field exists and has not expired.
    #[inline]
    pub fn contains_live(&self, field: &[u8]) -> bool {
        self.get_live(field).is_some()
    }

    /// Fields and values, skipping expired fields.
    pub fn live_iter(&self) -> impl Iterator<Item = (&Bytes, &Bytes)> + '_ {
        let now = if self.ttl.is_some() { now_ms() } else { 0 };
        self.items
            .iter()
            .filter(move |(f, _)| self.ttl.is_none() || !self.expired_at(f, now))
    }

    /// Number of fields that have not expired.
    pub fn live_len(&self) -> usize {
        match &self.ttl {
            None => self.items.len(),
            Some(t) => {
                let now = now_ms();
                // Expired fields are a prefix of the expiry order.
                let expired = t.order.iter().take_while(|(at, _)| now > *at).count();
                self.items.len() - expired
            }
        }
    }

    /// Drop a field's expiry. Returns the expiry it had.
    pub(super) fn clear_field_ttl(&mut self, field: &[u8]) -> Option<i64> {
        let t = self.ttl.as_mut()?;
        let (f, at) = t.at.remove_entry(field)?;
        t.order.remove(&(at, f));
        if t.at.is_empty() {
            self.ttl = None;
        }
        Some(at)
    }

    /// Set a field's expiry (the field must exist).
    fn put_field_ttl(&mut self, field: Bytes, at: i64) {
        let t = self.ttl.get_or_insert_with(Default::default);
        if let Some(old) = t.at.insert(field.clone(), at) {
            t.order.remove(&(old, field.clone()));
        }
        t.order.insert((at, field));
    }

    /// Restore a field expiry while loading (RDB, RESTORE).
    pub fn load_field_expiry(&mut self, field: Bytes, at: i64) {
        if self.items.contains_key(&field) {
            self.put_field_ttl(field, at);
        }
    }

    /// Valkey's hashTypeSet: write a field with an expiry (None = none).
    /// With `keep_ttl` a live field keeps its current expiry. Writing over
    /// an expired field treats it as reclaimed first. `now` is the command
    /// time, or `i64::MIN` while loading (nothing is expired then).
    pub fn set_field(
        &mut self,
        field: Bytes,
        value: Bytes,
        expiry: Option<i64>,
        keep_ttl: bool,
        now: i64,
    ) -> SetOutcome {
        if self.ttl.is_none() && expiry.is_none() {
            let old = self.insert(field, value);
            return SetOutcome {
                updated: old.is_some(),
                expired_overwritten: false,
            };
        }
        let old_expiry = self.field_expiry(&field);
        let exists = self.items.contains_key(&field);
        let expired = exists && old_expiry.is_some_and(|at| at <= now);
        let new_expiry = if keep_ttl && !expired {
            old_expiry
        } else {
            expiry
        };
        // insert() drops the old expiry.
        self.insert(field.clone(), value);
        if let Some(at) = new_expiry {
            self.put_field_ttl(field, at);
        }
        SetOutcome {
            updated: exists && !expired,
            expired_overwritten: expired,
        }
    }

    /// Delete a visible field (an expired one is left to the expiry cycle).
    pub fn delete_live(&mut self, field: &[u8]) -> bool {
        if self.ttl.is_some() && self.expired_at(field, now_ms()) {
            return false;
        }
        self.remove(field).is_some()
    }

    /// HEXPIRE for one field (Valkey's hashTypeSetExpire): FIELD_NOT_EXIST,
    /// FIELD_CONDITION_FAILED, FIELD_UPDATED, or FIELD_EXPIRED_NOW when
    /// `when` is not in the future (the field is deleted).
    pub fn set_field_expire(
        &mut self,
        field: &Bytes,
        when: i64,
        cond: ExpireCond,
        now: i64,
    ) -> i64 {
        if self.get_live(field).is_none() {
            return FIELD_NOT_EXIST;
        }
        let current = self.field_expiry(field);
        if (cond.nx && current.is_some())
            || (cond.xx && current.is_none())
            || (cond.gt && current.is_none_or(|cur| when <= cur))
            || (cond.lt && current.is_some_and(|cur| when >= cur))
        {
            return FIELD_CONDITION_FAILED;
        }
        if when <= now {
            self.remove(field);
            return FIELD_EXPIRED_NOW;
        }
        self.put_field_ttl(field.clone(), when);
        FIELD_UPDATED
    }

    /// HPERSIST for one field: FIELD_NOT_EXIST, FIELD_NO_EXPIRY or
    /// FIELD_UPDATED.
    pub fn persist_field(&mut self, field: &[u8]) -> i64 {
        if self.get_live(field).is_none() {
            return FIELD_NOT_EXIST;
        }
        match self.clear_field_ttl(field) {
            Some(_) => FIELD_UPDATED,
            None => FIELD_NO_EXPIRY,
        }
    }

    /// Remove up to `max` fields whose expiry is before `now` (earliest
    /// first) and return them.
    pub fn reap_expired(&mut self, now: i64, max: usize) -> Vec<Bytes> {
        let mut out = Vec::new();
        while out.len() < max {
            let Some((at, field)) = self.ttl.as_ref().and_then(|t| t.order.first().cloned()) else {
                break;
            };
            if at > now {
                break;
            }
            self.remove(&field);
            out.push(field);
        }
        out
    }

    /// Memory held by the expiry index.
    pub(super) fn ttl_memory(&self) -> usize {
        self.ttl
            .as_ref()
            .map_or(0, |t| t.at.keys().map(|f| f.len() + 96).sum::<usize>() + 64)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn b(s: &str) -> Bytes {
        Bytes::from(s.to_string())
    }

    #[test]
    fn expiry_hides_fields_but_keeps_length() {
        let mut h = HashValue::new();
        h.insert(b("a"), b("1"));
        h.insert(b("b"), b("2"));
        let now = now_ms();
        assert_eq!(
            h.set_field_expire(&b("a"), now - 10 + 1_000_000, ExpireCond::default(), now),
            FIELD_UPDATED
        );
        assert!(h.has_volatile());
        h.load_field_expiry(b("b"), now - 5);
        assert!(h.get_live(b"b").is_none());
        assert_eq!(h.len(), 2);
        assert_eq!(h.live_len(), 1);
        assert_eq!(h.reap_expired(now, 10), vec![b("b")]);
        assert_eq!(h.len(), 1);
        assert_eq!(h.persist_field(b"a"), FIELD_UPDATED);
        assert!(!h.has_volatile());
        assert_eq!(h.persist_field(b"a"), FIELD_NO_EXPIRY);
    }

    #[test]
    fn overwrite_expired_field() {
        let mut h = HashValue::new();
        h.insert(b("a"), b("1"));
        h.load_field_expiry(b("a"), 5);
        let out = h.set_field(b("a"), b("2"), None, true, 10);
        assert!(out.expired_overwritten && !out.updated);
        assert!(!h.has_volatile());
    }
}
