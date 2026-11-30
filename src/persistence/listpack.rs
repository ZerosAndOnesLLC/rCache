//! Listpack encoder/decoder (port of Redis `listpack.c`, the parts needed to
//! serialize and parse RDB blobs).
//!
//! Layout: `<total-bytes u32 LE> <num-elements u16 LE> <entry>* <0xFF>`, where
//! each entry is `<encoding+data> <backlen>`. `num-elements` is 65535 when the
//! count does not fit.

use bytes::Bytes;

const HDR_SIZE: usize = 6;
const EOF: u8 = 0xFF;
const NUMELE_UNKNOWN: u16 = u16::MAX;
/// `LONG_STR_SIZE`: strings this long or longer are never integers.
const LONG_STR_SIZE: usize = 21;

/// One decoded listpack element.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LpEntry<'a> {
    Str(&'a [u8]),
    Int(i64),
}

impl LpEntry<'_> {
    /// The element as bytes (integers rendered in decimal, like `lpGet`).
    pub fn to_bytes(self) -> Bytes {
        match self {
            LpEntry::Str(s) => Bytes::copy_from_slice(s),
            LpEntry::Int(v) => Bytes::from(v.to_string()),
        }
    }

    /// The element as an integer (`lpGetInteger` semantics: strings are
    /// parsed strictly).
    pub fn as_int(self) -> Option<i64> {
        match self {
            LpEntry::Int(v) => Some(v),
            LpEntry::Str(s) => string_to_i64(s),
        }
    }
}

/// `lpStringToInt64` / `string2ll`: strict canonical decimal integer parse.
pub fn string_to_i64(s: &[u8]) -> Option<i64> {
    if s.is_empty() || s.len() >= LONG_STR_SIZE {
        return None;
    }
    if s == b"0" {
        return Some(0);
    }
    let (neg, digits) = match s[0] {
        b'-' => (true, &s[1..]),
        _ => (false, s),
    };
    if digits.is_empty() || !(b'1'..=b'9').contains(&digits[0]) {
        return None;
    }
    let mut v: u64 = 0;
    for &d in digits {
        if !d.is_ascii_digit() {
            return None;
        }
        v = v.checked_mul(10)?.checked_add((d - b'0') as u64)?;
    }
    if neg {
        if v > i64::MAX as u64 + 1 {
            return None;
        }
        Some((v as i64).wrapping_neg())
    } else {
        i64::try_from(v).ok()
    }
}

fn encode_backlen(buf: &mut Vec<u8>, l: usize) {
    let l = l as u64;
    if l <= 127 {
        buf.push(l as u8);
    } else if l < 16383 {
        buf.push((l >> 7) as u8);
        buf.push(((l & 127) | 128) as u8);
    } else if l < 2097151 {
        buf.push((l >> 14) as u8);
        buf.push((((l >> 7) & 127) | 128) as u8);
        buf.push(((l & 127) | 128) as u8);
    } else if l < 268435455 {
        buf.push((l >> 21) as u8);
        buf.push((((l >> 14) & 127) | 128) as u8);
        buf.push((((l >> 7) & 127) | 128) as u8);
        buf.push(((l & 127) | 128) as u8);
    } else {
        buf.push((l >> 28) as u8);
        buf.push((((l >> 21) & 127) | 128) as u8);
        buf.push((((l >> 14) & 127) | 128) as u8);
        buf.push((((l >> 7) & 127) | 128) as u8);
        buf.push(((l & 127) | 128) as u8);
    }
}

fn backlen_size(l: usize) -> usize {
    match l {
        0..=127 => 1,
        128..=16382 => 2,
        16383..=2097150 => 3,
        2097151..=268435454 => 4,
        _ => 5,
    }
}

/// Builds a listpack by appending elements at the tail.
pub struct ListpackBuilder {
    buf: Vec<u8>,
    count: usize,
}

impl Default for ListpackBuilder {
    fn default() -> Self {
        Self::new()
    }
}

impl ListpackBuilder {
    pub fn new() -> Self {
        let mut buf = Vec::with_capacity(64);
        buf.extend_from_slice(&[0u8; HDR_SIZE]);
        Self { buf, count: 0 }
    }

    /// Append a string, stored as an integer when it is a canonical integer
    /// (`lpAppend`).
    pub fn push_str(&mut self, s: &[u8]) {
        if let Some(v) = string_to_i64(s) {
            self.push_int(v);
            return;
        }
        let start = self.buf.len();
        let len = s.len();
        if len < 64 {
            self.buf.push(0x80 | len as u8);
        } else if len < 4096 {
            self.buf.push(0xE0 | (len >> 8) as u8);
            self.buf.push((len & 0xff) as u8);
        } else {
            self.buf.push(0xF0);
            self.buf.extend_from_slice(&(len as u32).to_le_bytes());
        }
        self.buf.extend_from_slice(s);
        let enc_len = self.buf.len() - start;
        encode_backlen(&mut self.buf, enc_len);
        self.count += 1;
    }

    /// Append an integer (`lpAppendInteger`).
    pub fn push_int(&mut self, v: i64) {
        let start = self.buf.len();
        if (0..=127).contains(&v) {
            self.buf.push(v as u8);
        } else if (-4096..=4095).contains(&v) {
            let u = (v as u64) & 0x1fff;
            self.buf.push(0xC0 | (u >> 8) as u8);
            self.buf.push((u & 0xff) as u8);
        } else if (-32768..=32767).contains(&v) {
            self.buf.push(0xF1);
            self.buf.extend_from_slice(&(v as i16).to_le_bytes());
        } else if (-8388608..=8388607).contains(&v) {
            self.buf.push(0xF2);
            self.buf.extend_from_slice(&(v as i32).to_le_bytes()[..3]);
        } else if (i32::MIN as i64..=i32::MAX as i64).contains(&v) {
            self.buf.push(0xF3);
            self.buf.extend_from_slice(&(v as i32).to_le_bytes());
        } else {
            self.buf.push(0xF4);
            self.buf.extend_from_slice(&v.to_le_bytes());
        }
        let enc_len = self.buf.len() - start;
        encode_backlen(&mut self.buf, enc_len);
        self.count += 1;
    }

    pub fn len(&self) -> usize {
        self.count
    }

    pub fn is_empty(&self) -> bool {
        self.count == 0
    }

    /// Current encoded size including header and the EOF byte.
    pub fn bytes(&self) -> usize {
        self.buf.len() + 1
    }

    pub fn finish(mut self) -> Vec<u8> {
        self.buf.push(EOF);
        let total = self.buf.len() as u32;
        self.buf[0..4].copy_from_slice(&total.to_le_bytes());
        let n = if self.count < NUMELE_UNKNOWN as usize {
            self.count as u16
        } else {
            NUMELE_UNKNOWN
        };
        self.buf[4..6].copy_from_slice(&n.to_le_bytes());
        self.buf
    }
}

fn sign_extend(uval: u64, bits: u32) -> i64 {
    let shift = 64 - bits;
    ((uval << shift) as i64) >> shift
}

/// Decode the entry starting at `p`: returns the element and the offset of
/// the next entry.
fn decode_at(lp: &[u8], p: usize) -> Option<(LpEntry<'_>, usize)> {
    let b = *lp.get(p)?;
    let get = |from: usize, n: usize| lp.get(from..from + n);
    let (entry, enc_len) = if b & 0x80 == 0 {
        (LpEntry::Int((b & 0x7f) as i64), 1)
    } else if b & 0xC0 == 0x80 {
        let len = (b & 0x3f) as usize;
        (LpEntry::Str(get(p + 1, len)?), 1 + len)
    } else if b & 0xE0 == 0xC0 {
        let u = (((b & 0x1f) as u64) << 8) | *lp.get(p + 1)? as u64;
        (LpEntry::Int(sign_extend(u, 13)), 2)
    } else if b & 0xF0 == 0xE0 {
        let len = (((b & 0x0f) as usize) << 8) | *lp.get(p + 1)? as usize;
        (LpEntry::Str(get(p + 2, len)?), 2 + len)
    } else {
        match b {
            0xF0 => {
                let len = u32::from_le_bytes(get(p + 1, 4)?.try_into().ok()?) as usize;
                (LpEntry::Str(get(p + 5, len)?), 5 + len)
            }
            0xF1 => {
                let v = i16::from_le_bytes(get(p + 1, 2)?.try_into().ok()?);
                (LpEntry::Int(v as i64), 3)
            }
            0xF2 => {
                let d = get(p + 1, 3)?;
                let u = d[0] as u64 | (d[1] as u64) << 8 | (d[2] as u64) << 16;
                (LpEntry::Int(sign_extend(u, 24)), 4)
            }
            0xF3 => {
                let v = i32::from_le_bytes(get(p + 1, 4)?.try_into().ok()?);
                (LpEntry::Int(v as i64), 5)
            }
            0xF4 => {
                let v = i64::from_le_bytes(get(p + 1, 8)?.try_into().ok()?);
                (LpEntry::Int(v), 9)
            }
            _ => return None,
        }
    };
    let next = p + enc_len + backlen_size(enc_len);
    (next < lp.len()).then_some((entry, next))
}

/// Total encoded size (including backlen) of the entry starting at `p`.
pub fn entry_size(lp: &[u8], p: usize) -> Option<usize> {
    decode_at(lp, p).map(|(_, next)| next - p)
}

/// Parse a whole listpack blob into its elements, validating the header,
/// the bounds of every entry and the terminator.
pub fn parse(lp: &[u8]) -> Option<Vec<LpEntry<'_>>> {
    if lp.len() < HDR_SIZE + 1 {
        return None;
    }
    let total = u32::from_le_bytes(lp[0..4].try_into().ok()?) as usize;
    if total != lp.len() || lp[lp.len() - 1] != EOF {
        return None;
    }
    let declared = u16::from_le_bytes(lp[4..6].try_into().ok()?);
    let mut out = Vec::with_capacity(if declared == NUMELE_UNKNOWN {
        16
    } else {
        declared as usize
    });
    let mut p = HDR_SIZE;
    while lp[p] != EOF {
        let (entry, next) = decode_at(lp, p)?;
        out.push(entry);
        p = next;
    }
    if p != lp.len() - 1 {
        return None;
    }
    if declared != NUMELE_UNKNOWN && declared as usize != out.len() {
        return None;
    }
    Some(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrip_mixed() {
        let ints = [
            0i64,
            127,
            128,
            -1,
            -4096,
            4095,
            -4097,
            32767,
            -32768,
            40000,
            -8388608,
            8388607,
            8388608,
            i32::MIN as i64,
            i32::MAX as i64,
            i64::MIN,
            i64::MAX,
        ];
        let long = vec![b'x'; 5000];
        let mid = vec![b'y'; 300];
        let mut b = ListpackBuilder::new();
        for v in ints {
            b.push_int(v);
        }
        b.push_str(b"hello");
        b.push_str(&mid);
        b.push_str(&long);
        b.push_str(b"");
        b.push_str(b"007");
        let lp = b.finish();
        let entries = parse(&lp).unwrap();
        for (i, v) in ints.iter().enumerate() {
            assert_eq!(entries[i], LpEntry::Int(*v));
        }
        let n = ints.len();
        assert_eq!(entries[n], LpEntry::Str(b"hello"));
        assert_eq!(entries[n + 1], LpEntry::Str(&mid));
        assert_eq!(entries[n + 2], LpEntry::Str(&long));
        assert_eq!(entries[n + 3], LpEntry::Str(b""));
        assert_eq!(entries[n + 4], LpEntry::Str(b"007"));
    }

    #[test]
    fn strict_integer_parse() {
        assert_eq!(string_to_i64(b"-9223372036854775808"), Some(i64::MIN));
        assert_eq!(string_to_i64(b"9223372036854775808"), None);
        assert_eq!(string_to_i64(b"-0"), None);
        assert_eq!(string_to_i64(b"01"), None);
        assert_eq!(string_to_i64(b"+1"), None);
        assert_eq!(string_to_i64(b"12a"), None);
    }

    #[test]
    fn rejects_bad_blobs() {
        assert!(parse(&[]).is_none());
        let mut lp = ListpackBuilder::new();
        lp.push_str(b"abc");
        let mut lp = lp.finish();
        lp[0] = 99;
        assert!(parse(&lp).is_none());
    }
}
