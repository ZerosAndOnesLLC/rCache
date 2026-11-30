//! Decoders for the legacy compact encodings found in RDB files written by
//! older Redis versions: ziplist (`ziplist.c`, RDB < 10), zipmap (`zipmap.c`,
//! Redis < 2.6) and intset (`intset.c`, still current). Intsets can also be
//! encoded since Redis 7.2 still writes `RDB_TYPE_SET_INTSET`.

use bytes::Bytes;

const ZIP_END: u8 = 0xFF;
const ZIP_BIG_PREVLEN: u8 = 254;
const ZIPLIST_HEADER_SIZE: usize = 10;

/// Parse a ziplist blob into its elements (integers rendered in decimal).
pub fn parse_ziplist(zl: &[u8]) -> Option<Vec<Bytes>> {
    if zl.len() < ZIPLIST_HEADER_SIZE + 1 {
        return None;
    }
    let zlbytes = u32::from_le_bytes(zl[0..4].try_into().ok()?) as usize;
    if zlbytes != zl.len() || zl[zl.len() - 1] != ZIP_END {
        return None;
    }
    let zllen = u16::from_le_bytes(zl[8..10].try_into().ok()?);
    let mut out = Vec::with_capacity(if zllen == u16::MAX {
        16
    } else {
        zllen as usize
    });
    let mut p = ZIPLIST_HEADER_SIZE;
    while *zl.get(p)? != ZIP_END {
        // prevlen
        p += if zl[p] < ZIP_BIG_PREVLEN { 1 } else { 5 };
        let enc = *zl.get(p)?;
        let get = |from: usize, n: usize| zl.get(from..from + n);
        let (value, size) = match enc >> 6 {
            0 => {
                let len = (enc & 0x3f) as usize;
                (Bytes::copy_from_slice(get(p + 1, len)?), 1 + len)
            }
            1 => {
                let len = (((enc & 0x3f) as usize) << 8) | *zl.get(p + 1)? as usize;
                (Bytes::copy_from_slice(get(p + 2, len)?), 2 + len)
            }
            2 => {
                let len = u32::from_be_bytes(get(p + 1, 4)?.try_into().ok()?) as usize;
                (Bytes::copy_from_slice(get(p + 5, len)?), 5 + len)
            }
            _ => {
                let (v, n): (i64, usize) = match enc {
                    0xC0 => (
                        i16::from_le_bytes(get(p + 1, 2)?.try_into().ok()?) as i64,
                        2,
                    ),
                    0xD0 => (
                        i32::from_le_bytes(get(p + 1, 4)?.try_into().ok()?) as i64,
                        4,
                    ),
                    0xE0 => (i64::from_le_bytes(get(p + 1, 8)?.try_into().ok()?), 8),
                    0xF0 => {
                        let d = get(p + 1, 3)?;
                        let u = (d[0] as u32) | (d[1] as u32) << 8 | (d[2] as u32) << 16;
                        (((u << 8) as i32 >> 8) as i64, 3)
                    }
                    0xFE => (*zl.get(p + 1)? as i8 as i64, 1),
                    0xF1..=0xFD => (((enc & 0x0f) as i64) - 1, 0),
                    _ => return None,
                };
                (Bytes::from(v.to_string()), 1 + n)
            }
        };
        out.push(value);
        p += size;
    }
    if p != zl.len() - 1 {
        return None;
    }
    if zllen != u16::MAX && zllen as usize != out.len() {
        return None;
    }
    Some(out)
}

/// Parse a zipmap blob into field/value pairs.
pub fn parse_zipmap(zm: &[u8]) -> Option<Vec<(Bytes, Bytes)>> {
    fn read_len(zm: &[u8], p: &mut usize) -> Option<usize> {
        let b = *zm.get(*p)?;
        if b < 254 {
            *p += 1;
            Some(b as usize)
        } else if b == 254 {
            let v = u32::from_le_bytes(zm.get(*p + 1..*p + 5)?.try_into().ok()?);
            *p += 5;
            Some(v as usize)
        } else {
            None
        }
    }
    let mut p = 1; // skip zmlen
    let mut out = Vec::new();
    loop {
        if *zm.get(p)? == 0xFF {
            break;
        }
        let klen = read_len(zm, &mut p)?;
        let key = Bytes::copy_from_slice(zm.get(p..p + klen)?);
        p += klen;
        let vlen = read_len(zm, &mut p)?;
        let free = *zm.get(p)? as usize;
        p += 1;
        let val = Bytes::copy_from_slice(zm.get(p..p + vlen)?);
        p += vlen + free;
        out.push((key, val));
    }
    (p == zm.len() - 1).then_some(out)
}

/// Parse an intset blob: `<encoding u32 LE> <length u32 LE> <values LE>`.
pub fn parse_intset(is: &[u8]) -> Option<Vec<i64>> {
    let enc = u32::from_le_bytes(is.get(0..4)?.try_into().ok()?) as usize;
    let len = u32::from_le_bytes(is.get(4..8)?.try_into().ok()?) as usize;
    if !matches!(enc, 2 | 4 | 8) || is.len() != 8 + enc.checked_mul(len)? {
        return None;
    }
    let mut out = Vec::with_capacity(len);
    for chunk in is[8..].chunks_exact(enc) {
        out.push(match enc {
            2 => i16::from_le_bytes(chunk.try_into().ok()?) as i64,
            4 => i32::from_le_bytes(chunk.try_into().ok()?) as i64,
            _ => i64::from_le_bytes(chunk.try_into().ok()?),
        });
    }
    // Intsets are sorted and unique.
    if out.windows(2).any(|w| w[0] >= w[1]) {
        return None;
    }
    Some(out)
}

/// Encode sorted, unique integers as an intset blob.
pub fn build_intset(values: &[i64]) -> Vec<u8> {
    let enc: usize = if values
        .iter()
        .all(|&v| (i16::MIN as i64..=i16::MAX as i64).contains(&v))
    {
        2
    } else if values
        .iter()
        .all(|&v| (i32::MIN as i64..=i32::MAX as i64).contains(&v))
    {
        4
    } else {
        8
    };
    let mut out = Vec::with_capacity(8 + enc * values.len());
    out.extend_from_slice(&(enc as u32).to_le_bytes());
    out.extend_from_slice(&(values.len() as u32).to_le_bytes());
    for &v in values {
        match enc {
            2 => out.extend_from_slice(&(v as i16).to_le_bytes()),
            4 => out.extend_from_slice(&(v as i32).to_le_bytes()),
            _ => out.extend_from_slice(&v.to_le_bytes()),
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn intset_roundtrip() {
        for vals in [
            vec![1i64, 2, 3],
            vec![-70000, 5],
            vec![i64::MIN, 0, i64::MAX],
        ] {
            assert_eq!(parse_intset(&build_intset(&vals)).unwrap(), vals);
        }
        assert!(parse_intset(&build_intset(&[3, 1])).is_none());
    }

    #[test]
    fn ziplist_basic() {
        // Hand-built ziplist: "ab", 12 (immediate), 300 (int16).
        let mut entries = Vec::new();
        entries.extend_from_slice(&[0x00, 0x02, b'a', b'b']);
        entries.extend_from_slice(&[0x04, 0xF1 + 12]);
        entries.extend_from_slice(&[0x02, 0xC0, 0x2C, 0x01]);
        let total = 10 + entries.len() + 1;
        let mut zl = Vec::new();
        zl.extend_from_slice(&(total as u32).to_le_bytes());
        zl.extend_from_slice(&0u32.to_le_bytes());
        zl.extend_from_slice(&3u16.to_le_bytes());
        zl.extend_from_slice(&entries);
        zl.push(0xFF);
        let v = parse_ziplist(&zl).unwrap();
        assert_eq!(
            v,
            vec![Bytes::from("ab"), Bytes::from("12"), Bytes::from("300")]
        );
    }
}
