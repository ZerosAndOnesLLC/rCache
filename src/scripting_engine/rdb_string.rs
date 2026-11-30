//! The pieces of the RDB encoding used by FUNCTION DUMP / FUNCTION RESTORE:
//! the opcode-tagged library payload, RDB string encoding (including the
//! integer and LZF-compressed forms Redis may emit) and the version + CRC64
//! trailer shared with DUMP.

/// RDB opcode preceding each library in a FUNCTION DUMP payload.
pub(crate) const OPCODE_FUNCTION2: u8 = 245;
/// Function format of Redis 7.0 release candidates (rejected, as in Redis).
pub(crate) const OPCODE_FUNCTION_PRE_GA: u8 = 246;
/// RDB version written in the payload trailer (Redis 7.2).
pub(crate) const RDB_VERSION: u16 = 11;

pub(crate) fn write_len(out: &mut Vec<u8>, len: usize) {
    if len < 1 << 6 {
        out.push(len as u8);
    } else if len < 1 << 14 {
        out.push(0x40 | (len >> 8) as u8);
        out.push(len as u8);
    } else if len <= u32::MAX as usize {
        out.push(0x80);
        out.extend_from_slice(&(len as u32).to_be_bytes());
    } else {
        out.push(0x81);
        out.extend_from_slice(&(len as u64).to_be_bytes());
    }
}

pub(crate) fn write_string(out: &mut Vec<u8>, s: &[u8]) {
    write_len(out, s.len());
    out.extend_from_slice(s);
}

/// Append the RDB version and CRC64 trailer.
pub(crate) fn seal(mut payload: Vec<u8>) -> Vec<u8> {
    payload.extend_from_slice(&RDB_VERSION.to_le_bytes());
    let crc = crate::persistence::rdb::crc64_compute(&payload);
    payload.extend_from_slice(&crc.to_le_bytes());
    payload
}

/// Verify the trailer; returns the body without it.
pub(crate) fn verify(payload: &[u8]) -> Option<&[u8]> {
    if payload.len() < 10 {
        return None;
    }
    let footer = payload.len() - 10;
    let version = u16::from_le_bytes([payload[footer], payload[footer + 1]]);
    if version > RDB_VERSION {
        return None;
    }
    let crc_start = payload.len() - 8;
    let stored = u64::from_le_bytes(payload[crc_start..].try_into().ok()?);
    if crate::persistence::rdb::crc64_compute(&payload[..crc_start]) != stored {
        return None;
    }
    Some(&payload[..footer])
}

/// Cursor over an RDB body.
pub(crate) struct Reader<'a> {
    data: &'a [u8],
    pos: usize,
}

impl<'a> Reader<'a> {
    pub(crate) fn new(data: &'a [u8]) -> Self {
        Self { data, pos: 0 }
    }

    pub(crate) fn at_end(&self) -> bool {
        self.pos >= self.data.len()
    }

    pub(crate) fn byte(&mut self) -> Option<u8> {
        let b = *self.data.get(self.pos)?;
        self.pos += 1;
        Some(b)
    }

    fn take(&mut self, n: usize) -> Option<&'a [u8]> {
        let end = self.pos.checked_add(n)?;
        let s = self.data.get(self.pos..end)?;
        self.pos = end;
        Some(s)
    }

    /// Length, or `Err(encoding)` for the special string encodings.
    fn len(&mut self) -> Option<Result<usize, u8>> {
        let b = self.byte()?;
        Some(match b >> 6 {
            0 => Ok((b & 0x3f) as usize),
            1 => Ok((((b & 0x3f) as usize) << 8) | self.byte()? as usize),
            2 => match b {
                0x80 => Ok(u32::from_be_bytes(self.take(4)?.try_into().ok()?) as usize),
                0x81 => {
                    Ok(usize::try_from(u64::from_be_bytes(self.take(8)?.try_into().ok()?)).ok()?)
                }
                _ => return None,
            },
            _ => Err(b & 0x3f),
        })
    }

    pub(crate) fn string(&mut self) -> Option<Vec<u8>> {
        match self.len()? {
            Ok(n) => Some(self.take(n)?.to_vec()),
            Err(0) => Some((self.byte()? as i8).to_string().into_bytes()),
            Err(1) => Some(
                i16::from_le_bytes(self.take(2)?.try_into().ok()?)
                    .to_string()
                    .into_bytes(),
            ),
            Err(2) => Some(
                i32::from_le_bytes(self.take(4)?.try_into().ok()?)
                    .to_string()
                    .into_bytes(),
            ),
            Err(3) => {
                let clen = self.len()?.ok()?;
                let len = self.len()?.ok()?;
                lzf_decompress(self.take(clen)?, len)
            }
            Err(_) => None,
        }
    }
}

/// LZF decompression (the format Redis uses for compressed RDB strings).
fn lzf_decompress(input: &[u8], out_len: usize) -> Option<Vec<u8>> {
    let mut out = Vec::with_capacity(out_len);
    let mut i = 0;
    while i < input.len() {
        let ctrl = input[i] as usize;
        i += 1;
        if ctrl < 32 {
            let n = ctrl + 1;
            out.extend_from_slice(input.get(i..i + n)?);
            i += n;
        } else {
            let mut len = ctrl >> 5;
            if len == 7 {
                len += *input.get(i)? as usize;
                i += 1;
            }
            let back = ((ctrl & 0x1f) << 8) + *input.get(i)? as usize + 1;
            i += 1;
            let start = out.len().checked_sub(back)?;
            for k in 0..len + 2 {
                let b = out[start + k];
                out.push(b);
            }
        }
        if out.len() > out_len {
            return None;
        }
    }
    (out.len() == out_len).then_some(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn string_round_trip() {
        for len in [0usize, 10, 63, 64, 300, 20_000] {
            let s = vec![b'x'; len];
            let mut buf = Vec::new();
            write_string(&mut buf, &s);
            let mut r = Reader::new(&buf);
            assert_eq!(r.string().unwrap(), s);
            assert!(r.at_end());
        }
    }

    #[test]
    fn seal_and_verify() {
        let sealed = seal(vec![1, 2, 3]);
        assert_eq!(verify(&sealed), Some(&[1u8, 2, 3][..]));
        let mut bad = sealed.clone();
        bad[0] ^= 1;
        assert!(verify(&bad).is_none());
        assert!(verify(b"bad_payload").is_none());
    }

    #[test]
    fn lzf_literal_and_backref() {
        // literal "ab", then a back reference of length 4 at distance 2: "ababab"
        let data = [1, b'a', b'b', 0x40, 1];
        assert_eq!(lzf_decompress(&data, 6).unwrap(), b"ababab");
    }
}
