//! LZF compression, compatible with liblzf as bundled by Redis
//! (`lzf_c.c` / `lzf_d.c`). Redis compresses RDB strings longer than 20 bytes
//! with it (`RDB_ENC_LZF`).
//!
//! Stream format: a sequence of chunks, each starting with a control byte.
//! * `000LLLLL` — literal run of `L + 1` bytes follows.
//! * `LLLooooo oooooooo` — back reference of length `LLL + 2` at offset
//!   `ooooo_oooooooo + 1`; when `LLL == 7` an extra byte follows the control
//!   byte and is added to the length.

const HLOG: u32 = 16;
const HSIZE: usize = 1 << HLOG;
const MAX_LIT: usize = 1 << 5;
const MAX_OFF: usize = 1 << 13;
const MAX_REF: usize = (1 << 8) + (1 << 3);
const EMPTY: usize = usize::MAX;

/// `IDX` with `VERY_FAST` (the hash liblzf is built with in Redis).
#[inline]
fn idx(h: u32) -> usize {
    ((h >> (3 * 8 - HLOG)).wrapping_sub(h.wrapping_mul(5)) as usize) & (HSIZE - 1)
}

/// Compress `input` into at most `max_out` bytes — a faithful port of
/// liblzf's `lzf_compress` (`VERY_FAST`, `HLOG` 16) so output is byte-identical
/// to Redis's. Returns `None` when the output does not fit (callers then
/// store the data uncompressed, like Redis) or `input` is empty.
pub fn compress(input: &[u8], max_out: usize) -> Option<Vec<u8>> {
    let n = input.len();
    if n == 0 || max_out == 0 {
        return None;
    }
    let at = |i: usize| input.get(i).copied().unwrap_or(0) as u32;
    // Slots hold input positions; liblzf's table is not cleared but stale
    // entries can never pass the match checks, so starting empty is
    // equivalent.
    let mut htab = vec![EMPTY; HSIZE];
    // Scratch space: writes are bounds-checked against `max_out` below the
    // same way liblzf checks them, plus a small margin for the run bytes it
    // writes speculatively.
    let mut out = vec![0u8; max_out + 8];
    let mut op = 1usize; // start run
    let mut lit = 0usize;
    let mut ip = 0usize;
    let mut hval: u32 = (at(0) << 8) | at(1);

    while ip + 2 < n {
        hval = (hval << 8) | at(ip + 2);
        let slot = idx(hval);
        let r = htab[slot];
        htab[slot] = ip;

        let matched = r != EMPTY
            && r < ip
            && ip - r - 1 < MAX_OFF
            && r > 0
            && input[r + 2] == input[ip + 2]
            && input[r] == input[ip]
            && input[r + 1] == input[ip + 1];
        if matched {
            let off = ip - r - 1;
            let mut len = 2usize;
            let maxlen = (n - ip - len).min(MAX_REF);

            if op + 3 + 1 >= max_out && op - usize::from(lit == 0) + 3 + 1 >= max_out {
                return None;
            }
            out[op - lit - 1] = (lit as u8).wrapping_sub(1); // stop run
            op -= usize::from(lit == 0); // undo run if length is zero

            let mut done = false;
            if maxlen > 16 {
                for _ in 0..16 {
                    len += 1;
                    if input[r + len] != input[ip + len] {
                        done = true;
                        break;
                    }
                }
            }
            if !done {
                loop {
                    len += 1;
                    if !(len < maxlen && input[r + len] == input[ip + len]) {
                        break;
                    }
                }
            }

            len -= 2; // len is now #octets - 1
            ip += 1;
            if len < 7 {
                out[op] = ((off >> 8) + (len << 5)) as u8;
                op += 1;
            } else {
                out[op] = ((off >> 8) + (7 << 5)) as u8;
                out[op + 1] = (len - 7) as u8;
                op += 2;
            }
            out[op] = off as u8;
            op += 1;
            lit = 0;
            op += 1; // start run

            ip += len + 1;
            if ip + 2 >= n {
                break;
            }
            ip -= 2;
            hval = (at(ip) << 8) | at(ip + 1);
            hval = (hval << 8) | at(ip + 2);
            htab[idx(hval)] = ip;
            ip += 1;
            hval = (hval << 8) | at(ip + 2);
            htab[idx(hval)] = ip;
            ip += 1;
        } else {
            if op >= max_out {
                return None;
            }
            lit += 1;
            out[op] = input[ip];
            op += 1;
            ip += 1;
            if lit == MAX_LIT {
                out[op - lit - 1] = (lit - 1) as u8; // stop run
                lit = 0;
                op += 1; // start run
            }
        }
    }

    if op + 3 > max_out {
        return None;
    }
    while ip < n {
        lit += 1;
        out[op] = input[ip];
        op += 1;
        ip += 1;
        if lit == MAX_LIT {
            out[op - lit - 1] = (lit - 1) as u8;
            lit = 0;
            op += 1;
        }
    }
    out[op - lit - 1] = (lit as u8).wrapping_sub(1); // end run
    op -= usize::from(lit == 0); // undo run if length is zero
    if op > max_out {
        return None;
    }
    out.truncate(op);
    Some(out)
}

/// Decompress `input`, which must expand to exactly `out_len` bytes.
pub fn decompress(input: &[u8], out_len: usize) -> Option<Vec<u8>> {
    let mut out: Vec<u8> = Vec::with_capacity(out_len);
    let mut ip = 0usize;
    while ip < input.len() {
        let ctrl = input[ip] as usize;
        ip += 1;
        if ctrl < (1 << 5) {
            let run = ctrl + 1;
            if ip + run > input.len() || out.len() + run > out_len {
                return None;
            }
            out.extend_from_slice(&input[ip..ip + run]);
            ip += run;
        } else {
            let mut len = ctrl >> 5;
            if len == 7 {
                len += *input.get(ip)? as usize;
                ip += 1;
            }
            let back = ((ctrl & 0x1f) << 8) + *input.get(ip)? as usize + 1;
            ip += 1;
            len += 2;
            if back > out.len() || out.len() + len > out_len {
                return None;
            }
            let start = out.len() - back;
            // Byte-by-byte: the reference may overlap the bytes being written.
            for i in 0..len {
                let b = out[start + i];
                out.push(b);
            }
        }
    }
    (out.len() == out_len).then_some(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn roundtrip(data: &[u8]) {
        let c = compress(data, data.len() + 64).expect("compress");
        assert_eq!(decompress(&c, data.len()).expect("decompress"), data);
    }

    #[test]
    fn roundtrips() {
        roundtrip(b"a");
        roundtrip(b"abc");
        roundtrip(&[b'x'; 1000]);
        roundtrip(b"hello hello hello hello hello world world world");
        let pseudo: Vec<u8> = (0..20_000u32)
            .map(|i| (i.wrapping_mul(7919) % 97) as u8)
            .collect();
        roundtrip(&pseudo);
        let text: Vec<u8> = b"The quick brown fox jumps over the lazy dog. "
            .iter()
            .cycle()
            .take(50_000)
            .copied()
            .collect();
        roundtrip(&text);
    }

    #[test]
    fn repetitive_data_compresses() {
        let data = vec![b'a'; 10_000];
        let c = compress(&data, data.len() - 4).unwrap();
        assert!(c.len() < 200);
    }

    #[test]
    fn incompressible_respects_limit() {
        let data: Vec<u8> = (0..64u8).collect();
        assert!(compress(&data, data.len() - 4).is_none());
    }

    #[test]
    fn rejects_corrupt_input() {
        assert!(decompress(&[0x20, 0x05], 10).is_none()); // back-ref before start
        assert!(decompress(&[0x05, b'a'], 6).is_none()); // truncated literal
    }
}
