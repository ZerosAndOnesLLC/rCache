//! CRC-64 as used by Redis for RDB files and DUMP payloads.
//!
//! Redis uses the "Jones" polynomial (0xad93d23594c935a9) with reflected
//! input and output, an initial value of 0 and no final XOR. The check value
//! is `crc64(b"123456789") == 0xe9c6d914c4b8d9ca`. This is a slicing-by-8
//! table implementation; the tables are built at compile time.

/// The Jones polynomial in reflected (LSB-first) form.
const POLY_REFLECTED: u64 = 0x95ac_9329_ac4b_c9b5;

const fn build_tables() -> [[u64; 256]; 8] {
    let mut tables = [[0u64; 256]; 8];
    let mut i = 0;
    while i < 256 {
        let mut crc = i as u64;
        let mut bit = 0;
        while bit < 8 {
            crc = if crc & 1 == 1 {
                (crc >> 1) ^ POLY_REFLECTED
            } else {
                crc >> 1
            };
            bit += 1;
        }
        tables[0][i] = crc;
        i += 1;
    }
    let mut t = 1;
    while t < 8 {
        let mut i = 0;
        while i < 256 {
            let prev = tables[t - 1][i];
            tables[t][i] = tables[0][(prev & 0xff) as usize] ^ (prev >> 8);
            i += 1;
        }
        t += 1;
    }
    tables
}

static TABLES: [[u64; 256]; 8] = build_tables();

/// Continue a CRC-64 computation over `data`, starting from `crc`.
pub fn crc64_update(mut crc: u64, data: &[u8]) -> u64 {
    let (chunks, rest) = data.as_chunks::<8>();
    for chunk in chunks {
        let v = crc ^ u64::from_le_bytes(*chunk);
        crc = TABLES[7][(v & 0xff) as usize]
            ^ TABLES[6][((v >> 8) & 0xff) as usize]
            ^ TABLES[5][((v >> 16) & 0xff) as usize]
            ^ TABLES[4][((v >> 24) & 0xff) as usize]
            ^ TABLES[3][((v >> 32) & 0xff) as usize]
            ^ TABLES[2][((v >> 40) & 0xff) as usize]
            ^ TABLES[1][((v >> 48) & 0xff) as usize]
            ^ TABLES[0][(v >> 56) as usize];
    }
    for &b in rest {
        crc = TABLES[0][((crc ^ b as u64) & 0xff) as usize] ^ (crc >> 8);
    }
    crc
}

/// CRC-64 (Redis/Jones) of `data`.
pub fn crc64(data: &[u8]) -> u64 {
    crc64_update(0, data)
}

/// `crc64_update(crc, &[0; len])` in O(log len): the state after `len` zero
/// bytes. With a zero initial value and no final XOR the CRC is linear, so
/// `crc(A ^ B) == crc(A) ^ crc(B)` for equal-length inputs; a background
/// save uses this to fix the checksum when it rewrites the file's magic
/// once the content is known (see `persistence::bgsave`).
pub fn crc64_zeros(crc: u64, len: u64) -> u64 {
    // The operator for one zero bit, as a 64x64 matrix over GF(2) (entry
    // `i` is the image of bit `i`), squared up to one byte, then applied by
    // square-and-multiply over the bits of `len`.
    let mut op = [0u64; 64];
    op[0] = POLY_REFLECTED;
    for (i, col) in op.iter_mut().enumerate().skip(1) {
        *col = 1 << (i - 1);
    }
    for _ in 0..3 {
        op = gf2_square(&op);
    }
    let mut crc = crc;
    let mut n = len;
    while n != 0 {
        if n & 1 == 1 {
            crc = gf2_times(&op, crc);
        }
        n >>= 1;
        if n != 0 {
            op = gf2_square(&op);
        }
    }
    crc
}

fn gf2_times(mat: &[u64; 64], mut vec: u64) -> u64 {
    let mut sum = 0;
    let mut i = 0;
    while vec != 0 {
        if vec & 1 == 1 {
            sum ^= mat[i];
        }
        vec >>= 1;
        i += 1;
    }
    sum
}

fn gf2_square(mat: &[u64; 64]) -> [u64; 64] {
    let mut out = [0u64; 64];
    for (o, col) in out.iter_mut().zip(mat) {
        *o = gf2_times(mat, *col);
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn matches_redis_check_value() {
        assert_eq!(crc64(b"123456789"), 0xe9c6_d914_c4b8_d9ca);
    }

    #[test]
    fn incremental_matches_one_shot() {
        let data: Vec<u8> = (0..1000u32).map(|i| (i * 31 % 251) as u8).collect();
        let split = crc64_update(crc64(&data[..333]), &data[333..]);
        assert_eq!(split, crc64(&data));
    }

    #[test]
    fn zeros_matches_byte_by_byte() {
        for len in [0u64, 1, 2, 7, 8, 9, 63, 64, 1000, 4097] {
            for start in [0u64, 1, 0xdead_beef_0123_4567, u64::MAX] {
                let naive = crc64_update(start, &vec![0u8; len as usize]);
                assert_eq!(crc64_zeros(start, len), naive, "len {len} start {start:#x}");
            }
        }
    }

    #[test]
    fn prefix_change_fix_up() {
        // crc(H1 || rest) == crc(H0 || rest) ^ zeros(crc(H0 ^ H1), |rest|).
        let rest: Vec<u8> = (0..5000u32).map(|i| (i * 7 % 253) as u8).collect();
        let (h0, h1) = (b"REDIS0011", b"VALKEY081");
        let mut a = h0.to_vec();
        a.extend_from_slice(&rest);
        let mut b = h1.to_vec();
        b.extend_from_slice(&rest);
        let delta: Vec<u8> = h0.iter().zip(h1).map(|(x, y)| x ^ y).collect();
        let fixed = crc64(&a) ^ crc64_zeros(crc64(&delta), rest.len() as u64);
        assert_eq!(fixed, crc64(&b));
    }
}
