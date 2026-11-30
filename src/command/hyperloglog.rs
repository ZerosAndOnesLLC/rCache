//! HyperLogLog commands using Redis' exact on-disk representation
//! (hyperloglog.c): a 16-byte header ("HYLL", encoding, 3 unused bytes, an
//! 8-byte little-endian cached cardinality whose top bit marks it stale),
//! followed by either 16384 packed 6-bit registers (dense) or the sparse
//! ZERO / XZERO / VAL opcode stream. Values are interchangeable with Redis
//! (GETRANGE/SETRANGE/DUMP of the string see the same bytes), corrupted
//! values are detected the same way, and cardinalities match Redis'.

use super::registry::CommandContext;
use crate::notification as notify;
use crate::protocol::RespValue;
use crate::storage::RedisObject;
use bytes::Bytes;

const HLL_P: u32 = 14;
const HLL_Q: u32 = 64 - HLL_P;
const HLL_REGISTERS: usize = 1 << HLL_P;
const HLL_P_MASK: u64 = (HLL_REGISTERS - 1) as u64;
const HLL_BITS: usize = 6;
const HLL_REGISTER_MAX: u8 = (1 << HLL_BITS) - 1;
const HLL_HDR_SIZE: usize = 16;
const HLL_DENSE_SIZE: usize = HLL_HDR_SIZE + (HLL_REGISTERS * HLL_BITS).div_ceil(8);
const HLL_DENSE: u8 = 0;
const HLL_SPARSE: u8 = 1;
const HLL_MAX_ENCODING: u8 = 1;
const HLL_ALPHA_INF: f64 = 0.721_347_520_444_481_7;

const SPARSE_VAL_MAX_VALUE: u8 = 32;
const SPARSE_VAL_MAX_LEN: usize = 4;
const SPARSE_ZERO_MAX_LEN: usize = 64;
const SPARSE_XZERO_MAX_LEN: usize = 16384;
/// Default `hll-sparse-max-bytes`.
const DEFAULT_SPARSE_MAX_BYTES: usize = 3000;

const ERR_INVALID: &str = "INVALIDOBJ Corrupted HLL object detected";
const ERR_NOT_HLL: &str = "WRONGTYPE Key is not a valid HyperLogLog string value.";

fn sparse_max_bytes() -> usize {
    crate::runtime_config::get()
        .value("hll-sparse-max-bytes")
        .and_then(|v| v.parse().ok())
        .unwrap_or(DEFAULT_SPARSE_MAX_BYTES)
}

/// MurmurHash2, 64-bit version, endian-neutral as in Redis.
fn murmurhash64a(key: &[u8], seed: u64) -> u64 {
    const M: u64 = 0xc6a4_a793_5bd1_e995;
    const R: u32 = 47;
    let mut h: u64 = seed ^ (key.len() as u64).wrapping_mul(M);
    let (chunks, rest) = key.as_chunks::<8>();
    for c in chunks {
        let mut k = u64::from_le_bytes(*c);
        k = k.wrapping_mul(M);
        k ^= k >> R;
        k = k.wrapping_mul(M);
        h ^= k;
        h = h.wrapping_mul(M);
    }
    if !rest.is_empty() {
        for (i, &b) in rest.iter().enumerate() {
            h ^= (b as u64) << (8 * i);
        }
        h = h.wrapping_mul(M);
    }
    h ^= h >> R;
    h = h.wrapping_mul(M);
    h ^= h >> R;
    h
}

/// Register index and run length of the 000..1 pattern for an element.
fn pat_len(ele: &[u8]) -> (usize, u8) {
    let hash = murmurhash64a(ele, 0xadc8_3b19);
    let index = (hash & HLL_P_MASK) as usize;
    let rest = (hash >> HLL_P) | (1u64 << HLL_Q);
    (index, rest.trailing_zeros() as u8 + 1)
}

fn dense_get(regs: &[u8], i: usize) -> u8 {
    let byte = i * HLL_BITS / 8;
    let fb = (i * HLL_BITS) & 7;
    let b0 = regs[byte] as u16;
    let b1 = regs.get(byte + 1).copied().unwrap_or(0) as u16;
    (((b0 >> fb) | (b1 << (8 - fb))) as u8) & HLL_REGISTER_MAX
}

fn dense_set(regs: &mut [u8], i: usize, val: u8) {
    let byte = i * HLL_BITS / 8;
    let fb = (i * HLL_BITS) & 7;
    let v = val as u16;
    regs[byte] &= !((HLL_REGISTER_MAX as u16) << fb) as u8;
    regs[byte] |= (v << fb) as u8;
    if byte + 1 < regs.len() {
        let fb8 = 8 - fb;
        regs[byte + 1] &= !((HLL_REGISTER_MAX as u16) >> fb8) as u8;
        regs[byte + 1] |= (v >> fb8) as u8;
    }
}

/// One decoded sparse opcode.
enum Op {
    Zero(usize),
    Val(u8, usize),
}

/// Decode a sparse opcode stream into runs, failing (None) on overflow or
/// if the runs do not cover exactly every register.
fn sparse_runs(data: &[u8]) -> Option<Vec<Op>> {
    let mut ops = Vec::new();
    let (mut p, mut idx) = (0usize, 0usize);
    while p < data.len() {
        let b = data[p];
        let op = if b & 0xc0 == 0 {
            p += 1;
            Op::Zero((b & 0x3f) as usize + 1)
        } else if b & 0xc0 == 0x40 {
            let next = *data.get(p + 1)? as usize;
            p += 2;
            Op::Zero((((b & 0x3f) as usize) << 8 | next) + 1)
        } else {
            p += 1;
            Op::Val(((b >> 2) & 0x1f) + 1, (b & 0x3) as usize + 1)
        };
        let len = match op {
            Op::Zero(l) | Op::Val(_, l) => l,
        };
        if idx + len > HLL_REGISTERS {
            return None;
        }
        idx += len;
        ops.push(op);
    }
    (idx == HLL_REGISTERS).then_some(ops)
}

fn encode_sparse(regs: &[u8; HLL_REGISTERS]) -> Vec<u8> {
    let mut out = Vec::new();
    let mut i = 0;
    while i < HLL_REGISTERS {
        let v = regs[i];
        let mut run = 1;
        while i + run < HLL_REGISTERS && regs[i + run] == v {
            run += 1;
        }
        i += run;
        if v == 0 {
            let mut left = run;
            while left > 0 {
                if left > SPARSE_ZERO_MAX_LEN {
                    let l = left.min(SPARSE_XZERO_MAX_LEN);
                    out.push(0x40 | ((l - 1) >> 8) as u8);
                    out.push(((l - 1) & 0xff) as u8);
                    left -= l;
                } else {
                    out.push((left - 1) as u8);
                    left = 0;
                }
            }
        } else {
            let mut left = run;
            while left > 0 {
                let l = left.min(SPARSE_VAL_MAX_LEN);
                out.push(0x80 | ((v - 1) << 2) | (l - 1) as u8);
                left -= l;
            }
        }
    }
    out
}

/// A validated HLL value, decoded to one register per byte for updates.
struct Hll {
    sparse: bool,
    card: [u8; 8],
    regs: Box<[u8; HLL_REGISTERS]>,
    /// Number of non-zero registers.
    nonzero: usize,
}

/// Result of checking a string as an HLL: Redis rejects bad headers with
/// WRONGTYPE and undecodable sparse payloads with INVALIDOBJ.
enum Check {
    Ok(Hll),
    NotHll,
    Corrupt,
}

impl Hll {
    fn new() -> Self {
        Hll {
            sparse: true,
            card: [0; 8],
            regs: Box::new([0; HLL_REGISTERS]),
            nonzero: 0,
        }
    }

    fn parse(b: &[u8]) -> Check {
        if b.len() < HLL_HDR_SIZE || &b[..4] != b"HYLL" || b[4] > HLL_MAX_ENCODING {
            return Check::NotHll;
        }
        let mut card = [0u8; 8];
        card.copy_from_slice(&b[8..16]);
        let mut regs = Box::new([0u8; HLL_REGISTERS]);
        if b[4] == HLL_DENSE {
            if b.len() != HLL_DENSE_SIZE {
                return Check::NotHll;
            }
            let data = &b[HLL_HDR_SIZE..];
            for (i, r) in regs.iter_mut().enumerate() {
                *r = dense_get(data, i);
            }
            let nonzero = regs.iter().filter(|r| **r != 0).count();
            return Check::Ok(Hll {
                sparse: false,
                card,
                regs,
                nonzero,
            });
        }
        let Some(ops) = sparse_runs(&b[HLL_HDR_SIZE..]) else {
            return Check::Corrupt;
        };
        let mut idx = 0;
        for op in ops {
            match op {
                Op::Zero(l) => idx += l,
                Op::Val(v, l) => {
                    regs[idx..idx + l].fill(v);
                    idx += l;
                }
            }
        }
        let nonzero = regs.iter().filter(|r| **r != 0).count();
        Check::Ok(Hll {
            sparse: true,
            card,
            regs,
            nonzero,
        })
    }

    /// Raise a register; true if it changed. Sparse HLLs are promoted to
    /// dense when a value no longer fits the sparse format or the encoding
    /// would exceed `hll-sparse-max-bytes`.
    fn set(&mut self, index: usize, count: u8) -> bool {
        if count <= self.regs[index] {
            return false;
        }
        if self.regs[index] == 0 {
            self.nonzero += 1;
        }
        self.regs[index] = count;
        if self.sparse {
            if count > SPARSE_VAL_MAX_VALUE {
                self.sparse = false;
            } else {
                // Each non-zero register costs at most one VAL byte plus two
                // for splitting a zero run, so only encode when it may not fit.
                let max = sparse_max_bytes();
                if HLL_HDR_SIZE + 2 + 3 * self.nonzero > max
                    && HLL_HDR_SIZE + encode_sparse(&self.regs).len() > max
                {
                    self.sparse = false;
                }
            }
        }
        true
    }

    fn invalidate_cache(&mut self) {
        self.card[7] |= 0x80;
    }

    fn cached(&self) -> Option<u64> {
        (self.card[7] & 0x80 == 0).then(|| u64::from_le_bytes(self.card))
    }

    fn serialize(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(HLL_DENSE_SIZE);
        out.extend_from_slice(b"HYLL");
        out.push(if self.sparse { HLL_SPARSE } else { HLL_DENSE });
        out.extend_from_slice(&[0, 0, 0]);
        out.extend_from_slice(&self.card);
        if self.sparse {
            out.extend(encode_sparse(&self.regs));
        } else {
            let mut data = vec![0u8; HLL_DENSE_SIZE - HLL_HDR_SIZE];
            for (i, &r) in self.regs.iter().enumerate() {
                dense_set(&mut data, i, r);
            }
            out.extend(data);
        }
        out
    }
}

fn sigma(mut x: f64) -> f64 {
    if x == 1.0 {
        return f64::INFINITY;
    }
    let mut y = 1.0;
    let mut z = x;
    loop {
        x *= x;
        let prev = z;
        z += x * y;
        y += y;
        if prev == z {
            return z;
        }
    }
}

fn tau(mut x: f64) -> f64 {
    if x == 0.0 || x == 1.0 {
        return 0.0;
    }
    let mut y = 1.0;
    let mut z = 1.0 - x;
    loop {
        x = x.sqrt();
        let prev = z;
        y *= 0.5;
        z -= (1.0 - x).powi(2) * y;
        if prev == z {
            return z / 3.0;
        }
    }
}

/// Redis' cardinality estimator (Ertl's improved estimator).
fn count(regs: &[u8; HLL_REGISTERS]) -> u64 {
    let m = HLL_REGISTERS as f64;
    let mut histo = [0u32; 64];
    for &r in regs.iter() {
        histo[r as usize] += 1;
    }
    let q = HLL_Q as usize;
    let mut z = m * tau((m - histo[q + 1] as f64) / m);
    for j in (1..=q).rev() {
        z += histo[j] as f64;
        z *= 0.5;
    }
    z += m * sigma(histo[0] as f64 / m);
    (HLL_ALPHA_INF * m * m / z).round() as u64
}

/// Load the HLL at `key` for an update: Ok(None) if missing.
fn load(ctx: &mut CommandContext, key: &Bytes) -> Result<Option<Hll>, RespValue> {
    match ctx.db().get(key) {
        None => Ok(None),
        Some(RedisObject::String(b)) => match Hll::parse(b) {
            Check::Ok(h) => Ok(Some(h)),
            Check::NotHll => Err(RespValue::error(ERR_NOT_HLL)),
            Check::Corrupt => Err(RespValue::error(ERR_INVALID)),
        },
        Some(_) => Err(RespValue::wrong_type()),
    }
}

/// Store an HLL keeping the key's TTL; HLL strings are raw-encoded.
fn store(ctx: &mut CommandContext, key: &Bytes, hll: &Hll) {
    let db = ctx.db();
    db.set_keep_ttl(
        key.clone(),
        RedisObject::String(Bytes::from(hll.serialize())),
    );
    db.mark_raw_string(key);
}

pub fn cmd_pfadd(ctx: &mut CommandContext) -> RespValue {
    let key = ctx.args[1].clone();
    let (mut hll, mut updated) = match load(ctx, &key) {
        Ok(Some(h)) => (h, false),
        Ok(None) => (Hll::new(), true),
        // A corrupt sparse payload only fails when an element is added.
        Err(RespValue::Error(m)) if m.starts_with("INVALIDOBJ") && ctx.args.len() == 2 => {
            return RespValue::integer(0);
        }
        Err(e) => return e,
    };
    for ele in &ctx.args[2..] {
        let (index, count) = pat_len(ele);
        if hll.set(index, count) {
            updated = true;
        }
    }
    if updated {
        hll.invalidate_cache();
        store(ctx, &key, &hll);
        ctx.notify(notify::STRING, "pfadd", &key);
    }
    RespValue::integer(updated as i64)
}

pub fn cmd_pfcount(ctx: &mut CommandContext) -> RespValue {
    let keys: Vec<Bytes> = ctx.args[1..].to_vec();
    if keys.len() > 1 {
        let mut max = [0u8; HLL_REGISTERS];
        for key in &keys {
            match load(ctx, key) {
                Ok(Some(h)) => {
                    for (m, r) in max.iter_mut().zip(h.regs.iter()) {
                        *m = (*m).max(*r);
                    }
                }
                Ok(None) => {}
                Err(e) => return e,
            }
        }
        return RespValue::integer(count(&max) as i64);
    }

    let key = &keys[0];
    let mut hll = match load(ctx, key) {
        Ok(Some(h)) => h,
        Ok(None) => return RespValue::integer(0),
        Err(e) => return e,
    };
    if let Some(card) = hll.cached() {
        return RespValue::integer(card as i64);
    }
    let card = count(&hll.regs);
    hll.card = card.to_le_bytes();
    store(ctx, key, &hll);
    RespValue::integer(card as i64)
}

pub fn cmd_pfmerge(ctx: &mut CommandContext) -> RespValue {
    let keys: Vec<Bytes> = ctx.args[1..].to_vec();
    let mut max = [0u8; HLL_REGISTERS];
    let mut use_dense = false;
    for key in &keys {
        match load(ctx, key) {
            Ok(Some(h)) => {
                use_dense |= !h.sparse;
                for (m, r) in max.iter_mut().zip(h.regs.iter()) {
                    *m = (*m).max(*r);
                }
            }
            Ok(None) => {}
            Err(e) => return e,
        }
    }
    let dest = keys[0].clone();
    let mut hll = match load(ctx, &dest) {
        Ok(Some(h)) => h,
        Ok(None) => Hll::new(),
        Err(e) => return e,
    };
    if use_dense {
        hll.sparse = false;
    }
    for (i, &m) in max.iter().enumerate() {
        if m > 0 {
            hll.set(i, m);
        }
    }
    hll.invalidate_cache();
    store(ctx, &dest, &hll);
    ctx.notify(notify::STRING, "pfadd", &dest);
    RespValue::ok()
}

/// PFDEBUG GETREG|ENCODING|TODENSE key (DECODE is not supported).
pub fn cmd_pfdebug(ctx: &mut CommandContext) -> RespValue {
    if ctx.args.len() != 3 {
        return RespValue::wrong_arity("pfdebug");
    }
    let sub = ctx.args[1].to_ascii_lowercase();
    let key = ctx.args[2].clone();
    let mut hll = match load(ctx, &key) {
        Ok(Some(h)) => h,
        Ok(None) => return RespValue::error("ERR The specified key does not exist"),
        Err(e) => return e,
    };
    match sub.as_slice() {
        b"getreg" => {
            // Like Redis, reading the registers converts the value to dense.
            if hll.sparse {
                hll.sparse = false;
                store(ctx, &key, &hll);
            }
            RespValue::array(
                hll.regs
                    .iter()
                    .map(|r| RespValue::integer(*r as i64))
                    .collect(),
            )
        }
        b"encoding" => RespValue::simple_string(if hll.sparse { "sparse" } else { "dense" }),
        b"todense" => {
            let converted = hll.sparse;
            if converted {
                hll.sparse = false;
                store(ctx, &key, &hll);
            }
            RespValue::integer(converted as i64)
        }
        _ => RespValue::error(format!(
            "ERR Unknown PFDEBUG subcommand '{}'",
            String::from_utf8_lossy(&ctx.args[1])
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn empty_hll_matches_redis_bytes() {
        let h = Hll::new();
        let s = h.serialize();
        // "HYLL", sparse, 3 zero bytes, 8 zero card bytes, one XZERO of 16384.
        let mut want = b"HYLL\x01\x00\x00\x00".to_vec();
        want.extend_from_slice(&[0; 8]);
        want.extend_from_slice(&[0x7f, 0xff]);
        assert_eq!(s, want);
        assert!(matches!(Hll::parse(&s), Check::Ok(_)));
    }

    #[test]
    fn sparse_and_dense_roundtrip_and_count() {
        let mut h = Hll::new();
        for i in 0..1000 {
            let (idx, c) = pat_len(format!("ele{i}").as_bytes());
            h.set(idx, c);
        }
        let est = count(&h.regs);
        assert!((950..=1050).contains(&est), "estimate {est}");
        let sparse = h.serialize();
        h.sparse = false;
        let dense = h.serialize();
        assert_eq!(dense.len(), HLL_DENSE_SIZE);
        for bytes in [sparse, dense] {
            let Check::Ok(back) = Hll::parse(&bytes) else {
                panic!("did not parse")
            };
            assert_eq!(back.regs, h.regs);
        }
    }

    #[test]
    fn corrupt_values_are_detected() {
        let s = Hll::new().serialize();
        let mut tail = s.clone();
        tail.extend_from_slice(b"hello");
        assert!(matches!(Hll::parse(&tail), Check::Corrupt));
        let mut magic = s.clone();
        magic[0] = b'0';
        assert!(matches!(Hll::parse(&magic), Check::NotHll));
        let mut enc = s.clone();
        enc[4] = b'x';
        assert!(matches!(Hll::parse(&enc), Check::NotHll));
        let mut dense = s;
        dense[4] = HLL_DENSE;
        assert!(matches!(Hll::parse(&dense), Check::NotHll));
    }
}
