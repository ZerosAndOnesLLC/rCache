use super::registry::CommandContext;
use crate::notification as notify;
use crate::protocol::RespValue;
use crate::storage::RedisObject;
use bytes::Bytes;

/// Maximum addressable byte length of a string value (512 MB), matching Redis's
/// proto-max-bulk-len. Bit offsets that would grow a string past this are
/// rejected rather than triggering a multi-GB/TB allocation.
const MAX_STRING_BYTES: usize = 512 * 1024 * 1024;
/// Maximum bit offset, derived from the byte cap.
const MAX_BIT_OFFSET: usize = MAX_STRING_BYTES * 8;

fn get_or_create_string(ctx: &mut CommandContext, key: &Bytes) -> Vec<u8> {
    let db = ctx.db();
    match db.get(key) {
        Some(RedisObject::String(b)) => b.to_vec(),
        Some(_) => vec![], // will be caught by type check
        None => vec![],
    }
}

fn check_type(ctx: &mut CommandContext, key: &Bytes) -> Result<(), RespValue> {
    let db = ctx.db();
    match db.get(key) {
        Some(RedisObject::String(_)) | None => Ok(()),
        Some(_) => Err(RespValue::wrong_type()),
    }
}

pub fn cmd_setbit(ctx: &mut CommandContext) -> RespValue {
    let key = ctx.args[1].clone();
    let offset = match super::parse::usize_(&ctx.args[2]) {
        Some(v) if v < MAX_BIT_OFFSET => v,
        _ => return RespValue::error("ERR bit offset is not an integer or out of range"),
    };
    let value: u8 = match String::from_utf8_lossy(&ctx.args[3]).parse::<u8>() {
        Ok(v) if v <= 1 => v,
        _ => return RespValue::error("ERR bit is not an integer or out of range"),
    };

    if let Err(e) = check_type(ctx, &key) {
        return e;
    }

    let byte_idx = offset / 8;
    let bit_idx = 7 - (offset % 8);

    // Read first: a SETBIT that changes nothing (same bit, no growth, key
    // exists) must not count as a write.
    let (existed, old_bit) = match ctx.db().get(&key) {
        Some(RedisObject::String(b)) => (true, b.get(byte_idx).map(|byte| (byte >> bit_idx) & 1)),
        _ => (false, None),
    };
    if existed && old_bit == Some(value) {
        return RespValue::integer(value as i64);
    }
    let old_bit = old_bit.unwrap_or(0);

    let mut data = get_or_create_string(ctx, &key);
    if byte_idx >= data.len() {
        data.resize(byte_idx + 1, 0);
    }

    if value == 1 {
        data[byte_idx] |= 1 << bit_idx;
    } else {
        data[byte_idx] &= !(1 << bit_idx);
    }

    let db = ctx.db();
    db.set_keep_ttl(key.clone(), RedisObject::String(Bytes::from(data)));
    db.mark_raw_string(&key);
    db.notify(notify::STRING, "setbit", &key);
    RespValue::integer(old_bit as i64)
}

pub fn cmd_getbit(ctx: &mut CommandContext) -> RespValue {
    let key = ctx.args[1].clone();
    let offset = match super::parse::usize_(&ctx.args[2]) {
        Some(v) => v,
        None => return RespValue::error("ERR bit offset is not an integer or out of range"),
    };

    if let Err(e) = check_type(ctx, &key) {
        return e;
    }

    let db = ctx.db();
    match db.get(&key) {
        Some(RedisObject::String(b)) => {
            let byte_idx = offset / 8;
            let bit_idx = 7 - (offset % 8);
            if byte_idx >= b.len() {
                RespValue::integer(0)
            } else {
                RespValue::integer(((b[byte_idx] >> bit_idx) & 1) as i64)
            }
        }
        Some(_) => RespValue::wrong_type(),
        None => RespValue::integer(0),
    }
}

pub fn cmd_bitcount(ctx: &mut CommandContext) -> RespValue {
    // BITCOUNT key [start end [BYTE|BIT]] — arguments are validated before
    // the key is looked up, as in Redis.
    let range = match ctx.args.len() {
        2 => None,
        4 | 5 => {
            let (Some(start), Some(end)) = (
                super::parse::int(&ctx.args[2]),
                super::parse::int(&ctx.args[3]),
            ) else {
                return RespValue::error("ERR value is not an integer or out of range");
            };
            let bit = match ctx
                .args
                .get(4)
                .map(|a| String::from_utf8_lossy(a).to_ascii_uppercase())
            {
                None => false,
                Some(u) if u == "BYTE" => false,
                Some(u) if u == "BIT" => true,
                Some(_) => return RespValue::error("ERR syntax error"),
            };
            Some((start, end, bit))
        }
        _ => return RespValue::error("ERR syntax error"),
    };

    let key = ctx.args[1].clone();
    let data = match ctx.db().get(&key) {
        Some(RedisObject::String(b)) => b.clone(),
        Some(_) => return RespValue::wrong_type(),
        None => return RespValue::integer(0),
    };

    let Some((start, end, bit)) = range else {
        let count: u64 = data.iter().map(|b| b.count_ones() as u64).sum();
        return RespValue::integer(count as i64);
    };

    let total = if bit {
        data.len() as i64 * 8
    } else {
        data.len() as i64
    };
    let Some((s, e)) = normalize_range(start, end, total) else {
        return RespValue::integer(0);
    };

    let count: u64 = if bit {
        (s..=e)
            .filter(|&pos| (data[(pos / 8) as usize] >> (7 - pos % 8)) & 1 == 1)
            .count() as u64
    } else {
        data[s as usize..=e as usize]
            .iter()
            .map(|b| b.count_ones() as u64)
            .sum()
    };
    RespValue::integer(count as i64)
}

/// Redis's start/end normalisation for BITCOUNT/BITPOS-style ranges over
/// `total` units. Returns `None` when the range is empty.
fn normalize_range(mut start: i64, mut end: i64, total: i64) -> Option<(i64, i64)> {
    if start < 0 && end < 0 && start > end {
        return None;
    }
    if start < 0 {
        start += total;
    }
    if end < 0 {
        end += total;
    }
    start = start.max(0);
    end = end.max(0).min(total - 1);
    (total > 0 && start <= end).then_some((start, end))
}

pub fn cmd_bitpos(ctx: &mut CommandContext) -> RespValue {
    let key = ctx.args[1].clone();
    let target: u8 = match String::from_utf8_lossy(&ctx.args[2]).parse::<u8>() {
        Ok(v) if v <= 1 => v,
        _ => return RespValue::error("ERR bit is not an integer or out of range"),
    };

    let db = ctx.db();
    let data = match db.get(&key) {
        Some(RedisObject::String(b)) => b.clone(),
        Some(_) => return RespValue::wrong_type(),
        None => {
            return if target == 0 {
                RespValue::integer(0)
            } else {
                RespValue::integer(-1)
            };
        }
    };

    if data.is_empty() {
        return if target == 0 {
            RespValue::integer(0)
        } else {
            RespValue::integer(-1)
        };
    }

    let use_bit =
        ctx.args.len() > 5 && String::from_utf8_lossy(&ctx.args[5]).to_uppercase() == "BIT";
    let has_end = ctx.args.len() > 4;

    let (start_byte, end_byte) = if ctx.args.len() > 3 {
        let start = match super::parse::int(&ctx.args[3]) {
            Some(v) => v,
            None => return RespValue::error("ERR value is not an integer or out of range"),
        };
        let end: i64 = if ctx.args.len() > 4 {
            match super::parse::int(&ctx.args[4]) {
                Some(v) => v,
                None => return RespValue::error("ERR value is not an integer or out of range"),
            }
        } else {
            -1
        };

        if use_bit {
            // BIT mode
            let total_bits = data.len() * 8;
            let s = if start < 0 {
                (total_bits as i64 + start).max(0) as usize
            } else {
                (start as usize).min(total_bits)
            };
            let e = if end < 0 {
                (total_bits as i64 + end).max(0) as usize
            } else {
                (end as usize).min(total_bits - 1)
            };

            if s > e {
                return RespValue::integer(-1);
            }

            for bit_pos in s..=e {
                let byte_idx = bit_pos / 8;
                let bit_idx = 7 - (bit_pos % 8);
                if byte_idx < data.len() {
                    let bit = (data[byte_idx] >> bit_idx) & 1;
                    if bit == target {
                        return RespValue::integer(bit_pos as i64);
                    }
                }
            }
            return RespValue::integer(-1);
        }

        let len = data.len() as i64;
        let s = if start < 0 {
            (len + start).max(0) as usize
        } else {
            (start as usize).min(data.len())
        };
        let e = if end < 0 {
            (len + end).max(0) as usize
        } else {
            (end as usize).min(data.len() - 1)
        };
        (s, e)
    } else {
        (0, data.len() - 1)
    };

    if start_byte > end_byte {
        return RespValue::integer(-1);
    }

    for byte_idx in start_byte..=end_byte {
        for bit_idx in (0..8).rev() {
            let bit = (data[byte_idx] >> bit_idx) & 1;
            if bit == target {
                return RespValue::integer((byte_idx * 8 + (7 - bit_idx)) as i64);
            }
        }
    }

    // If looking for 0 and no end specified, return next bit after data
    if target == 0 && !has_end {
        return RespValue::integer((data.len() * 8) as i64);
    }

    RespValue::integer(-1)
}

pub fn cmd_bitop(ctx: &mut CommandContext) -> RespValue {
    let op = String::from_utf8_lossy(&ctx.args[1]).to_uppercase();
    let destkey = ctx.args[2].clone();

    if op == "NOT" {
        if ctx.args.len() != 4 {
            return RespValue::error("ERR BITOP NOT requires one and only one key");
        }
        let src_key = ctx.args[3].clone();
        let db = ctx.db();
        let src = match db.get(&src_key) {
            Some(RedisObject::String(b)) => b.clone(),
            Some(_) => return RespValue::wrong_type(),
            None => Bytes::new(),
        };
        let result: Vec<u8> = src.iter().map(|b| !b).collect();
        let len = result.len() as i64;
        // A zero-length result deletes the destination, as in Redis.
        if result.is_empty() {
            ctx.db().remove(&destkey);
        } else {
            ctx.db()
                .set(destkey, RedisObject::String(Bytes::from(result)));
        }
        return RespValue::integer(len);
    }

    let keys: Vec<Bytes> = ctx.args[3..].to_vec();
    if keys.is_empty() {
        return RespValue::wrong_arity("bitop");
    }

    let mut sources: Vec<Vec<u8>> = Vec::new();
    let mut max_len = 0;
    for key in &keys {
        let db = ctx.db();
        let data = match db.get(key) {
            Some(RedisObject::String(b)) => b.to_vec(),
            Some(_) => return RespValue::wrong_type(),
            None => vec![],
        };
        max_len = max_len.max(data.len());
        sources.push(data);
    }

    // Pad all to same length
    for src in &mut sources {
        src.resize(max_len, 0);
    }

    let mut result = vec![0u8; max_len];
    if !sources.is_empty() {
        result = sources[0].clone();
        for src in sources.iter().skip(1) {
            for (i, byte) in src.iter().enumerate() {
                match op.as_str() {
                    "AND" => result[i] &= byte,
                    "OR" => result[i] |= byte,
                    "XOR" => result[i] ^= byte,
                    _ => return RespValue::error("ERR syntax error"),
                }
            }
        }
    }

    let len = result.len() as i64;
    let db = ctx.db();
    if result.is_empty() {
        if db.remove(&destkey).is_some() {
            db.notify(notify::GENERIC, "del", &destkey);
        }
    } else {
        db.set(destkey.clone(), RedisObject::String(Bytes::from(result)));
        db.notify(notify::STRING, "set", &destkey);
    }
    RespValue::integer(len)
}

pub fn cmd_bitfield(ctx: &mut CommandContext) -> RespValue {
    bitfield_generic(ctx, false)
}

pub fn cmd_bitfield_ro(ctx: &mut CommandContext) -> RespValue {
    bitfield_generic(ctx, true)
}

#[derive(Clone, Copy, PartialEq)]
enum BfOp {
    Get,
    Set,
    Incrby,
}

struct BfStep {
    op: BfOp,
    signed: bool,
    bits: u32,
    offset: usize,
    value: i64,
    overflow: OverflowBehavior,
}

/// Redis' checkSignedBitfieldOverflow: Some(replacement) on overflow
/// (wrapped or saturated value; ignored for FAIL), None if it fits.
fn signed_overflow(value: i64, incr: i64, bits: u32, ow: OverflowBehavior) -> Option<i64> {
    let max: i64 = if bits == 64 {
        i64::MAX
    } else {
        (1i64 << (bits - 1)) - 1
    };
    let min = -max - 1;
    let maxincr = (max as u64).wrapping_sub(value as u64) as i64;
    let minincr = min.wrapping_sub(value);
    let wrap = || {
        let mut c = (value as u64).wrapping_add(incr as u64);
        if bits < 64 {
            let mask = u64::MAX << bits;
            if c & (1u64 << (bits - 1)) != 0 {
                c |= mask;
            } else {
                c &= !mask;
            }
        }
        c as i64
    };
    if value > max || (bits != 64 && incr > maxincr) || (value >= 0 && incr > 0 && incr > maxincr) {
        Some(if ow == OverflowBehavior::Wrap {
            wrap()
        } else {
            max
        })
    } else if value < min
        || (bits != 64 && incr < minincr)
        || (value < 0 && incr < 0 && incr < minincr)
    {
        Some(if ow == OverflowBehavior::Wrap {
            wrap()
        } else {
            min
        })
    } else {
        None
    }
}

/// Redis' checkUnsignedBitfieldOverflow (values as u64).
fn unsigned_overflow(value: u64, incr: i64, bits: u32, ow: OverflowBehavior) -> Option<u64> {
    let max: u64 = if bits == 64 {
        u64::MAX
    } else {
        (1u64 << bits) - 1
    };
    let maxincr = max.wrapping_sub(value) as i64;
    let minincr = (value as i64).wrapping_neg();
    let wrap = || value.wrapping_add(incr as u64) & !(u64::MAX.checked_shl(bits).unwrap_or(0));
    if value > max || (incr > 0 && incr > maxincr) {
        Some(if ow == OverflowBehavior::Wrap {
            wrap()
        } else {
            max
        })
    } else if incr < 0 && incr < minincr {
        Some(if ow == OverflowBehavior::Wrap {
            wrap()
        } else {
            0
        })
    } else {
        None
    }
}

/// BITFIELD / BITFIELD_RO, following Redis: every operation is parsed and
/// validated before any is executed.
fn bitfield_generic(ctx: &mut CommandContext, readonly_cmd: bool) -> RespValue {
    let key = ctx.args[1].clone();
    let mut steps: Vec<BfStep> = Vec::new();
    let mut overflow = OverflowBehavior::Wrap;
    let mut j = 2;
    while j < ctx.args.len() {
        let rem = ctx.args.len() - j - 1;
        let sub = &ctx.args[j];
        let op = if sub.eq_ignore_ascii_case(b"GET") && rem >= 2 {
            BfOp::Get
        } else if sub.eq_ignore_ascii_case(b"SET") && rem >= 3 {
            BfOp::Set
        } else if sub.eq_ignore_ascii_case(b"INCRBY") && rem >= 3 {
            BfOp::Incrby
        } else if sub.eq_ignore_ascii_case(b"OVERFLOW") && rem >= 1 {
            let t = &ctx.args[j + 1];
            overflow = if t.eq_ignore_ascii_case(b"WRAP") {
                OverflowBehavior::Wrap
            } else if t.eq_ignore_ascii_case(b"SAT") {
                OverflowBehavior::Sat
            } else if t.eq_ignore_ascii_case(b"FAIL") {
                OverflowBehavior::Fail
            } else {
                return RespValue::error("ERR Invalid OVERFLOW type specified");
            };
            j += 2;
            continue;
        } else {
            return RespValue::error("ERR syntax error");
        };
        let Some((signed, bits)) = parse_encoding(&ctx.args[j + 1]) else {
            return RespValue::error(
                "ERR Invalid bitfield type. Use something like i16 u8. Note that u64 is not \
                 supported but i64 is.",
            );
        };
        let Some(offset) = parse_bitfield_offset(&ctx.args[j + 2], bits) else {
            return RespValue::error("ERR bit offset is not an integer or out of range");
        };
        let mut value = 0;
        if op != BfOp::Get {
            value = match super::parse::int(&ctx.args[j + 3]) {
                Some(v) => v,
                None => return RespValue::error("ERR value is not an integer or out of range"),
            };
        }
        steps.push(BfStep {
            op,
            signed,
            bits,
            offset,
            value,
            overflow,
        });
        j += if op == BfOp::Get { 3 } else { 4 };
    }

    let writes = steps.iter().any(|s| s.op != BfOp::Get);
    if let Err(e) = check_type(ctx, &key) {
        return e;
    }
    if writes && readonly_cmd {
        return RespValue::error("ERR BITFIELD_RO only supports the GET subcommand");
    }

    let existed = ctx.db().exists(&key);
    let mut data = get_or_create_string(ctx, &key);
    let orig_len = data.len();
    let mut changed = false;
    // Successful SET/INCRBY operations (Redis notifies when there are any).
    let mut write_ops = 0usize;
    let mut results = Vec::with_capacity(steps.len());
    for s in &steps {
        let old = read_bits(&data, s.offset, s.bits, s.signed);
        match s.op {
            BfOp::Get => results.push(RespValue::integer(old)),
            BfOp::Set | BfOp::Incrby => {
                let (new, reply, overflowed) = if s.signed {
                    if s.op == BfOp::Incrby {
                        match signed_overflow(old, s.value, s.bits, s.overflow) {
                            Some(w) => (w, w, true),
                            None => (old + s.value, old + s.value, false),
                        }
                    } else {
                        match signed_overflow(s.value, 0, s.bits, s.overflow) {
                            Some(w) => (w, old, true),
                            None => (s.value, old, false),
                        }
                    }
                } else {
                    let uold = old as u64;
                    if s.op == BfOp::Incrby {
                        match unsigned_overflow(uold, s.value, s.bits, s.overflow) {
                            Some(w) => (w as i64, w as i64, true),
                            None => {
                                let n = uold.wrapping_add(s.value as u64) as i64;
                                (n, n, false)
                            }
                        }
                    } else {
                        match unsigned_overflow(s.value as u64, 0, s.bits, s.overflow) {
                            Some(w) => (w as i64, old, true),
                            None => (s.value, old, false),
                        }
                    }
                };
                if overflowed && s.overflow == OverflowBehavior::Fail {
                    results.push(RespValue::Null);
                } else {
                    write_bits(&mut data, s.offset, s.bits, new);
                    write_ops += 1;
                    changed |= read_bits(&data, s.offset, s.bits, s.signed) != old;
                    results.push(RespValue::integer(reply));
                }
            }
        }
    }

    // Writes create the key (sized to the highest written offset) even when
    // every write failed, as Redis does.
    let highest = steps
        .iter()
        .filter(|s| s.op != BfOp::Get)
        .map(|s| (s.offset + s.bits as usize).div_ceil(8))
        .max();
    if let Some(len) = highest {
        if data.len() < len {
            data.resize(len, 0);
        }
        changed |= data.len() != orig_len;
        if changed || !existed {
            let db = ctx.db();
            db.set_keep_ttl(key.clone(), RedisObject::String(Bytes::from(data)));
            db.mark_raw_string(&key);
        }
        if write_ops > 0 {
            ctx.notify(notify::STRING, "setbit", &key);
        }
    }
    RespValue::array(results)
}

#[derive(Clone, Copy, PartialEq)]
enum OverflowBehavior {
    Wrap,
    Sat,
    Fail,
}

fn parse_encoding(arg: &Bytes) -> Option<(bool, u32)> {
    let s = String::from_utf8_lossy(arg);
    let (signed, rest) = if s.starts_with('i') || s.starts_with('I') {
        (true, &s[1..])
    } else if s.starts_with('u') || s.starts_with('U') {
        (false, &s[1..])
    } else {
        return None;
    };
    let bits: u32 = rest.parse().ok()?;
    if bits == 0 || bits > 64 || (!signed && bits > 63) {
        return None;
    }
    Some((signed, bits))
}

fn parse_bitfield_offset(arg: &Bytes, bits: u32) -> Option<usize> {
    let s = String::from_utf8_lossy(arg);
    let offset = if let Some(rest) = s.strip_prefix('#') {
        let idx: usize = rest.parse().ok()?;
        idx.checked_mul(bits as usize)?
    } else {
        s.parse().ok()?
    };
    // Reject offsets that would grow the backing string past the size cap,
    // preventing multi-GB allocations in read_bits/write_bits.
    if offset >= MAX_BIT_OFFSET {
        return None;
    }
    Some(offset)
}

fn read_bits(data: &[u8], offset: usize, bits: u32, signed: bool) -> i64 {
    let mut val: u64 = 0;
    for i in 0..bits as usize {
        let bit_pos = offset + i;
        let byte_idx = bit_pos / 8;
        let bit_idx = 7 - (bit_pos % 8);
        let bit = if byte_idx < data.len() {
            (data[byte_idx] >> bit_idx) & 1
        } else {
            0
        };
        val = (val << 1) | bit as u64;
    }

    if signed && bits < 64 && (val >> (bits - 1)) & 1 == 1 {
        // Sign extend
        val |= !((1u64 << bits) - 1);
    }

    val as i64
}

fn write_bits(data: &mut Vec<u8>, offset: usize, bits: u32, value: i64) {
    let val = value as u64;
    let needed_bytes = (offset + bits as usize).div_ceil(8);
    if needed_bytes > data.len() {
        data.resize(needed_bytes, 0);
    }

    for i in 0..bits as usize {
        let bit_pos = offset + i;
        let byte_idx = bit_pos / 8;
        let bit_idx = 7 - (bit_pos % 8);
        let bit = ((val >> (bits as usize - 1 - i)) & 1) as u8;
        if bit == 1 {
            data[byte_idx] |= 1 << bit_idx;
        } else {
            data[byte_idx] &= !(1 << bit_idx);
        }
    }
}
