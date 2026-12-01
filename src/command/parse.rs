//! Lightweight argument parsers shared across command handlers.
//!
//! Replaces the common `String::from_utf8_lossy(&bytes).parse()` chain — which
//! allocates a Cow + an owned String per call and silently accepts malformed
//! UTF-8 — with strict `std::str::from_utf8` followed by `.parse()`. Errors are
//! surfaced as `None` so callers can attach a command-specific RESP error.

use bytes::Bytes;

#[inline]
pub fn int(b: &Bytes) -> Option<i64> {
    std::str::from_utf8(b).ok()?.parse().ok()
}

#[inline]
pub fn u64_(b: &Bytes) -> Option<u64> {
    std::str::from_utf8(b).ok()?.parse().ok()
}

#[inline]
pub fn usize_(b: &Bytes) -> Option<usize> {
    std::str::from_utf8(b).ok()?.parse().ok()
}

/// Parse a float the way Valkey's `string2ld` does: no spaces, no NaN, and
/// no overflow to infinity (an explicit `inf`/`infinity` is accepted).
pub fn long_double(b: &[u8]) -> Option<f64> {
    let s = std::str::from_utf8(b).ok()?;
    if s.is_empty() || s.len() >= 5 * 1024 {
        return None;
    }
    let v: f64 = s.parse().ok()?;
    if v.is_nan() {
        return None;
    }
    if v.is_infinite() {
        let t = s.trim_start_matches(['+', '-']);
        if !(t.eq_ignore_ascii_case("inf") || t.eq_ignore_ascii_case("infinity")) {
            return None;
        }
    }
    Some(v)
}

/// A C99 hexadecimal float as `strtod` reads it
/// (`[+-]0x<hex>[.<hex>][p[+-]<dec>]`), the whole string, or None.
pub fn hex_float(s: &str) -> Option<f64> {
    let (neg, rest) = match s.as_bytes().first()? {
        b'-' => (true, &s[1..]),
        b'+' => (false, &s[1..]),
        _ => (false, s),
    };
    let rest = rest
        .strip_prefix("0x")
        .or_else(|| rest.strip_prefix("0X"))?;
    let (mant, exp) = match rest.find(['p', 'P']) {
        Some(i) => (&rest[..i], rest[i + 1..].parse::<i32>().ok()?),
        None => (rest, 0),
    };
    let (int_part, frac_part) = mant.split_once('.').unwrap_or((mant, ""));
    if int_part.is_empty() && frac_part.is_empty() {
        return None;
    }
    let mut v = 0f64;
    for c in int_part.chars() {
        v = v * 16.0 + f64::from(c.to_digit(16)?);
    }
    let mut scale = 1.0 / 16.0;
    for c in frac_part.chars() {
        v += f64::from(c.to_digit(16)?) * scale;
        scale /= 16.0;
    }
    let v = v * 2f64.powi(exp);
    Some(if neg { -v } else { v })
}

/// Parse an expiry argument the way Redis's `getExpireMillisecondsOrReply`
/// does and return an absolute Unix time in milliseconds.
///
/// * `seconds`: the value is in seconds (EX/EXAT) rather than ms (PX/PXAT)
/// * `relative`: the value is relative to now (EX/PX) rather than absolute
///
/// Non-integers fail with "value is not an integer"; zero, negative or
/// overflowing values fail with "invalid expire time in '<cmd>' command".
/// Absolute times in the past are accepted (the caller expires the key).
pub fn expire_at_ms(
    arg: &Bytes,
    seconds: bool,
    relative: bool,
    cmd: &str,
) -> Result<i64, crate::protocol::RespValue> {
    use crate::protocol::RespValue;
    let invalid = || RespValue::error(format!("ERR invalid expire time in '{}' command", cmd));
    let mut ms =
        int(arg).ok_or_else(|| RespValue::error("ERR value is not an integer or out of range"))?;
    if ms <= 0 || (seconds && ms > i64::MAX / 1000) {
        return Err(invalid());
    }
    if seconds {
        ms *= 1000;
    }
    if relative {
        let now = crate::storage::clock::now_unix_ms();
        if ms > i64::MAX - now {
            return Err(invalid());
        }
        ms += now;
    }
    Ok(ms)
}

/// Parse a `numkeys` argument at `args[idx]` and return the key slice bounds
/// (`idx + 1 .. idx + 1 + numkeys`), with Redis's error messages.
pub fn numkeys(
    args: &[Bytes],
    idx: usize,
) -> Result<std::ops::Range<usize>, crate::protocol::RespValue> {
    use crate::protocol::RespValue;
    let n = match args.get(idx).and_then(int) {
        Some(n) if n > 0 => n as usize,
        _ => return Err(RespValue::error("ERR numkeys should be greater than 0")),
    };
    let first = idx + 1;
    if n > args.len().saturating_sub(first) {
        return Err(RespValue::error(
            "ERR Number of keys can't be greater than number of args",
        ));
    }
    Ok(first..first + n)
}

/// Format a float the way INCRBYFLOAT / HINCRBYFLOAT reply: plain decimal
/// (no exponent), no trailing `.0`, and never a negative zero.
pub fn format_human_float(f: f64) -> String {
    if f == 0.0 {
        return "0".to_string();
    }
    format!("{}", f)
}

/// Format a double the way Redis replies with one (`d2string`): `inf`,
/// `-inf`, `nan`, `-0`, integers without a fraction, otherwise the shortest
/// round-trip digits, switching to scientific notation like `fpconv_dtoa`.
pub fn format_double(f: f64) -> String {
    if f.is_nan() {
        return "nan".to_string();
    }
    if f.is_infinite() {
        return if f > 0.0 { "inf" } else { "-inf" }.to_string();
    }
    if f == 0.0 {
        return if f.is_sign_negative() { "-0" } else { "0" }.to_string();
    }
    // double2ll: exact integers within +/- LLONG_MAX/2 print as integers.
    const HALF: f64 = (i64::MAX / 2) as f64;
    if (-HALF..=HALF).contains(&f) && f.fract() == 0.0 {
        return (f as i64).to_string();
    }
    // Shortest round-trip digits and the decimal exponent.
    let sci = format!("{:e}", f.abs());
    let (mantissa, exp10) = sci.split_once('e').unwrap_or((&sci, "0"));
    let exp10: i32 = exp10.parse().unwrap_or(0);
    let digits: String = mantissa.chars().filter(|c| *c != '.').collect();
    let ndigits = digits.len() as i32;
    let k = exp10 - (ndigits - 1);
    let exp = exp10.abs();
    let mut out = String::with_capacity(32);
    if f < 0.0 {
        out.push('-');
    }
    if k >= 0 && exp < ndigits + 7 {
        out.push_str(&digits);
        out.extend(std::iter::repeat_n('0', k as usize));
    } else if k < 0 && (k > -7 || exp < 4) {
        let offset = ndigits + k;
        if offset <= 0 {
            out.push_str("0.");
            out.extend(std::iter::repeat_n('0', (-offset) as usize));
            out.push_str(&digits);
        } else {
            out.push_str(&digits[..offset as usize]);
            out.push('.');
            out.push_str(&digits[offset as usize..]);
        }
    } else {
        let nd = (ndigits as usize).min(if f < 0.0 { 17 } else { 18 });
        out.push_str(&digits[..1]);
        if nd > 1 {
            out.push('.');
            out.push_str(&digits[1..nd]);
        }
        out.push('e');
        out.push(if exp10 < 0 { '-' } else { '+' });
        out.push_str(&exp.to_string());
    }
    out
}

/// Redis' `addReplyHelp`: header, the command's lines, then HELP.
pub fn help_reply(cmd: &str, lines: &[&str]) -> crate::protocol::RespValue {
    use crate::protocol::RespValue;
    let mut out = vec![RespValue::simple_string(format!(
        "{} <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
        cmd.to_ascii_uppercase()
    ))];
    out.extend(
        lines
            .iter()
            .map(|l| RespValue::simple_string(l.to_string())),
    );
    out.push(RespValue::simple_string("HELP"));
    out.push(RespValue::simple_string("    Print this help."));
    RespValue::array(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn doubles_format_like_redis() {
        assert_eq!(format_double(1.5), "1.5");
        assert_eq!(format_double(3.0), "3");
        assert_eq!(format_double(-0.0), "-0");
        assert_eq!(format_double(f64::INFINITY), "inf");
        assert_eq!(format_double(f64::MAX), "1.7976931348623157e+308");
        assert_eq!(format_double(0.0001), "0.0001");
        assert_eq!(format_double(1e-7), "1e-7");
        assert_eq!(format_double(1.5e-7), "1.5e-7");
        assert_eq!(format_double(1e20), "1e+20");
        assert_eq!(format_double(1e30), "1e+30");
        assert_eq!(format_double(123456.789), "123456.789");
        assert_eq!(format_double(-2.5), "-2.5");
    }

    #[test]
    fn human_floats() {
        assert_eq!(format_human_float(34359738368.0), "34359738368");
        assert_eq!(format_human_float(-0.0), "0");
        assert_eq!(format_human_float(1.9), "1.9");
        assert_eq!(format_human_float(5e-7), "0.0000005");
    }
}
