//! The `cjson` library (lua-cjson 2.1 semantics, as bundled with Redis).

use std::sync::{Arc, Mutex};

use mlua::{LightUserData, Lua, MultiValue, Table, Value};

use super::convert::as_number;

#[derive(Clone)]
struct Config {
    encode_max_depth: usize,
    decode_max_depth: usize,
    encode_invalid_numbers: bool,
    decode_invalid_numbers: bool,
    encode_keep_buffer: bool,
    encode_number_precision: usize,
    sparse_convert: bool,
    sparse_ratio: usize,
    sparse_safe: usize,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            encode_max_depth: 1000,
            decode_max_depth: 1000,
            encode_invalid_numbers: false,
            decode_invalid_numbers: true,
            encode_keep_buffer: true,
            encode_number_precision: 14,
            sparse_convert: false,
            sparse_ratio: 2,
            sparse_safe: 10,
        }
    }
}

fn err(msg: impl Into<String>) -> mlua::Error {
    mlua::Error::RuntimeError(msg.into())
}

fn null() -> Value {
    Value::LightUserData(LightUserData(std::ptr::null_mut()))
}

fn is_null(v: &Value) -> bool {
    matches!(v, Value::LightUserData(LightUserData(p)) if p.is_null())
}

/// `%.<prec>g` formatting, as lua-cjson uses for numbers.
pub(crate) fn fmt_g(n: f64, prec: usize) -> String {
    if n.is_nan() {
        return if n.is_sign_negative() {
            "-nan".into()
        } else {
            "nan".into()
        };
    }
    if n.is_infinite() {
        return if n > 0.0 { "inf".into() } else { "-inf".into() };
    }
    if n == 0.0 {
        return if n.is_sign_negative() {
            "-0".into()
        } else {
            "0".into()
        };
    }
    let prec = prec.max(1);
    let sci = format!("{:.*e}", prec - 1, n);
    let (mantissa, exp) = sci.split_once('e').unwrap_or((&sci, "0"));
    let exp: i32 = exp.parse().unwrap_or(0);
    let trim = |s: &str| -> String {
        if s.contains('.') {
            s.trim_end_matches('0').trim_end_matches('.').to_string()
        } else {
            s.to_string()
        }
    };
    if exp < -4 || exp >= prec as i32 {
        let sign = if exp < 0 { '-' } else { '+' };
        format!("{}e{}{:02}", trim(mantissa), sign, exp.abs())
    } else {
        let decimals = (prec as i32 - 1 - exp).max(0) as usize;
        trim(&format!("{:.*}", decimals, n))
    }
}

fn encode_string(out: &mut Vec<u8>, s: &[u8]) {
    out.push(b'"');
    for &c in s {
        match c {
            b'"' => out.extend_from_slice(b"\\\""),
            b'\\' => out.extend_from_slice(b"\\\\"),
            b'/' => out.extend_from_slice(b"\\/"),
            b'\n' => out.extend_from_slice(b"\\n"),
            b'\r' => out.extend_from_slice(b"\\r"),
            b'\t' => out.extend_from_slice(b"\\t"),
            8 => out.extend_from_slice(b"\\b"),
            12 => out.extend_from_slice(b"\\f"),
            c if c < 0x20 || c == 0x7f => {
                out.extend_from_slice(format!("\\u{:04x}", c).as_bytes());
            }
            c => out.push(c),
        }
    }
    out.push(b'"');
}

fn encode_number(out: &mut Vec<u8>, n: f64, cfg: &Config) -> mlua::Result<()> {
    if !n.is_finite() && !cfg.encode_invalid_numbers {
        return Err(err("Cannot serialise number: must not be NaN or Inf"));
    }
    out.extend_from_slice(fmt_g(n, cfg.encode_number_precision).as_bytes());
    Ok(())
}

/// Array length if the table is a (possibly sparse) array, or `None` for an
/// object.
fn array_length(t: &Table, cfg: &Config) -> mlua::Result<Option<usize>> {
    let mut max = 0usize;
    let mut items = 0usize;
    for pair in t.pairs::<Value, Value>() {
        let (k, _) = pair?;
        match as_number(&k) {
            Some(n) if n >= 1.0 && n == n.floor() && n < 1e15 => {
                max = max.max(n as usize);
                items += 1;
            }
            _ => return Ok(None),
        }
    }
    if cfg.sparse_ratio > 0 && max > items * cfg.sparse_ratio && max > cfg.sparse_safe {
        if !cfg.sparse_convert {
            return Err(err("Cannot serialise table: excessively sparse array"));
        }
        return Ok(None);
    }
    Ok(Some(max))
}

fn encode_value(out: &mut Vec<u8>, v: &Value, cfg: &Config, depth: usize) -> mlua::Result<()> {
    match v {
        Value::String(s) => encode_string(out, &s.as_bytes()),
        Value::Integer(i) => encode_number(out, *i as f64, cfg)?,
        Value::Number(n) => encode_number(out, *n, cfg)?,
        Value::Boolean(b) => out.extend_from_slice(if *b { b"true" } else { b"false" }),
        Value::Nil => out.extend_from_slice(b"null"),
        v if is_null(v) => out.extend_from_slice(b"null"),
        Value::Table(t) => {
            let depth = depth + 1;
            if depth > cfg.encode_max_depth {
                return Err(err(format!(
                    "Cannot serialise, excessive nesting ({depth})"
                )));
            }
            match array_length(t, cfg)? {
                Some(len) if len > 0 => {
                    out.push(b'[');
                    for i in 1..=len {
                        if i > 1 {
                            out.push(b',');
                        }
                        let item: Value = t.raw_get(i)?;
                        encode_value(out, &item, cfg, depth)?;
                    }
                    out.push(b']');
                }
                _ => {
                    out.push(b'{');
                    let mut first = true;
                    for pair in t.pairs::<Value, Value>() {
                        let (k, val) = pair?;
                        if !first {
                            out.push(b',');
                        }
                        first = false;
                        match &k {
                            Value::String(s) => encode_string(out, &s.as_bytes()),
                            Value::Integer(_) | Value::Number(_) => {
                                let n = as_number(&k).unwrap_or(0.0);
                                out.push(b'"');
                                encode_number(out, n, cfg)?;
                                out.push(b'"');
                            }
                            other => {
                                return Err(err(format!(
                                    "Cannot serialise {}: table key must be a number or string",
                                    other.type_name()
                                )));
                            }
                        }
                        out.push(b':');
                        encode_value(out, &val, cfg, depth)?;
                    }
                    out.push(b'}');
                }
            }
        }
        other => {
            return Err(err(format!(
                "Cannot serialise {}: type not supported",
                other.type_name()
            )));
        }
    }
    Ok(())
}

struct Decoder<'a> {
    lua: &'a Lua,
    s: &'a [u8],
    pos: usize,
    cfg: &'a Config,
    depth: usize,
}

impl Decoder<'_> {
    fn ws(&mut self) {
        while self.pos < self.s.len() && matches!(self.s[self.pos], b' ' | b'\t' | b'\n' | b'\r') {
            self.pos += 1;
        }
    }

    fn fail(&self, what: &str) -> mlua::Error {
        let found = if self.pos >= self.s.len() {
            "T_END".to_string()
        } else {
            "invalid token".to_string()
        };
        err(format!(
            "Expected {what} but found {found} at character {}",
            self.pos + 1
        ))
    }

    fn value(&mut self) -> mlua::Result<Value> {
        self.ws();
        let Some(&c) = self.s.get(self.pos) else {
            return Err(self.fail("value"));
        };
        match c {
            b'{' => self.object(),
            b'[' => self.array(),
            b'"' => self
                .string()
                .and_then(|s| Ok(Value::String(self.lua.create_string(s)?))),
            b't' if self.s[self.pos..].starts_with(b"true") => {
                self.pos += 4;
                Ok(Value::Boolean(true))
            }
            b'f' if self.s[self.pos..].starts_with(b"false") => {
                self.pos += 5;
                Ok(Value::Boolean(false))
            }
            b'n' if self.s[self.pos..].starts_with(b"null") => {
                self.pos += 4;
                Ok(null())
            }
            _ => self.number(),
        }
    }

    fn nest(&mut self) -> mlua::Result<()> {
        self.depth += 1;
        if self.depth > self.cfg.decode_max_depth {
            return Err(err(format!(
                "Found too many nested data structures ({}) at character {}",
                self.depth,
                self.pos + 1
            )));
        }
        Ok(())
    }

    fn object(&mut self) -> mlua::Result<Value> {
        self.nest()?;
        self.pos += 1;
        let t = self.lua.create_table()?;
        self.ws();
        if self.s.get(self.pos) == Some(&b'}') {
            self.pos += 1;
            self.depth -= 1;
            return Ok(Value::Table(t));
        }
        loop {
            self.ws();
            if self.s.get(self.pos) != Some(&b'"') {
                return Err(self.fail("object key string"));
            }
            let key = self.string()?;
            self.ws();
            if self.s.get(self.pos) != Some(&b':') {
                return Err(self.fail("colon"));
            }
            self.pos += 1;
            let v = self.value()?;
            t.raw_set(self.lua.create_string(key)?, v)?;
            self.ws();
            match self.s.get(self.pos) {
                Some(b',') => self.pos += 1,
                Some(b'}') => {
                    self.pos += 1;
                    break;
                }
                _ => return Err(self.fail("comma or object end")),
            }
        }
        self.depth -= 1;
        Ok(Value::Table(t))
    }

    fn array(&mut self) -> mlua::Result<Value> {
        self.nest()?;
        self.pos += 1;
        let t = self.lua.create_table()?;
        self.ws();
        if self.s.get(self.pos) == Some(&b']') {
            self.pos += 1;
            self.depth -= 1;
            return Ok(Value::Table(t));
        }
        let mut i = 1;
        loop {
            let v = self.value()?;
            t.raw_set(i, v)?;
            i += 1;
            self.ws();
            match self.s.get(self.pos) {
                Some(b',') => self.pos += 1,
                Some(b']') => {
                    self.pos += 1;
                    break;
                }
                _ => return Err(self.fail("comma or array end")),
            }
        }
        self.depth -= 1;
        Ok(Value::Table(t))
    }

    fn hex4(&mut self) -> Option<u32> {
        let h = self.s.get(self.pos..self.pos + 4)?;
        let v = u32::from_str_radix(std::str::from_utf8(h).ok()?, 16).ok()?;
        self.pos += 4;
        Some(v)
    }

    fn string(&mut self) -> mlua::Result<Vec<u8>> {
        let start = self.pos;
        self.pos += 1;
        let mut out = Vec::new();
        loop {
            let Some(&c) = self.s.get(self.pos) else {
                self.pos = start;
                return Err(self.fail("value"));
            };
            self.pos += 1;
            match c {
                b'"' => return Ok(out),
                b'\\' => {
                    let Some(&e) = self.s.get(self.pos) else {
                        return Err(self.fail("value"));
                    };
                    self.pos += 1;
                    match e {
                        b'"' | b'\\' | b'/' => out.push(e),
                        b'b' => out.push(8),
                        b'f' => out.push(12),
                        b'n' => out.push(b'\n'),
                        b'r' => out.push(b'\r'),
                        b't' => out.push(b'\t'),
                        b'u' => {
                            let Some(mut cp) = self.hex4() else {
                                return Err(self.fail("value"));
                            };
                            if (0xD800..0xDC00).contains(&cp)
                                && self.s.get(self.pos..self.pos + 2) == Some(b"\\u")
                            {
                                self.pos += 2;
                                let Some(lo) = self.hex4() else {
                                    return Err(self.fail("value"));
                                };
                                cp = 0x10000
                                    + ((cp - 0xD800) << 10)
                                    + (lo.wrapping_sub(0xDC00) & 0x3ff);
                            }
                            let ch = char::from_u32(cp).unwrap_or('\u{FFFD}');
                            let mut buf = [0u8; 4];
                            out.extend_from_slice(ch.encode_utf8(&mut buf).as_bytes());
                        }
                        _ => return Err(self.fail("value")),
                    }
                }
                c => out.push(c),
            }
        }
    }

    fn number(&mut self) -> mlua::Result<Value> {
        let start = self.pos;
        while self.pos < self.s.len()
            && matches!(self.s[self.pos], b'0'..=b'9' | b'-' | b'+' | b'.' | b'e' | b'E' | b'x' | b'X' | b'a'..=b'd' | b'f' | b'A'..=b'D' | b'F' | b'i' | b'n' | b'I' | b'N')
        {
            self.pos += 1;
        }
        let text = std::str::from_utf8(&self.s[start..self.pos]).unwrap_or("");
        let lower = text.to_ascii_lowercase();
        let n = match lower.as_str() {
            "nan" | "-nan" if self.cfg.decode_invalid_numbers => Some(f64::NAN),
            "inf" | "infinity" if self.cfg.decode_invalid_numbers => Some(f64::INFINITY),
            "-inf" | "-infinity" if self.cfg.decode_invalid_numbers => Some(f64::NEG_INFINITY),
            _ if lower.contains("inf") || lower.contains("nan") => None,
            _ => super::convert::parse_lua_number(text),
        };
        match n {
            Some(n) => Ok(Value::Number(n)),
            None => {
                self.pos = start;
                Err(self.fail("value"))
            }
        }
    }
}

/// `cjson.encode_*` / `decode_*` setters: update when given an argument and
/// return the current value.
fn setter(
    lua: &Lua,
    cfg: &Arc<Mutex<Config>>,
    name: &'static str,
    get: fn(&Config) -> Value,
    set: fn(&mut Config, &Value) -> mlua::Result<()>,
) -> mlua::Result<mlua::Function> {
    let cfg = cfg.clone();
    lua.create_function(move |_, args: MultiValue| {
        let mut c = cfg.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(v) = args.front()
            && !v.is_nil()
        {
            set(&mut c, v).map_err(|_| err(format!("bad argument #1 to '{name}'")))?;
        }
        Ok(get(&c))
    })
}

fn bool_arg(v: &Value) -> mlua::Result<bool> {
    match v {
        Value::Boolean(b) => Ok(*b),
        Value::String(s) if s.as_bytes().eq_ignore_ascii_case(b"on") => Ok(true),
        Value::String(s) if s.as_bytes().eq_ignore_ascii_case(b"off") => Ok(false),
        _ => Err(err("invalid option")),
    }
}

fn int_arg(v: &Value, min: f64, max: f64) -> mlua::Result<usize> {
    match as_number(v) {
        Some(n) if n >= min && n <= max => Ok(n as usize),
        _ => Err(err("invalid option")),
    }
}

pub(crate) fn create(lua: &Lua) -> mlua::Result<Table> {
    let cfg = Arc::new(Mutex::new(Config::default()));
    let t = lua.create_table()?;

    let c = cfg.clone();
    t.set(
        "encode",
        lua.create_function(move |lua, args: MultiValue| {
            if args.len() != 1 {
                return Err(err("bad argument #1 to 'encode' (expected 1 argument)"));
            }
            let cfg = c.lock().unwrap_or_else(|e| e.into_inner()).clone();
            let mut out = Vec::new();
            encode_value(&mut out, &args[0], &cfg, 0)?;
            lua.create_string(out)
        })?,
    )?;
    let c = cfg.clone();
    t.set(
        "decode",
        lua.create_function(move |lua, args: MultiValue| {
            if args.len() != 1 {
                return Err(err("bad argument #1 to 'decode' (expected 1 argument)"));
            }
            let Value::String(s) = &args[0] else {
                return Err(err(format!(
                    "bad argument #1 to 'decode' (string expected, got {})",
                    args[0].type_name()
                )));
            };
            let cfg = c.lock().unwrap_or_else(|e| e.into_inner()).clone();
            let bytes = s.as_bytes();
            let mut d = Decoder {
                lua,
                s: &bytes,
                pos: 0,
                cfg: &cfg,
                depth: 0,
            };
            let v = d.value()?;
            d.ws();
            if d.pos < bytes.len() {
                return Err(d.fail("the end"));
            }
            Ok(v)
        })?,
    )?;
    t.set(
        "encode_max_depth",
        setter(
            lua,
            &cfg,
            "encode_max_depth",
            |c| Value::Integer(c.encode_max_depth as i64),
            |c, v| {
                c.encode_max_depth = int_arg(v, 1.0, i32::MAX as f64)?;
                Ok(())
            },
        )?,
    )?;
    t.set(
        "decode_max_depth",
        setter(
            lua,
            &cfg,
            "decode_max_depth",
            |c| Value::Integer(c.decode_max_depth as i64),
            |c, v| {
                c.decode_max_depth = int_arg(v, 1.0, i32::MAX as f64)?;
                Ok(())
            },
        )?,
    )?;
    t.set(
        "encode_number_precision",
        setter(
            lua,
            &cfg,
            "encode_number_precision",
            |c| Value::Integer(c.encode_number_precision as i64),
            |c, v| {
                c.encode_number_precision = int_arg(v, 1.0, 14.0)?;
                Ok(())
            },
        )?,
    )?;
    t.set(
        "encode_keep_buffer",
        setter(
            lua,
            &cfg,
            "encode_keep_buffer",
            |c| Value::Boolean(c.encode_keep_buffer),
            |c, v| {
                c.encode_keep_buffer = bool_arg(v)?;
                Ok(())
            },
        )?,
    )?;
    t.set(
        "encode_invalid_numbers",
        setter(
            lua,
            &cfg,
            "encode_invalid_numbers",
            |c| Value::Boolean(c.encode_invalid_numbers),
            |c, v| {
                c.encode_invalid_numbers = bool_arg(v)?;
                Ok(())
            },
        )?,
    )?;
    t.set(
        "decode_invalid_numbers",
        setter(
            lua,
            &cfg,
            "decode_invalid_numbers",
            |c| Value::Boolean(c.decode_invalid_numbers),
            |c, v| {
                c.decode_invalid_numbers = bool_arg(v)?;
                Ok(())
            },
        )?,
    )?;
    let c = cfg.clone();
    t.set(
        "encode_sparse_array",
        lua.create_function(move |_, args: MultiValue| {
            let mut cfg = c.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(v) = args.front().filter(|v| !v.is_nil()) {
                cfg.sparse_convert = bool_arg(v)?;
            }
            if let Some(v) = args.get(1).filter(|v| !v.is_nil()) {
                cfg.sparse_ratio = int_arg(v, 0.0, i32::MAX as f64)?;
            }
            if let Some(v) = args.get(2).filter(|v| !v.is_nil()) {
                cfg.sparse_safe = int_arg(v, 0.0, i32::MAX as f64)?;
            }
            Ok((
                cfg.sparse_convert,
                cfg.sparse_ratio as i64,
                cfg.sparse_safe as i64,
            ))
        })?,
    )?;
    t.set("null", null())?;
    t.set("_NAME", "cjson")?;
    t.set("_VERSION", "2.1.0")?;
    Ok(t)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn g_format() {
        assert_eq!(fmt_g(100.0, 14), "100");
        assert_eq!(fmt_g(0.1, 14), "0.1");
        assert_eq!(fmt_g(1023.2, 14), "1023.2");
        assert_eq!(fmt_g(1e20, 14), "1e+20");
        assert_eq!(fmt_g(0.00003, 14), "3e-05");
    }
}
