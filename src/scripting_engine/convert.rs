//! Conversions between Lua values and RESP replies, and shared helpers for
//! numbers and errors.

use bytes::Bytes;
use mlua::{Lua, Table, Value};

use crate::protocol::RespValue;

/// Nesting depth at which a returned table is cut off with an error, like
/// Redis's "reached lua stack limit".
const MAX_REPLY_DEPTH: usize = 1000;

/// Numeric value of a Lua value (numbers only; Lua 5.1 numbers may surface
/// as `Integer` when integral).
pub(crate) fn as_number(v: &Value) -> Option<f64> {
    match v {
        Value::Integer(i) => Some(*i as f64),
        Value::Number(n) => Some(*n),
        _ => None,
    }
}

/// `luaL_checknumber`: numbers and numeric strings.
pub(crate) fn number_arg(v: Option<&Value>, pos: usize, name: &str) -> mlua::Result<f64> {
    let got = match v {
        Some(v) => {
            if let Some(n) = as_number(v) {
                return Ok(n);
            }
            if let Value::String(s) = v
                && let Some(n) = std::str::from_utf8(&s.as_bytes())
                    .ok()
                    .and_then(|s| parse_lua_number(s.trim()))
            {
                return Ok(n);
            }
            v.type_name()
        }
        None => "no value",
    };
    Err(mlua::Error::RuntimeError(format!(
        "bad argument #{pos} to '{name}' (number expected, got {got})"
    )))
}

/// Parse a number the way Lua's `tonumber` does for strings (decimal or hex).
pub(crate) fn parse_lua_number(s: &str) -> Option<f64> {
    if let Some(hex) = s.strip_prefix("0x").or_else(|| s.strip_prefix("0X")) {
        return u64::from_str_radix(hex, 16).ok().map(|v| v as f64);
    }
    if s.is_empty() || s.eq_ignore_ascii_case("inf") || s.eq_ignore_ascii_case("nan") {
        return None;
    }
    s.parse::<f64>().ok()
}

/// Format a double the way Redis does for replies and command arguments:
/// integers without a fraction, otherwise the shortest representation that
/// round-trips, using an exponent for very large or small magnitudes.
pub(crate) fn fmt_double(d: f64) -> String {
    if d.is_nan() {
        return "nan".into();
    }
    if d.is_infinite() {
        return if d > 0.0 { "inf".into() } else { "-inf".into() };
    }
    if d == d.trunc() && d.abs() < 1e17 {
        return format!("{}", d as i64);
    }
    let exp = d.abs().log10().floor() as i32;
    if !(-5..21).contains(&exp) {
        let s = format!("{:e}", d);
        match s.split_once('e') {
            Some((m, e)) if !e.starts_with('-') => format!("{m}e+{e}"),
            _ => s,
        }
    } else {
        format!("{}", d)
    }
}

/// String form of a Lua number used as a command argument.
pub(crate) fn number_to_arg(n: f64) -> String {
    if n == n.trunc() && n.abs() < 9.2e18 && !(n == 0.0 && n.is_sign_negative()) {
        format!("{}", n as i64)
    } else {
        fmt_double(n)
    }
}

/// Innermost message of an mlua error (without mlua's "runtime error:"
/// prefixes and callback tracebacks).
pub(crate) fn error_message(e: &mlua::Error) -> String {
    match e {
        mlua::Error::RuntimeError(m) | mlua::Error::MemoryError(m) => m.clone(),
        mlua::Error::SyntaxError { message, .. } => message.clone(),
        mlua::Error::CallbackError { cause, .. } => error_message(cause),
        mlua::Error::WithContext { cause, .. } => error_message(cause),
        mlua::Error::BadArgument {
            pos, name, cause, ..
        } => format!(
            "bad argument #{} to '{}' ({})",
            pos,
            name.as_deref().unwrap_or("?"),
            error_message(cause)
        ),
        mlua::Error::ExternalError(e) => e.to_string(),
        other => other.to_string(),
    }
}

/// Replace CR and LF so a message cannot break the RESP framing.
pub(crate) fn sanitize(msg: &str) -> String {
    msg.replace(['\r', '\n'], " ")
}

/// Redis's `luaPushErrorBuff` normalization: `-CODE msg` keeps its code,
/// anything else gets the generic `ERR` code; trailing CR/LF is trimmed.
pub(crate) fn normalize_error(err: &str) -> String {
    let (code, msg) = match err.strip_prefix('-') {
        Some(rest) => match rest.split_once(' ') {
            Some((code, msg)) => (code, msg),
            None => ("ERR", rest),
        },
        None => ("ERR", err),
    };
    format!("{} {}", code, msg.trim_matches(['\r', '\n']))
}

/// `{err = <normalized message>}`.
pub(crate) fn error_table(lua: &Lua, err: &str) -> mlua::Result<Table> {
    let t = lua.create_table()?;
    t.raw_set("err", normalize_error(err))?;
    Ok(t)
}

fn single(lua: &Lua, key: &str, value: impl mlua::IntoLua) -> mlua::Result<Value> {
    let t = lua.create_table()?;
    t.raw_set(key, value)?;
    Ok(Value::Table(t))
}

/// Convert a command reply to the Lua value a script sees. `resp3` is the
/// protocol selected with `redis.setresp()`.
pub(crate) fn resp_to_lua(lua: &Lua, resp: &RespValue, resp3: bool) -> mlua::Result<Value> {
    Ok(match resp {
        RespValue::SimpleString(s) => single(lua, "ok", s.as_ref())?,
        RespValue::Error(e) => Value::Table(error_table(lua, &format!("-{e}"))?),
        RespValue::Integer(n) => Value::Number(*n as f64),
        RespValue::BulkString(b) => Value::String(lua.create_string(b.as_ref())?),
        RespValue::Array(items) | RespValue::Push(items) => {
            let t = lua.create_table_with_capacity(items.len(), 0)?;
            for (i, item) in items.iter().enumerate() {
                t.raw_set(i + 1, resp_to_lua(lua, item, resp3)?)?;
            }
            Value::Table(t)
        }
        RespValue::Null | RespValue::NullArray => {
            if resp3 {
                Value::Nil
            } else {
                Value::Boolean(false)
            }
        }
        RespValue::Resp3Null => Value::Nil,
        RespValue::Boolean(b) => Value::Boolean(*b),
        RespValue::Double(d) => {
            if resp3 {
                single(lua, "double", *d)?
            } else {
                Value::String(lua.create_string(fmt_double(*d))?)
            }
        }
        RespValue::BigNumber(n) => {
            if resp3 {
                single(lua, "big_number", n.as_str())?
            } else {
                Value::String(lua.create_string(n)?)
            }
        }
        RespValue::VerbatimString(data) => {
            let (format, text) = match data.get(3) {
                Some(b':') => (&data[..3], &data[4..]),
                _ => (&b"txt"[..], &data[..]),
            };
            if resp3 {
                let inner = lua.create_table()?;
                inner.raw_set("format", lua.create_string(format)?)?;
                inner.raw_set("string", lua.create_string(text)?)?;
                single(lua, "verbatim_string", inner)?
            } else {
                Value::String(lua.create_string(text)?)
            }
        }
        RespValue::Map(entries) => {
            if resp3 {
                let inner = lua.create_table()?;
                for (k, v) in entries {
                    inner.raw_set(resp_to_lua(lua, k, resp3)?, resp_to_lua(lua, v, resp3)?)?;
                }
                single(lua, "map", inner)?
            } else {
                let t = lua.create_table()?;
                let mut i = 1;
                for (k, v) in entries {
                    t.raw_set(i, resp_to_lua(lua, k, resp3)?)?;
                    t.raw_set(i + 1, resp_to_lua(lua, v, resp3)?)?;
                    i += 2;
                }
                Value::Table(t)
            }
        }
        RespValue::RespSet(items) => {
            let t = lua.create_table()?;
            if resp3 {
                for item in items {
                    t.raw_set(resp_to_lua(lua, item, resp3)?, true)?;
                }
                single(lua, "set", t)?
            } else {
                for (i, item) in items.iter().enumerate() {
                    t.raw_set(i + 1, resp_to_lua(lua, item, resp3)?)?;
                }
                Value::Table(t)
            }
        }
        RespValue::BlobError(e) => Value::Table(error_table(
            lua,
            &format!("-{}", String::from_utf8_lossy(e)),
        )?),
    })
}

fn raw_string(t: &Table, key: &str) -> Option<mlua::LuaString> {
    match t.raw_get::<Value>(key) {
        Ok(Value::String(s)) => Some(s),
        _ => None,
    }
}

/// Convert a script's return value to the reply sent to the caller. Replies
/// use RESP2 shapes (the connection layer upgrades nulls for RESP3 clients);
/// `resp3` is the protocol the script selected, which decides how booleans
/// are encoded.
pub(crate) fn lua_to_resp(val: &Value, resp3: bool) -> RespValue {
    to_resp(val, resp3, 0)
}

fn to_resp(val: &Value, resp3: bool, depth: usize) -> RespValue {
    match val {
        Value::String(s) => RespValue::BulkString(Bytes::copy_from_slice(&s.as_bytes())),
        Value::Boolean(b) => {
            if resp3 {
                RespValue::Integer(*b as i64)
            } else if *b {
                RespValue::Integer(1)
            } else {
                RespValue::Null
            }
        }
        Value::Integer(n) => RespValue::Integer(*n),
        Value::Number(n) => RespValue::Integer(*n as i64),
        Value::Table(t) => {
            if depth >= MAX_REPLY_DEPTH {
                return RespValue::Error("ERR reached lua stack limit".into());
            }
            table_to_resp(t, resp3, depth)
        }
        _ => RespValue::Null,
    }
}

fn table_to_resp(t: &Table, resp3: bool, depth: usize) -> RespValue {
    if let Some(err) = raw_string(t, "err") {
        return RespValue::Error(sanitize(&err.to_string_lossy()));
    }
    if let Some(ok) = raw_string(t, "ok") {
        return RespValue::SimpleString(sanitize(&ok.to_string_lossy()).into());
    }
    if let Some(d) = t
        .raw_get::<Value>("double")
        .ok()
        .as_ref()
        .and_then(as_number)
    {
        return RespValue::BulkString(Bytes::from(fmt_double(d)));
    }
    if let Some(n) = raw_string(t, "big_number") {
        return RespValue::BulkString(Bytes::from(sanitize(&n.to_string_lossy())));
    }
    if let Ok(Value::Table(v)) = t.raw_get::<Value>("verbatim_string")
        && raw_string(&v, "format").is_some()
        && let Some(s) = raw_string(&v, "string")
    {
        return RespValue::BulkString(Bytes::copy_from_slice(&s.as_bytes()));
    }
    if let Ok(Value::Table(m)) = t.raw_get::<Value>("map") {
        let mut flat = Vec::new();
        for (k, v) in m.pairs::<Value, Value>().flatten() {
            flat.push(to_resp(&k, resp3, depth + 1));
            flat.push(to_resp(&v, resp3, depth + 1));
        }
        return RespValue::Array(flat);
    }
    if let Ok(Value::Table(s)) = t.raw_get::<Value>("set") {
        let items = s
            .pairs::<Value, Value>()
            .flatten()
            .map(|(k, _)| to_resp(&k, resp3, depth + 1))
            .collect();
        return RespValue::Array(items);
    }
    let mut items = Vec::new();
    let mut i = 1;
    loop {
        match t.raw_get::<Value>(i) {
            Ok(Value::Nil) | Err(_) => break,
            Ok(v) => items.push(to_resp(&v, resp3, depth + 1)),
        }
        i += 1;
    }
    RespValue::Array(items)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn doubles() {
        assert_eq!(fmt_double(2.5), "2.5");
        assert_eq!(fmt_double(3.0), "3");
        assert_eq!(fmt_double(1e300), "1e+300");
        assert_eq!(number_to_arg(9007199254740991.0), "9007199254740991");
        assert_eq!(number_to_arg(0.5), "0.5");
    }

    #[test]
    fn error_normalization() {
        assert_eq!(normalize_error("-ERR bad thing\r\n"), "ERR bad thing");
        assert_eq!(normalize_error("-WRONGTYPE x"), "WRONGTYPE x");
        assert_eq!(normalize_error("plain"), "ERR plain");
        assert_eq!(normalize_error("-"), "ERR ");
    }
}
