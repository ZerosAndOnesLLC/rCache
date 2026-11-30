//! The `struct` library (Roberto Ierusalimschy's struct 0.2, as bundled with
//! Redis): `struct.pack`, `struct.unpack` and `struct.size`.

use mlua::{Lua, MultiValue, Table, Value};

use super::convert::number_arg;

const MAXINTSIZE: usize = 32;
const NATIVE_ALIGN: usize = 8;

fn err(msg: impl Into<String>) -> mlua::Error {
    mlua::Error::RuntimeError(msg.into())
}

struct Header {
    little: bool,
    align: usize,
}

struct Format<'a> {
    fmt: &'a [u8],
    pos: usize,
}

impl Format<'_> {
    fn num(&mut self, default: usize) -> usize {
        let start = self.pos;
        let mut n = 0usize;
        while self.pos < self.fmt.len() && self.fmt[self.pos].is_ascii_digit() {
            n = n
                .saturating_mul(10)
                .saturating_add((self.fmt[self.pos] - b'0') as usize);
            self.pos += 1;
        }
        if self.pos == start { default } else { n }
    }

    /// Next item: `(option, size)`, handling control options. `None` at
    /// the end of the format.
    fn next(&mut self, h: &mut Header) -> mlua::Result<Option<(u8, usize)>> {
        while self.pos < self.fmt.len() {
            let opt = self.fmt[self.pos];
            self.pos += 1;
            let size = match opt {
                b'b' | b'B' | b'x' => 1,
                b'h' | b'H' => 2,
                b'l' | b'L' | b'T' | b'd' => 8,
                b'f' => 4,
                b'c' => self.num(1),
                b'i' | b'I' => {
                    let n = self.num(4);
                    if n > MAXINTSIZE {
                        return Err(err(format!(
                            "integral size {n} is larger than limit of {MAXINTSIZE}"
                        )));
                    }
                    n
                }
                b's' => 0,
                b' ' => continue,
                b'>' => {
                    h.little = false;
                    continue;
                }
                b'<' => {
                    h.little = true;
                    continue;
                }
                b'!' => {
                    h.align = self.num(NATIVE_ALIGN);
                    continue;
                }
                other => {
                    return Err(err(format!("invalid format option '{}'", other as char)));
                }
            };
            return Ok(Some((opt, size)));
        }
        Ok(None)
    }
}

fn padding(len: usize, opt: u8, size: usize, h: &Header) -> mlua::Result<usize> {
    if size == 0 || opt == b'c' {
        return Ok(0);
    }
    let size = size.min(h.align);
    if size == 0 {
        return Ok(0);
    }
    if !size.is_power_of_two() {
        return Err(err("alignment must be power of 2"));
    }
    Ok((size - (len & (size - 1))) & (size - 1))
}

fn put_int(out: &mut Vec<u8>, n: f64, size: usize, little: bool) {
    let value: u64 = if n < 0.0 { n as i64 as u64 } else { n as u64 };
    let mut bytes = vec![0u8; size];
    for (i, b) in bytes.iter_mut().enumerate().take(size.min(8)) {
        *b = (value >> (8 * i)) as u8;
    }
    if n < 0.0 {
        for b in bytes.iter_mut().skip(8) {
            *b = 0xff;
        }
    }
    if !little {
        bytes.reverse();
    }
    out.extend_from_slice(&bytes);
}

fn get_int(data: &[u8], size: usize, little: bool, signed: bool) -> f64 {
    let mut value: u64 = 0;
    for i in 0..size {
        let b = if little { data[size - 1 - i] } else { data[i] };
        value = (value << 8) | b as u64;
    }
    if signed && size > 0 && size < 8 {
        let shift = 64 - 8 * size as u32;
        ((value << shift) as i64 >> shift) as f64
    } else if signed {
        value as i64 as f64
    } else {
        value as f64
    }
}

fn pack(lua: &Lua, args: MultiValue) -> mlua::Result<mlua::LuaString> {
    let fmt = match args.front() {
        Some(Value::String(s)) => s.as_bytes().to_vec(),
        _ => return Err(err("bad argument #1 to 'pack' (string expected)")),
    };
    let mut h = Header {
        little: true,
        align: 1,
    };
    let mut f = Format { fmt: &fmt, pos: 0 };
    let mut out = Vec::new();
    let mut arg = 1;
    while let Some((opt, mut size)) = f.next(&mut h)? {
        let pad = padding(out.len(), opt, size, &h)?;
        out.extend(std::iter::repeat_n(0u8, pad));
        match opt {
            b'b' | b'B' | b'h' | b'H' | b'l' | b'L' | b'T' | b'i' | b'I' => {
                let n = number_arg(args.get(arg), arg + 1, "pack")?;
                arg += 1;
                put_int(&mut out, n, size, h.little);
            }
            b'x' => out.push(0),
            b'f' => {
                let n = number_arg(args.get(arg), arg + 1, "pack")? as f32;
                arg += 1;
                let b = if h.little {
                    n.to_le_bytes()
                } else {
                    n.to_be_bytes()
                };
                out.extend_from_slice(&b);
            }
            b'd' => {
                let n = number_arg(args.get(arg), arg + 1, "pack")?;
                arg += 1;
                let b = if h.little {
                    n.to_le_bytes()
                } else {
                    n.to_be_bytes()
                };
                out.extend_from_slice(&b);
            }
            b'c' | b's' => {
                let s = match args.get(arg) {
                    Some(v @ (Value::String(_) | Value::Integer(_) | Value::Number(_))) => lua
                        .coerce_string(v.clone())?
                        .map(|s| s.as_bytes().to_vec())
                        .unwrap_or_default(),
                    _ => {
                        return Err(err(format!(
                            "bad argument #{} to 'pack' (string expected)",
                            arg + 1
                        )));
                    }
                };
                arg += 1;
                if size == 0 {
                    size = s.len();
                }
                if s.len() < size {
                    return Err(err(format!(
                        "bad argument #{} to 'pack' (string too short)",
                        arg
                    )));
                }
                out.extend_from_slice(&s[..size]);
                if opt == b's' {
                    out.push(0);
                }
            }
            _ => {}
        }
    }
    lua.create_string(out)
}

fn unpack(lua: &Lua, args: MultiValue) -> mlua::Result<MultiValue> {
    let (fmt, data) = match (args.front(), args.get(1)) {
        (Some(Value::String(f)), Some(Value::String(d))) => {
            (f.as_bytes().to_vec(), d.as_bytes().to_vec())
        }
        _ => return Err(err("bad argument to 'unpack' (string expected)")),
    };
    let mut pos = match args.get(2) {
        None | Some(Value::Nil) => 0,
        v => {
            let n = number_arg(v, 3, "unpack")?;
            if n < 1.0 {
                return Err(err(
                    "bad argument #3 to 'unpack' (offset must be 1 or greater)",
                ));
            }
            n as usize - 1
        }
    };
    let mut h = Header {
        little: true,
        align: 1,
    };
    let mut f = Format { fmt: &fmt, pos: 0 };
    let mut out = MultiValue::new();
    while let Some((opt, mut size)) = f.next(&mut h)? {
        pos += padding(pos, opt, size, &h)?;
        if size > data.len().saturating_sub(pos) || pos > data.len() {
            return Err(err("bad argument #2 to 'unpack' (data string too short)"));
        }
        match opt {
            b'b' | b'B' | b'h' | b'H' | b'l' | b'L' | b'T' | b'i' | b'I' => {
                let signed = opt.is_ascii_lowercase();
                out.push_back(Value::Number(get_int(&data[pos..], size, h.little, signed)));
            }
            b'x' => {}
            b'f' => {
                let b: [u8; 4] = data[pos..pos + 4]
                    .try_into()
                    .map_err(|_| err("data string too short"))?;
                let v = if h.little {
                    f32::from_le_bytes(b)
                } else {
                    f32::from_be_bytes(b)
                };
                out.push_back(Value::Number(v as f64));
            }
            b'd' => {
                let b: [u8; 8] = data[pos..pos + 8]
                    .try_into()
                    .map_err(|_| err("data string too short"))?;
                let v = if h.little {
                    f64::from_le_bytes(b)
                } else {
                    f64::from_be_bytes(b)
                };
                out.push_back(Value::Number(v));
            }
            b'c' => {
                if size == 0 {
                    let prev = out.pop_back().as_ref().and_then(super::convert::as_number);
                    let Some(n) = prev else {
                        return Err(err("format 'c0' needs a previous size"));
                    };
                    size = n as usize;
                    if size > data.len() - pos {
                        return Err(err("bad argument #2 to 'unpack' (data string too short)"));
                    }
                }
                out.push_back(Value::String(lua.create_string(&data[pos..pos + size])?));
            }
            b's' => {
                let Some(end) = data[pos..].iter().position(|&c| c == 0) else {
                    return Err(err("unfinished string in data"));
                };
                out.push_back(Value::String(lua.create_string(&data[pos..pos + end])?));
                size = end + 1;
            }
            _ => {}
        }
        pos += size;
    }
    out.push_back(Value::Integer(pos as i64 + 1));
    Ok(out)
}

fn size(_: &Lua, fmt: mlua::LuaString) -> mlua::Result<i64> {
    let fmt = fmt.as_bytes().to_vec();
    let mut h = Header {
        little: true,
        align: 1,
    };
    let mut f = Format { fmt: &fmt, pos: 0 };
    let mut total = 0usize;
    while let Some((opt, size)) = f.next(&mut h)? {
        if opt == b's' || (opt == b'c' && size == 0) {
            return Err(err("options 'c0' - 's' have undefined sizes"));
        }
        total += padding(total, opt, size, &h)? + size;
    }
    Ok(total as i64)
}

pub(crate) fn create(lua: &Lua) -> mlua::Result<Table> {
    let t = lua.create_table()?;
    t.set("pack", lua.create_function(pack)?)?;
    t.set("unpack", lua.create_function(unpack)?)?;
    t.set("size", lua.create_function(size)?)?;
    Ok(t)
}
