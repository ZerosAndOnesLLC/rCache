//! The `bit` library (LuaBitOp 1.0 semantics, as bundled with Redis):
//! numbers are normalized to signed 32-bit integers.

use mlua::{Lua, MultiValue, Table, Value};

use super::convert::number_arg;

/// Normalize a Lua number to a 32-bit integer the way LuaBitOp does (round to
/// nearest, then keep the low 32 bits).
pub(crate) fn tobit(n: f64) -> i32 {
    if !n.is_finite() {
        return 0;
    }
    let r = n.round_ties_even().rem_euclid(4_294_967_296.0);
    r as u64 as u32 as i32
}

fn arg(args: &MultiValue, i: usize, name: &str) -> mlua::Result<i32> {
    number_arg(args.get(i), i + 1, name).map(tobit)
}

fn fold(args: MultiValue, name: &'static str, f: fn(i32, i32) -> i32) -> mlua::Result<i32> {
    let mut acc = arg(&args, 0, name)?;
    for i in 1..args.len() {
        acc = f(acc, arg(&args, i, name)?);
    }
    Ok(acc)
}

fn shift(args: MultiValue, name: &'static str, f: fn(i32, u32) -> i32) -> mlua::Result<i32> {
    let x = arg(&args, 0, name)?;
    let n = arg(&args, 1, name)? as u32 & 31;
    Ok(f(x, n))
}

pub(crate) fn create(lua: &Lua) -> mlua::Result<Table> {
    let t = lua.create_table()?;
    t.set(
        "tobit",
        lua.create_function(|_, a: MultiValue| arg(&a, 0, "tobit"))?,
    )?;
    t.set(
        "bnot",
        lua.create_function(|_, a: MultiValue| Ok(!arg(&a, 0, "bnot")?))?,
    )?;
    t.set(
        "band",
        lua.create_function(|_, a| fold(a, "band", |x, y| x & y))?,
    )?;
    t.set(
        "bor",
        lua.create_function(|_, a| fold(a, "bor", |x, y| x | y))?,
    )?;
    t.set(
        "bxor",
        lua.create_function(|_, a| fold(a, "bxor", |x, y| x ^ y))?,
    )?;
    t.set(
        "lshift",
        lua.create_function(|_, a| shift(a, "lshift", |x, n| ((x as u32) << n) as i32))?,
    )?;
    t.set(
        "rshift",
        lua.create_function(|_, a| shift(a, "rshift", |x, n| ((x as u32) >> n) as i32))?,
    )?;
    t.set(
        "arshift",
        lua.create_function(|_, a| shift(a, "arshift", |x, n| x >> n))?,
    )?;
    t.set(
        "rol",
        lua.create_function(|_, a| shift(a, "rol", |x, n| (x as u32).rotate_left(n) as i32))?,
    )?;
    t.set(
        "ror",
        lua.create_function(|_, a| shift(a, "ror", |x, n| (x as u32).rotate_right(n) as i32))?,
    )?;
    t.set(
        "bswap",
        lua.create_function(|_, a: MultiValue| Ok(arg(&a, 0, "bswap")?.swap_bytes()))?,
    )?;
    t.set(
        "tohex",
        lua.create_function(|_, a: MultiValue| {
            let x = arg(&a, 0, "tohex")? as u32;
            let mut n: i64 = match a.get(1) {
                None | Some(Value::Nil) => 8,
                v => tobit(number_arg(v, 2, "tohex")?) as i64,
            };
            let upper = n < 0;
            if upper {
                n = -n;
            }
            let n = n.min(8) as usize;
            let s = if upper {
                format!("{:08X}", x)
            } else {
                format!("{:08x}", x)
            };
            Ok(s[8 - n..].to_string())
        })?,
    )?;
    Ok(t)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tobit_wraps() {
        assert_eq!(tobit(1.0), 1);
        assert_eq!(tobit(4294967295.0), -1);
        assert_eq!(tobit(2147483648.0), i32::MIN);
        assert_eq!(tobit(-1.0), -1);
    }
}
