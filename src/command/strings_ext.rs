//! Valkey's newer string commands: MSETEX, DELEX, DELIFEQ and INCREX.

use super::ext_args::{self as ext, ExtCmd};
use super::registry::CommandContext;
use crate::notification as notify;
use crate::protocol::RespValue;
use crate::storage::{RedisObject, clock};
use bytes::Bytes;

fn err(msg: &str) -> RespValue {
    RespValue::error(format!("ERR {msg}"))
}

/// MSETEX numkeys key value [key value ...] [NX | XX]
///     [EX s | PX ms | EXAT ts | PXAT ms-ts | KEEPTTL]
pub fn cmd_msetex(ctx: &mut CommandContext) -> RespValue {
    let numkeys = match super::parse::int(&ctx.args[1]) {
        Some(n) if (1..=i32::MAX as i64).contains(&n) => n as usize,
        _ => return err("invalid numkeys value or out of range"),
    };
    let opts_start = 2 + numkeys * 2;
    if opts_start > ctx.args.len() {
        return err("syntax error");
    }
    let opts = match ext::parse(&ctx.args, opts_start, ctx.args.len(), ExtCmd::MSet) {
        Ok(o) => o,
        Err(e) => return e,
    };
    let expire_ms = match opts.expire_at_ms("msetex") {
        Ok(ms) => ms,
        Err(e) => return e,
    };

    let db = ctx.store.db_mut(ctx.db_index);
    if opts.has(ext::NX | ext::XX) {
        for j in (2..opts_start).step_by(2) {
            let key = &ctx.args[j];
            db.expire_if_needed(key);
            let found = db.peek(key).is_some();
            if (opts.has(ext::NX) && found) || (opts.has(ext::XX) && !found) {
                return RespValue::integer(0);
            }
        }
    }
    let keep_ttl = opts.has(ext::KEEPTTL) || expire_ms.is_some();
    for j in (2..opts_start).step_by(2) {
        let key = ctx.args[j].clone();
        let value = RedisObject::String(ctx.args[j + 1].clone());
        if keep_ttl {
            db.set_keep_ttl(key.clone(), value);
        } else {
            db.set(key.clone(), value);
        }
        db.notify(notify::STRING, "set", &key);
        if let Some(ms) = expire_ms {
            // A time in the past is stored as is: the key is logically
            // expired and goes away lazily or actively.
            db.set_expire(&key, clock::unix_ms_to_instant(ms));
            db.discount_change();
            db.notify(notify::GENERIC, "expire", &key);
        }
    }
    RespValue::integer(1)
}

/// DELEX key <IFEQ | IFNE> value
pub fn cmd_delex(ctx: &mut CommandContext) -> RespValue {
    let opts = match ext::parse(&ctx.args, 2, ctx.args.len(), ExtCmd::Delex) {
        Ok(o) => o,
        Err(e) => return e,
    };
    let ifeq = opts.has(ext::IFEQ);
    match opts.compare {
        Some(cmp) => delex_generic(ctx, ifeq, &cmp),
        None => err("syntax error"),
    }
}

/// DELIFEQ key value
pub fn cmd_delifeq(ctx: &mut CommandContext) -> RespValue {
    let cmp = ctx.args[2].clone();
    delex_generic(ctx, true, &cmp)
}

fn delex_generic(ctx: &mut CommandContext, ifeq: bool, cmp: &Bytes) -> RespValue {
    let key = ctx.args[1].clone();
    let db = ctx.db();
    let equal = match db.get(&key) {
        None => return RespValue::integer(0),
        Some(RedisObject::String(v)) => v == cmp,
        Some(_) => return RespValue::wrong_type(),
    };
    if equal != ifeq {
        return RespValue::integer(0);
    }
    db.remove(&key);
    db.notify(notify::GENERIC, "del", &key);
    RespValue::integer(1)
}

/// The INCREX reply: `[new value, applied increment]`.
fn increx_reply(float: bool, value: f64, applied: f64, ivalue: i64, iapplied: i64) -> RespValue {
    if float {
        let f = |v: f64| RespValue::bulk_string(Bytes::from(super::parse::format_human_float(v)));
        RespValue::array(vec![f(value), f(applied)])
    } else {
        RespValue::array(vec![
            RespValue::integer(ivalue),
            RespValue::integer(iapplied),
        ])
    }
}

/// The outcome of an INCREX computation.
enum Increx {
    Int { old: i64, new: i64 },
    Float { old: f64, new: f64 },
}

impl Increx {
    fn reply(&self) -> RespValue {
        match *self {
            Increx::Int { old, new } => increx_reply(false, 0.0, 0.0, new, new - old),
            Increx::Float { old, new } => increx_reply(true, new, new - old, 0, 0),
        }
    }
}

/// INCREX key [NX | XX] [EX s | PX ms | EXAT ts | PXAT ms-ts | PERSIST] [ENX]
///     [BYINT n | BYFLOAT f] [LBOUND lb] [UBOUND ub] [SATURATE]
pub fn cmd_increx(ctx: &mut CommandContext) -> RespValue {
    let opts = match ext::parse(&ctx.args, 2, ctx.args.len(), ExtCmd::Increx) {
        Ok(o) => o,
        Err(e) => return e,
    };
    let float = opts.has(ext::BYFLOAT);
    let (mut incr_i, mut incr_f) = (1i64, 1.0f64);
    if let Some(v) = &opts.incr {
        if float {
            match super::parse::long_double(v) {
                Some(f) if f.is_infinite() => return err("BYFLOAT increment cannot be Infinity"),
                Some(f) => incr_f = f,
                None => return err("Increment is not a valid float"),
            }
        } else {
            match super::parse::int(v) {
                Some(i) => incr_i = i,
                None => return err("Increment is not an integer or out of range"),
            }
        }
    }

    let (mut lb_i, mut ub_i) = (i64::MIN, i64::MAX);
    let (mut lb_f, mut ub_f) = (f64::MIN, f64::MAX);
    for (arg, lower) in [(&opts.lbound, true), (&opts.ubound, false)] {
        let Some(v) = arg else { continue };
        let name = if lower { "LBOUND" } else { "UBOUND" };
        if float {
            let Some(f) = super::parse::long_double(v) else {
                return err(&format!("{name} is not a valid float"));
            };
            if lower { lb_f = f } else { ub_f = f }
        } else {
            let Some(i) = super::parse::int(v) else {
                return err(&format!("{name} is not an integer or out of range"));
            };
            if lower { lb_i = i } else { ub_i = i }
        }
    }
    if (float && lb_f > ub_f) || (!float && lb_i > ub_i) {
        return err("LBOUND can't be greater than UBOUND");
    }
    if opts.has(ext::ENX) && opts.expire.is_none() {
        return err("ENX flag requires an expiration");
    }
    let expire_ms = match opts.expire_at_ms("increx") {
        Ok(ms) => ms,
        Err(e) => return e,
    };

    let key = ctx.args[1].clone();
    let db = ctx.db();
    let (exists, old_i, old_f) = match db.get(&key) {
        None => (false, 0, 0.0),
        Some(RedisObject::String(b)) => {
            if float {
                match super::parse::long_double(b) {
                    Some(f) if f.is_infinite() => return err("value cannot be Infinity"),
                    Some(f) => (true, 0, f),
                    None => return err("value is not a valid float"),
                }
            } else {
                match super::parse::int(b) {
                    Some(i) => (true, i, 0.0),
                    None => return err("value is not an integer or out of range"),
                }
            }
        }
        Some(_) => return RespValue::wrong_type(),
    };
    let unchanged = if float {
        Increx::Float {
            old: old_f,
            new: old_f,
        }
    } else {
        Increx::Int {
            old: old_i,
            new: old_i,
        }
    };
    if (opts.has(ext::NX) && exists) || (opts.has(ext::XX) && !exists) {
        return unchanged.reply();
    }
    let saturate = opts.has(ext::SATURATE);
    let result = if float {
        let computed = old_f + incr_f;
        let violation = if computed.is_infinite() {
            Some(computed > 0.0)
        } else if opts.has(ext::UBOUND) && computed > ub_f {
            Some(true)
        } else if opts.has(ext::LBOUND) && computed < lb_f {
            Some(false)
        } else {
            None
        };
        match violation {
            None => Increx::Float {
                old: old_f,
                new: computed,
            },
            Some(_) if !saturate => return unchanged.reply(),
            Some(upper) => {
                let new = if upper { ub_f } else { lb_f };
                if new.is_infinite() || (new - old_f).is_infinite() {
                    return err("applied increment would be Infinity");
                }
                Increx::Float { old: old_f, new }
            }
        }
    } else {
        let violation = match old_i.checked_add(incr_i) {
            None => Some(incr_i > 0),
            Some(c) if opts.has(ext::UBOUND) && c > ub_i => Some(true),
            Some(c) if opts.has(ext::LBOUND) && c < lb_i => Some(false),
            Some(_) => None,
        };
        match violation {
            None => Increx::Int {
                old: old_i,
                new: old_i + incr_i,
            },
            Some(_) if !saturate => return unchanged.reply(),
            Some(upper) => {
                let new = if upper { ub_i } else { lb_i };
                if new.checked_sub(old_i).is_none() {
                    return err("applied increment would overflow");
                }
                Increx::Int { old: old_i, new }
            }
        }
    };

    let apply_expire =
        expire_ms.is_some() && !(opts.has(ext::ENX) && exists && db.get_expire(&key).is_some());
    if apply_expire
        && let Some(ms) = expire_ms
        && super::strings::already_expired(db, ms)
    {
        if exists {
            db.delete_as_expired(&key);
        }
        return result.reply();
    }

    let (stored, event) = match result {
        Increx::Int { new, .. } => (new.to_string(), "incrby"),
        Increx::Float { new, .. } => (super::parse::format_human_float(new), "incrbyfloat"),
    };
    db.set_keep_ttl(key.clone(), RedisObject::String(Bytes::from(stored)));
    db.notify(notify::STRING, event, &key);
    if apply_expire && let Some(ms) = expire_ms {
        db.set_expire(&key, clock::unix_ms_to_instant(ms));
        db.discount_change();
        db.notify(notify::GENERIC, "expire", &key);
    } else if opts.has(ext::PERSIST) && db.persist(&key) {
        db.discount_change();
        db.notify(notify::GENERIC, "persist", &key);
    }
    result.reply()
}
