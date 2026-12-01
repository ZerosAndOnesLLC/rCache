//! The extended option parser shared by SET, GETEX, MSETEX, INCREX, DELEX,
//! HSETEX and HGETEX (Valkey's `parseExtendedCommandArgumentsOrReply`).
//!
//! Each command accepts a subset of the options; anything else, a missing
//! option value, or a conflicting combination is `ERR syntax error`. Option
//! values are only located here, the caller parses them (so a syntax error
//! anywhere wins over a bad number).

use bytes::Bytes;

use crate::protocol::RespValue;

/// Which command's option set applies.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum ExtCmd {
    Set,
    Get,
    HSet,
    HGet,
    MSet,
    Increx,
    Delex,
}

pub const NX: u32 = 1 << 0;
pub const XX: u32 = 1 << 1;
pub const EX: u32 = 1 << 2;
pub const PX: u32 = 1 << 3;
pub const KEEPTTL: u32 = 1 << 4;
pub const GET: u32 = 1 << 5;
pub const EXAT: u32 = 1 << 6;
pub const PXAT: u32 = 1 << 7;
pub const PERSIST: u32 = 1 << 8;
pub const IFEQ: u32 = 1 << 9;
pub const FNX: u32 = 1 << 11;
pub const FXX: u32 = 1 << 12;
pub const IFNE: u32 = 1 << 13;
pub const BYINT: u32 = 1 << 14;
pub const BYFLOAT: u32 = 1 << 15;
pub const LBOUND: u32 = 1 << 16;
pub const UBOUND: u32 = 1 << 17;
pub const SATURATE: u32 = 1 << 18;
pub const ENX: u32 = 1 << 19;

const CONDITIONAL: u32 = NX | XX | IFEQ | IFNE;
const ANY_EXPIRE: u32 = EX | PX | EXAT | PXAT;

/// Parsed options; values are the raw argument following their token.
#[derive(Default)]
pub struct ExtArgs {
    pub flags: u32,
    pub expire: Option<Bytes>,
    /// Index of the (last) expiry option token in the arguments.
    pub expire_idx: Option<usize>,
    pub compare: Option<Bytes>,
    pub incr: Option<Bytes>,
    pub lbound: Option<Bytes>,
    pub ubound: Option<Bytes>,
}

impl ExtArgs {
    #[inline]
    pub fn has(&self, flag: u32) -> bool {
        self.flags & flag != 0
    }

    /// The expiry as an absolute Unix time in ms (Valkey's
    /// `getExpireMillisecondsOrReply`), or None without an expiry option.
    pub fn expire_at_ms(&self, cmd: &str) -> Result<Option<i64>, RespValue> {
        let Some(v) = &self.expire else {
            return Ok(None);
        };
        let seconds = self.has(EX | EXAT);
        let relative = self.has(EX | PX);
        super::parse::expire_at_ms(v, seconds, relative, cmd).map(Some)
    }
}

fn syntax() -> RespValue {
    RespValue::error("ERR syntax error")
}

/// Parse `args[start..end]` as options of `cmd`.
pub fn parse(args: &[Bytes], start: usize, end: usize, cmd: ExtCmd) -> Result<ExtArgs, RespValue> {
    use ExtCmd::*;
    let mut out = ExtArgs::default();
    let mut j = start;
    while j < end {
        let opt = args[j].as_ref();
        let next = if j + 1 < end {
            Some(args[j + 1].clone())
        } else {
            None
        };
        let f = out.flags;
        let is = |word: &[u8]| opt.eq_ignore_ascii_case(word);
        let increx = cmd == Increx;
        let set_like = matches!(cmd, Set | HSet | MSet | Increx);
        if is(b"NX") && f & (CONDITIONAL & !NX) == 0 && !(increx && f & NX != 0) && set_like {
            out.flags |= NX;
        } else if is(b"XX") && f & (CONDITIONAL & !XX) == 0 && !(increx && f & XX != 0) && set_like
        {
            out.flags |= XX;
        } else if is(b"FNX") && f & (FXX | IFEQ) == 0 && cmd == HSet {
            out.flags |= FNX;
        } else if is(b"FXX") && f & (FNX | IFEQ) == 0 && cmd == HSet {
            out.flags |= FXX;
        } else if (is(b"IFEQ") || is(b"IFNE"))
            && next.is_some()
            && f & CONDITIONAL == 0
            && matches!(cmd, Set | Delex)
        {
            out.flags |= if is(b"IFEQ") { IFEQ } else { IFNE };
            out.compare = next;
            j += 1;
        } else if is(b"GET") && cmd == Set {
            out.flags |= GET;
        } else if is(b"KEEPTTL")
            && f & (PERSIST | ANY_EXPIRE) == 0
            && matches!(cmd, Set | HSet | MSet)
        {
            out.flags |= KEEPTTL;
        } else if is(b"PERSIST")
            && matches!(cmd, Get | HGet | Increx)
            && f & (ANY_EXPIRE | KEEPTTL | ENX) == 0
            && !(increx && f & PERSIST != 0)
        {
            out.flags |= PERSIST;
        } else if let Some(flag) = expire_flag(opt) {
            // Only the same expiry option may repeat (the last one wins),
            // except for INCREX where nothing repeats.
            let others = ANY_EXPIRE & !flag;
            if f & (KEEPTTL | PERSIST | others) != 0
                || cmd == Delex
                || next.is_none()
                || (increx && f & flag != 0)
            {
                return Err(syntax());
            }
            out.flags |= flag;
            out.expire = next;
            out.expire_idx = Some(j);
            j += 1;
        } else if (is(b"BYINT") || is(b"BYFLOAT"))
            && increx
            && f & (BYINT | BYFLOAT) == 0
            && next.is_some()
        {
            out.flags |= if is(b"BYINT") { BYINT } else { BYFLOAT };
            out.incr = next;
            j += 1;
        } else if is(b"LBOUND") && increx && f & LBOUND == 0 && next.is_some() {
            out.flags |= LBOUND;
            out.lbound = next;
            j += 1;
        } else if is(b"UBOUND") && increx && f & UBOUND == 0 && next.is_some() {
            out.flags |= UBOUND;
            out.ubound = next;
            j += 1;
        } else if is(b"SATURATE") && increx && f & SATURATE == 0 {
            out.flags |= SATURATE;
        } else if is(b"ENX") && increx && f & (PERSIST | ENX) == 0 {
            out.flags |= ENX;
        } else {
            return Err(syntax());
        }
        j += 1;
    }
    Ok(out)
}

fn expire_flag(opt: &[u8]) -> Option<u32> {
    if opt.eq_ignore_ascii_case(b"EX") {
        Some(EX)
    } else if opt.eq_ignore_ascii_case(b"PX") {
        Some(PX)
    } else if opt.eq_ignore_ascii_case(b"EXAT") {
        Some(EXAT)
    } else if opt.eq_ignore_ascii_case(b"PXAT") {
        Some(PXAT)
    } else {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(s: &str) -> Vec<Bytes> {
        s.split(' ').map(|p| Bytes::from(p.to_string())).collect()
    }

    fn ok(s: &str, cmd: ExtCmd) -> bool {
        let a = args(s);
        parse(&a, 0, a.len(), cmd).is_ok()
    }

    #[test]
    fn set_options() {
        assert!(ok("NX NX EX 1 EX 2 GET", ExtCmd::Set));
        assert!(!ok("NX XX", ExtCmd::Set));
        assert!(!ok("EX 1 PX 1", ExtCmd::Set));
        assert!(!ok("EX 1 KEEPTTL", ExtCmd::Set));
        assert!(!ok("PERSIST", ExtCmd::Set));
        assert!(!ok("EX", ExtCmd::Set));
        assert!(ok("IFEQ v", ExtCmd::Set));
        assert!(!ok("IFEQ v NX", ExtCmd::Set));
    }

    #[test]
    fn increx_rejects_repeats() {
        assert!(ok("BYINT 1 EX 1 NX", ExtCmd::Increx));
        assert!(!ok("EX 1 EX 1", ExtCmd::Increx));
        assert!(!ok("NX NX", ExtCmd::Increx));
        assert!(!ok("ENX PERSIST", ExtCmd::Increx));
    }
}
