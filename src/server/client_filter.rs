//! CLIENT LIST / CLIENT KILL filters (Valkey 9.2): `ID`, `TYPE`, `ADDR`,
//! `LADDR`, `USER`, `SKIPME`, `MAXAGE`, `IDLE`, `FLAGS`, `NAME`,
//! `LIB-NAME`, `LIB-VER`, `DB`, `CAPA`, `IP`, and the `NOT-` form of each
//! (except SKIPME, MAXAGE and IDLE). All given filters must match.

use std::collections::HashSet;

use bytes::Bytes;

use super::clients::{ClientHandle, ClientType};
use crate::protocol::RespValue;

/// Flag letters a FLAGS filter may name (Valkey's full set; rCache never
/// sets some of them, so filtering on those matches no client).
const KNOWN_FLAGS: &str = "OSMPxbtRBdcuAUreThIiEHN";

#[derive(Default)]
struct Side {
    ids: Option<HashSet<u64>>,
    kind: Option<ClientType>,
    addr: Option<String>,
    laddr: Option<String>,
    user: Option<String>,
    flags: Option<String>,
    name: Option<String>,
    lib_name: Option<String>,
    lib_ver: Option<String>,
    db: Option<usize>,
    capa: Option<String>,
    ip: Option<String>,
}

/// A parsed set of filters.
#[derive(Default)]
pub struct ClientFilter {
    /// Filters a client must match.
    yes: Side,
    /// Filters a client must not match (`NOT-...`).
    not: Side,
    pub skipme: bool,
    max_age: u64,
    idle: u64,
}

fn err(msg: impl Into<String>) -> RespValue {
    RespValue::error(msg.into())
}

fn text(b: &Bytes) -> String {
    String::from_utf8_lossy(b).into_owned()
}

/// Valkey's `string2ll`.
fn parse_ll(b: &[u8]) -> Option<i64> {
    let s = std::str::from_utf8(b).ok()?;
    let digits = s.strip_prefix('-').unwrap_or(s);
    if digits.is_empty()
        || !digits.bytes().all(|c| c.is_ascii_digit())
        || (digits.len() > 1 && digits.starts_with('0'))
    {
        return None;
    }
    s.parse().ok()
}

impl ClientFilter {
    /// Parse filters from `args[start..]`; `Err` is the error reply.
    /// `skipme` is the default for SKIPME (yes for KILL, no for LIST).
    pub fn parse(
        args: &[Bytes],
        start: usize,
        skipme: bool,
        databases: usize,
    ) -> Result<Self, RespValue> {
        let mut f = ClientFilter {
            skipme,
            ..Default::default()
        };
        let mut i = start;
        while i < args.len() {
            let opt = args[i].to_ascii_lowercase();
            let (not, key) = match opt.strip_prefix(b"not-") {
                Some(rest) => (true, rest.to_vec()),
                None => (false, opt.clone()),
            };
            if key == b"id" {
                // ID / NOT-ID take every following number.
                let side = if not { &mut f.not } else { &mut f.yes };
                let ids = side.ids.get_or_insert_with(HashSet::new);
                i += 1;
                while let Some(id) = args.get(i).and_then(|a| parse_ll(a)) {
                    if id < 1 {
                        return Err(err("ERR client-id should be greater than 0"));
                    }
                    ids.insert(id as u64);
                    i += 1;
                }
                continue;
            }
            let Some(val) = args.get(i + 1) else {
                return Err(err("ERR syntax error"));
            };
            let side = if not { &mut f.not } else { &mut f.yes };
            match key.as_slice() {
                b"maxage" | b"idle" if !not => {
                    let what = String::from_utf8_lossy(&key).into_owned();
                    let v = parse_ll(val).ok_or_else(|| {
                        err(format!("ERR {} is not an integer or out of range", what))
                    })?;
                    if v <= 0 {
                        return Err(err(format!("ERR {} should be greater than 0", what)));
                    }
                    if key == b"maxage" {
                        f.max_age = v as u64;
                    } else {
                        f.idle = v as u64;
                    }
                }
                b"type" => {
                    side.kind =
                        Some(ClientType::by_name(&text(val)).ok_or_else(|| {
                            err(format!("ERR Unknown client type '{}'", text(val)))
                        })?);
                }
                b"addr" => side.addr = Some(text(val)),
                b"laddr" => side.laddr = Some(text(val)),
                b"user" => {
                    let user = text(val);
                    if !crate::command::acl::user_exists(&user) {
                        return Err(err(format!("ERR No such user '{}'", user)));
                    }
                    side.user = Some(user);
                }
                b"skipme" if !not => {
                    f.skipme = match val.to_ascii_lowercase().as_slice() {
                        b"yes" => true,
                        b"no" => false,
                        _ => return Err(err("ERR syntax error")),
                    };
                }
                b"flags" => {
                    let flags = text(val);
                    if !flags.chars().all(|c| KNOWN_FLAGS.contains(c)) {
                        return Err(err(format!(
                            "ERR Unknown flags found in the {}: {}",
                            if not {
                                "NOT-FLAGS filter"
                            } else {
                                "provided filter"
                            },
                            flags
                        )));
                    }
                    side.flags = Some(flags);
                }
                b"name" => side.name = Some(text(val)),
                b"lib-name" => side.lib_name = Some(text(val)),
                b"lib-ver" => side.lib_ver = Some(text(val)),
                b"db" => {
                    let label = if not { "NOT-DB" } else { "DB" };
                    let db = parse_ll(val)
                        .filter(|v| i32::try_from(*v).is_ok())
                        .ok_or_else(|| {
                            err(format!("ERR {} is not an integer or out of range", label))
                        })?;
                    if db < 0 || db as usize >= databases {
                        return Err(err(format!(
                            "ERR {} number should be between 0 and {}",
                            label,
                            databases.saturating_sub(1)
                        )));
                    }
                    side.db = Some(db as usize);
                }
                b"capa" => {
                    let capa = text(val);
                    if !capa.chars().all(|c| c == 'r') {
                        return Err(err(format!(
                            "ERR Unknown capa found in the {}: {}",
                            if not {
                                "NOT-CAPA filter"
                            } else {
                                "provided filter"
                            },
                            capa
                        )));
                    }
                    side.capa = Some(capa);
                }
                b"ip" => side.ip = Some(text(val)),
                _ => return Err(err("ERR syntax error")),
            }
            i += 2;
        }
        Ok(f)
    }

    /// A filter for the old `CLIENT KILL addr` form.
    pub fn by_addr(addr: String) -> Self {
        ClientFilter {
            yes: Side {
                addr: Some(addr),
                ..Default::default()
            },
            ..Default::default()
        }
    }

    /// Whether client `h` passes every filter; `me` is the calling client.
    pub fn matches(&self, h: &ClientHandle, me: u64) -> bool {
        if self.skipme && h.id == me {
            return false;
        }
        if self.max_age > 0 && h.age_secs() < self.max_age {
            return false;
        }
        if self.idle > 0 && h.idle_secs() < self.idle {
            return false;
        }
        side_matches(&self.yes, h, true) && side_matches(&self.not, h, false)
    }
}

/// With `want` true every set filter must match; with `want` false none of
/// them may.
fn side_matches(s: &Side, h: &ClientHandle, want: bool) -> bool {
    let checks = [
        s.ids.as_ref().map(|ids| ids.contains(&h.id)),
        s.kind.map(|k| h.client_type() == k),
        s.addr.as_ref().map(|a| *a == h.addr),
        s.laddr.as_ref().map(|a| *a == h.laddr),
        s.user.as_ref().map(|u| *u == h.user()),
        s.flags
            .as_ref()
            .map(|f| f.chars().all(|c| h.flag_letters().contains(c))),
        s.name.as_ref().map(|n| *n == h.name()),
        s.lib_name.as_ref().map(|n| *n == h.lib_name()),
        s.lib_ver.as_ref().map(|n| *n == h.lib_ver()),
        s.db.map(|d| h.db.load(std::sync::atomic::Ordering::Relaxed) == d),
        s.capa
            .as_ref()
            .map(|c| c.chars().all(|ch| h.capa_letters().contains(ch))),
        s.ip.as_ref().map(|ip| ip_matches(&h.addr, ip)),
    ];
    checks.into_iter().flatten().all(|m| m == want)
}

/// Whether `addr` ("ip:port" or "[ipv6]:port") has the IP `ip`.
fn ip_matches(addr: &str, ip: &str) -> bool {
    let addr = addr.strip_prefix('[').unwrap_or(addr);
    let Some(rest) = addr.strip_prefix(ip) else {
        return false;
    };
    let rest = rest.strip_prefix(']').unwrap_or(rest);
    rest.strip_prefix(':')
        .is_some_and(|port| !port.is_empty() && !port.starts_with('0'))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(s: &str) -> Vec<Bytes> {
        s.split(' ').map(|a| Bytes::from(a.to_string())).collect()
    }

    #[test]
    fn parse_errors() {
        let e = |s: &str| match ClientFilter::parse(&args(s), 2, false, 16) {
            Err(RespValue::Error(e)) => e.to_string(),
            _ => String::new(),
        };
        assert_eq!(e("client list id 10 wrong_arg"), "ERR syntax error");
        assert_eq!(e("client list id str"), "ERR syntax error");
        assert!(e("client list id 0").contains("greater than 0"));
        assert!(e("client list maxage -1").contains("greater than 0"));
        assert!(e("client list maxage 9999999999999999999").contains("not an integer"));
        assert!(e("client list flags Q").contains("Unknown flags found in the provided filter: Q"));
        assert!(e("client list db 16").contains("between 0 and 15"));
        assert!(e("client list skipme maybe").contains("syntax"));
        assert!(ClientFilter::parse(&args("client list id 1 2 3 not-id 4"), 2, false, 16).is_ok());
    }

    #[test]
    fn ip_filter() {
        assert!(ip_matches("127.0.0.1:5000", "127.0.0.1"));
        assert!(!ip_matches("127.0.0.10:5000", "127.0.0.1"));
        assert!(ip_matches("[::1]:5000", "::1"));
        assert!(!ip_matches("127.0.0.1:0", "127.0.0.1"));
    }
}
