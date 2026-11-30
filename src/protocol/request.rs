//! Client request parsing, following Redis's networking.c: multibulk
//! (`*N\r\n$len\r\n...`) and inline (`SET key value\r\n`, with quoting)
//! requests, with Redis's limits and protocol-error messages.

use bytes::Bytes;

/// Longest inline request / count line without a newline (PROTO_INLINE_MAX_SIZE).
const INLINE_MAX: usize = 64 * 1024;
/// Largest bulk argument (proto-max-bulk-len default).
const MAX_BULK: i64 = 512 * 1024 * 1024;
/// Pre-allocation cap for the argument vector (the declared count is still
/// honoured; the vector just grows).
const PREALLOC_ARGS: usize = 1024;

/// Result of parsing the front of the query buffer.
#[derive(Debug, PartialEq)]
pub enum Request {
    /// Not enough data yet.
    Incomplete,
    /// A command and the number of bytes it occupied.
    Command(Vec<Bytes>, usize),
    /// Bytes to skip without running anything (empty line, `*0`, `*-1`).
    Empty(usize),
    /// Malformed input: reply `-ERR Protocol error: <msg>` and close.
    Error(String),
}

fn find_crlf(buf: &[u8], from: usize) -> Option<usize> {
    buf[from..]
        .windows(2)
        .position(|w| w == b"\r\n")
        .map(|p| p + from)
}

fn parse_i64(s: &[u8]) -> Option<i64> {
    std::str::from_utf8(s).ok()?.parse().ok()
}

/// Largest multibulk count / bulk length accepted from a client that has
/// not authenticated (as in Redis).
const UNAUTH_MAX_ARGS: i64 = 10;
const UNAUTH_MAX_BULK: i64 = 16384;

#[cfg(test)]
fn parse(buf: &[u8]) -> Request {
    parse_client(buf, true)
}

/// Parse a request; `authenticated` false applies Redis's tighter limits
/// for clients that have not authenticated yet.
pub fn parse_client(buf: &[u8], authenticated: bool) -> Request {
    if buf.is_empty() {
        return Request::Incomplete;
    }
    if buf[0] == b'*' {
        parse_multibulk(buf, authenticated)
    } else {
        parse_inline(buf)
    }
}

fn parse_multibulk(buf: &[u8], authenticated: bool) -> Request {
    let Some(eol) = find_crlf(buf, 0) else {
        return if buf.len() > INLINE_MAX {
            Request::Error("too big mbulk count string".into())
        } else {
            Request::Incomplete
        };
    };
    let count = match parse_i64(&buf[1..eol]) {
        Some(n) if n <= i32::MAX as i64 => n,
        _ => return Request::Error("invalid multibulk length".into()),
    };
    if !authenticated && count > UNAUTH_MAX_ARGS {
        return Request::Error("unauthenticated multibulk length".into());
    }
    let mut pos = eol + 2;
    if count <= 0 {
        return Request::Empty(pos);
    }
    let mut args = Vec::with_capacity((count as usize).min(PREALLOC_ARGS));
    for _ in 0..count {
        if pos >= buf.len() {
            return Request::Incomplete;
        }
        if buf[pos] != b'$' {
            return Request::Error(format!("expected '$', got '{}'", buf[pos] as char));
        }
        let Some(eol) = find_crlf(buf, pos) else {
            return if buf.len() - pos > INLINE_MAX {
                Request::Error("too big bulk count string".into())
            } else {
                Request::Incomplete
            };
        };
        let len = match parse_i64(&buf[pos + 1..eol]) {
            Some(n) if (0..=MAX_BULK).contains(&n) => n as usize,
            _ => return Request::Error("invalid bulk length".into()),
        };
        if !authenticated && len as i64 > UNAUTH_MAX_BULK {
            return Request::Error("unauthenticated bulk length".into());
        }
        let start = eol + 2;
        if buf.len() < start + len + 2 {
            return Request::Incomplete;
        }
        args.push(Bytes::copy_from_slice(&buf[start..start + len]));
        pos = start + len + 2;
    }
    Request::Command(args, pos)
}

fn parse_inline(buf: &[u8]) -> Request {
    let Some(nl) = buf.iter().position(|&b| b == b'\n') else {
        return if buf.len() > INLINE_MAX {
            Request::Error("too big inline request".into())
        } else {
            Request::Incomplete
        };
    };
    let mut line = &buf[..nl];
    if line.last() == Some(&b'\r') {
        line = &line[..line.len() - 1];
    }
    match split_args(line) {
        Some(args) if args.is_empty() => Request::Empty(nl + 1),
        Some(args) => Request::Command(args, nl + 1),
        None => Request::Error("unbalanced quotes in request".into()),
    }
}

fn hex_val(b: u8) -> Option<u8> {
    (b as char).to_digit(16).map(|d| d as u8)
}

/// Redis `sdssplitargs`: whitespace-separated arguments with "double"
/// (escapes: \n \r \t \b \a \\ \" \xHH) and 'single' quotes. A closing quote
/// must be followed by whitespace or end of line. `None` = unbalanced quotes.
fn split_args(line: &[u8]) -> Option<Vec<Bytes>> {
    let mut args = Vec::new();
    let mut i = 0;
    loop {
        while i < line.len() && line[i].is_ascii_whitespace() {
            i += 1;
        }
        if i >= line.len() {
            return Some(args);
        }
        let mut cur = Vec::new();
        let (mut in_dq, mut in_sq) = (false, false);
        loop {
            if in_dq {
                if i >= line.len() {
                    return None;
                }
                if line[i] == b'\\'
                    && i + 3 < line.len()
                    && line[i + 1] == b'x'
                    && hex_val(line[i + 2]).is_some()
                    && hex_val(line[i + 3]).is_some()
                {
                    cur.push(hex_val(line[i + 2])? * 16 + hex_val(line[i + 3])?);
                    i += 3;
                } else if line[i] == b'\\' && i + 1 < line.len() {
                    i += 1;
                    cur.push(match line[i] {
                        b'n' => b'\n',
                        b'r' => b'\r',
                        b't' => b'\t',
                        b'b' => 0x08,
                        b'a' => 0x07,
                        other => other,
                    });
                } else if line[i] == b'"' {
                    if i + 1 < line.len() && !line[i + 1].is_ascii_whitespace() {
                        return None;
                    }
                    i += 1;
                    break;
                } else {
                    cur.push(line[i]);
                }
            } else if in_sq {
                if i >= line.len() {
                    return None;
                }
                if line[i] == b'\\' && i + 1 < line.len() && line[i + 1] == b'\'' {
                    i += 1;
                    cur.push(b'\'');
                } else if line[i] == b'\'' {
                    if i + 1 < line.len() && !line[i + 1].is_ascii_whitespace() {
                        return None;
                    }
                    i += 1;
                    break;
                } else {
                    cur.push(line[i]);
                }
            } else {
                if i >= line.len() || line[i].is_ascii_whitespace() {
                    break;
                }
                match line[i] {
                    b'"' => in_dq = true,
                    b'\'' => in_sq = true,
                    b => cur.push(b),
                }
            }
            i += 1;
        }
        args.push(Bytes::from(cur));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cmd(parts: &[&str], len: usize) -> Request {
        Request::Command(
            parts.iter().map(|p| Bytes::from(p.to_string())).collect(),
            len,
        )
    }

    #[test]
    fn multibulk() {
        assert_eq!(parse(b"*1\r\n$4\r\nPING\r\n"), cmd(&["PING"], 14));
        // Clients that haven't authenticated get tighter limits.
        assert_eq!(
            parse_client(b"*100\r\n", false),
            Request::Error("unauthenticated multibulk length".into())
        );
        assert_eq!(
            parse_client(b"*1\r\n$100000000\r\n", false),
            Request::Error("unauthenticated bulk length".into())
        );
        assert_eq!(parse_client(b"*100\r\n", true), Request::Incomplete);
        assert_eq!(parse(b"*1\r\n$4\r\nPI"), Request::Incomplete);
        assert_eq!(parse(b"*-10\r\n"), Request::Empty(6));
        assert_eq!(
            parse(b"*3000000000\r\n"),
            Request::Error("invalid multibulk length".into())
        );
        assert_eq!(
            parse(b"*3\r\n$3\r\nSET\r\n$1\r\nx\r\nfooz\r\n"),
            Request::Error("expected '$', got 'f'".into())
        );
        assert_eq!(
            parse(b"*1\r\n$-10\r\n"),
            Request::Error("invalid bulk length".into())
        );
        assert_eq!(
            parse(b"*1\r\n$blabla\r\n"),
            Request::Error("invalid bulk length".into())
        );
        assert_eq!(
            parse(b"*1\r\n$2000000000\r\n"),
            Request::Error("invalid bulk length".into())
        );
    }

    #[test]
    fn inline() {
        assert_eq!(parse(b"\r\n"), Request::Empty(2));
        assert_eq!(parse(b"PING\r\n"), cmd(&["PING"], 6));
        assert_eq!(
            parse(b"set \"a b\" 'c d'\n"),
            cmd(&["set", "a b", "c d"], 16)
        );
        assert_eq!(
            parse(b"set \"\\x41\\n\" x\r\n"),
            cmd(&["set", "A\n", "x"], 16)
        );
        assert_eq!(
            parse(b"set \"\"\"test-key\"\"\" test-value\r\n"),
            Request::Error("unbalanced quotes in request".into())
        );
        assert_eq!(parse(b"PING"), Request::Incomplete);
    }

    #[test]
    fn oversized_lines() {
        let big = vec![b'A'; INLINE_MAX + 1];
        assert_eq!(parse(&big), Request::Error("too big inline request".into()));
        let mut mb = b"*".to_vec();
        mb.extend(vec![b'1'; INLINE_MAX + 1]);
        assert_eq!(
            parse(&mb),
            Request::Error("too big mbulk count string".into())
        );
    }
}
