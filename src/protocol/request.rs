//! Client request parsing, following Redis's networking.c: multibulk
//! (`*N\r\n$len\r\n...`) and inline (`SET key value\r\n`, with quoting)
//! requests, with Redis's limits and protocol-error messages.

use bytes::Bytes;

/// Longest inline request / count line without a newline (PROTO_INLINE_MAX_SIZE).
const INLINE_MAX: usize = 64 * 1024;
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

/// Valkey's `string2ll`: an optional `-`, digits, no leading zeros.
fn parse_i64(s: &[u8]) -> Option<i64> {
    let digits = s.strip_prefix(b"-").unwrap_or(s);
    if digits.is_empty()
        || !digits.iter().all(u8::is_ascii_digit)
        || (digits.len() > 1 && digits[0] == b'0')
    {
        return None;
    }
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

/// The `*N` / `$N` header line starting at `pos`: the position of its
/// `\r`. As in Valkey, the line ends at the first `\r`, which must be
/// followed by `\n`.
fn header_end(buf: &[u8], pos: usize) -> Result<Option<usize>, Request> {
    let Some(cr) = buf[pos..].iter().position(|&b| b == b'\r').map(|p| p + pos) else {
        return Ok(None);
    };
    match buf.get(cr + 1) {
        None => Ok(None),
        Some(b'\n') => Ok(Some(cr)),
        Some(_) => Err(Request::Error("invalid CRLF in request".into())),
    }
}

fn parse_multibulk(buf: &[u8], authenticated: bool) -> Request {
    let eol = match header_end(buf, 0) {
        Ok(Some(eol)) => eol,
        Ok(None) if buf.len() > INLINE_MAX => {
            return Request::Error("too big mbulk count string".into());
        }
        Ok(None) => return Request::Incomplete,
        Err(e) => return e,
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
    let max_bulk = crate::runtime_config::get().proto_max_bulk_len();
    let mut args = Vec::with_capacity((count as usize).min(PREALLOC_ARGS));
    for _ in 0..count {
        let eol = match header_end(buf, pos) {
            Ok(Some(eol)) => eol,
            Ok(None) if buf.len() - pos > INLINE_MAX => {
                return Request::Error("too big bulk count string".into());
            }
            Ok(None) => return Request::Incomplete,
            Err(e) if buf[pos] == b'$' => return e,
            Err(_) => {
                return Request::Error(format!("expected '$', got '{}'", buf[pos] as char));
            }
        };
        if buf[pos] != b'$' {
            return Request::Error(format!("expected '$', got '{}'", buf[pos] as char));
        }
        let len = match parse_i64(&buf[pos + 1..eol]) {
            Some(n) if n >= 0 && n <= max_bulk => n as usize,
            _ => return Request::Error("invalid bulk length".into()),
        };
        if !authenticated && len as i64 > UNAUTH_MAX_BULK {
            return Request::Error("unauthenticated bulk length".into());
        }
        let start = eol + 2;
        if buf.len() < start + len + 2 {
            return Request::Incomplete;
        }
        if &buf[start + len..start + len + 2] != b"\r\n" {
            return Request::Error("invalid CRLF in request".into());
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
    // Binary data must use the quoted \x00 form: a raw NUL is refused
    // rather than silently ending the command.
    if line.contains(&0) {
        return Request::Error("embedded NUL byte in inline request".into());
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

/// Valkey's `sdssplitargs`: whitespace-separated arguments in which
/// "double" (escapes: \n \r \t \b \a \xHH, `\c` for any other `c`) and
/// 'single' (only `\'` escaped) quoted runs may be mixed with unquoted text:
/// `"te"st-'k'ey` is `test-key`. `None` = unterminated quotes.
pub fn split_args(line: &[u8]) -> Option<Vec<Bytes>> {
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
                match line.get(i..) {
                    None | Some([]) => return None,
                    Some([b'\\', b'x', h, l, ..])
                        if hex_val(*h).is_some() && hex_val(*l).is_some() =>
                    {
                        cur.push(hex_val(*h)? * 16 + hex_val(*l)?);
                        i += 4;
                    }
                    Some([b'\\', c, ..]) => {
                        cur.push(match c {
                            b'n' => b'\n',
                            b'r' => b'\r',
                            b't' => b'\t',
                            b'b' => 0x08,
                            b'a' => 0x07,
                            other => *other,
                        });
                        i += 2;
                    }
                    Some([b'"', ..]) => {
                        in_dq = false;
                        i += 1;
                    }
                    Some([c, ..]) => {
                        cur.push(*c);
                        i += 1;
                    }
                }
            } else if in_sq {
                match line.get(i..) {
                    None | Some([]) => return None,
                    Some([b'\\', b'\'', ..]) => {
                        cur.push(b'\'');
                        i += 2;
                    }
                    Some([b'\'', ..]) => {
                        in_sq = false;
                        i += 1;
                    }
                    Some([c, ..]) => {
                        cur.push(*c);
                        i += 1;
                    }
                }
            } else {
                match line.get(i) {
                    None | Some(b' ' | b'\n' | b'\r' | b'\t' | 0) => break,
                    Some(b'"') => in_dq = true,
                    Some(b'\'') => in_sq = true,
                    Some(c) => cur.push(*c),
                }
                i += 1;
            }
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
        // A header's \r must be followed by \n, and an argument by \r\n.
        assert_eq!(
            parse(b"*3\rx$3\r\nSET\r\n"),
            Request::Error("invalid CRLF in request".into())
        );
        assert_eq!(
            parse(b"*1\r\n$3\r\nSETxx"),
            Request::Error("invalid CRLF in request".into())
        );
        assert_eq!(
            parse(b"*1\r\n$3x\nSET\r\n"),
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
        // Quoted and unquoted runs join into one argument.
        assert_eq!(
            parse(b"set \"\"\"tes\"t-'k'e\"y\" \"test\"'-'value\r\n"),
            cmd(&["set", "test-key", "test-value"], 37)
        );
        assert_eq!(
            parse(b"set foo 'b'a'r\r\n"),
            Request::Error("unbalanced quotes in request".into())
        );
        assert_eq!(
            parse(b"set foo bar\x00 ex 1\r\n"),
            Request::Error("embedded NUL byte in inline request".into())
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
