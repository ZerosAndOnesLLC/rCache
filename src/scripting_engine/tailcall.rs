//! Keep `return redis.call(...)` from being a Lua tail call.
//!
//! In Redis `redis.call` is a C function, so an error it raises reports the
//! calling script line (`... script: <sha>, on @user_script:N.`) even for
//! `return redis.call(...)`. Here `redis.call` is a Lua function, and Lua 5.1
//! reuses the caller's frame for a tail call, losing that line. Wrapping the
//! call in parentheses — `return (redis.call(...))` — is not a tail call and
//! is otherwise identical, because `redis.call` / `redis.pcall` return exactly
//! one value. Only parentheses are inserted, so line numbers don't change.
//! The rewrite applies to the compiled code only; stored code, SHA1 digests
//! and FUNCTION DUMP keep the original text.

use std::borrow::Cow;

/// `code` with every `return redis.call(` / `return redis.pcall(` call (or
/// `server.call(` / `server.pcall(`) wrapped in parentheses.
pub(crate) fn no_redis_tail_calls(code: &[u8]) -> Cow<'_, [u8]> {
    if !contains(code, b"redis") && !contains(code, b"server") {
        return Cow::Borrowed(code);
    }
    let mut inserts: Vec<(usize, u8)> = Vec::new();
    let mut lx = Lexer { src: code, pos: 0 };
    while let Some(tok) = lx.next() {
        if tok != Token::Word(b"return") {
            continue;
        }
        let start = lx.pos;
        let mut probe = Lexer {
            src: code,
            pos: start,
        };
        let call_start = probe.skip_space();
        if !matches!(probe.next(), Some(Token::Word(b"redis" | b"server")))
            || probe.next() != Some(Token::Punct(b'.'))
            || !matches!(probe.next(), Some(Token::Word(b"call" | b"pcall")))
            || probe.next() != Some(Token::Punct(b'('))
        {
            continue;
        }
        // Find the matching `)`.
        let mut depth = 1usize;
        let mut end = None;
        while let Some(t) = probe.next() {
            match t {
                Token::Punct(b'(') => depth += 1,
                Token::Punct(b')') => {
                    depth -= 1;
                    if depth == 0 {
                        end = Some(probe.pos);
                        break;
                    }
                }
                _ => {}
            }
        }
        if let Some(end) = end {
            inserts.push((call_start, b'('));
            inserts.push((end, b')'));
            lx.pos = end;
        }
    }
    if inserts.is_empty() {
        return Cow::Borrowed(code);
    }
    let mut out = Vec::with_capacity(code.len() + inserts.len());
    let mut last = 0;
    for (at, byte) in inserts {
        out.extend_from_slice(&code[last..at]);
        out.push(byte);
        last = at;
    }
    out.extend_from_slice(&code[last..]);
    Cow::Owned(out)
}

fn contains(hay: &[u8], needle: &[u8]) -> bool {
    hay.windows(needle.len()).any(|w| w == needle)
}

#[derive(Debug, PartialEq, Eq)]
enum Token<'a> {
    Word(&'a [u8]),
    Punct(u8),
    /// Strings, numbers and other atoms that don't matter here.
    Other,
}

/// A minimal Lua 5.1 lexer: enough to skip strings, comments and long
/// brackets so `return`, `redis.call` and parentheses are found only in code.
struct Lexer<'a> {
    src: &'a [u8],
    pos: usize,
}

impl<'a> Lexer<'a> {
    fn peek(&self, off: usize) -> Option<u8> {
        self.src.get(self.pos + off).copied()
    }

    /// Skip whitespace and comments; returns the position of the next token.
    fn skip_space(&mut self) -> usize {
        loop {
            match self.peek(0) {
                Some(c) if c.is_ascii_whitespace() => self.pos += 1,
                Some(b'-') if self.peek(1) == Some(b'-') => {
                    self.pos += 2;
                    if self.long_bracket_level().is_some() {
                        self.skip_long_bracket();
                    } else {
                        while let Some(c) = self.peek(0) {
                            if c == b'\n' {
                                break;
                            }
                            self.pos += 1;
                        }
                    }
                }
                _ => return self.pos,
            }
        }
    }

    /// At `[`, the level of a long bracket (`[[` is 0, `[==[` is 2).
    fn long_bracket_level(&self) -> Option<usize> {
        if self.peek(0) != Some(b'[') {
            return None;
        }
        let mut level = 0;
        while self.peek(1 + level) == Some(b'=') {
            level += 1;
        }
        (self.peek(1 + level) == Some(b'[')).then_some(level)
    }

    fn skip_long_bracket(&mut self) {
        let Some(level) = self.long_bracket_level() else {
            return;
        };
        self.pos += level + 2;
        while self.pos < self.src.len() {
            if self.peek(0) == Some(b']')
                && (1..=level).all(|i| self.peek(i) == Some(b'='))
                && self.peek(level + 1) == Some(b']')
            {
                self.pos += level + 2;
                return;
            }
            self.pos += 1;
        }
    }

    fn next(&mut self) -> Option<Token<'a>> {
        self.skip_space();
        let c = self.peek(0)?;
        if c.is_ascii_alphabetic() || c == b'_' {
            let start = self.pos;
            while self
                .peek(0)
                .is_some_and(|c| c.is_ascii_alphanumeric() || c == b'_')
            {
                self.pos += 1;
            }
            return Some(Token::Word(&self.src[start..self.pos]));
        }
        if c == b'"' || c == b'\'' {
            self.pos += 1;
            while let Some(d) = self.peek(0) {
                self.pos += 1;
                match d {
                    b'\\' => self.pos += 1,
                    d if d == c || d == b'\n' => break,
                    _ => {}
                }
            }
            return Some(Token::Other);
        }
        if c == b'[' && self.long_bracket_level().is_some() {
            self.skip_long_bracket();
            return Some(Token::Other);
        }
        if c.is_ascii_digit() {
            while self
                .peek(0)
                .is_some_and(|c| c.is_ascii_alphanumeric() || c == b'.' || c == b'_')
            {
                self.pos += 1;
            }
            return Some(Token::Other);
        }
        self.pos += 1;
        Some(Token::Punct(c))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rw(s: &str) -> String {
        String::from_utf8(no_redis_tail_calls(s.as_bytes()).into_owned()).unwrap()
    }

    #[test]
    fn wraps_returned_calls() {
        assert_eq!(
            rw("return redis.call('get', KEYS[1])"),
            "return (redis.call('get', KEYS[1]))"
        );
        assert_eq!(
            rw("return server.call('get', KEYS[1])"),
            "return (server.call('get', KEYS[1]))"
        );
        assert_eq!(
            rw("return redis . pcall ( 'x', f(1), (2) ) .. 'y'"),
            "return (redis . pcall ( 'x', f(1), (2) )) .. 'y'"
        );
        assert_eq!(
            rw("if a then\n  return redis.call('incr', 'k')\nend\nreturn redis.call('get','k')"),
            "if a then\n  return (redis.call('incr', 'k'))\nend\nreturn (redis.call('get','k'))"
        );
    }

    #[test]
    fn leaves_strings_comments_and_other_code_alone() {
        for s in [
            "local r = redis.call('get', 'k') return r",
            "return 'return redis.call(' .. x",
            "-- return redis.call('x')\nreturn 1",
            "--[[ return redis.call('x') ]] return 1",
            "return [==[ redis.call( ]==]",
            "return redis.sha1hex('x')",
            "return myredis.call('x')",
        ] {
            assert_eq!(rw(s), s, "{s}");
        }
        assert!(matches!(no_redis_tail_calls(b"return 1"), Cow::Borrowed(_)));
    }

    #[test]
    fn parentheses_inside_strings_do_not_end_the_call() {
        assert_eq!(
            rw("return redis.call('set', ')', \"(\")"),
            "return (redis.call('set', ')', \"(\"))"
        );
        assert_eq!(rw("return redis.call('x'"), "return redis.call('x'");
    }
}
