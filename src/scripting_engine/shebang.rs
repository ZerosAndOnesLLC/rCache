//! Script flags and the `#!` header of scripts and function libraries.

/// The script does not write (implies `allow-oom`).
pub(crate) const FLAG_NO_WRITES: u32 = 1;
/// The script may run while the server is out of memory.
pub(crate) const FLAG_ALLOW_OOM: u32 = 1 << 1;
/// The script may run on a stale replica.
pub(crate) const FLAG_ALLOW_STALE: u32 = 1 << 2;
/// The script refuses to run in cluster mode.
pub(crate) const FLAG_NO_CLUSTER: u32 = 1 << 3;
/// The script may access keys from different slots.
pub(crate) const FLAG_ALLOW_CROSS_SLOT: u32 = 1 << 4;
/// EVAL script without a shebang: Redis 6 compatible behaviour.
pub(crate) const FLAG_EVAL_COMPAT: u32 = 1 << 31;

/// Flag names, in the order Redis reports them.
pub(crate) const FLAG_NAMES: [(u32, &str); 5] = [
    (FLAG_NO_WRITES, "no-writes"),
    (FLAG_ALLOW_OOM, "allow-oom"),
    (FLAG_ALLOW_STALE, "allow-stale"),
    (FLAG_NO_CLUSTER, "no-cluster"),
    (FLAG_ALLOW_CROSS_SLOT, "allow-cross-slot-keys"),
];

/// Split a line into arguments like Redis's `sdssplitargs`: whitespace
/// separated, with double quotes (supporting `\n`, `\xHH`, ... escapes) and
/// single quotes. Returns `None` on unbalanced quotes.
pub(crate) fn split_args(line: &[u8]) -> Option<Vec<Vec<u8>>> {
    let mut out = Vec::new();
    let mut i = 0;
    let n = line.len();
    loop {
        while i < n && line[i].is_ascii_whitespace() {
            i += 1;
        }
        if i >= n {
            return Some(out);
        }
        let mut current = Vec::new();
        let mut inq = false;
        let mut insq = false;
        loop {
            if inq {
                if i >= n {
                    return None;
                }
                let c = line[i];
                if c == b'\\'
                    && i + 3 < n
                    && line[i + 1] == b'x'
                    && line[i + 2].is_ascii_hexdigit()
                    && line[i + 3].is_ascii_hexdigit()
                {
                    let hex = |b: u8| (b as char).to_digit(16).unwrap_or(0) as u8;
                    current.push(hex(line[i + 2]) * 16 + hex(line[i + 3]));
                    i += 3;
                } else if c == b'\\' && i + 1 < n {
                    i += 1;
                    current.push(match line[i] {
                        b'n' => b'\n',
                        b'r' => b'\r',
                        b't' => b'\t',
                        b'b' => 8,
                        b'a' => 7,
                        other => other,
                    });
                } else if c == b'"' {
                    // The closing quote must be followed by a space or the end.
                    if i + 1 < n && !line[i + 1].is_ascii_whitespace() {
                        return None;
                    }
                    i += 1;
                    break;
                } else {
                    current.push(c);
                }
            } else if insq {
                if i >= n {
                    return None;
                }
                let c = line[i];
                if c == b'\\' && i + 1 < n && line[i + 1] == b'\'' {
                    i += 1;
                    current.push(b'\'');
                } else if c == b'\'' {
                    if i + 1 < n && !line[i + 1].is_ascii_whitespace() {
                        return None;
                    }
                    i += 1;
                    break;
                } else {
                    current.push(c);
                }
            } else {
                if i >= n {
                    break;
                }
                match line[i] {
                    b' ' | b'\n' | b'\r' | b'\t' | 0 => {
                        i += 1;
                        break;
                    }
                    b'"' => inq = true,
                    b'\'' => insq = true,
                    c => current.push(c),
                }
            }
            i += 1;
        }
        out.push(current);
    }
}

fn lossy(b: &[u8]) -> String {
    String::from_utf8_lossy(b).into_owned()
}

/// Parse the optional `#!lua [flags=...]` line of an EVAL script. Returns the
/// script flags and the length of the shebang line (excluding its newline,
/// which stays in the compiled body so line numbers are preserved).
pub(crate) fn eval_shebang(body: &[u8]) -> Result<(u32, usize), String> {
    if !body.starts_with(b"#!") {
        return Ok((FLAG_EVAL_COMPAT, 0));
    }
    let Some(end) = body.iter().position(|&c| c == b'\n') else {
        return Err("Invalid script shebang".into());
    };
    let parts = match split_args(&body[..end]) {
        Some(p) if !p.is_empty() => p,
        _ => return Err("Invalid engine in script shebang".into()),
    };
    let mut flags = 0;
    for part in &parts[1..] {
        let Some(list) = part.strip_prefix(b"flags=") else {
            return Err(format!("Unknown lua shebang option: {}", lossy(part)));
        };
        if list.is_empty() {
            continue;
        }
        for name in list.split(|&c| c == b',') {
            match FLAG_NAMES.iter().find(|(_, n)| n.as_bytes() == name) {
                Some((f, _)) => flags |= f,
                None => {
                    return Err(format!(
                        "Unexpected flag in script shebang: {}",
                        lossy(name)
                    ));
                }
            }
        }
    }
    // Like Valkey, flags are validated before the engine is looked up.
    let engine = parts[0].get(2..).unwrap_or_default();
    if !engine.eq_ignore_ascii_case(b"lua") {
        return Err(format!(
            "Could not find scripting engine '{}'",
            lossy(engine)
        ));
    }
    Ok((flags, end))
}

/// Metadata of a function library: `#!<engine> name=<name>`.
pub(crate) struct LibraryMeta {
    pub engine: String,
    pub name: String,
    /// Code after the shebang line (starting with its newline).
    pub body_offset: usize,
}

pub(crate) fn library_meta(code: &[u8]) -> Result<LibraryMeta, String> {
    if !code.starts_with(b"#!") {
        return Err("Missing library metadata".into());
    }
    let Some(end) = code.iter().position(|&c| c == b'\n') else {
        return Err("Invalid library metadata".into());
    };
    let parts = match split_args(&code[..end]) {
        Some(p) if !p.is_empty() => p,
        _ => return Err("Invalid library metadata".into()),
    };
    let engine = lossy(&parts[0][2.min(parts[0].len())..]);
    let mut name = None;
    for part in &parts[1..] {
        if part.len() >= 5 && part[..5].eq_ignore_ascii_case(b"name=") {
            if name.is_some() {
                return Err(
                    "Invalid metadata value, name argument was given multiple times".into(),
                );
            }
            name = Some(lossy(&part[5..]));
            continue;
        }
        return Err(format!("Invalid metadata value given: {}", lossy(part)));
    }
    let Some(name) = name else {
        return Err("Library name was not given".into());
    };
    Ok(LibraryMeta {
        engine,
        name,
        body_offset: end,
    })
}

/// Library and function names: letters, digits and underscores, non-empty.
pub(crate) fn valid_name(name: &[u8]) -> bool {
    !name.is_empty() && name.iter().all(|&c| c.is_ascii_alphanumeric() || c == b'_')
}

pub(crate) const INVALID_NAME: &str = "Library names can only contain letters, numbers, or underscores(_) and must be at least one character long";
pub(crate) const INVALID_FUNCTION_NAME: &str = "Function names can only contain letters, numbers, or underscores(_) and must be at least one character long";

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn split_args_handles_quotes() {
        let parts = split_args(br#"#!lua name="foo" x='a b'"#).unwrap();
        assert_eq!(
            parts,
            vec![b"#!lua".to_vec(), b"name=foo".to_vec(), b"x=a b".to_vec()]
        );
        assert!(split_args(br#"a "b"#).is_none());
    }

    #[test]
    fn eval_shebang_flags() {
        assert_eq!(eval_shebang(b"return 1").unwrap(), (FLAG_EVAL_COMPAT, 0));
        let (flags, len) = eval_shebang(b"#!lua flags=no-writes,allow-oom\nreturn 1").unwrap();
        assert_eq!(flags, FLAG_NO_WRITES | FLAG_ALLOW_OOM);
        assert_eq!(len, 31);
        assert_eq!(eval_shebang(b"#!lua flags=\nreturn 1").unwrap().0, 0);
        assert!(
            eval_shebang(b"#!lua flags=what?\n")
                .unwrap_err()
                .contains("Unexpected flag")
        );
        assert!(
            eval_shebang(b"#!lua badger=data\n")
                .unwrap_err()
                .contains("Unknown lua shebang option")
        );
        assert!(
            eval_shebang(b"#!not-lua\n")
                .unwrap_err()
                .contains("Could not find scripting engine")
        );
    }

    #[test]
    fn library_metadata() {
        let m = library_meta(b"#!lua name=test\nbody").unwrap();
        assert_eq!(
            (m.engine.as_str(), m.name.as_str(), m.body_offset),
            ("lua", "test", 15)
        );
        assert_eq!(library_meta(b"#! name=x\n").unwrap().engine, "");
        assert!(library_meta(b"#!lua\n").is_err());
        assert!(library_meta(b"#!lua name=a name=b\n").is_err());
        assert!(library_meta(b"#!lua name=a foo=bar\n").is_err());
    }
}
