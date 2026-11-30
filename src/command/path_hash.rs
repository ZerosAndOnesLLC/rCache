//! Path hash commands (Valkey 9.2 `PH*`): a key holds binary paths, each
//! with a field/value payload. Replies, errors and dirty accounting follow
//! Valkey's `t_path_hash.c`.

use super::registry::CommandContext;
use crate::notification as notify;
use crate::protocol::RespValue;
use crate::storage::db::glob_match;
use crate::storage::encoding::redis_int;
use crate::storage::{Database, HashValue, PathHashValue, RedisObject};
use bytes::Bytes;

fn syntax_error() -> RespValue {
    RespValue::error("ERR syntax error")
}

fn not_integer() -> RespValue {
    RespValue::error("ERR value is not an integer or out of range")
}

fn eq(arg: &[u8], word: &str) -> bool {
    arg.eq_ignore_ascii_case(word.as_bytes())
}

/// `getRangeLongFromObjectOrReply(c, o, min, LONG_MAX, ...)`.
fn range_long(arg: &[u8], min: i64) -> Result<i64, RespValue> {
    match redis_int(arg) {
        None => Err(not_integer()),
        Some(v) if v < min => Err(RespValue::error(format!(
            "ERR value is out of range, value must between {min} and {}",
            i64::MAX
        ))),
        Some(v) => Ok(v),
    }
}

/// Look up `key` for a read command.
fn read<'a>(db: &'a mut Database, key: &Bytes) -> Result<Option<&'a PathHashValue>, RespValue> {
    match db.get(key) {
        None => Ok(None),
        Some(RedisObject::PathHash(p)) => Ok(Some(p)),
        Some(_) => Err(RespValue::wrong_type()),
    }
}

/// Look up `key` for a write command without counting a change (a write
/// that turns out to be a no-op must not bump the key's version).
fn peek_write<'a>(
    db: &'a mut Database,
    key: &Bytes,
) -> Result<Option<&'a PathHashValue>, RespValue> {
    if db.expire_if_needed(key) {
        return Ok(None);
    }
    match db.peek(key) {
        None => Ok(None),
        Some(RedisObject::PathHash(p)) => Ok(Some(p)),
        Some(_) => Err(RespValue::wrong_type()),
    }
}

/// Mutable access to a path hash known to exist (checked by `peek_write`).
/// Bumps the key's version: callers count the change with `record_changes`.
fn write<'a>(db: &'a mut Database, key: &Bytes) -> Option<&'a mut PathHashValue> {
    match db.get_mut(key) {
        Some(RedisObject::PathHash(p)) => Some(p),
        _ => None,
    }
}

/// A payload as a field/value map (a flat array for RESP2 clients).
fn payload_reply(payload: &HashValue) -> RespValue {
    RespValue::Map(
        payload
            .iter()
            .map(|(f, v)| {
                (
                    RespValue::bulk_string(f.clone()),
                    RespValue::bulk_string(v.clone()),
                )
            })
            .collect(),
    )
}

fn field_reply(payload: Option<&HashValue>, field: &Bytes) -> RespValue {
    match payload.and_then(|p| p.get(field)) {
        Some(v) => RespValue::bulk_string(v.clone()),
        None => RespValue::Null,
    }
}

fn fields_reply(payload: Option<&HashValue>, fields: &[Bytes]) -> RespValue {
    RespValue::array(fields.iter().map(|f| field_reply(payload, f)).collect())
}

/// Apply a write: count `changes` dirty changes, delete the key if it
/// became empty, and emit `event` (plus `del` on deletion).
fn finish_write(ctx: &mut CommandContext, key: &Bytes, changes: u64, event: &'static str) {
    let db = ctx.db();
    db.record_changes(changes);
    let removed = matches!(db.peek(key), Some(RedisObject::PathHash(p)) if p.is_empty());
    if removed {
        db.remove(key);
    }
    ctx.notify(notify::PATH_HASH, event, key);
    if removed {
        ctx.notify(notify::GENERIC, "del", key);
    }
}

/// PHSET key path [FNX | FXX] FIELDS numfields field value [field value ...]
pub fn cmd_phset(ctx: &mut CommandContext) -> RespValue {
    let args = &ctx.args;
    let mut argpos = 3;
    let (mut fnx, mut fxx) = (false, false);
    if eq(&args[argpos], "fnx") {
        fnx = true;
        argpos += 1;
    } else if eq(&args[argpos], "fxx") {
        fxx = true;
        argpos += 1;
    }
    if argpos + 2 > args.len() || !eq(&args[argpos], "fields") {
        return syntax_error();
    }
    let numfields = match range_long(&args[argpos + 1], 1) {
        Ok(n) => n as u64,
        Err(e) => return e,
    };
    let fields_index = argpos + 2;
    let remaining = (args.len() - fields_index) as u64;
    if !remaining.is_multiple_of(2) || numfields != remaining / 2 {
        return syntax_error();
    }

    let key = ctx.args[1].clone();
    let path = ctx.args[2].clone();
    let pairs: Vec<Bytes> = ctx.args[fields_index..].to_vec();
    let exists = match peek_write(ctx.db(), &key) {
        Err(e) => return e,
        Ok(tree) => {
            if fnx || fxx {
                let payload = tree.and_then(|t| t.get(&path));
                let conflict = pairs.chunks(2).any(|pair| {
                    let present = payload.is_some_and(|p| p.contains_key(&pair[0]));
                    (fnx && present) || (fxx && !present)
                });
                if conflict {
                    return RespValue::Null;
                }
            }
            tree.is_some()
        }
    };

    let db = ctx.db();
    if exists {
        if let Some(tree) = write(db, &key) {
            for pair in pairs.chunks(2) {
                tree.set(&path, pair[0].clone(), pair[1].clone());
            }
        }
    } else {
        // Build the value before publishing the key, as Valkey does.
        let mut tree = PathHashValue::new();
        for pair in pairs.chunks(2) {
            tree.set(&path, pair[0].clone(), pair[1].clone());
        }
        db.set(key.clone(), RedisObject::PathHash(tree));
    }
    finish_write(ctx, &key, numfields, "phset");
    RespValue::ok()
}

/// `(path index, fields index, field count)` of one PHMSET/PHMGET group.
type FieldGroup = (usize, usize, usize);

/// Validate `path FIELDS numfields field [value] ...` groups (from argument
/// 2), with values for PHMSET. Returns `(path index, fields index, count)`
/// per group and the total number of fields.
fn field_groups(args: &[Bytes], with_values: bool) -> Result<(Vec<FieldGroup>, u64), RespValue> {
    let stride = if with_values { 2 } else { 1 };
    let mut argpos = 2;
    let mut groups = Vec::new();
    let mut total = 0u64;
    while argpos < args.len() {
        if argpos + 2 >= args.len() || !eq(&args[argpos + 1], "fields") {
            return Err(syntax_error());
        }
        let numfields = range_long(&args[argpos + 2], 1)? as u64;
        let fields_index = argpos + 3;
        let remaining = (args.len() - fields_index) as u64;
        if numfields > remaining / stride {
            return Err(syntax_error());
        }
        let n = numfields as usize;
        groups.push((argpos, fields_index, n));
        total += numfields;
        argpos = fields_index + n * stride as usize;
    }
    Ok((groups, total))
}

/// PHMSET key path FIELDS numfields field value [...] [path FIELDS ...]
pub fn cmd_phmset(ctx: &mut CommandContext) -> RespValue {
    let (groups, assignments) = match field_groups(&ctx.args, true) {
        Ok(g) => g,
        Err(e) => return e,
    };
    let key = ctx.args[1].clone();
    let args = std::mem::take(&mut ctx.args);
    let exists = match peek_write(ctx.db(), &key) {
        Err(e) => {
            ctx.args = args;
            return e;
        }
        Ok(tree) => tree.is_some(),
    };
    let apply = |tree: &mut PathHashValue| {
        for &(path, fields, n) in &groups {
            for pair in args[fields..fields + 2 * n].chunks(2) {
                tree.set(&args[path], pair[0].clone(), pair[1].clone());
            }
        }
    };
    let db = ctx.db();
    if exists {
        if let Some(tree) = write(db, &key) {
            apply(tree);
        }
    } else {
        let mut tree = PathHashValue::new();
        apply(&mut tree);
        db.set(key.clone(), RedisObject::PathHash(tree));
    }
    ctx.args = args;
    finish_write(ctx, &key, assignments, "phmset");
    RespValue::ok()
}

/// PHGET key path field [field ...]
pub fn cmd_phget(ctx: &mut CommandContext) -> RespValue {
    let key = ctx.args[1].clone();
    let args = std::mem::take(&mut ctx.args);
    let reply = match read(ctx.db(), &key) {
        Err(e) => e,
        Ok(tree) => fields_reply(tree.and_then(|t| t.get(&args[2])), &args[3..]),
    };
    ctx.args = args;
    reply
}

/// PHMGET key path FIELDS numfields field [...] [path FIELDS ...]
pub fn cmd_phmget(ctx: &mut CommandContext) -> RespValue {
    let (groups, total) = match field_groups(&ctx.args, false) {
        Ok(g) => g,
        Err(e) => return e,
    };
    let key = ctx.args[1].clone();
    let args = std::mem::take(&mut ctx.args);
    let reply = match read(ctx.db(), &key) {
        Err(e) => e,
        Ok(tree) => {
            let mut out = Vec::with_capacity(total as usize);
            for &(path, fields, n) in &groups {
                let payload = tree.and_then(|t| t.get(&args[path]));
                out.extend(
                    args[fields..fields + n]
                        .iter()
                        .map(|f| field_reply(payload, f)),
                );
            }
            RespValue::array(out)
        }
    };
    ctx.args = args;
    reply
}

/// PHGETALL key path
pub fn cmd_phgetall(ctx: &mut CommandContext) -> RespValue {
    let key = ctx.args[1].clone();
    let path = ctx.args[2].clone();
    match read(ctx.db(), &key) {
        Err(e) => e,
        Ok(tree) => match tree.and_then(|t| t.get(&path)) {
            Some(payload) => payload_reply(payload),
            None => RespValue::Map(Vec::new()),
        },
    }
}

/// PHPATHEXISTS key path
pub fn cmd_phpathexists(ctx: &mut CommandContext) -> RespValue {
    let key = ctx.args[1].clone();
    let path = ctx.args[2].clone();
    match read(ctx.db(), &key) {
        Err(e) => e,
        Ok(tree) => RespValue::integer(i64::from(tree.is_some_and(|t| t.get(&path).is_some()))),
    }
}

/// PHDEL key path [field ...]: without fields, deletes the path.
pub fn cmd_phdel(ctx: &mut CommandContext) -> RespValue {
    let key = ctx.args[1].clone();
    let path = ctx.args[2].clone();
    let fields: Vec<Bytes> = ctx.args[3..].to_vec();
    match peek_write(ctx.db(), &key) {
        Err(e) => return e,
        Ok(tree) => {
            let Some(payload) = tree.and_then(|t| t.get(&path)) else {
                return RespValue::integer(0);
            };
            if !fields.is_empty() && !fields.iter().any(|f| payload.contains_key(f)) {
                return RespValue::integer(0);
            }
        }
    }
    let Some(tree) = write(ctx.db(), &key) else {
        return RespValue::integer(0);
    };
    let deleted = if fields.is_empty() {
        usize::from(tree.remove_path(&path))
    } else {
        tree.remove_fields(&path, &fields)
    };
    finish_write(ctx, &key, deleted as u64, "phdel");
    RespValue::integer(deleted as i64)
}

/// PHPATHDEL key path [WITHSUBPATHS]
pub fn cmd_phpathdel(ctx: &mut CommandContext) -> RespValue {
    let withsubpaths = ctx.args.len() == 4 && eq(&ctx.args[3], "withsubpaths");
    if ctx.args.len() != 3 && !withsubpaths {
        return syntax_error();
    }
    let key = ctx.args[1].clone();
    let path = ctx.args[2].clone();
    match peek_write(ctx.db(), &key) {
        Err(e) => return e,
        Ok(None) => return RespValue::integer(0),
        Ok(Some(tree)) => {
            let any = if withsubpaths {
                tree.has_prefix(&path)
            } else {
                tree.get(&path).is_some()
            };
            if !any {
                return RespValue::integer(0);
            }
        }
    }
    let Some(tree) = write(ctx.db(), &key) else {
        return RespValue::integer(0);
    };
    let deleted = if withsubpaths {
        tree.remove_subtree(&path)
    } else {
        usize::from(tree.remove_path(&path))
    };
    finish_write(ctx, &key, deleted as u64, "phpathdel");
    RespValue::integer(deleted as i64)
}

/// How PHPREFIXES reports each match.
struct PrefixOptions {
    lengths: bool,
    withvalues: bool,
    /// Argument range of FIELDS names.
    fields: Option<(usize, usize)>,
    count: usize,
    maxpathlen: usize,
    exclude_self: bool,
}

fn prefix_options(args: &[Bytes]) -> Result<PrefixOptions, RespValue> {
    let mut o = PrefixOptions {
        lengths: false,
        withvalues: false,
        fields: None,
        count: usize::MAX,
        maxpathlen: usize::MAX,
        exclude_self: false,
    };
    let (mut count_seen, mut maxlen_seen) = (false, false);
    let mut i = 3;
    while i < args.len() {
        let arg = &args[i];
        if eq(arg, "lengths") {
            if o.lengths {
                return Err(syntax_error());
            }
            o.lengths = true;
            i += 1;
        } else if eq(arg, "withvalues") {
            if o.withvalues || o.fields.is_some() {
                return Err(syntax_error());
            }
            o.withvalues = true;
            i += 1;
        } else if eq(arg, "fields") {
            if o.withvalues || o.fields.is_some() || i + 1 >= args.len() {
                return Err(syntax_error());
            }
            let n = range_long(&args[i + 1], 1)?;
            if n > (args.len() - i - 2) as i64 {
                return Err(syntax_error());
            }
            let n = n as usize;
            o.fields = Some((i + 2, i + 2 + n));
            i += 2 + n;
        } else if eq(arg, "count") {
            if count_seen || i + 1 >= args.len() {
                return Err(syntax_error());
            }
            o.count = usize::try_from(range_long(&args[i + 1], 1)?).unwrap_or(usize::MAX);
            count_seen = true;
            i += 2;
        } else if eq(arg, "excludeself") {
            if o.exclude_self {
                return Err(syntax_error());
            }
            o.exclude_self = true;
            i += 1;
        } else if eq(arg, "maxpathlen") {
            if maxlen_seen || i + 1 >= args.len() {
                return Err(syntax_error());
            }
            o.maxpathlen = usize::try_from(range_long(&args[i + 1], 0)?).unwrap_or(usize::MAX);
            maxlen_seen = true;
            i += 2;
        } else {
            return Err(syntax_error());
        }
    }
    Ok(o)
}

/// PHPREFIXES key path [LENGTHS] [WITHVALUES | FIELDS numfields field ...]
/// [COUNT count] [EXCLUDESELF] [MAXPATHLEN len]: stored paths that are
/// prefixes of `path`, deepest first.
pub fn cmd_phprefixes(ctx: &mut CommandContext) -> RespValue {
    let o = match prefix_options(&ctx.args) {
        Ok(o) => o,
        Err(e) => return e,
    };
    let key = ctx.args[1].clone();
    let args = std::mem::take(&mut ctx.args);
    let reply = match read(ctx.db(), &key) {
        Err(e) => e,
        Ok(None) => RespValue::array(vec![]),
        Ok(Some(_)) if o.exclude_self && args[2].is_empty() => RespValue::array(vec![]),
        Ok(Some(tree)) => {
            let query = &args[2];
            let mut max_len = o.maxpathlen;
            if o.exclude_self {
                max_len = max_len.min(query.len() - 1);
            }
            let fields = o.fields.map(|(start, end)| &args[start..end]);
            let items = tree
                .prefixes(query, max_len, o.count)
                .into_iter()
                .map(|(len, payload)| {
                    let id = if o.lengths {
                        RespValue::integer(len as i64)
                    } else {
                        RespValue::bulk_string(query.slice(..len))
                    };
                    if o.withvalues {
                        RespValue::array(vec![id, payload_reply(payload)])
                    } else if let Some(fields) = fields {
                        RespValue::array(vec![id, fields_reply(Some(payload), fields)])
                    } else {
                        id
                    }
                })
                .collect();
            RespValue::array(items)
        }
    };
    ctx.args = args;
    reply
}

/// SCAN-style options from `start`: COUNT and MATCH (PHSCAN) or PREFIX
/// (PHPATHSCAN), each at most once.
fn scan_options(
    args: &[Bytes],
    start: usize,
    filter: &str,
) -> Result<(usize, Option<Bytes>), RespValue> {
    let mut count = None;
    let mut pattern = None;
    let mut i = start;
    while i < args.len() {
        if i + 1 >= args.len() {
            return Err(syntax_error());
        }
        if eq(&args[i], "count") && count.is_none() {
            count = Some(usize::try_from(range_long(&args[i + 1], 1)?).unwrap_or(usize::MAX));
        } else if eq(&args[i], filter) && pattern.is_none() {
            pattern = Some(args[i + 1].clone());
        } else {
            return Err(syntax_error());
        }
        i += 2;
    }
    Ok((count.unwrap_or(10), pattern))
}

/// PHSCAN key path cursor [MATCH pattern] [COUNT count]: scans the fields
/// of one path's payload, like HSCAN.
pub fn cmd_phscan(ctx: &mut CommandContext) -> RespValue {
    let Some(cursor) = super::parse::u64_(&ctx.args[3]) else {
        return RespValue::error("ERR invalid cursor");
    };
    let (count, pattern) = match scan_options(&ctx.args, 4, "match") {
        Ok(o) => o,
        Err(e) => return e,
    };
    // MATCH * matches everything.
    let pattern = pattern
        .filter(|p| p.as_ref() != b"*")
        .map(|p| String::from_utf8_lossy(&p).into_owned());
    let key = ctx.args[1].clone();
    let path = ctx.args[2].clone();
    let tree = match read(ctx.db(), &key) {
        Err(e) => return e,
        Ok(tree) => tree,
    };
    let Some(payload) = tree.and_then(|t| t.get(&path)) else {
        return RespValue::array(vec![
            RespValue::bulk_string(Bytes::from_static(b"0")),
            RespValue::array(vec![]),
        ]);
    };
    let matches = |f: &Bytes| {
        pattern
            .as_deref()
            .is_none_or(|p| glob_match(p, &String::from_utf8_lossy(f)))
    };
    let mut items = Vec::new();
    // A compact (listpack) payload is returned whole in one call.
    let next = if payload.encoding() == "listpack" {
        for (f, v) in payload.iter().filter(|(f, _)| matches(f)) {
            items.push(RespValue::bulk_string(f.clone()));
            items.push(RespValue::bulk_string(v.clone()));
        }
        0
    } else {
        // Compact payloads are handled above, so this one is never compact.
        let (next, page) = super::scan::scan_collection(
            payload.iter(),
            false,
            cursor as usize,
            count,
            pattern.as_deref(),
        );
        for (f, v) in page {
            items.push(RespValue::bulk_string(f.clone()));
            items.push(RespValue::bulk_string(v.clone()));
        }
        next
    };
    RespValue::array(vec![
        RespValue::bulk_string(Bytes::from(next.to_string())),
        RespValue::array(items),
    ])
}

/// Decode a PHPATHSCAN cursor: `0` starts a traversal, `1:<hex path>`
/// resumes after that path. `Ok(None)` for the initial cursor.
fn decode_path_cursor(cursor: &[u8]) -> Result<Option<Vec<u8>>, RespValue> {
    if cursor == b"0" {
        return Ok(None);
    }
    let invalid = || RespValue::error("ERR invalid cursor");
    let hex = cursor.strip_prefix(b"1:").ok_or_else(invalid)?;
    if hex.len() % 2 != 0 {
        return Err(invalid());
    }
    let digit = |c: u8| (c as char).to_digit(16).map(|d| d as u8);
    hex.chunks(2)
        .map(|pair| Some((digit(pair[0])? << 4) | digit(pair[1])?))
        .collect::<Option<Vec<u8>>>()
        .map(Some)
        .ok_or_else(invalid)
}

fn encode_path_cursor(path: &[u8]) -> Bytes {
    let mut cursor = Vec::with_capacity(2 + path.len() * 2);
    cursor.extend_from_slice(b"1:");
    cursor.extend_from_slice(crate::hex::encode(path).as_bytes());
    Bytes::from(cursor)
}

/// PHPATHSCAN key cursor [PREFIX prefix] [COUNT count]: paths in byte
/// order, resumable after any path (even a deleted one).
pub fn cmd_phpathscan(ctx: &mut CommandContext) -> RespValue {
    let (count, prefix) = match scan_options(&ctx.args, 3, "prefix") {
        Ok(o) => o,
        Err(e) => return e,
    };
    let previous = match decode_path_cursor(&ctx.args[2]) {
        Ok(p) => p,
        Err(e) => return e,
    };
    if let (Some(prev), Some(prefix)) = (&previous, &prefix)
        && !prev.starts_with(prefix)
    {
        return RespValue::error("ERR cursor does not belong to the requested prefix");
    }
    let key = ctx.args[1].clone();
    let (paths, more) = match read(ctx.db(), &key) {
        Err(e) => return e,
        Ok(None) => (Vec::new(), false),
        Ok(Some(tree)) => tree.scan_paths(previous.as_deref(), prefix.as_deref(), count),
    };
    let next = match paths.last() {
        Some(last) if more => encode_path_cursor(last),
        _ => Bytes::from_static(b"0"),
    };
    RespValue::array(vec![
        RespValue::bulk_string(next),
        RespValue::array(paths.into_iter().map(RespValue::bulk_string).collect()),
    ])
}

/// PHPATHCOUNT key [PREFIX prefix]
pub fn cmd_phpathcount(ctx: &mut CommandContext) -> RespValue {
    let prefix = match ctx.args.len() {
        2 => Bytes::new(),
        4 if eq(&ctx.args[2], "prefix") => ctx.args[3].clone(),
        _ => return syntax_error(),
    };
    let key = ctx.args[1].clone();
    match read(ctx.db(), &key) {
        Err(e) => e,
        Ok(tree) => RespValue::integer(tree.map_or(0, |t| t.count_prefix(&prefix)) as i64),
    }
}
