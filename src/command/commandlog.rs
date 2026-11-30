//! COMMANDLOG (Valkey 8.1+) and SLOWLOG, its view of the `slow` log.
//!
//! Three logs record commands whose execution time, request size or reply
//! size reaches a threshold (`commandlog-execution-slower-than`,
//! `commandlog-request-larger-than`, `commandlog-reply-larger-than`), each
//! keeping its newest `commandlog-*-max-len` entries. Checking whether a
//! command is logged is three atomic loads; arguments are only copied for
//! commands that are.

use std::collections::VecDeque;
use std::sync::Mutex;

use bytes::Bytes;

use super::CommandContext;
use crate::protocol::RespValue;
use crate::runtime_config::{self, LogType};

/// Arguments kept per entry; the last one says how many were dropped.
const MAX_ARGC: usize = 32;
/// Bytes kept per argument.
const MAX_STRING: usize = 128;

struct Entry {
    id: u64,
    time: u64,
    value: u64,
    args: Vec<Bytes>,
    peer: String,
    name: String,
}

struct Log {
    /// Newest first.
    entries: VecDeque<Entry>,
    next_id: u64,
}

static LOGS: [Mutex<Log>; 3] = [const {
    Mutex::new(Log {
        entries: VecDeque::new(),
        next_id: 0,
    })
}; 3];

fn log(t: LogType) -> std::sync::MutexGuard<'static, Log> {
    LOGS[t as usize].lock().unwrap_or_else(|e| e.into_inner())
}

/// Whether a command measuring `value` (microseconds or bytes) goes into
/// the `t` log.
pub fn wanted(t: LogType, value: u64) -> bool {
    let rc = runtime_config::get();
    let threshold = rc.log_threshold(t);
    threshold >= 0 && value >= threshold as u64 && rc.log_max_len(t) > 0
}

/// The client a logged command is attributed to.
pub struct Caller<'a> {
    pub peer: &'a str,
    pub name: &'a str,
}

/// Log `args` in every log whose threshold the measurements reach:
/// execution time (µs), request and reply size (bytes). `redacted` lists
/// argument positions shown as `(redacted)`.
pub fn record(
    args: &[Bytes],
    redacted: &[usize],
    caller: &Caller<'_>,
    duration_us: u64,
    request_bytes: u64,
    reply_bytes: u64,
) {
    for (t, value) in [
        (LogType::Slow, duration_us),
        (LogType::LargeRequest, request_bytes),
        (LogType::LargeReply, reply_bytes),
    ] {
        if wanted(t, value) {
            push(t, args, redacted, caller, value);
        }
    }
}

/// The arguments as logged: at most MAX_ARGC (the last one counting the
/// rest), each trimmed to MAX_STRING bytes, secrets redacted.
fn logged_args(args: &[Bytes], redacted: &[usize]) -> Vec<Bytes> {
    let shown = args.len().min(MAX_ARGC);
    let mut out = Vec::with_capacity(shown);
    for (i, arg) in args.iter().enumerate().take(shown) {
        if shown < args.len() && i == shown - 1 {
            out.push(Bytes::from(format!(
                "... ({} more arguments)",
                args.len() - shown + 1
            )));
        } else if redacted.contains(&i) {
            out.push(Bytes::from_static(b"(redacted)"));
        } else if arg.len() > MAX_STRING {
            let mut s = arg[..MAX_STRING].to_vec();
            s.extend_from_slice(format!("... ({} more bytes)", arg.len() - MAX_STRING).as_bytes());
            out.push(Bytes::from(s));
        } else {
            out.push(arg.clone());
        }
    }
    out
}

fn push(t: LogType, args: &[Bytes], redacted: &[usize], caller: &Caller<'_>, value: u64) {
    let entry_args = logged_args(args, redacted);
    let time = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    let max_len = runtime_config::get().log_max_len(t);
    let mut log = log(t);
    let id = log.next_id;
    log.next_id += 1;
    log.entries.push_front(Entry {
        id,
        time,
        value,
        args: entry_args,
        peer: caller.peer.to_string(),
        name: caller.name.to_string(),
    });
    log.entries.truncate(max_len);
}

fn reply(t: LogType, count: usize) -> RespValue {
    let log = log(t);
    RespValue::array(
        log.entries
            .iter()
            .take(count)
            .map(|e| {
                RespValue::array(vec![
                    RespValue::integer(e.id as i64),
                    RespValue::integer(e.time as i64),
                    RespValue::integer(e.value as i64),
                    RespValue::array(e.args.iter().cloned().map(RespValue::bulk_string).collect()),
                    RespValue::bulk_string(Bytes::from(e.peer.clone())),
                    RespValue::bulk_string(Bytes::from(e.name.clone())),
                ])
            })
            .collect(),
    )
}

fn len(t: LogType) -> usize {
    log(t).entries.len()
}

fn reset(t: LogType) {
    log(t).entries.clear();
}

/// `<count>` of GET: -1 (or more than there are) means all.
fn count_arg(arg: &Bytes) -> Result<usize, RespValue> {
    match super::parse::int(arg) {
        Some(-1) => Ok(usize::MAX),
        Some(n) if n >= 0 => Ok(n as usize),
        Some(_) => Err(RespValue::error(
            "ERR count should be greater than or equal to -1",
        )),
        None => Err(RespValue::error(
            "ERR value is not an integer or out of range",
        )),
    }
}

fn subcommand_error(cmd: &str, sub: &[u8]) -> RespValue {
    RespValue::error(format!(
        "ERR unknown subcommand or wrong number of arguments for '{}|{}'",
        cmd,
        String::from_utf8_lossy(sub).to_lowercase()
    ))
}

fn log_type(arg: &[u8]) -> Result<LogType, RespValue> {
    match arg.to_ascii_lowercase().as_slice() {
        b"slow" => Ok(LogType::Slow),
        b"large-request" => Ok(LogType::LargeRequest),
        b"large-reply" => Ok(LogType::LargeReply),
        _ => Err(RespValue::error(
            "ERR type should be one of the following: slow, large-request, large-reply",
        )),
    }
}

/// COMMANDLOG GET <count> <type> | LEN <type> | RESET <type> | HELP
pub fn cmd_commandlog(ctx: &mut CommandContext) -> RespValue {
    let args = &ctx.args;
    let sub = args[1].to_ascii_uppercase();
    let result = match (sub.as_slice(), args.len()) {
        (b"HELP", 2) => {
            return super::parse::help_reply(
                "COMMANDLOG",
                &[
                    "GET <count> <type>",
                    "    Return top <count> entries of the specified <type> from the commandlog (-1 mean all).",
                    "    Entries are made of:",
                    "    id, timestamp,",
                    "        time in microseconds for type of slow,",
                    "        or size in bytes for type of large-request,",
                    "        or size in bytes for type of large-reply",
                    "    arguments array, client IP and port,",
                    "    client name",
                    "LEN <type>",
                    "    Return the length of the specified type of commandlog.",
                    "RESET <type>",
                    "    Reset the specified type of commandlog.",
                ],
            );
        }
        (b"RESET", 3) => log_type(&args[2]).map(|t| {
            reset(t);
            RespValue::ok()
        }),
        (b"LEN", 3) => log_type(&args[2]).map(|t| RespValue::integer(len(t) as i64)),
        (b"GET", 4) => {
            count_arg(&args[2]).and_then(|count| log_type(&args[3]).map(|t| reply(t, count)))
        }
        _ => return subcommand_error("commandlog", &args[1]),
    };
    result.unwrap_or_else(|e| e)
}

/// SLOWLOG GET [<count>] | LEN | RESET | HELP: the `slow` command log.
pub fn cmd_slowlog(ctx: &mut CommandContext) -> RespValue {
    let args = &ctx.args;
    let sub = args[1].to_ascii_uppercase();
    match (sub.as_slice(), args.len()) {
        (b"HELP", 2) => super::parse::help_reply(
            "SLOWLOG",
            &[
                "GET [<count>]",
                "    Return top <count> entries from the slowlog (default: 10, -1 mean all).",
                "    Entries are made of:",
                "    id, timestamp, time in microseconds, arguments array, client IP and port,",
                "    client name",
                "LEN",
                "    Return the length of the slowlog.",
                "RESET",
                "    Reset the slowlog.",
            ],
        ),
        (b"RESET", 2) => {
            reset(LogType::Slow);
            RespValue::ok()
        }
        (b"LEN", 2) => RespValue::integer(len(LogType::Slow) as i64),
        (b"GET", 2) => reply(LogType::Slow, 10),
        (b"GET", 3) => match count_arg(&args[2]) {
            Ok(count) => reply(LogType::Slow, count),
            Err(e) => e,
        },
        _ => subcommand_error("slowlog", &args[1]),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn trims_and_redacts() {
        let args: Vec<Bytes> = (0..40).map(|i| Bytes::from(i.to_string())).collect();
        let out = logged_args(&args, &[1]);
        assert_eq!(out.len(), MAX_ARGC);
        assert_eq!(&out[1][..], b"(redacted)");
        assert_eq!(&out[31][..], b"... (9 more arguments)");
        let long = vec![Bytes::from(vec![b'A'; 130])];
        let out = logged_args(&long, &[]);
        assert!(out[0].ends_with(b"... (2 more bytes)"));
        assert_eq!(out[0].len(), MAX_STRING + "... (2 more bytes)".len());
    }
}
