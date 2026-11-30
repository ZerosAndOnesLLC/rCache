//! Statistics for commands run from scripts (`redis.call` / `redis.pcall`).
//!
//! Redis counts these in INFO commandstats and errorstats as they happen.
//! Scripts run synchronously on the calling thread, so the current run's
//! counts are kept in a thread-local and drained by the connection once the
//! script command returns.

use std::cell::{Cell, RefCell};
use std::collections::HashMap;

/// Counters for one command called from a script.
#[derive(Debug, Default, Clone, Copy)]
pub(crate) struct CallCounts {
    pub calls: u64,
    pub failed: u64,
    pub rejected: u64,
    pub usec: u64,
}

/// What the script's commands did, drained after the script command.
#[derive(Debug, Default)]
pub(crate) struct ScriptStats {
    /// Upper-case command name -> counters.
    pub commands: HashMap<String, CallCounts>,
    /// Error replies already counted (each with its code, e.g. `ERR ...`).
    pub errors: Vec<String>,
    /// MONITOR lines for the commands the script ran, in order.
    pub monitor_lines: Vec<String>,
    /// Commands slow enough for the command log, with their run time (µs).
    pub slow_calls: Vec<(Vec<bytes::Bytes>, u64)>,
}

/// Errors kept for matching the script's final reply; older ones are only
/// counted.
const KEEP_ERRORS: usize = 16;

#[derive(Default)]
struct Pending {
    stats: ScriptStats,
    /// Errors seen beyond KEEP_ERRORS, by code.
    overflow: HashMap<String, u64>,
}

thread_local! {
    static PENDING: RefCell<Pending> = RefCell::new(Pending::default());
    /// Whether MONITOR clients are connected, set by the caller before it
    /// runs a script command.
    static MONITORING: Cell<bool> = const { Cell::new(false) };
}

/// Capture MONITOR lines for commands run by the next script(s) on this thread.
pub(crate) fn set_monitoring(on: bool) {
    MONITORING.with(|m| m.set(on));
}

pub(crate) fn monitoring() -> bool {
    MONITORING.with(Cell::get)
}

/// Add a MONITOR line for a command the script ran.
pub(crate) fn push_monitor_line(line: String) {
    PENDING.with(|p| p.borrow_mut().stats.monitor_lines.push(line));
}

/// Keep a command the script ran for the command log (the caller logs it
/// under its own client once the script returns).
pub(crate) fn push_slow_call(args: Vec<bytes::Bytes>, usec: u64) {
    PENDING.with(|p| p.borrow_mut().stats.slow_calls.push((args, usec)));
}

/// How a command called from a script ended.
pub(crate) enum Outcome<'a> {
    /// It ran and replied normally.
    Ok,
    /// It ran and replied with this error.
    Failed(&'a str),
    /// The script layer refused it with this error (it never ran).
    Rejected(&'a str),
}

/// Forget anything left over (a script run that nobody drained).
pub(crate) fn reset() {
    PENDING.with(|p| *p.borrow_mut() = Pending::default());
}

/// Record one call. `name` is `None` for an unknown command, which only
/// counts its error.
pub(crate) fn record(name: Option<&str>, outcome: Outcome<'_>, usec: u64) {
    PENDING.with(|p| {
        let mut p = p.borrow_mut();
        let error = match outcome {
            Outcome::Ok => None,
            Outcome::Failed(e) | Outcome::Rejected(e) => Some(e),
        };
        if let Some(name) = name {
            let c = p.stats.commands.entry(name.to_string()).or_default();
            match outcome {
                Outcome::Rejected(_) => c.rejected += 1,
                Outcome::Failed(_) => {
                    c.calls += 1;
                    c.failed += 1;
                    c.usec += usec;
                }
                Outcome::Ok => {
                    c.calls += 1;
                    c.usec += usec;
                }
            }
        }
        if let Some(e) = error {
            if p.stats.errors.len() < KEEP_ERRORS {
                p.stats.errors.push(e.to_string());
            } else {
                let code = e.split(' ').next().unwrap_or("ERR").to_string();
                *p.overflow.entry(code).or_default() += 1;
            }
        }
    });
}

/// Take the counts gathered since the last drain, plus counts of errors not
/// kept individually (code -> count).
pub(crate) fn drain() -> (ScriptStats, HashMap<String, u64>) {
    PENDING.with(|p| {
        let p = std::mem::take(&mut *p.borrow_mut());
        (p.stats, p.overflow)
    })
}

/// An error raised to Lua as `msg` (`-CODE text`, or bare text meaning
/// `ERR text`), as it appears in a reply.
pub(crate) fn error_text(msg: &str) -> String {
    match msg.strip_prefix('-') {
        Some(rest) => rest.to_string(),
        None => format!("ERR {msg}"),
    }
}
