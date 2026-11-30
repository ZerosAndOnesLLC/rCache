//! Write effects of the last script, for AOF propagation.
//!
//! Like Redis 7, a script is persisted as the writes it performed rather than
//! as the script itself, so replaying the AOF does not depend on the script
//! cache, on randomness or on the time the script ran. The scripting engine
//! records the AOF entries of every write a script makes; the propagation
//! step of the EVAL/EVALSHA/FCALL command takes them right after the command
//! ran (both happen under the store lock).

use std::sync::Mutex;

use bytes::Bytes;

struct Effects {
    /// Database the calling client had selected.
    caller_db: usize,
    /// `(db, command)` in execution order.
    entries: Vec<(usize, Vec<Bytes>)>,
}

static LAST: Mutex<Option<Effects>> = Mutex::new(None);

pub(crate) fn store(caller_db: usize, entries: Vec<(usize, Vec<Bytes>)>) {
    *LAST.lock().unwrap_or_else(|e| e.into_inner()) = Some(Effects { caller_db, entries });
}

pub(crate) fn clear() {
    *LAST.lock().unwrap_or_else(|e| e.into_inner()) = None;
}

fn select(db: usize) -> Vec<Bytes> {
    vec![Bytes::from_static(b"SELECT"), Bytes::from(db.to_string())]
}

/// Take the effects of the script that just ran, as commands to log in the
/// caller's database. Writes to other databases (scripts may SELECT) are
/// wrapped in SELECT commands that end back in the caller's database.
pub(crate) fn take_effects() -> Vec<Vec<Bytes>> {
    match LAST.lock().unwrap_or_else(|e| e.into_inner()).take() {
        Some(effects) => flatten(effects),
        None => Vec::new(),
    }
}

fn flatten(effects: Effects) -> Vec<Vec<Bytes>> {
    let mut out = Vec::with_capacity(effects.entries.len());
    let mut current = effects.caller_db;
    for (db, cmd) in effects.entries {
        if db != current {
            out.push(select(db));
            current = db;
        }
        out.push(cmd);
    }
    if current != effects.caller_db {
        out.push(select(effects.caller_db));
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn effects_switch_databases() {
        let cmd = |s: &'static str| vec![Bytes::from_static(s.as_bytes())];
        let out = flatten(Effects {
            caller_db: 0,
            entries: vec![(0, cmd("A")), (10, cmd("B")), (11, cmd("C"))],
        });
        let names: Vec<String> = out
            .iter()
            .map(|c| {
                c.iter()
                    .map(|b| String::from_utf8_lossy(b).into_owned())
                    .collect::<Vec<_>>()
                    .join(" ")
            })
            .collect();
        assert_eq!(names, ["A", "SELECT 10", "B", "SELECT 11", "C", "SELECT 0"]);
    }
}
