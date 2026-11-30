//! MONITOR: stream every processed command to subscribed clients.
//!
//! The hot path cost when nobody is monitoring is a single relaxed atomic
//! load (`MonitorRegistry::is_active`).

use std::collections::HashMap;
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use tokio::sync::mpsc::UnboundedSender;

use crate::protocol::RespValue;

/// Placeholder for redacted secrets (matches Redis).
const REDACTED: &str = "(redacted)";

#[derive(Default)]
pub struct MonitorRegistry {
    count: AtomicUsize,
    senders: Mutex<HashMap<u64, UnboundedSender<RespValue>>>,
}

impl MonitorRegistry {
    /// True when at least one client is in MONITOR mode.
    #[inline]
    pub fn is_active(&self) -> bool {
        self.count.load(Ordering::Relaxed) > 0
    }

    pub fn add(&self, client_id: u64, tx: UnboundedSender<RespValue>) {
        if let Ok(mut senders) = self.senders.lock() {
            senders.insert(client_id, tx);
            self.count.store(senders.len(), Ordering::Relaxed);
        }
    }

    pub fn remove(&self, client_id: u64) {
        if let Ok(mut senders) = self.senders.lock()
            && senders.remove(&client_id).is_some()
        {
            self.count.store(senders.len(), Ordering::Relaxed);
        }
    }

    /// Send `line` to every monitor; drops monitors whose receiver is gone.
    pub fn broadcast(&self, line: String) {
        let Ok(mut senders) = self.senders.lock() else {
            return;
        };
        let msg = RespValue::simple_string(line);
        senders.retain(|_, tx| tx.send(msg.clone()).is_ok());
        self.count.store(senders.len(), Ordering::Relaxed);
    }
}

/// Admin commands are not fed to monitors (Redis skips CMD_ADMIN commands).
fn is_skipped(cmd: &str) -> bool {
    matches!(
        cmd,
        "ACL"
            | "CONFIG"
            | "DEBUG"
            | "MONITOR"
            | "SHUTDOWN"
            | "REPLICAOF"
            | "SLAVEOF"
            | "SAVE"
            | "BGSAVE"
            | "BGREWRITEAOF"
            | "SYNC"
            | "PSYNC"
            | "REPLCONF"
            | "FAILOVER"
            | "MODULE"
            | "SLOWLOG"
            | "LATENCY"
            | "COMMANDLOG"
    )
}

/// Indices of arguments whose values must not be shown (passwords), shared
/// by MONITOR and SLOWLOG.
pub(crate) fn redacted_indices(cmd: &str, args: &[Bytes]) -> Vec<usize> {
    match cmd {
        "AUTH" => (1..args.len()).collect(),
        // ACL SETUSER <user> <rules...>: everything after the subcommand.
        "ACL"
            if args
                .get(1)
                .is_some_and(|a| a.eq_ignore_ascii_case(b"SETUSER")) =>
        {
            (2..args.len()).collect()
        }
        // CONFIG SET name value ...: values of credential parameters.
        "CONFIG" if args.get(1).is_some_and(|a| a.eq_ignore_ascii_case(b"SET")) => (2..args.len())
            .step_by(2)
            .filter(|&i| {
                let n = args[i].to_ascii_lowercase();
                n == b"requirepass" || n == b"masterauth" || n == b"masteruser"
            })
            .map(|i| i + 1)
            .filter(|&i| i < args.len())
            .collect(),
        "HELLO" | "MIGRATE" => {
            let mut out = Vec::new();
            let mut i = 1;
            while i < args.len() {
                if args[i].eq_ignore_ascii_case(b"AUTH") {
                    // HELLO AUTH user pass; MIGRATE AUTH pass
                    let n = if cmd == "HELLO" { 2 } else { 1 };
                    out.extend((i + 1..=i + n).filter(|&j| j < args.len()));
                    i += n;
                } else if cmd == "MIGRATE" && args[i].eq_ignore_ascii_case(b"AUTH2") {
                    out.extend((i + 1..=i + 2).filter(|&j| j < args.len()));
                    i += 2;
                } else if cmd == "MIGRATE" && args[i].eq_ignore_ascii_case(b"KEYS") {
                    break;
                }
                i += 1;
            }
            out
        }
        _ => Vec::new(),
    }
}

/// Append `arg` quoted and escaped like Redis's `sdscatrepr`.
fn push_repr(out: &mut String, arg: &[u8]) {
    out.push('"');
    for &b in arg {
        match b {
            b'\\' => out.push_str("\\\\"),
            b'"' => out.push_str("\\\""),
            b'\n' => out.push_str("\\n"),
            b'\r' => out.push_str("\\r"),
            b'\t' => out.push_str("\\t"),
            0x07 => out.push_str("\\a"),
            0x08 => out.push_str("\\b"),
            0x20..=0x7e => out.push(b as char),
            _ => out.push_str(&format!("\\x{:02x}", b)),
        }
    }
    out.push('"');
}

/// Build the monitor line for a command, or `None` if it must not be fed.
///
/// Format: `<secs>.<micros> [<db> <addr>] "cmd" "arg" ...`
pub fn format_line(cmd: &str, db: usize, addr: &str, args: &[Bytes]) -> Option<String> {
    if is_skipped(cmd) {
        return None;
    }
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    let redacted = redacted_indices(cmd, args);

    let mut line = format!(
        "{}.{:06} [{} {}]",
        now.as_secs(),
        now.subsec_micros(),
        db,
        addr
    );
    for (i, arg) in args.iter().enumerate() {
        line.push(' ');
        if redacted.contains(&i) {
            push_repr(&mut line, REDACTED.as_bytes());
        } else {
            push_repr(&mut line, arg);
        }
    }
    Some(line)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(parts: &[&str]) -> Vec<Bytes> {
        parts.iter().map(|s| Bytes::from(s.to_string())).collect()
    }

    fn tail(line: &str) -> &str {
        line.split_once(' ').unwrap().1
    }

    #[test]
    fn formats_and_escapes() {
        let mut a = args(&["set", "k"]);
        a.push(Bytes::from_static(b"a\"b\\c\n\x01"));
        let line = format_line("SET", 3, "127.0.0.1:5000", &a).unwrap();
        assert_eq!(
            tail(&line),
            r#"[3 127.0.0.1:5000] "set" "k" "a\"b\\c\n\x01""#
        );
    }

    #[test]
    fn redacts_secrets() {
        let line = format_line("AUTH", 0, "a", &args(&["auth", "user", "pw"])).unwrap();
        assert_eq!(tail(&line), r#"[0 a] "auth" "(redacted)" "(redacted)""#);

        let line = format_line(
            "HELLO",
            0,
            "a",
            &args(&["hello", "3", "AUTH", "u", "p", "SETNAME", "n"]),
        )
        .unwrap();
        assert_eq!(
            tail(&line),
            r#"[0 a] "hello" "3" "AUTH" "(redacted)" "(redacted)" "SETNAME" "n""#
        );

        let line = format_line(
            "MIGRATE",
            0,
            "a",
            &args(&[
                "migrate", "h", "1", "", "0", "0", "AUTH2", "u", "p", "KEYS", "AUTH",
            ]),
        )
        .unwrap();
        assert!(line.ends_with(r#""AUTH2" "(redacted)" "(redacted)" "KEYS" "AUTH""#));
    }

    #[test]
    fn skips_admin_commands() {
        assert!(format_line("CONFIG", 0, "a", &args(&["config", "get", "x"])).is_none());
        assert!(format_line("ACL", 0, "a", &args(&["acl", "setuser", "u"])).is_none());
    }

    #[test]
    fn registry_tracks_active_monitors() {
        let reg = MonitorRegistry::default();
        assert!(!reg.is_active());
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        reg.add(7, tx);
        assert!(reg.is_active());
        reg.broadcast("hello".into());
        assert!(matches!(rx.try_recv(), Ok(RespValue::SimpleString(s)) if s == "hello"));
        drop(rx);
        reg.broadcast("gone".into());
        assert!(!reg.is_active(), "dead receivers are pruned");
    }
}
