//! ACL selectors: a set of command, key, channel and database permissions
//! (Valkey's `aclSelector`). Every user (and role) has a root selector and
//! may have more; a command is allowed when any one selector allows all of
//! it.
//!
//! Command permissions are a bitmap indexed by command id, so checking a
//! command is a bit test. `rules` keeps the ordered command/category rules
//! that produced the bitmap, from which ACL GETUSER / LIST rebuild the
//! canonical rule string.

use std::collections::HashMap;

use bytes::Bytes;

use super::glob;
use super::table::{BITMAP_WORDS, Channels, CmdMeta, DbArgs, FUTURE_BIT, TABLE, category_flag};
use super::user::has_space;

/// Key permission bits.
pub const PERM_R: u8 = 1;
pub const PERM_W: u8 = 2;
pub const PERM_ALL: u8 = PERM_R | PERM_W;

/// Why a rule could not be applied (Redis's errno values).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RuleError {
    /// EINVAL
    Syntax,
    /// ENOENT
    UnknownCommand,
    /// EEXIST
    KeyAfterAll,
    /// EISDIR
    ChannelAfterAll,
    /// ENODEV
    NoSuchPassword,
    /// EBADMSG
    BadHash,
    /// ECHILD
    FirstArgOfSubcommand,
    /// ERANGE
    DbOutOfRange,
    /// ESRCH
    NoSuchRole,
}

impl RuleError {
    pub fn message(self) -> &'static str {
        match self {
            RuleError::Syntax => "Syntax error",
            RuleError::UnknownCommand => "Unknown command or category name in ACL",
            RuleError::KeyAfterAll => {
                "Adding a pattern after the * pattern (or the 'allkeys' flag) is not valid and does not have any effect. Try 'resetkeys' to start with an empty list of patterns"
            }
            RuleError::ChannelAfterAll => {
                "Adding a pattern after the * pattern (or the 'allchannels' flag) is not valid and does not have any effect. Try 'resetchannels' to start with an empty list of channels"
            }
            RuleError::NoSuchPassword => {
                "The password you are trying to remove from the user does not exist"
            }
            RuleError::BadHash => {
                "The password hash must be exactly 64 characters and contain only lowercase hexadecimal characters"
            }
            RuleError::FirstArgOfSubcommand => {
                "Allowing first-arg of a subcommand is not supported"
            }
            RuleError::DbOutOfRange => "The provided database ID is out of range",
            RuleError::NoSuchRole => "The specified ACL role does not exist",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KeyPattern {
    pub pattern: Vec<u8>,
    pub perms: u8,
}

impl KeyPattern {
    fn describe(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(match self.perms {
            PERM_R => b"%R~",
            PERM_W => b"%W~",
            _ => b"~",
        });
        out.extend_from_slice(&self.pattern);
    }
}

/// Why a command was refused, ordered as Valkey ranks them when picking the
/// error to report across selectors.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Reason {
    Database = 1,
    Command = 2,
    Key = 3,
    Auth = 4,
    Channel = 5,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Denied {
    pub reason: Reason,
    /// Argument index of the offending key or channel (0 for the command).
    pub pos: usize,
    /// The offending key or channel.
    pub object: Bytes,
}

impl Denied {
    pub fn command() -> Self {
        Denied {
            reason: Reason::Command,
            pos: 0,
            object: Bytes::new(),
        }
    }
}

/// Keys of the command being checked, computed once for all selectors.
#[derive(Default)]
pub struct KeyCache {
    keys: Option<Vec<(usize, Bytes, u8)>>,
}

impl KeyCache {
    fn get(&mut self, meta: &CmdMeta, args: &[Bytes]) -> &[(usize, Bytes, u8)] {
        self.keys.get_or_insert_with(|| command_keys(meta, args))
    }
}

/// The keys `args` uses, as (argument index, key, permissions needed).
pub fn command_keys(meta: &CmdMeta, args: &[Bytes]) -> Vec<(usize, Bytes, u8)> {
    let mut out = Vec::new();
    if let Some(extra) = meta.extra {
        use super::table::ExtraKeys;
        match extra.keys {
            ExtraKeys::None => {}
            ExtraKeys::First(perms) => {
                if let Some(k) = args.get(1) {
                    out.push((1, k.clone(), perms));
                }
            }
            ExtraKeys::CmsMerge => {
                if let Some(k) = args.get(1) {
                    out.push((1, k.clone(), PERM_W));
                }
                let n = args
                    .get(2)
                    .and_then(|n| std::str::from_utf8(n).ok()?.parse::<usize>().ok())
                    .unwrap_or(0);
                for (i, k) in args.iter().enumerate().skip(3).take(n) {
                    out.push((i, k.clone(), PERM_R));
                }
            }
        }
        return out;
    }
    // Invalid key positions (bad numkeys, ...) yield no keys, as in Redis.
    let Ok(keys) = crate::command::command_info::get_key_positions(args) else {
        return out;
    };
    for (pos, flags) in keys {
        let mut perms = 0;
        for f in &flags {
            match f.as_str() {
                "ACCESS" => perms |= PERM_R,
                "INSERT" | "DELETE" | "UPDATE" => perms |= PERM_W,
                "NOT_KEY" => perms = u8::MAX,
                _ => {}
            }
        }
        if perms != u8::MAX {
            out.push((pos, args[pos].clone(), perms));
        }
    }
    out
}

/// The channels `args` names, as (argument index, channel, is_pattern).
fn command_channels(kind: Channels, args: &[Bytes]) -> Vec<(usize, &Bytes, bool)> {
    match kind {
        Channels::None => Vec::new(),
        Channels::Publish => args.get(1).map(|c| (1, c, false)).into_iter().collect(),
        Channels::Subscribe => args
            .iter()
            .enumerate()
            .skip(1)
            .map(|(i, c)| (i, c, false))
            .collect(),
        Channels::PatternSubscribe => args
            .iter()
            .enumerate()
            .skip(1)
            .map(|(i, c)| (i, c, true))
            .collect(),
    }
}

/// Whether `channel` is covered by `list`. A PSUBSCRIBE pattern must appear
/// literally; a plain channel is matched against the patterns.
pub fn channel_in_list(list: &[Vec<u8>], channel: &[u8], is_pattern: bool) -> bool {
    list.iter().any(|p| {
        if is_pattern {
            p.as_slice() == channel
        } else {
            glob::matches(p, channel)
        }
    })
}

#[derive(Clone, Debug)]
pub struct Selector {
    pub root: bool,
    pub allkeys: bool,
    pub allchannels: bool,
    pub allcommands: bool,
    bits: [u64; BITMAP_WORDS],
    /// Command id -> allowed first arguments (`+select|0` on a command with
    /// no subcommands).
    firstargs: HashMap<usize, Vec<String>>,
    pub patterns: Vec<KeyPattern>,
    pub channels: Vec<Vec<u8>>,
    /// Every database is allowed (the default).
    pub alldbs: bool,
    /// Otherwise, the allowed database ids (sorted, unique).
    pub dbs: Vec<u32>,
    /// Ordered command and category rules, lower case (`+get`, `-@hash`).
    rules: Vec<String>,
}

impl PartialEq for Selector {
    fn eq(&self, other: &Self) -> bool {
        self.bits == other.bits
            && self.allkeys == other.allkeys
            && self.allchannels == other.allchannels
            && self.patterns == other.patterns
            && self.channels == other.channels
            && self.alldbs == other.alldbs
            && self.dbs == other.dbs
    }
}

/// Parse a `db=` list (Valkey's ACLSetSelectorDatabasePermissions).
fn parse_db_list(list: &[u8]) -> Result<Vec<u32>, RuleError> {
    if list.is_empty() || list[0] == b',' || list[list.len() - 1] == b',' {
        return Err(RuleError::Syntax);
    }
    let mut dbs = Vec::new();
    for token in list.split(|&c| c == b',') {
        if token.is_empty() {
            return Err(RuleError::Syntax);
        }
        let text = std::str::from_utf8(token).map_err(|_| RuleError::Syntax)?;
        // strtoll: optional whitespace and sign, then digits only.
        let trimmed = text.trim_start();
        let digits = trimmed.strip_prefix(['+', '-']).unwrap_or(trimmed);
        if digits.is_empty() || !digits.bytes().all(|c| c.is_ascii_digit()) {
            return Err(RuleError::Syntax);
        }
        let id: i64 = trimmed.parse().map_err(|_| RuleError::DbOutOfRange)?;
        if !(0..=i32::MAX as i64).contains(&id) {
            return Err(RuleError::DbOutOfRange);
        }
        dbs.push(id as u32);
    }
    dbs.sort_unstable();
    dbs.dedup();
    Ok(dbs)
}

impl Selector {
    /// An empty selector: no commands, no keys; channels per
    /// `acl-pubsub-default`.
    pub fn new(root: bool, allchannels: bool) -> Self {
        Selector {
            root,
            allkeys: false,
            allchannels,
            allcommands: false,
            bits: [0; BITMAP_WORDS],
            firstargs: HashMap::new(),
            patterns: Vec::new(),
            channels: Vec::new(),
            alldbs: true,
            dbs: Vec::new(),
            rules: Vec::new(),
        }
    }

    fn bit(&self, id: usize) -> bool {
        id < BITMAP_WORDS * 64 && self.bits[id / 64] & (1u64 << (id % 64)) != 0
    }

    fn set_bit(&mut self, id: usize, value: bool) {
        if id >= BITMAP_WORDS * 64 {
            return;
        }
        if value {
            self.bits[id / 64] |= 1u64 << (id % 64);
        } else {
            self.bits[id / 64] &= !(1u64 << (id % 64));
            self.allcommands = false;
        }
    }

    /// Whether `+@all` (rather than `-@all`) is the base of the command rules.
    pub fn allows_future_commands(&self) -> bool {
        self.bit(FUTURE_BIT)
    }

    /// Allow or deny a command, and with it all of its subcommands.
    fn change_perm(&mut self, meta: &CmdMeta, allow: bool) {
        self.set_bit(meta.id, allow);
        self.firstargs.remove(&meta.id);
        for &sub in &meta.subs {
            self.set_bit(sub, allow);
        }
    }

    fn set_category(&mut self, cflag: u64, allow: bool) {
        for meta in TABLE.all() {
            if meta.categories & cflag != 0 {
                self.change_perm(meta, allow);
            }
        }
    }

    /// Record a rule, dropping earlier rules it supersedes (the same rule,
    /// or the rule's subcommands when it names a whole command).
    fn update_rules(&mut self, rule: &str, allow: bool) {
        let rule = rule.to_ascii_lowercase();
        self.rules.retain(|existing| {
            let name = &existing[1..];
            !(name == rule
                || (name.len() > rule.len()
                    && name.starts_with(rule.as_str())
                    && name.as_bytes()[rule.len()] == b'|'))
        });
        self.rules
            .push(format!("{}{}", if allow { '+' } else { '-' }, rule));
    }

    fn add_firstarg(&mut self, id: usize, arg: &str) {
        let list = self.firstargs.entry(id).or_default();
        if !list.iter().any(|a| a.eq_ignore_ascii_case(arg)) {
            list.push(arg.to_string());
        }
    }

    /// Apply one selector rule (Redis's ACLSetSelector).
    pub fn apply(&mut self, op: &[u8]) -> Result<(), RuleError> {
        let is = |word: &str| op.eq_ignore_ascii_case(word.as_bytes());
        if is("allkeys") || is("~*") {
            self.allkeys = true;
            self.patterns.clear();
        } else if is("resetkeys") {
            self.allkeys = false;
            self.patterns.clear();
        } else if is("allchannels") || is("&*") {
            self.allchannels = true;
            self.channels.clear();
        } else if is("resetchannels") {
            self.allchannels = false;
            self.channels.clear();
        } else if is("alldbs") {
            self.alldbs = true;
            self.dbs.clear();
        } else if is("resetdbs") {
            self.alldbs = false;
            self.dbs.clear();
        } else if op.len() >= 3 && op[..3].eq_ignore_ascii_case(b"db=") {
            self.dbs = parse_db_list(&op[3..])?;
            self.alldbs = false;
        } else if is("allcommands") || is("+@all") {
            self.bits = [u64::MAX; BITMAP_WORDS];
            self.allcommands = true;
            self.rules.clear();
            self.firstargs.clear();
        } else if is("nocommands") || is("-@all") {
            self.bits = [0; BITMAP_WORDS];
            self.allcommands = false;
            self.rules.clear();
            self.firstargs.clear();
        } else if op.first() == Some(&b'~') || op.first() == Some(&b'%') {
            self.add_key_pattern(op)?;
        } else if op.first() == Some(&b'&') {
            if self.allchannels {
                return Err(RuleError::ChannelAfterAll);
            }
            let pat = &op[1..];
            if has_space(pat) {
                return Err(RuleError::Syntax);
            }
            if !self.channels.iter().any(|c| c.as_slice() == pat) {
                self.channels.push(pat.to_vec());
            }
            self.allchannels = false;
        } else if op.len() >= 2 && (op[0] == b'+' || op[0] == b'-') && op[1] == b'@' {
            let name = String::from_utf8_lossy(&op[2..]);
            let cflag = category_flag(&name);
            if cflag == 0 {
                return Err(RuleError::UnknownCommand);
            }
            let allow = op[0] == b'+';
            self.update_rules(&format!("@{}", name), allow);
            self.set_category(cflag, allow);
        } else if op.first() == Some(&b'+') {
            self.allow_command(&String::from_utf8_lossy(&op[1..]))?;
        } else if op.first() == Some(&b'-') {
            let name = String::from_utf8_lossy(&op[1..]);
            let id = TABLE.lookup_rule(&name).ok_or(RuleError::UnknownCommand)?;
            let meta = TABLE.get(id);
            self.change_perm(meta, false);
            let full = meta.fullname.clone();
            self.update_rules(&full, false);
        } else {
            return Err(RuleError::Syntax);
        }
        Ok(())
    }

    fn add_key_pattern(&mut self, op: &[u8]) -> Result<(), RuleError> {
        if self.allkeys {
            return Err(RuleError::KeyAfterAll);
        }
        let mut perms = 0u8;
        let mut offset = 1;
        if op[0] == b'%' {
            let mut ok = true;
            while offset < op.len() {
                let c = op[offset].to_ascii_uppercase();
                if c == b'R' && perms & PERM_R == 0 {
                    perms |= PERM_R;
                } else if c == b'W' && perms & PERM_W == 0 {
                    perms |= PERM_W;
                } else if op[offset] == b'~' {
                    offset += 1;
                    break;
                } else {
                    ok = false;
                    break;
                }
                offset += 1;
            }
            if perms == 0 || !ok {
                return Err(RuleError::Syntax);
            }
        } else {
            perms = PERM_ALL;
        }
        let pattern = &op[offset.min(op.len())..];
        if has_space(pattern) {
            return Err(RuleError::Syntax);
        }
        match self.patterns.iter_mut().find(|p| p.pattern == pattern) {
            Some(existing) => existing.perms |= perms,
            None => self.patterns.push(KeyPattern {
                pattern: pattern.to_vec(),
                perms,
            }),
        }
        self.allkeys = false;
        Ok(())
    }

    /// `+cmd`, `+container|sub` or `+cmd|first-arg`.
    fn allow_command(&mut self, name: &str) -> Result<(), RuleError> {
        let Some((base, sub)) = name.rsplit_once('|') else {
            let id = TABLE.lookup_rule(name).ok_or(RuleError::UnknownCommand)?;
            let meta = TABLE.get(id);
            self.change_perm(meta, true);
            let full = meta.fullname.clone();
            self.update_rules(&full, true);
            return Ok(());
        };
        let id = TABLE.lookup_rule(base).ok_or(RuleError::UnknownCommand)?;
        let meta = TABLE.get(id);
        if meta.parent.is_some() {
            return Err(RuleError::FirstArgOfSubcommand);
        }
        if sub.is_empty() {
            return Err(RuleError::Syntax);
        }
        if meta.subs.is_empty() {
            // Deprecated in Redis, still supported: allow one first
            // argument of an otherwise blocked command (SELECT|0).
            self.add_firstarg(id, sub);
        } else {
            let sid = TABLE.lookup_rule(name).ok_or(RuleError::UnknownCommand)?;
            self.change_perm(TABLE.get(sid), true);
        }
        self.update_rules(name, true);
        Ok(())
    }

    /// The command rules as ACL GETUSER shows them: `+@all` or `-@all`
    /// followed by the recorded rules.
    pub fn describe_commands(&self) -> String {
        let mut out = String::from(if self.allows_future_commands() {
            "+@all"
        } else {
            "-@all"
        });
        for r in &self.rules {
            out.push(' ');
            out.push_str(r);
        }
        out
    }

    /// Key patterns as ACL GETUSER shows them.
    pub fn describe_keys(&self) -> Vec<u8> {
        if self.allkeys {
            return b"~*".to_vec();
        }
        let mut out = Vec::new();
        for (i, p) in self.patterns.iter().enumerate() {
            if i > 0 {
                out.push(b' ');
            }
            p.describe(&mut out);
        }
        out
    }

    /// Channel patterns as ACL GETUSER shows them.
    pub fn describe_channels(&self) -> Vec<u8> {
        if self.allchannels {
            return b"&*".to_vec();
        }
        let mut out = Vec::new();
        for (i, c) in self.channels.iter().enumerate() {
            if i > 0 {
                out.push(b' ');
            }
            out.push(b'&');
            out.extend_from_slice(c);
        }
        out
    }

    /// Database permissions as ACL GETUSER shows them.
    pub fn describe_databases(&self) -> String {
        if self.alldbs {
            "alldbs".to_string()
        } else if self.dbs.is_empty() {
            String::new()
        } else {
            self.db_list()
        }
    }

    fn db_list(&self) -> String {
        let ids: Vec<String> = self.dbs.iter().map(u32::to_string).collect();
        format!("db={}", ids.join(","))
    }

    /// The whole selector in ACL SETUSER syntax (ACL LIST / SAVE).
    pub fn describe(&self) -> Vec<u8> {
        let mut out = Vec::new();
        if self.allkeys {
            out.extend_from_slice(b"~* ");
        } else {
            for p in &self.patterns {
                p.describe(&mut out);
                out.push(b' ');
            }
        }
        if self.allchannels {
            out.extend_from_slice(b"&* ");
        } else {
            out.extend_from_slice(b"resetchannels ");
            for c in &self.channels {
                out.push(b'&');
                out.extend_from_slice(c);
                out.push(b' ');
            }
        }
        // alldbs is the default and not shown, as in Valkey.
        if !self.alldbs {
            if self.dbs.is_empty() {
                out.extend_from_slice(b"resetdbs ");
            } else {
                out.extend_from_slice(self.db_list().as_bytes());
                out.push(b' ');
            }
        }
        out.extend_from_slice(self.describe_commands().as_bytes());
        out
    }

    /// Replay the described command rules on a fresh selector; the bitmap
    /// must come out identical (a consistency check for tests).
    #[cfg(test)]
    pub fn command_bits_roundtrip(&self) -> bool {
        let mut fresh = Selector::new(false, false);
        for rule in self.describe_commands().split(' ') {
            if fresh.apply(rule.as_bytes()).is_err() {
                return false;
            }
        }
        fresh.bits == self.bits
    }

    pub fn can_run(&self, meta: &CmdMeta, args: &[Bytes]) -> bool {
        if self.allcommands || meta.no_auth || self.bit(meta.id) {
            return true;
        }
        let Some(allowed) = self.firstargs.get(&meta.id) else {
            return false;
        };
        let idx = if meta.parent.is_some() { 2 } else { 1 };
        args.get(idx)
            .is_some_and(|a| allowed.iter().any(|x| x.as_bytes().eq_ignore_ascii_case(a)))
    }

    fn key_allowed(&self, key: &[u8], perms: u8) -> bool {
        self.allkeys
            || self
                .patterns
                .iter()
                .any(|p| p.perms & perms == perms && glob::matches(&p.pattern, key))
    }

    /// Whether database `db` may be used.
    pub fn can_access_db(&self, db: usize) -> bool {
        self.alldbs || (db <= u32::MAX as usize && self.dbs.binary_search(&(db as u32)).is_ok())
    }

    /// Database permissions of a command run in database `db` (the first
    /// part of Valkey's ACLSelectorCheckCmd).
    fn check_databases(&self, meta: &CmdMeta, args: &[Bytes], db: usize) -> Result<(), Denied> {
        let denied = |pos: usize| Denied {
            reason: Reason::Database,
            pos,
            object: args.get(pos).cloned().unwrap_or_default(),
        };
        if meta.db_args != DbArgs::None {
            let dbnum = super::store::databases();
            for pos in meta.db_args.positions(args, dbnum) {
                let id = std::str::from_utf8(&args[pos])
                    .ok()
                    .and_then(|s| s.parse::<usize>().ok())
                    .unwrap_or(usize::MAX);
                if !self.can_access_db(id) {
                    return Err(denied(pos));
                }
            }
            // MOVE and COPY also read the current database's keys.
            if meta.has_keys && !self.can_access_db(db) {
                return Err(denied(0));
            }
        } else if meta.all_dbs {
            if (0..super::store::databases()).any(|i| !self.can_access_db(i)) {
                return Err(denied(0));
            }
        } else if meta.restrict_db && !self.can_access_db(db) {
            return Err(denied(0));
        }
        Ok(())
    }

    /// Valkey's ACLSelectorCheckCmd, for a command run in database `db`.
    pub fn check(
        &self,
        meta: &CmdMeta,
        args: &[Bytes],
        keys: &mut KeyCache,
        db: usize,
    ) -> Result<(), Denied> {
        if !self.alldbs {
            self.check_databases(meta, args, db)?;
        }
        if !self.can_run(meta, args) {
            return Err(Denied::command());
        }
        if !self.allkeys {
            for (pos, key, perms) in keys.get(meta, args) {
                if !self.key_allowed(key, *perms) {
                    return Err(Denied {
                        reason: Reason::Key,
                        pos: *pos,
                        object: key.clone(),
                    });
                }
            }
        }
        if !self.allchannels {
            for (pos, ch, is_pattern) in command_channels(meta.channels, args) {
                if !channel_in_list(&self.channels, ch, is_pattern) {
                    return Err(Denied {
                        reason: Reason::Channel,
                        pos,
                        object: ch.clone(),
                    });
                }
            }
        }
        Ok(())
    }

    /// Whether every key may be accessed with `perms` (SORT BY / GET).
    pub fn unrestricted_keys(&self, perms: u8) -> bool {
        self.allkeys
            || self
                .patterns
                .iter()
                .any(|p| p.perms & perms == perms && p.pattern == b"*")
    }

    /// Whether this selector allows every command, key, channel and
    /// database.
    pub fn unrestricted(&self) -> bool {
        self.allcommands && self.allkeys && self.allchannels && self.alldbs
    }
}
