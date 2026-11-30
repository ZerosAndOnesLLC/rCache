//! The command universe the ACL works on: every command and subcommand gets
//! a numeric id (its bit in a selector's command bitmap) and its ACL
//! categories.
//!
//! Redis commands come from `command_table.json` (the same data COMMAND INFO
//! reports, including the categories implied by command flags). rCache-only
//! commands (JSON.*, BF.*, ...) are described by [`EXTRAS`].

use std::collections::HashMap;
use std::sync::LazyLock;

use bytes::Bytes;

use super::selector::{PERM_ALL, PERM_R, PERM_W};

/// Words in a selector's command bitmap. Ids are assigned below
/// `FUTURE_BIT`, which only `+@all` / `allcommands` sets: it records that the
/// selector also allows commands added later.
pub const BITMAP_WORDS: usize = 16;
pub const FUTURE_BIT: usize = BITMAP_WORDS * 64 - 1;

/// ACL categories, in Redis's order (ACL CAT lists them this way), followed
/// by the categories of rCache's module-style commands.
pub const CATEGORIES: &[&str] = &[
    "keyspace",
    "read",
    "write",
    "set",
    "sortedset",
    "list",
    "hash",
    "string",
    "bitmap",
    "hyperloglog",
    "geo",
    "stream",
    "pubsub",
    "admin",
    "fast",
    "slow",
    "blocking",
    "dangerous",
    "connection",
    "transaction",
    "scripting",
    "pathhash",
    "json",
    "bloom",
    "cms",
    "topk",
    "ratelimit",
];

/// Category flag by name (case-insensitive, without `@`); 0 if unknown.
pub fn category_flag(name: &str) -> u64 {
    CATEGORIES
        .iter()
        .position(|c| c.eq_ignore_ascii_case(name))
        .map_or(0, |i| 1u64 << i)
}

fn flags_of(names: &[&str]) -> u64 {
    names.iter().map(|n| category_flag(n)).fold(0, |a, b| a | b)
}

/// Where an rCache-only command's keys are.
#[derive(Clone, Copy)]
pub enum ExtraKeys {
    None,
    /// The first argument, accessed with these permissions.
    First(u8),
    /// CMS.MERGE dest numkeys src [src ...]: dest is written, sources read.
    CmsMerge,
}

pub struct Extra {
    pub name: &'static str,
    pub categories: &'static [&'static str],
    pub keys: ExtraKeys,
}

const fn extra(name: &'static str, categories: &'static [&'static str], keys: ExtraKeys) -> Extra {
    Extra {
        name,
        categories,
        keys,
    }
}

const RD: ExtraKeys = ExtraKeys::First(PERM_R);
const WR: ExtraKeys = ExtraKeys::First(PERM_W);
const RW: ExtraKeys = ExtraKeys::First(PERM_ALL);

/// rCache commands with no Redis 7.2 definition.
pub static EXTRAS: &[Extra] = &[
    // Hash field expiration (Redis 7.4 categories).
    extra("HEXPIRE", &["write", "hash", "fast"], RW),
    extra("HPEXPIRE", &["write", "hash", "fast"], RW),
    extra("HEXPIREAT", &["write", "hash", "fast"], RW),
    extra("HPEXPIREAT", &["write", "hash", "fast"], RW),
    extra("HPERSIST", &["write", "hash", "fast"], RW),
    extra("HTTL", &["read", "hash", "fast"], RD),
    extra("HPTTL", &["read", "hash", "fast"], RD),
    extra("HEXPIRETIME", &["read", "hash", "fast"], RD),
    extra("HPEXPIRETIME", &["read", "hash", "fast"], RD),
    // Server introspection (Valkey 8.1).
    extra(
        "COMMANDLOG",
        &["admin", "slow", "dangerous"],
        ExtraKeys::None,
    ),
    // Namespaces switch and create whole keyspaces.
    extra(
        "NAMESPACE",
        &["keyspace", "slow", "dangerous"],
        ExtraKeys::None,
    ),
    // JSON.
    extra("JSON.SET", &["write", "json", "slow"], RW),
    extra("JSON.GET", &["read", "json", "slow"], RD),
    extra("JSON.DEL", &["write", "json", "slow"], RW),
    extra("JSON.NUMINCRBY", &["write", "json", "slow"], RW),
    extra("JSON.NUMMULTBY", &["write", "json", "slow"], RW),
    extra("JSON.STRAPPEND", &["write", "json", "slow"], RW),
    extra("JSON.ARRAPPEND", &["write", "json", "slow"], RW),
    extra("JSON.ARRLEN", &["read", "json", "slow"], RD),
    extra("JSON.ARRPOP", &["write", "json", "slow"], RW),
    extra("JSON.TYPE", &["read", "json", "slow"], RD),
    extra("JSON.OBJKEYS", &["read", "json", "slow"], RD),
    extra("JSON.OBJLEN", &["read", "json", "slow"], RD),
    extra("JSON.TOGGLE", &["write", "json", "slow"], RW),
    extra("JSON.CLEAR", &["write", "json", "slow"], RW),
    // Bloom filters.
    extra("BF.ADD", &["write", "bloom", "fast"], RW),
    extra("BF.MADD", &["write", "bloom", "fast"], RW),
    extra("BF.EXISTS", &["read", "bloom", "fast"], RD),
    extra("BF.MEXISTS", &["read", "bloom", "fast"], RD),
    extra("BF.RESERVE", &["write", "bloom", "fast"], WR),
    extra("BF.INFO", &["read", "bloom", "fast"], RD),
    // Count-min sketch.
    extra("CMS.INITBYDIM", &["write", "cms", "fast"], WR),
    extra("CMS.INITBYPROB", &["write", "cms", "fast"], WR),
    extra("CMS.INCRBY", &["write", "cms", "fast"], RW),
    extra("CMS.QUERY", &["read", "cms", "fast"], RD),
    extra("CMS.MERGE", &["write", "cms", "slow"], ExtraKeys::CmsMerge),
    extra("CMS.INFO", &["read", "cms", "fast"], RD),
    // Top-K.
    extra("TOPK.RESERVE", &["write", "topk", "fast"], WR),
    extra("TOPK.ADD", &["write", "topk", "fast"], RW),
    extra("TOPK.QUERY", &["read", "topk", "fast"], RD),
    extra("TOPK.LIST", &["read", "topk", "slow"], RD),
    extra("TOPK.COUNT", &["read", "topk", "fast"], RD),
    extra("TOPK.INFO", &["read", "topk", "fast"], RD),
    // Rate limiting.
    extra("RATELIMIT.CHECK", &["write", "ratelimit", "fast"], RW),
    extra("RATELIMIT.ACQUIRE", &["write", "ratelimit", "fast"], RW),
    extra("RATELIMIT.GET", &["read", "ratelimit", "fast"], RD),
    extra("RATELIMIT.RESET", &["write", "ratelimit", "fast"], WR),
];

/// How a command names pub/sub channels (Redis's channel spec table).
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Channels {
    None,
    /// Every argument is a channel being subscribed to.
    Subscribe,
    /// Every argument is a pattern being subscribed to.
    PatternSubscribe,
    /// The first argument is a channel published to.
    Publish,
}

/// Arguments naming database ids (Valkey's `get_dbid_args`), checked
/// against a selector's database permissions.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum DbArgs {
    None,
    /// SELECT db
    Select,
    /// SWAPDB db1 db2
    Swapdb,
    /// MOVE key db
    Move,
    /// COPY src dst [DB db] [REPLACE], every DB clause
    Copy,
}

impl DbArgs {
    /// Argument positions of the database ids in `args`, if the arguments
    /// are well formed and every id is below `dbnum` (otherwise the command
    /// fails on its own and no database is checked).
    pub fn positions(self, args: &[Bytes], dbnum: usize) -> Vec<usize> {
        let id_ok = |i: usize| {
            args.get(i)
                .and_then(|a| std::str::from_utf8(a).ok()?.parse::<i64>().ok())
                .is_some_and(|d| d >= 0 && (d as u64) < dbnum as u64)
        };
        match self {
            DbArgs::None => Vec::new(),
            DbArgs::Select if id_ok(1) => vec![1],
            DbArgs::Swapdb if id_ok(1) && id_ok(2) => vec![1, 2],
            DbArgs::Move if id_ok(2) => vec![2],
            DbArgs::Copy => {
                let mut out = Vec::new();
                let mut j = 3;
                while j < args.len() {
                    if args[j].eq_ignore_ascii_case(b"REPLACE") {
                        j += 1;
                    } else if args[j].eq_ignore_ascii_case(b"DB") && id_ok(j + 1) {
                        out.push(j + 1);
                        j += 2;
                    } else {
                        return Vec::new();
                    }
                }
                out
            }
            _ => Vec::new(),
        }
    }
}

pub struct CmdMeta {
    pub id: usize,
    /// Lower case, `container|sub` for subcommands.
    pub fullname: String,
    pub categories: u64,
    pub parent: Option<usize>,
    pub subs: Vec<usize>,
    /// AUTH, HELLO, QUIT, RESET: runnable whatever the user's command rules.
    pub no_auth: bool,
    pub channels: Channels,
    /// Redis arity (unknown for rCache-only commands).
    pub arity: Option<i64>,
    pub extra: Option<&'static Extra>,
    /// Arguments that name databases (SELECT, SWAPDB, MOVE, COPY).
    pub db_args: DbArgs,
    /// Touches every database (FLUSHALL).
    pub all_dbs: bool,
    /// Has real key arguments.
    pub has_keys: bool,
    /// Subject to the current database's permission: keyspace, read or
    /// write commands, and commands with keys.
    pub restrict_db: bool,
}

pub struct Table {
    pub cmds: Vec<CmdMeta>,
    /// Upper-case full name -> id.
    by_name: HashMap<String, usize>,
}

pub static TABLE: LazyLock<Table> = LazyLock::new(Table::build);

fn db_args_of(name: &str) -> DbArgs {
    match name {
        "SELECT" => DbArgs::Select,
        "SWAPDB" => DbArgs::Swapdb,
        "MOVE" => DbArgs::Move,
        "COPY" => DbArgs::Copy,
        _ => DbArgs::None,
    }
}

/// Whether a command definition has a key spec for real keys.
fn has_key_specs(def: &serde_json::Value) -> bool {
    def.get("key_specs")
        .and_then(|k| k.as_array())
        .is_some_and(|specs| {
            specs.iter().any(|s| {
                !s.get("flags")
                    .and_then(|f| f.as_array())
                    .is_some_and(|f| f.iter().any(|x| x.as_str() == Some("NOT_KEY")))
            })
        })
}

fn channels_of(name: &str) -> Channels {
    match name {
        "SUBSCRIBE" | "SSUBSCRIBE" => Channels::Subscribe,
        "PSUBSCRIBE" => Channels::PatternSubscribe,
        "PUBLISH" | "SPUBLISH" => Channels::Publish,
        _ => Channels::None,
    }
}

impl Table {
    fn build() -> Self {
        let defs = crate::command::command_info::table();
        let has_flag = |def: &serde_json::Value, flag: &str| {
            def.get("command_flags")
                .and_then(|f| f.as_array())
                .is_some_and(|a| a.iter().any(|x| x.as_str() == Some(flag)))
        };
        let mut names: Vec<&String> = defs
            .iter()
            .filter(|(_, d)| !has_flag(d, "ONLY_SENTINEL"))
            .map(|(k, _)| k)
            .collect();
        names.sort();
        let mut table = Table {
            cmds: Vec::new(),
            by_name: HashMap::new(),
        };
        let categories = |def: &serde_json::Value| -> u64 {
            crate::command::command_info::acl_categories(def)
                .iter()
                .map(|c| category_flag(c.trim_start_matches('@')))
                .fold(0, |a, b| a | b)
        };
        let keyspace_flags = flags_of(&["keyspace", "read", "write"]);
        // Containers sort before their subcommands ("ACL" < "ACL|CAT").
        for name in names {
            let def = &defs[name];
            let parent = name
                .split_once('|')
                .and_then(|(p, _)| table.by_name.get(p).copied());
            let id = table.cmds.len();
            let cats = categories(def);
            let has_keys = has_key_specs(def);
            table.cmds.push(CmdMeta {
                id,
                fullname: name.to_ascii_lowercase(),
                categories: cats,
                parent,
                subs: Vec::new(),
                no_auth: has_flag(def, "NO_AUTH"),
                channels: channels_of(name),
                arity: def.get("arity").and_then(|a| a.as_i64()),
                extra: None,
                db_args: db_args_of(name),
                all_dbs: has_flag(def, "ALL_DBS"),
                has_keys,
                restrict_db: has_keys || cats & keyspace_flags != 0,
            });
            if let Some(p) = parent {
                table.cmds[p].subs.push(id);
            }
            table.by_name.insert(name.clone(), id);
        }
        for e in EXTRAS {
            if table.by_name.contains_key(e.name) {
                continue;
            }
            let id = table.cmds.len();
            let mut cats = flags_of(e.categories);
            if cats & category_flag("fast") == 0 {
                cats |= category_flag("slow");
            }
            let has_keys = !matches!(e.keys, ExtraKeys::None);
            table.cmds.push(CmdMeta {
                id,
                fullname: e.name.to_ascii_lowercase(),
                categories: cats,
                parent: None,
                subs: Vec::new(),
                no_auth: false,
                channels: Channels::None,
                arity: None,
                extra: Some(e),
                db_args: DbArgs::None,
                all_dbs: false,
                has_keys,
                restrict_db: has_keys || cats & keyspace_flags != 0,
            });
            table.by_name.insert(e.name.to_string(), id);
        }
        assert!(
            table.cmds.len() < FUTURE_BIT,
            "ACL command bitmap too small"
        );
        table
    }

    /// Top-level commands followed by their subcommands, in name order.
    pub fn all(&self) -> impl Iterator<Item = &CmdMeta> {
        self.cmds.iter()
    }

    pub fn get(&self, id: usize) -> &CmdMeta {
        &self.cmds[id]
    }

    /// Look up a rule's command name, `cmd` or `container|sub`
    /// (case-insensitive), as Redis's lookupCommandBySdsLogic does: a
    /// `|sub` part is only valid on a container command.
    pub fn lookup_rule(&self, name: &str) -> Option<usize> {
        let mut parts = name.split('|');
        let base = parts.next()?;
        let sub = parts.next();
        if parts.next().is_some() {
            return None;
        }
        let id = *self.by_name.get(&base.to_ascii_uppercase())?;
        match sub {
            None => Some(id),
            Some(_) if self.cmds[id].subs.is_empty() => None,
            Some(s) => self
                .by_name
                .get(&format!("{}|{}", base, s).to_ascii_uppercase())
                .copied(),
        }
    }

    /// The command (or subcommand) `args` runs. `upper` is `args[0]` in upper
    /// case. An unknown subcommand resolves to its container.
    pub fn resolve(&self, upper: &str, args: &[Bytes]) -> Option<&CmdMeta> {
        let meta = &self.cmds[*self.by_name.get(upper)?];
        if meta.subs.is_empty() || args.len() < 2 {
            return Some(meta);
        }
        let sub = String::from_utf8_lossy(&args[1]);
        let full = format!("{}|{}", upper, sub.to_ascii_uppercase());
        Some(match self.by_name.get(&full) {
            Some(&id) => &self.cmds[id],
            None => meta,
        })
    }

    /// Like [`Table::resolve`], but an unknown subcommand is not found (as
    /// Redis's lookupCommand).
    pub fn resolve_strict(&self, upper: &str, args: &[Bytes]) -> Option<&CmdMeta> {
        let meta = self.resolve(upper, args)?;
        if !meta.subs.is_empty() && args.len() >= 2 {
            return None;
        }
        Some(meta)
    }
}
