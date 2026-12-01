//! Runtime configuration: the values behind CONFIG GET / SET / INFO.
//!
//! Every parameter Valkey 9.2.1 has is known (see `params.rs`), validated
//! the way Valkey validates it and reported with the same metadata by
//! CONFIG INFO. Initialised once from the command-line `Config`. Values read
//! on hot paths (eviction, command log, output-buffer limits) live in
//! atomics; everything else is kept as the canonical string Valkey would
//! return. Parameters for features rCache does not implement (replication,
//! cluster, TLS tuning, ...) are accepted and stored so clients and tooling
//! that set them keep working; FEATURES.md lists which ones take effect.

mod params;

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU8, AtomicU64, AtomicUsize, Ordering};
use std::sync::{OnceLock, RwLock};

use crate::config::Config;
use params::PARAMS;

/// How a parameter's value is parsed and validated (Valkey's config types).
#[derive(Clone, Copy)]
pub(crate) enum Kind {
    Bool,
    /// Integer within an inclusive range.
    Int(i128, i128),
    /// Byte size (k/kb/m/mb/g/gb suffixes); a negative lower bound also
    /// allows plain negative integers (Valkey's SIGNED_MEMORY_CONFIG).
    Memory(i128, i128),
    /// Byte size, or a percentage written `N%` (stored negated, as Valkey
    /// does, so the lower bound is minus the largest percentage).
    MemoryOrPercent(i128, i128),
    /// Octal integer (unixsocketperm).
    Octal(i128, i128),
    Enum(&'static [&'static str]),
    /// Space-separated set of enum values (shutdown-on-sigterm).
    EnumMulti(&'static [&'static str]),
    Str,
    /// Values with their own syntax (save, bind, client-output-buffer-limit, ...).
    Special,
}

/// Parameter flags (Valkey's config flags).
pub(crate) mod flags {
    pub const NONE: u16 = 0;
    pub const IMMUTABLE: u16 = 1;
    pub const SENSITIVE: u16 = 1 << 1;
    pub const DEBUG: u16 = 1 << 2;
    pub const MULTI_ARG: u16 = 1 << 3;
    pub const HIDDEN: u16 = 1 << 4;
    pub const PROTECTED: u16 = 1 << 5;
    pub const DENY_LOADING: u16 = 1 << 6;
}
use flags::*;

/// CONFIG INFO flag names, in Valkey's order.
const FLAG_NAMES: &[(u16, &str)] = &[
    (IMMUTABLE, "immutable"),
    (SENSITIVE, "sensitive"),
    (DEBUG, "debug"),
    (MULTI_ARG, "multi-arg"),
    (HIDDEN, "hidden"),
    (PROTECTED, "protected"),
    (DENY_LOADING, "deny-loading"),
];

pub(crate) struct Param {
    name: &'static str,
    alias: Option<&'static str>,
    kind: Kind,
    flags: u16,
    default: &'static str,
}

/// Settings Valkey can change at runtime but rCache fixes at startup: the
/// current value is accepted (a no-op) so a CONFIG GET/SET round trip works.
const FIXED_AT_STARTUP: &[&str] = &["appendonly", "tls-port", "unixsocket", "cluster-enabled"];

/// `save` was set to "" (by CONFIG SET or at startup): SHUTDOWN does not
/// save unless told to. rCache's own default (no automatic snapshots) still
/// saves on SHUTDOWN, as it always has.
static SAVING_DISABLED: AtomicBool = AtomicBool::new(false);

pub fn saving_disabled() -> bool {
    SAVING_DISABLED.load(Ordering::Relaxed)
}

/// Error reply for writes refused by min-replicas-to-write.
pub const NOREPLICAS: &str = "NOREPLICAS Not enough good replicas to write.";

/// Output-buffer limit classes (CLIENT LIST / client-output-buffer-limit).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum ClientClass {
    Normal = 0,
    Replica = 1,
    Pubsub = 2,
}

/// One class's client-output-buffer-limit: bytes (0 = none) and seconds.
#[derive(Clone, Copy, Default, Debug, PartialEq, Eq)]
pub struct ObufLimit {
    pub hard: u64,
    pub soft: u64,
    pub soft_seconds: u64,
}

/// Command log types (COMMANDLOG GET <count> <type>).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum LogType {
    Slow = 0,
    LargeRequest = 1,
    LargeReply = 2,
}

pub struct RuntimeConfig {
    maxmemory: AtomicUsize,
    maxmemory_samples: AtomicUsize,
    lfu_log_factor: AtomicU64,
    lfu_decay_time: AtomicU64,
    /// Command log thresholds (-1 disables) and lengths, by `LogType`.
    log_threshold: [AtomicI64; 3],
    log_max_len: [AtomicUsize; 3],
    min_replicas_to_write: AtomicI64,
    min_replicas_max_lag: AtomicI64,
    /// client-output-buffer-limit: hard, soft, soft seconds per class.
    obuf: [[AtomicU64; 3]; 3],
    /// maxmemory-clients: bytes, or a negative percentage of maxmemory.
    maxmemory_clients: AtomicI64,
    client_query_buffer_limit: AtomicUsize,
    proto_max_bulk_len: AtomicI64,
    /// rdb-key-save-delay: microseconds a save waits per key (tests).
    rdb_key_save_delay: AtomicI64,
    latency_tracking: AtomicBool,
    /// zset-max-listpack-entries / -value, read when a sorted set grows.
    zset_max_listpack_entries: AtomicI64,
    zset_max_listpack_value: AtomicI64,
    values: RwLock<BTreeMap<&'static str, String>>,
    /// Every parameter's value as `int` reads it (0 if not a number),
    /// indexed like PARAMS: lock-free reads for the hot paths.
    ints: Box<[AtomicI64]>,
    /// maxmemory-policy, as an index into MAXMEMORY_POLICIES.
    maxmemory_policy: AtomicU8,
}

/// The maxmemory-policy values.
const MAXMEMORY_POLICIES: [&str; 8] = [
    "noeviction",
    "allkeys-lru",
    "volatile-lru",
    "allkeys-lfu",
    "volatile-lfu",
    "allkeys-random",
    "volatile-random",
    "volatile-ttl",
];

fn policy_index(name: &str) -> u8 {
    MAXMEMORY_POLICIES
        .iter()
        .position(|p| p.eq_ignore_ascii_case(name))
        .unwrap_or(0) as u8
}

static RUNTIME: OnceLock<RuntimeConfig> = OnceLock::new();

/// Initialise from the command-line configuration, then apply the generic
/// `--name value` settings it collected. Later calls are ignored.
pub fn init(cfg: &Config) -> Result<(), String> {
    let rc = RuntimeConfig::from_config(cfg);
    for (name, value) in &cfg.extra {
        rc.set_startup(name, value)
            .map_err(|e| format!("'{} \"{}\"'\n{}", name, value, e))?;
    }
    let _ = RUNTIME.set(rc);
    Ok(())
}

/// Whether writes are currently refused for lack of good replicas.
pub fn too_few_replicas() -> bool {
    try_get().is_some_and(RuntimeConfig::too_few_replicas)
}

/// The runtime configuration, if the server initialised it.
pub fn try_get() -> Option<&'static RuntimeConfig> {
    RUNTIME.get()
}

/// The runtime configuration. Falls back to defaults if `init` was not
/// called (unit tests that construct handlers directly).
pub fn get() -> &'static RuntimeConfig {
    RUNTIME.get_or_init(|| RuntimeConfig::from_config(&Config::default()))
}

/// Replaces the client listeners (CONFIG SET port / bind); `Err` leaves
/// them unchanged.
pub type ListenHook = Box<dyn Fn(&str, u16) -> Result<(), ()> + Send + Sync>;

static LISTEN_HOOK: OnceLock<ListenHook> = OnceLock::new();

/// Installed by the server once it listens.
pub fn set_listen_hook(hook: ListenHook) {
    let _ = LISTEN_HOOK.set(hook);
}

/// The parameter called `name` (canonical name or alias, any case).
fn param(name: &str) -> Option<&'static Param> {
    param_index(name).map(|i| &PARAMS[i])
}

/// Position in PARAMS of the parameter called `name` (canonical name or
/// alias, any case), without allocating.
fn param_index(name: &str) -> Option<usize> {
    let lower = |b: &u8| b.to_ascii_lowercase();
    if let Ok(i) =
        PARAMS.binary_search_by(|p| p.name.bytes().cmp(name.as_bytes().iter().map(lower)))
    {
        return Some(i);
    }
    PARAMS
        .iter()
        .position(|p| p.alias.is_some_and(|a| a.eq_ignore_ascii_case(name)))
}

/// Whether CONFIG SET of `name` carries a secret (redacted in MONITOR and
/// the command log).
pub fn is_sensitive(name: &[u8]) -> bool {
    std::str::from_utf8(name)
        .ok()
        .and_then(param)
        .is_some_and(|p| p.flags & SENSITIVE != 0)
}

/// Valkey's `memtoull`: a byte count with an optional unit.
fn parse_memory(s: &str) -> Option<u64> {
    let lower = s.to_ascii_lowercase();
    let (num, mult) = [
        ("gb", 1u64 << 30),
        ("g", 1_000_000_000),
        ("mb", 1 << 20),
        ("m", 1_000_000),
        ("kb", 1 << 10),
        ("k", 1000),
        ("b", 1),
    ]
    .iter()
    .find_map(|(suffix, m)| lower.strip_suffix(suffix).map(|n| (n.to_string(), *m)))
    .unwrap_or((lower.clone(), 1));
    if num.is_empty() || !num.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    num.parse::<u64>().ok()?.checked_mul(mult)
}

/// Valkey's `string2ll`: no sign on zero-padded or empty input, no spaces.
fn parse_ll(s: &str) -> Option<i64> {
    let digits = s.strip_prefix('-').unwrap_or(s);
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    if digits.len() > 1 && digits.starts_with('0') {
        return None;
    }
    s.parse().ok()
}

/// Split a MULTI_ARG value the way Valkey does (whitespace, quotes).
fn split_args(raw: &str) -> Option<Vec<String>> {
    crate::protocol::request::split_args(raw.as_bytes()).map(|v| {
        v.into_iter()
            .map(|b| String::from_utf8_lossy(&b).into_owned())
            .collect()
    })
}

/// Parse `client-output-buffer-limit`: groups of `class hard soft seconds`.
fn parse_obuf(raw: &str) -> Result<Vec<(ClientClass, ObufLimit)>, &'static str> {
    let args = split_args(raw).ok_or("Wrong number of arguments in buffer limit configuration.")?;
    if args.len() % 4 != 0 {
        return Err("Wrong number of arguments in buffer limit configuration.");
    }
    let mut out = Vec::new();
    for group in args.chunks(4) {
        let class = match group[0].to_ascii_lowercase().as_str() {
            "normal" => ClientClass::Normal,
            "replica" | "slave" => ClientClass::Replica,
            "pubsub" => ClientClass::Pubsub,
            _ => return Err("Invalid client class specified in buffer limit configuration."),
        };
        let bad = "Error in hard, soft or soft_seconds setting in buffer limit configuration.";
        let hard = parse_memory(&group[1]).ok_or(bad)?;
        let soft = parse_memory(&group[2]).ok_or(bad)?;
        let soft_seconds = parse_ll(&group[3]).filter(|&s| s >= 0).ok_or(bad)? as u64;
        out.push((
            class,
            ObufLimit {
                hard,
                soft,
                soft_seconds,
            },
        ));
    }
    Ok(out)
}

fn render_obuf(limits: &[ObufLimit; 3]) -> String {
    ["normal", "slave", "pubsub"]
        .iter()
        .zip(limits)
        .map(|(name, l)| format!("{} {} {} {}", name, l.hard, l.soft, l.soft_seconds))
        .collect::<Vec<_>>()
        .join(" ")
}

/// Canonical value of a special parameter, or Valkey's error text.
fn special_value(rc: &RuntimeConfig, p: &Param, raw: &str) -> Result<String, String> {
    match p.name {
        "save" => {
            if raw.trim().is_empty() {
                return Ok(String::new());
            }
            let args = split_args(raw).ok_or("Invalid save parameters")?;
            if args.len() % 2 != 0 {
                return Err("Invalid save parameters".into());
            }
            let mut out = Vec::new();
            for (i, a) in args.iter().enumerate() {
                let v: i64 = a.parse().map_err(|_| "Invalid save parameters")?;
                if (i % 2 == 0 && v < 1) || (i % 2 == 1 && v < 0) {
                    return Err("Invalid save parameters".into());
                }
                out.push(v.to_string());
            }
            Ok(out.join(" "))
        }
        "client-output-buffer-limit" => {
            let parsed = parse_obuf(raw)?;
            let mut limits = rc.obuf_limits();
            for (class, limit) in parsed {
                limits[class as usize] = limit;
            }
            Ok(render_obuf(&limits))
        }
        "oom-score-adj-values" => {
            let args = split_args(raw).unwrap_or_default();
            if args.len() != 3 {
                return Err("wrong number of arguments".into());
            }
            let mut out = Vec::new();
            for a in &args {
                match a.parse::<i64>() {
                    Ok(v) if (-2000..=2000).contains(&v) => out.push(v.to_string()),
                    _ => {
                        return Err(
                            "Invalid oom-score-adj-values, elements must be between -2000 and 2000."
                                .into(),
                        );
                    }
                }
            }
            Ok(out.join(" "))
        }
        "latency-tracking-info-percentiles" => {
            let args = split_args(raw).unwrap_or_default();
            let mut out = Vec::new();
            for a in &args {
                match a.parse::<f64>() {
                    Ok(v) if (0.0..=100.0).contains(&v) => out.push(v.to_string()),
                    _ => {
                        return Err(
                            "latency-tracking-info-percentiles parameters should sit between [0.0,100.0]"
                                .into(),
                        );
                    }
                }
            }
            Ok(out.join(" "))
        }
        "notify-keyspace-events" => match crate::notification::parse_flags(raw) {
            Some(flags) => Ok(crate::notification::flags_to_string(flags)),
            None => Err("Invalid event class character. Use 'Ag$lshzxeKEtmdnp'.".into()),
        },
        "bind" => {
            // Empty: no TCP listener.
            let args = split_args(raw).ok_or("Invalid bind address")?;
            if args.len() > 16 {
                return Err("Too many bind addresses specified.".into());
            }
            Ok(args.join(" "))
        }
        _ => Ok(split_args(raw).map(|a| a.join(" ")).unwrap_or_default()),
    }
}

/// Validate `raw` for `p` and return the value CONFIG GET will report.
fn canonical(rc: &RuntimeConfig, p: &Param, raw: &str) -> Result<String, String> {
    let range_err =
        |lo: i128, hi: i128| format!("argument must be between {lo} and {hi} inclusive");
    let check = |v: i128, lo: i128, hi: i128| {
        if v < lo || v > hi {
            Err(range_err(lo, hi))
        } else {
            Ok(v.to_string())
        }
    };
    match p.kind {
        Kind::Bool => match raw.to_ascii_lowercase().as_str() {
            "yes" => Ok("yes".into()),
            "no" => Ok("no".into()),
            _ => Err("argument must be 'yes' or 'no'".into()),
        },
        Kind::Int(lo, hi) => {
            let v = parse_ll(raw).ok_or("argument couldn't be parsed into an integer")?;
            check(v as i128, lo, hi)
        }
        Kind::Memory(lo, hi) => {
            let v = match parse_memory(raw) {
                Some(v) => v as i128,
                None if lo < 0 => parse_ll(raw).ok_or("argument must be a memory value")? as i128,
                None => return Err("argument must be a memory value".into()),
            };
            check(v, lo, hi)
        }
        Kind::MemoryOrPercent(lo, hi) => {
            if let Some(pct) = raw.strip_suffix('%')
                && raw.len() > 1
                && let Some(v) = parse_ll(pct).filter(|v| *v >= 0)
            {
                if -(v as i128) < lo {
                    return Err(format!(
                        "percentage argument must be less or equal to {}",
                        -lo
                    ));
                }
                return Ok(format!("{v}%"));
            }
            let v = parse_memory(raw).ok_or("argument must be a memory or percent value")?;
            check(v as i128, lo, hi)
        }
        Kind::Octal(lo, hi) => {
            let v = i64::from_str_radix(raw, 8)
                .map_err(|_| "argument couldn't be parsed as an octal number")?
                as i128;
            if v < lo || v > hi {
                return Err(format!(
                    "argument must be between {:o} and {:o} inclusive",
                    lo, hi
                ));
            }
            Ok(format!("{:o}", v))
        }
        Kind::Enum(opts) | Kind::EnumMulti(opts) => {
            let words: Vec<String> = if matches!(p.kind, Kind::EnumMulti(_)) {
                split_args(raw)
                    .unwrap_or_default()
                    .iter()
                    .map(|w| w.to_ascii_lowercase())
                    .collect()
            } else {
                vec![raw.to_ascii_lowercase()]
            };
            if words.is_empty() || words.iter().any(|w| !opts.contains(&w.as_str())) {
                return Err(format!(
                    "argument(s) must be one of the following: {}",
                    opts.join(", ")
                ));
            }
            if words.contains(&"save".to_string()) && words.contains(&"nosave".to_string()) {
                return Err("shutdown options SAVE and NOSAVE can't be used simultaneously".into());
            }
            // Multi-value enums are reported in the enum's own order.
            Ok(opts
                .iter()
                .filter(|o| words.iter().any(|w| w == *o))
                .copied()
                .collect::<Vec<_>>()
                .join(" "))
        }
        Kind::Str if p.name == "priority-subnets" => crate::server::admission::parse_subnets(raw)
            .map(|_| raw.to_string())
            .ok_or_else(|| "Invalid IP address or CIDR subnet in priority-subnets".to_string()),
        Kind::Str => Ok(raw.to_string()),
        Kind::Special => special_value(rc, p, raw),
    }
}

impl RuntimeConfig {
    fn from_config(cfg: &Config) -> Self {
        let mut v: BTreeMap<&'static str, String> = PARAMS
            .iter()
            .map(|p| (p.name, p.default.to_string()))
            .collect();
        let yn = |b: bool| if b { "yes" } else { "no" }.to_string();
        let mut put = |k: &'static str, val: String| {
            debug_assert!(param(k).is_some(), "unknown parameter {k}");
            v.insert(k, val);
        };
        put("port", cfg.port.to_string());
        put("bind", cfg.bind.clone());
        put("databases", cfg.databases.to_string());
        put(
            "dir",
            std::env::current_dir()
                .map(|d| d.display().to_string())
                .unwrap_or_default(),
        );
        put("dbfilename", cfg.rdb_filename.clone());
        put("appendfilename", cfg.aof_filename.clone());
        put("appendonly", yn(cfg.aof_enabled));
        put("tls-port", cfg.tls_port.unwrap_or(0).to_string());
        put(
            "tls-cert-file",
            cfg.tls_cert_file.clone().unwrap_or_default(),
        );
        put("tls-key-file", cfg.tls_key_file.clone().unwrap_or_default());
        put("maxmemory", cfg.maxmemory.to_string());
        put("maxmemory-policy", cfg.maxmemory_policy.clone());
        put("maxmemory-samples", cfg.maxmemory_samples.to_string());
        put("lfu-log-factor", cfg.lfu_log_factor.to_string());
        put("lfu-decay-time", cfg.lfu_decay_time.to_string());
        put(
            "commandlog-execution-slower-than",
            cfg.slowlog_log_slower_than.to_string(),
        );
        put(
            "commandlog-slow-execution-max-len",
            cfg.slowlog_max_len.to_string(),
        );
        put("requirepass", cfg.requirepass.clone().unwrap_or_default());
        put("aclfile", cfg.acl.aclfile.clone().unwrap_or_default());
        put("acllog-max-len", cfg.acl.log_max_len.to_string());
        put(
            "acl-pubsub-default",
            if cfg.acl.pubsub_default_all {
                "allchannels"
            } else {
                "resetchannels"
            }
            .into(),
        );
        put("appendfsync", cfg.appendfsync.clone());
        put("hz", cfg.hz.to_string());
        put("protected-mode", yn(cfg.protected_mode));
        put("lua-enable-insecure-api", yn(cfg.lua_enable_insecure_api));
        put("maxclients", cfg.maxclients.to_string());
        // rCache has no automatic snapshots.
        put("save", String::new());

        let num = |name: &str| -> i64 { v.get(name).and_then(|s| s.parse().ok()).unwrap_or(0) };
        let obuf = std::array::from_fn(|_| std::array::from_fn(|_| AtomicU64::new(0)));
        let rc = Self {
            maxmemory: AtomicUsize::new(cfg.maxmemory),
            maxmemory_samples: AtomicUsize::new(cfg.maxmemory_samples),
            lfu_log_factor: AtomicU64::new(cfg.lfu_log_factor),
            lfu_decay_time: AtomicU64::new(cfg.lfu_decay_time),
            log_threshold: [
                AtomicI64::new(cfg.slowlog_log_slower_than),
                AtomicI64::new(num("commandlog-request-larger-than")),
                AtomicI64::new(num("commandlog-reply-larger-than")),
            ],
            log_max_len: [
                AtomicUsize::new(cfg.slowlog_max_len),
                AtomicUsize::new(num("commandlog-large-request-max-len") as usize),
                AtomicUsize::new(num("commandlog-large-reply-max-len") as usize),
            ],
            min_replicas_to_write: AtomicI64::new(num("min-replicas-to-write")),
            min_replicas_max_lag: AtomicI64::new(num("min-replicas-max-lag")),
            obuf,
            maxmemory_clients: AtomicI64::new(0),
            client_query_buffer_limit: AtomicUsize::new(num("client-query-buffer-limit") as usize),
            proto_max_bulk_len: AtomicI64::new(num("proto-max-bulk-len")),
            rdb_key_save_delay: AtomicI64::new(num("rdb-key-save-delay")),
            latency_tracking: AtomicBool::new(v.get("latency-tracking").is_none_or(|s| s == "yes")),
            zset_max_listpack_entries: AtomicI64::new(num("zset-max-listpack-entries")),
            zset_max_listpack_value: AtomicI64::new(num("zset-max-listpack-value")),
            values: RwLock::new(BTreeMap::new()),
            ints: PARAMS.iter().map(|p| AtomicI64::new(num(p.name))).collect(),
            maxmemory_policy: AtomicU8::new(policy_index(
                v.get("maxmemory-policy").map_or("", |s| s.as_str()),
            )),
        };
        crate::storage::set_maxmemory_policy(rc.maxmemory_policy_name());
        if let Some(obuf) = v.get("client-output-buffer-limit")
            && let Ok(parsed) = parse_obuf(obuf)
        {
            for (class, l) in parsed {
                rc.store_obuf(class, l);
            }
        }
        if let Ok(mut values) = rc.values.write() {
            *values = v;
        }
        rc
    }

    pub fn maxmemory(&self) -> usize {
        self.maxmemory.load(Ordering::Relaxed)
    }
    pub fn maxmemory_samples(&self) -> usize {
        self.maxmemory_samples.load(Ordering::Relaxed)
    }
    pub fn lfu_log_factor(&self) -> u64 {
        self.lfu_log_factor.load(Ordering::Relaxed)
    }
    pub fn lfu_decay_time(&self) -> u64 {
        self.lfu_decay_time.load(Ordering::Relaxed)
    }

    /// Command log threshold (microseconds or bytes); negative disables.
    pub fn log_threshold(&self, t: LogType) -> i64 {
        self.log_threshold[t as usize].load(Ordering::Relaxed)
    }
    pub fn log_max_len(&self, t: LogType) -> usize {
        self.log_max_len[t as usize].load(Ordering::Relaxed)
    }

    fn store_obuf(&self, class: ClientClass, l: ObufLimit) {
        let slot = &self.obuf[class as usize];
        slot[0].store(l.hard, Ordering::Relaxed);
        slot[1].store(l.soft, Ordering::Relaxed);
        slot[2].store(l.soft_seconds, Ordering::Relaxed);
    }

    /// The output-buffer limit of a client class.
    pub fn obuf_limit(&self, class: ClientClass) -> ObufLimit {
        let slot = &self.obuf[class as usize];
        ObufLimit {
            hard: slot[0].load(Ordering::Relaxed),
            soft: slot[1].load(Ordering::Relaxed),
            soft_seconds: slot[2].load(Ordering::Relaxed),
        }
    }

    fn obuf_limits(&self) -> [ObufLimit; 3] {
        [
            self.obuf_limit(ClientClass::Normal),
            self.obuf_limit(ClientClass::Replica),
            self.obuf_limit(ClientClass::Pubsub),
        ]
    }

    /// maxmemory-clients in bytes (a percentage is of maxmemory); 0 = off.
    pub fn maxmemory_clients(&self) -> u64 {
        let v = self.maxmemory_clients.load(Ordering::Relaxed);
        if v >= 0 {
            v as u64
        } else {
            (self.maxmemory() as u64).saturating_mul(v.unsigned_abs()) / 100
        }
    }

    pub fn client_query_buffer_limit(&self) -> usize {
        self.client_query_buffer_limit.load(Ordering::Relaxed)
    }

    /// (zset-max-listpack-entries, zset-max-listpack-value).
    pub fn zset_listpack_limits(&self) -> (i64, i64) {
        (
            self.zset_max_listpack_entries.load(Ordering::Relaxed),
            self.zset_max_listpack_value.load(Ordering::Relaxed),
        )
    }

    /// latency-tracking: per-command latency histograms are kept.
    pub fn latency_tracking(&self) -> bool {
        self.latency_tracking.load(Ordering::Relaxed)
    }

    /// latency-tracking-info-percentiles.
    pub fn latency_percentiles(&self) -> Vec<f64> {
        self.value("latency-tracking-info-percentiles")
            .unwrap_or_default()
            .split_whitespace()
            .filter_map(|p| p.parse().ok())
            .collect()
    }

    /// Largest bulk argument a client may send.
    pub fn proto_max_bulk_len(&self) -> i64 {
        self.proto_max_bulk_len.load(Ordering::Relaxed)
    }

    /// rdb-key-save-delay: microseconds a background save waits after each
    /// key (negative: 1µs once every that many keys, as Valkey's
    /// `debugDelay`).
    pub fn rdb_key_save_delay(&self) -> i64 {
        self.rdb_key_save_delay.load(Ordering::Relaxed)
    }

    /// Writes are refused for lack of good replicas (Redis's
    /// `checkGoodReplicasStatus`). rCache has no replicas, so any
    /// min-replicas-to-write requirement (with a max lag set) is unmet.
    pub fn too_few_replicas(&self) -> bool {
        self.min_replicas_to_write.load(Ordering::Relaxed) > 0
            && self.min_replicas_max_lag.load(Ordering::Relaxed) > 0
    }

    /// Current string value of a parameter (canonical name or alias).
    pub fn value(&self, name: &str) -> Option<String> {
        let p = param(name)?;
        self.values.read().ok()?.get(p.name).cloned()
    }

    /// Integer value of a parameter, for encoding thresholds and similar
    /// (0 if it is not a number).
    pub fn int(&self, name: &str) -> i64 {
        param_index(name).map_or(0, |i| self.ints[i].load(Ordering::Relaxed))
    }

    /// lua-time-limit (busy-reply-threshold) in milliseconds.
    pub fn lua_time_limit_ms(&self) -> u64 {
        self.int("lua-time-limit").max(0) as u64
    }

    /// Parameters (and aliases) matching any of the glob patterns, sorted by
    /// name. Hidden parameters only match their exact name.
    fn matching(&self, patterns: &[String]) -> BTreeMap<&'static str, &'static Param> {
        let mut out = BTreeMap::new();
        let patterns: Vec<String> = patterns.iter().map(|p| p.to_ascii_lowercase()).collect();
        for p in PARAMS {
            for name in std::iter::once(p.name).chain(p.alias) {
                if patterns.iter().any(|pat| {
                    if p.flags & HIDDEN != 0 {
                        pat == name
                    } else {
                        crate::storage::db::glob_match(pat, name)
                    }
                }) {
                    out.insert(name, p);
                }
            }
        }
        out
    }

    /// CONFIG GET with one or more glob patterns: (name, value) pairs,
    /// including aliases whose name matches.
    pub fn get_matching(&self, patterns: &[String]) -> Vec<(String, String)> {
        let Ok(values) = self.values.read() else {
            return Vec::new();
        };
        self.matching(patterns)
            .into_iter()
            .map(|(name, p)| {
                (
                    name.to_string(),
                    values.get(p.name).cloned().unwrap_or_default(),
                )
            })
            .collect()
    }

    /// CONFIG INFO: name, type, flags, alias and range or values of every
    /// parameter matching the patterns.
    pub fn info_matching(&self, patterns: &[String]) -> Vec<ConfigInfo> {
        self.matching(patterns)
            .into_iter()
            .map(|(name, p)| {
                let is_alias = name != p.name;
                let mut flags: Vec<&'static str> = FLAG_NAMES
                    .iter()
                    .filter(|(f, _)| p.flags & f != 0)
                    .map(|(_, n)| *n)
                    .collect();
                if is_alias {
                    flags.push("alias");
                }
                let (kind, range, values) = match p.kind {
                    Kind::Bool => ("bool", None, None),
                    Kind::Int(lo, hi)
                    | Kind::Memory(lo, hi)
                    | Kind::MemoryOrPercent(lo, hi)
                    | Kind::Octal(lo, hi) => ("numeric", Some((lo, hi)), None),
                    Kind::Enum(v) | Kind::EnumMulti(v) => ("enum", None, Some(v)),
                    Kind::Str => ("string", None, None),
                    Kind::Special => ("special", None, None),
                };
                ConfigInfo {
                    name,
                    kind,
                    flags,
                    alias: if is_alias { Some(p.name) } else { p.alias },
                    range,
                    values,
                }
            })
            .collect()
    }

    /// A `--name value` given at startup: like CONFIG SET, but immutable
    /// and protected parameters may be set too.
    fn set_startup(&self, name: &str, raw: &str) -> Result<(), String> {
        let Some(p) = param(name) else {
            // Valkey refuses unknown directives; rCache warns, so options of
            // other tools (or newer servers) don't stop it from starting.
            tracing::warn!("Ignoring unknown option '--{}'", name);
            return Ok(());
        };
        let value = canonical(self, p, raw)?;
        self.apply(&[(p, value, None)]);
        Ok(())
    }

    /// CONFIG SET with one or more name/value pairs. All pairs are validated
    /// before any is applied. Returns the Valkey error text on failure.
    pub fn set(&self, pairs: &[(String, String)]) -> Result<(), String> {
        let mut validated: Vec<(&'static Param, String, Option<u32>)> =
            Vec::with_capacity(pairs.len());
        for (name, raw) in pairs {
            let Some(p) = param(name) else {
                return Err(format!(
                    "ERR Unknown option or number of arguments for CONFIG SET - '{}'",
                    name
                ));
            };
            let fail = |why: &str| {
                format!(
                    "ERR CONFIG SET failed (possibly related to argument '{}') - {}",
                    name, why
                )
            };
            if validated.iter().any(|(q, _, _)| std::ptr::eq(*q, p)) {
                return Err(fail("duplicate parameter"));
            }
            let fixed_at_startup = FIXED_AT_STARTUP.contains(&p.name);
            if p.flags & IMMUTABLE != 0 && !fixed_at_startup {
                return Err(fail("can't set immutable config"));
            }
            if p.flags & PROTECTED != 0
                && self.value("enable-protected-configs").as_deref() == Some("no")
            {
                return Err(fail("can't set protected config"));
            }
            let value = canonical(self, p, raw).map_err(|e| fail(&e))?;
            if p.name == "forkless-policy"
                && value != "require-fork"
                && self.value("forkless-infrastructure-enabled").as_deref() != Some("yes")
            {
                return Err(fail(
                    "'prefer-forkless' can only be selected when the server was started with 'forkless-infrastructure-enabled yes'",
                ));
            }
            if fixed_at_startup && self.value(p.name).as_deref() != Some(value.as_str()) {
                return Err(fail("can't change this config at runtime"));
            }
            let notify = (p.name == "notify-keyspace-events")
                .then(|| crate::notification::parse_flags(raw))
                .flatten();
            validated.push((p, value, notify));
        }

        // Port / bind changes take effect by listening anew before anything
        // is applied, so a failure leaves every setting as it was.
        let new_of = |name: &str| {
            validated
                .iter()
                .find(|(p, _, _)| p.name == name)
                .map(|(_, v, _)| v.clone())
        };
        let (new_port, new_bind) = (new_of("port"), new_of("bind"));
        let port_changed = new_port
            .as_deref()
            .is_some_and(|v| self.value("port").as_deref() != Some(v));
        let bind_changed = new_bind
            .as_deref()
            .is_some_and(|v| self.value("bind").as_deref() != Some(v));
        if (port_changed || bind_changed)
            && let Some(hook) = LISTEN_HOOK.get()
        {
            let port: u16 = new_port
                .or_else(|| self.value("port"))
                .and_then(|v| v.parse().ok())
                .unwrap_or(0);
            let bind = new_bind.or_else(|| self.value("bind")).unwrap_or_default();
            if hook(&bind, port).is_err() {
                return Err(if port_changed {
                    "ERR CONFIG SET failed (possibly related to argument 'port') - Unable to listen on this port. Check server logs.".to_string()
                } else {
                    "ERR CONFIG SET failed (possibly related to argument 'bind') - Failed to bind to specified addresses.".to_string()
                });
            }
        }
        self.apply(&validated);
        Ok(())
    }

    /// Store validated values and push the ones rCache acts on to where
    /// they take effect.
    fn apply(&self, validated: &[(&'static Param, String, Option<u32>)]) {
        let Ok(mut values) = self.values.write() else {
            return;
        };
        for (p, v, notify) in validated {
            let n = || v.parse::<i64>().unwrap_or(0);
            match p.name {
                "maxmemory" => self.maxmemory.store(n() as usize, Ordering::Relaxed),
                "maxmemory-samples" => self
                    .maxmemory_samples
                    .store(n() as usize, Ordering::Relaxed),
                "lfu-log-factor" => self.lfu_log_factor.store(n() as u64, Ordering::Relaxed),
                "lfu-decay-time" => self.lfu_decay_time.store(n() as u64, Ordering::Relaxed),
                "commandlog-execution-slower-than" => {
                    self.log_threshold[0].store(n(), Ordering::Relaxed)
                }
                "commandlog-request-larger-than" => {
                    self.log_threshold[1].store(n(), Ordering::Relaxed)
                }
                "commandlog-reply-larger-than" => {
                    self.log_threshold[2].store(n(), Ordering::Relaxed)
                }
                "commandlog-slow-execution-max-len" => {
                    self.log_max_len[0].store(n() as usize, Ordering::Relaxed)
                }
                "commandlog-large-request-max-len" => {
                    self.log_max_len[1].store(n() as usize, Ordering::Relaxed)
                }
                "commandlog-large-reply-max-len" => {
                    self.log_max_len[2].store(n() as usize, Ordering::Relaxed)
                }
                "min-replicas-to-write" => self.min_replicas_to_write.store(n(), Ordering::Relaxed),
                "min-replicas-max-lag" => self.min_replicas_max_lag.store(n(), Ordering::Relaxed),
                "client-output-buffer-limit" => {
                    if let Ok(parsed) = parse_obuf(v) {
                        for (class, l) in parsed {
                            self.store_obuf(class, l);
                        }
                    }
                }
                "maxmemory-clients" => {
                    let bytes = match v.strip_suffix('%') {
                        Some(pct) => -pct.parse::<i64>().unwrap_or(0),
                        None => n(),
                    };
                    self.maxmemory_clients.store(bytes, Ordering::Relaxed);
                }
                "hotkeys-top-k" => {
                    crate::command::hotkeys::configure(Some(n() as usize), None, None)
                }
                "hotkeys-sampling-percentage" => {
                    crate::command::hotkeys::configure(None, Some(n() as u64), None)
                }
                "hotkeys-window-seconds" => {
                    crate::command::hotkeys::configure(None, None, Some(n() as u64))
                }
                "priority-subnets" => crate::server::admission::set_subnets(
                    crate::server::admission::parse_subnets(v).unwrap_or_default(),
                ),
                "client-query-buffer-limit" => self
                    .client_query_buffer_limit
                    .store(n() as usize, Ordering::Relaxed),
                "proto-max-bulk-len" => self.proto_max_bulk_len.store(n(), Ordering::Relaxed),
                "rdb-key-save-delay" => self.rdb_key_save_delay.store(n(), Ordering::Relaxed),
                "latency-tracking" => self.latency_tracking.store(v == "yes", Ordering::Relaxed),
                "save" => SAVING_DISABLED.store(v.is_empty(), Ordering::Relaxed),
                "zset-max-listpack-entries" => {
                    self.zset_max_listpack_entries.store(n(), Ordering::Relaxed)
                }
                "zset-max-listpack-value" => {
                    self.zset_max_listpack_value.store(n(), Ordering::Relaxed)
                }
                "import-mode" => crate::storage::pause::set_import_mode(v == "yes"),
                "notify-keyspace-events" => crate::notification::set_flags(notify.unwrap_or(0)),
                "requirepass" => {
                    crate::command::acl::set_default_password((!v.is_empty()).then_some(v.as_str()))
                }
                "acllog-max-len" => crate::command::acl::set_log_max_len(n() as usize),
                "acl-pubsub-default" => {
                    crate::command::acl::set_pubsub_default_all(v == "allchannels")
                }
                "maxmemory-policy" => {
                    self.maxmemory_policy
                        .store(policy_index(v), Ordering::Relaxed);
                    crate::storage::set_maxmemory_policy(v);
                }
                _ => {}
            }
            if let Some(i) = param_index(p.name) {
                self.ints[i].store(v.parse().unwrap_or(0), Ordering::Relaxed);
            }
            values.insert(p.name, v.clone());
        }
    }

    pub fn maxmemory_policy(&self) -> String {
        self.maxmemory_policy_name().to_string()
    }

    /// maxmemory-policy without allocating.
    pub fn maxmemory_policy_name(&self) -> &'static str {
        MAXMEMORY_POLICIES[self.maxmemory_policy.load(Ordering::Relaxed) as usize]
    }

    pub fn requirepass(&self) -> Option<String> {
        self.value("requirepass").filter(|v| !v.is_empty())
    }

    pub fn appendfsync(&self) -> String {
        self.value("appendfsync")
            .unwrap_or_else(|| "everysec".into())
    }

    pub fn protected_mode(&self) -> bool {
        self.value("protected-mode").as_deref() != Some("no")
    }
}

/// One CONFIG INFO entry.
pub struct ConfigInfo {
    pub name: &'static str,
    pub kind: &'static str,
    pub flags: Vec<&'static str>,
    pub alias: Option<&'static str>,
    pub range: Option<(i128, i128)>,
    pub values: Option<&'static [&'static str]>,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rc() -> RuntimeConfig {
        RuntimeConfig::from_config(&Config::default())
    }

    fn pair(a: &str, b: &str) -> (String, String) {
        (a.to_string(), b.to_string())
    }

    #[test]
    fn table_is_sorted_for_lookup() {
        assert!(PARAMS.windows(2).all(|w| w[0].name < w[1].name));
        assert!(param("SLOWLOG-LOG-SLOWER-THAN").is_some());
        assert!(param("maxclients-reserved").is_some());
    }

    #[test]
    fn set_and_get_with_aliases() {
        let c = rc();
        c.set(&[pair("hash-max-ziplist-entries", "10")]).unwrap();
        assert_eq!(c.int("hash-max-listpack-entries"), 10);
        let got = c.get_matching(&["hash-max-*-entries".into()]);
        assert!(got.contains(&("hash-max-listpack-entries".into(), "10".into())));
        assert!(got.contains(&("hash-max-ziplist-entries".into(), "10".into())));
        c.set(&[pair("slowlog-log-slower-than", "5")]).unwrap();
        assert_eq!(c.log_threshold(LogType::Slow), 5);
    }

    #[test]
    fn validation_errors() {
        let c = rc();
        assert!(
            c.set(&[pair("nope", "1")])
                .unwrap_err()
                .contains("Unknown option")
        );
        assert!(
            c.set(&[pair("databases", "1")])
                .unwrap_err()
                .contains("immutable")
        );
        assert!(
            c.set(&[pair("dir", "/")])
                .unwrap_err()
                .contains("protected")
        );
        // Startup-only here but runtime in Valkey: the current value is a
        // no-op, a change is refused.
        let aof = c.value("appendonly").unwrap();
        assert!(c.set(&[pair("appendonly", &aof)]).is_ok());
        let other = if aof == "yes" { "no" } else { "yes" };
        assert!(
            c.set(&[pair("appendonly", other)])
                .unwrap_err()
                .contains("can't change")
        );
        assert!(c.set(&[pair("hz", "x")]).unwrap_err().contains("integer"));
        assert!(
            c.set(&[pair("maxmemory-policy", "bogus")])
                .unwrap_err()
                .contains("one of")
        );
        assert!(
            c.set(&[pair("maxmemory-clients", "200%")])
                .unwrap_err()
                .contains("less or equal to 100")
        );
        assert!(
            c.set(&[pair("commandlog-reply-larger-than", "-2")])
                .unwrap_err()
                .contains("between -1 and")
        );
        // Atomic: one bad pair applies nothing.
        assert!(
            c.set(&[pair("maxmemory", "100"), pair("hz", "-1")])
                .is_err()
        );
        assert_eq!(c.maxmemory(), 0);
    }

    #[test]
    fn memory_units_and_hot_values() {
        let c = rc();
        c.set(&[
            pair("maxmemory", "2mb"),
            pair("commandlog-execution-slower-than", "0"),
            pair("commandlog-reply-larger-than", "-1"),
        ])
        .unwrap();
        assert_eq!(c.maxmemory(), 2 * 1024 * 1024);
        assert_eq!(c.log_threshold(LogType::Slow), 0);
        assert_eq!(c.log_threshold(LogType::LargeReply), -1);
        assert_eq!(c.value("maxmemory").unwrap(), "2097152");
        c.set(&[pair("maxmemory-clients", "50%")]).unwrap();
        assert_eq!(c.maxmemory_clients(), 1024 * 1024);
    }

    #[test]
    fn special_values() {
        let c = rc();
        c.set(&[pair("client-output-buffer-limit", "pubsub 1mb 512kb 10")])
            .unwrap();
        assert_eq!(
            c.value("client-output-buffer-limit").unwrap(),
            "normal 0 0 0 slave 268435456 67108864 60 pubsub 1048576 524288 10"
        );
        assert_eq!(c.obuf_limit(ClientClass::Pubsub).hard, 1 << 20);
        assert!(
            c.set(&[pair("client-output-buffer-limit", "x 1 1 1")])
                .is_err()
        );
        c.set(&[pair("save", "3600 1 300 100")]).unwrap();
        assert_eq!(c.value("save").unwrap(), "3600 1 300 100");
        assert!(c.set(&[pair("save", "1")]).is_err());
        c.set(&[pair("shutdown-on-sigterm", "now nosave")]).unwrap();
        assert_eq!(c.value("shutdown-on-sigterm").unwrap(), "nosave now");
        assert!(
            c.set(&[pair("shutdown-on-sigterm", "save nosave")])
                .is_err()
        );
    }

    #[test]
    fn config_info_entries() {
        let c = rc();
        let info = c.info_matching(&["slaveof".into()]);
        assert_eq!(info.len(), 1);
        assert_eq!(info[0].alias, Some("replicaof"));
        assert!(info[0].flags.contains(&"alias"));
        let info = c.info_matching(&["maxmemory".into()]);
        assert_eq!(info[0].kind, "numeric");
        assert_eq!(info[0].range, Some((0, u64::MAX as i128)));
        // Hidden parameters only by exact name.
        assert!(c.info_matching(&["key-load-*".into()]).is_empty());
        assert_eq!(c.info_matching(&["key-load-delay".into()]).len(), 1);
    }
}
