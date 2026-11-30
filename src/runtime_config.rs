//! Runtime configuration: the values behind CONFIG GET / CONFIG SET.
//!
//! Initialised once from the command-line `Config`. Values read on hot paths
//! (eviction, slowlog) live in atomics; everything else is kept as the
//! canonical string Redis would return. Parameters for features rCache does
//! not implement (for example listpack size thresholds) are accepted and
//! stored so clients and tooling that set them keep working; OBJECT ENCODING
//! uses the encoding thresholds to report the encoding Redis would choose.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicI64, AtomicU64, AtomicUsize, Ordering};
use std::sync::{OnceLock, RwLock};

use crate::config::Config;

#[derive(Clone, Copy)]
enum Kind {
    /// Integer within an inclusive range.
    Int(i64, i64),
    /// Byte size; accepts k/kb/m/mb/g/gb suffixes. Stored as plain bytes.
    Memory,
    /// Byte size, or a percentage of maxmemory written `N%` (0-100).
    MemoryOrPercent,
    Bool,
    Enum(&'static [&'static str]),
    /// Free-form string (validated by `apply` where needed).
    Str,
}

struct Param {
    name: &'static str,
    aliases: &'static [&'static str],
    kind: Kind,
    mutable: bool,
}

const POLICIES: &[&str] = &[
    "volatile-lru",
    "volatile-lfu",
    "volatile-random",
    "volatile-ttl",
    "allkeys-lru",
    "allkeys-lfu",
    "allkeys-random",
    "noeviction",
];

const fn p(name: &'static str, kind: Kind, mutable: bool) -> Param {
    Param {
        name,
        aliases: &[],
        kind,
        mutable,
    }
}

const fn pa(name: &'static str, aliases: &'static [&'static str], kind: Kind) -> Param {
    Param {
        name,
        aliases,
        kind,
        mutable: true,
    }
}

static PARAMS: &[Param] = &[
    // Immutable at runtime.
    p("port", Kind::Int(0, 65535), true),
    p("bind", Kind::Str, true),
    p("databases", Kind::Int(1, i32::MAX as i64), false),
    p("dir", Kind::Str, false),
    p("dbfilename", Kind::Str, false),
    p("appendfilename", Kind::Str, false),
    p("appendonly", Kind::Bool, false),
    p("tls-port", Kind::Int(0, 65535), false),
    p("daemonize", Kind::Bool, false),
    p("cluster-enabled", Kind::Bool, false),
    p("aclfile", Kind::Str, false),
    // Empty: rCache is always a master.
    Param {
        name: "replicaof",
        aliases: &["slaveof"],
        kind: Kind::Str,
        mutable: false,
    },
    // Mutable, applied.
    p("maxmemory", Kind::Memory, true),
    p("maxmemory-policy", Kind::Enum(POLICIES), true),
    p("maxmemory-samples", Kind::Int(1, 64), true),
    p("lfu-log-factor", Kind::Int(0, i32::MAX as i64), true),
    p("lfu-decay-time", Kind::Int(0, i32::MAX as i64), true),
    p("slowlog-log-slower-than", Kind::Int(-1, i64::MAX), true),
    p("slowlog-max-len", Kind::Int(0, i64::MAX), true),
    p("requirepass", Kind::Str, true),
    p("acllog-max-len", Kind::Int(0, i32::MAX as i64), true),
    p(
        "acl-pubsub-default",
        Kind::Enum(&["allchannels", "resetchannels"]),
        true,
    ),
    p(
        "appendfsync",
        Kind::Enum(&["always", "everysec", "no"]),
        true,
    ),
    p("hz", Kind::Int(1, 500), true),
    p("protected-mode", Kind::Bool, true),
    p("notify-keyspace-events", Kind::Str, true),
    p("maxclients", Kind::Int(1, i32::MAX as i64), true),
    p("timeout", Kind::Int(0, i32::MAX as i64), true),
    // Encoding thresholds: stored, used by OBJECT ENCODING.
    pa(
        "hash-max-listpack-entries",
        &["hash-max-ziplist-entries"],
        Kind::Int(0, i64::MAX),
    ),
    pa(
        "hash-max-listpack-value",
        &["hash-max-ziplist-value"],
        Kind::Int(0, i64::MAX),
    ),
    pa(
        "list-max-listpack-size",
        &["list-max-ziplist-size"],
        Kind::Int(i32::MIN as i64, i32::MAX as i64),
    ),
    pa("list-compress-depth", &[], Kind::Int(0, i32::MAX as i64)),
    pa("set-max-intset-entries", &[], Kind::Int(0, i64::MAX)),
    pa("set-max-listpack-entries", &[], Kind::Int(0, i64::MAX)),
    pa("set-max-listpack-value", &[], Kind::Int(0, i64::MAX)),
    pa(
        "zset-max-listpack-entries",
        &["zset-max-ziplist-entries"],
        Kind::Int(0, i64::MAX),
    ),
    pa(
        "zset-max-listpack-value",
        &["zset-max-ziplist-value"],
        Kind::Int(0, i64::MAX),
    ),
    pa("stream-node-max-bytes", &[], Kind::Memory),
    pa("stream-node-max-entries", &[], Kind::Int(0, i64::MAX)),
    // Accepted for compatibility; no effect in rCache.
    pa("activerehashing", &[], Kind::Bool),
    pa("active-expire-effort", &[], Kind::Int(1, 10)),
    pa("lazyfree-lazy-eviction", &[], Kind::Bool),
    pa("lazyfree-lazy-expire", &[], Kind::Bool),
    pa("lazyfree-lazy-server-del", &[], Kind::Bool),
    pa("lazyfree-lazy-user-del", &[], Kind::Bool),
    pa("lazyfree-lazy-user-flush", &[], Kind::Bool),
    pa("latency-tracking", &[], Kind::Bool),
    pa("latency-monitor-threshold", &[], Kind::Int(0, i64::MAX)),
    pa(
        "lua-time-limit",
        &["busy-reply-threshold"],
        Kind::Int(0, i64::MAX),
    ),
    pa(
        "lua-enable-insecure-api",
        &["lua-enable-deprecated-api"],
        Kind::Bool,
    ),
    pa("save", &[], Kind::Str),
    pa("proto-max-bulk-len", &[], Kind::Memory),
    pa("client-query-buffer-limit", &[], Kind::Memory),
    pa("repl-backlog-size", &[], Kind::Memory),
    pa("maxmemory-clients", &[], Kind::MemoryOrPercent),
    pa("maxmemory-scripts", &[], Kind::MemoryOrPercent),
    pa(
        "key-load-delay",
        &[],
        Kind::Int(i32::MIN as i64, i32::MAX as i64),
    ),
    pa("client-output-buffer-limit", &[], Kind::Str),
    pa("tracking-table-max-keys", &[], Kind::Int(0, i64::MAX)),
    pa("close-on-oom", &[], Kind::Bool),
    pa("activedefrag", &[], Kind::Bool),
    pa(
        "appendfsync-no-rewrite",
        &["no-appendfsync-on-rewrite"],
        Kind::Bool,
    ),
    pa(
        "loglevel",
        &[],
        Kind::Enum(&["debug", "verbose", "notice", "warning", "nothing"]),
    ),
    pa(
        "enable-debug-command",
        &[],
        Kind::Enum(&["yes", "no", "local"]),
    ),
    pa(
        "enable-protected-configs",
        &[],
        Kind::Enum(&["yes", "no", "local"]),
    ),
    pa(
        "enable-module-command",
        &[],
        Kind::Enum(&["yes", "no", "local"]),
    ),
    pa("replica-read-only", &["slave-read-only"], Kind::Bool),
    pa("repl-diskless-sync", &[], Kind::Bool),
    pa(
        "min-replicas-to-write",
        &["min-slaves-to-write"],
        Kind::Int(0, i32::MAX as i64),
    ),
    pa(
        "min-replicas-max-lag",
        &["min-slaves-max-lag"],
        Kind::Int(0, i32::MAX as i64),
    ),
    pa("set-proc-title", &[], Kind::Bool),
    pa("io-threads", &[], Kind::Int(1, 128)),
    // Data-type behaviour (Valkey).
    pa("rdb-version-check", &[], Kind::Enum(&["strict", "relaxed"])),
    pa("hll-sparse-max-bytes", &[], Kind::Memory),
    pa("import-mode", &[], Kind::Bool),
    pa(
        "key-load-delay",
        &[],
        Kind::Int(i32::MIN as i64, i32::MAX as i64),
    ),
];

pub struct RuntimeConfig {
    maxmemory: AtomicUsize,
    maxmemory_samples: AtomicUsize,
    lfu_log_factor: AtomicU64,
    lfu_decay_time: AtomicU64,
    slowlog_log_slower_than: AtomicI64,
    slowlog_max_len: AtomicUsize,
    min_replicas_to_write: AtomicI64,
    min_replicas_max_lag: AtomicI64,
    /// zset-max-listpack-entries / -value, read when a sorted set grows.
    zset_max_listpack_entries: AtomicI64,
    zset_max_listpack_value: AtomicI64,
    values: RwLock<BTreeMap<&'static str, String>>,
}

static RUNTIME: OnceLock<RuntimeConfig> = OnceLock::new();

/// Initialise from the command-line configuration. Later calls are ignored.
pub fn init(cfg: &Config) {
    let _ = RUNTIME.set(RuntimeConfig::from_config(cfg));
}

/// Error reply for writes refused by min-replicas-to-write.
pub const NOREPLICAS: &str = "NOREPLICAS Not enough good replicas to write.";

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

/// Fixed at startup in rCache, though Redis can change them at runtime.
const RUNTIME_ONLY_IN_REDIS: &[&str] = &["appendonly", "tls-port"];

/// Replaces the client listeners (CONFIG SET port / bind); `Err` leaves
/// them unchanged.
pub type ListenHook = Box<dyn Fn(&str, u16) -> Result<(), ()> + Send + Sync>;

static LISTEN_HOOK: OnceLock<ListenHook> = OnceLock::new();

/// Installed by the server once it listens.
pub fn set_listen_hook(hook: ListenHook) {
    let _ = LISTEN_HOOK.set(hook);
}

/// Returned by CONFIG GET only when asked for by exact name (Redis's
/// HIDDEN_CONFIG), never through a pattern.
const HIDDEN: &[&str] = &["key-load-delay", "lua-enable-insecure-api"];

fn param(name: &str) -> Option<&'static Param> {
    PARAMS.iter().find(|p| {
        p.name.eq_ignore_ascii_case(name) || p.aliases.iter().any(|a| a.eq_ignore_ascii_case(name))
    })
}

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
    num.parse::<u64>().ok()?.checked_mul(mult)
}

impl RuntimeConfig {
    fn from_config(cfg: &Config) -> Self {
        let mut v: BTreeMap<&'static str, String> = BTreeMap::new();
        let yn = |b: bool| if b { "yes" } else { "no" }.to_string();
        v.insert("port", cfg.port.to_string());
        v.insert("bind", cfg.bind.clone());
        v.insert("databases", cfg.databases.to_string());
        v.insert(
            "dir",
            std::env::current_dir()
                .map(|d| d.display().to_string())
                .unwrap_or_default(),
        );
        v.insert("dbfilename", cfg.rdb_filename.clone());
        v.insert("appendfilename", cfg.aof_filename.clone());
        v.insert("appendonly", yn(cfg.aof_enabled));
        v.insert("tls-port", cfg.tls_port.unwrap_or(0).to_string());
        v.insert("daemonize", "no".into());
        v.insert("cluster-enabled", "no".into());
        v.insert("maxmemory", cfg.maxmemory.to_string());
        v.insert("maxmemory-policy", cfg.maxmemory_policy.clone());
        v.insert("maxmemory-samples", cfg.maxmemory_samples.to_string());
        v.insert("lfu-log-factor", cfg.lfu_log_factor.to_string());
        v.insert("lfu-decay-time", cfg.lfu_decay_time.to_string());
        v.insert(
            "slowlog-log-slower-than",
            cfg.slowlog_log_slower_than.to_string(),
        );
        v.insert("slowlog-max-len", cfg.slowlog_max_len.to_string());
        v.insert("requirepass", cfg.requirepass.clone().unwrap_or_default());
        v.insert("aclfile", cfg.acl.aclfile.clone().unwrap_or_default());
        v.insert("acllog-max-len", cfg.acl.log_max_len.to_string());
        v.insert(
            "acl-pubsub-default",
            if cfg.acl.pubsub_default_all {
                "allchannels"
            } else {
                "resetchannels"
            }
            .into(),
        );
        v.insert("appendfsync", cfg.appendfsync.clone());
        v.insert("hz", cfg.hz.to_string());
        v.insert("protected-mode", yn(cfg.protected_mode));
        v.insert("lua-enable-insecure-api", yn(cfg.lua_enable_insecure_api));
        v.insert("notify-keyspace-events", String::new());
        v.insert("maxclients", cfg.maxclients.to_string());
        v.insert("timeout", "0".into());
        for (k, d) in [
            ("hash-max-listpack-entries", "128"),
            ("hash-max-listpack-value", "64"),
            ("list-max-listpack-size", "-2"),
            ("list-compress-depth", "0"),
            ("set-max-intset-entries", "512"),
            ("set-max-listpack-entries", "128"),
            ("set-max-listpack-value", "64"),
            ("zset-max-listpack-entries", "128"),
            ("zset-max-listpack-value", "64"),
            ("stream-node-max-bytes", "4096"),
            ("stream-node-max-entries", "100"),
            ("activerehashing", "yes"),
            ("active-expire-effort", "1"),
            ("lazyfree-lazy-eviction", "no"),
            ("lazyfree-lazy-expire", "no"),
            ("lazyfree-lazy-server-del", "no"),
            ("lazyfree-lazy-user-del", "no"),
            ("lazyfree-lazy-user-flush", "no"),
            ("latency-tracking", "yes"),
            ("latency-monitor-threshold", "0"),
            ("lua-time-limit", "5000"),
            ("save", ""),
            ("proto-max-bulk-len", "536870912"),
            ("client-query-buffer-limit", "1073741824"),
            ("repl-backlog-size", "1048576"),
            ("replicaof", ""),
            ("maxmemory-clients", "0"),
            ("maxmemory-scripts", "0"),
            ("key-load-delay", "0"),
            (
                "client-output-buffer-limit",
                "normal 0 0 0 slave 268435456 67108864 60 pubsub 33554432 8388608 60",
            ),
            ("tracking-table-max-keys", "1000000"),
            ("close-on-oom", "no"),
            ("activedefrag", "no"),
            ("appendfsync-no-rewrite", "no"),
            ("loglevel", "notice"),
            ("enable-debug-command", "no"),
            ("enable-protected-configs", "no"),
            ("enable-module-command", "no"),
            ("replica-read-only", "yes"),
            ("repl-diskless-sync", "yes"),
            ("min-replicas-to-write", "0"),
            ("min-replicas-max-lag", "10"),
            ("set-proc-title", "yes"),
            ("io-threads", "1"),
            ("rdb-version-check", "strict"),
            ("hll-sparse-max-bytes", "3000"),
            ("import-mode", "no"),
            ("key-load-delay", "0"),
        ] {
            v.insert(k, d.to_string());
        }
        Self {
            maxmemory: AtomicUsize::new(cfg.maxmemory),
            maxmemory_samples: AtomicUsize::new(cfg.maxmemory_samples),
            lfu_log_factor: AtomicU64::new(cfg.lfu_log_factor),
            lfu_decay_time: AtomicU64::new(cfg.lfu_decay_time),
            slowlog_log_slower_than: AtomicI64::new(cfg.slowlog_log_slower_than),
            slowlog_max_len: AtomicUsize::new(cfg.slowlog_max_len),
            min_replicas_to_write: AtomicI64::new(0),
            min_replicas_max_lag: AtomicI64::new(10),
            zset_max_listpack_entries: AtomicI64::new(128),
            zset_max_listpack_value: AtomicI64::new(64),
            values: RwLock::new(v),
        }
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
    pub fn slowlog_log_slower_than(&self) -> i64 {
        self.slowlog_log_slower_than.load(Ordering::Relaxed)
    }
    /// (zset-max-listpack-entries, zset-max-listpack-value).
    pub fn zset_listpack_limits(&self) -> (i64, i64) {
        (
            self.zset_max_listpack_entries.load(Ordering::Relaxed),
            self.zset_max_listpack_value.load(Ordering::Relaxed),
        )
    }
    pub fn slowlog_max_len(&self) -> usize {
        self.slowlog_max_len.load(Ordering::Relaxed)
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

    /// Integer value of a parameter, for encoding thresholds and similar.
    pub fn int(&self, name: &str) -> i64 {
        self.value(name).and_then(|v| v.parse().ok()).unwrap_or(0)
    }

    /// CONFIG GET with one or more glob patterns: (name, value) pairs,
    /// including aliases whose name matches.
    pub fn get_matching(&self, patterns: &[String]) -> Vec<(String, String)> {
        let Ok(values) = self.values.read() else {
            return Vec::new();
        };
        let mut out: BTreeMap<String, String> = BTreeMap::new();
        for p in PARAMS {
            let Some(val) = values.get(p.name) else {
                continue;
            };
            let hidden = HIDDEN.contains(&p.name);
            for name in std::iter::once(&p.name).chain(p.aliases.iter()) {
                if patterns.iter().any(|pat| {
                    let pat = pat.to_ascii_lowercase();
                    if hidden {
                        pat == *name
                    } else {
                        crate::storage::db::glob_match(&pat, name)
                    }
                }) {
                    out.insert(name.to_string(), val.clone());
                }
            }
        }
        out.into_iter().collect()
    }

    /// CONFIG SET with one or more name/value pairs. All pairs are validated
    /// before any is applied. Returns the Redis error text on failure.
    pub fn set(&self, pairs: &[(String, String)]) -> Result<(), String> {
        let mut validated: Vec<(&'static Param, String)> = Vec::with_capacity(pairs.len());
        // Parsed notify-keyspace-events flags, applied once every value
        // has been validated.
        let mut notify_flags = None;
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
            if validated.iter().any(|(q, _)| std::ptr::eq(*q, p)) {
                return Err(fail("duplicate parameter"));
            }
            // Settings Redis can change at runtime but rCache can't yet
            // accept their current value (a no-op), so a CONFIG GET/SET
            // round trip works.
            let fixed_at_startup = RUNTIME_ONLY_IN_REDIS.contains(&p.name);
            if !p.mutable && !fixed_at_startup {
                return Err(fail("can't set immutable config"));
            }
            let canonical = match p.kind {
                Kind::Int(min, max) => {
                    let v: i64 = raw
                        .parse()
                        .map_err(|_| fail("argument couldn't be parsed into an integer"))?;
                    if v < min || v > max {
                        return Err(fail(&format!(
                            "argument must be between {} and {} inclusive",
                            min, max
                        )));
                    }
                    v.to_string()
                }
                Kind::Memory => parse_memory(raw)
                    .ok_or_else(|| fail("argument must be a memory value"))?
                    .to_string(),
                Kind::MemoryOrPercent => match raw.strip_suffix('%') {
                    Some(pct) => {
                        let v: i64 = pct
                            .parse()
                            .map_err(|_| fail("argument must be a memory or percent value"))?;
                        if v > 100 {
                            return Err(fail("percentage argument must be less or equal to 100"));
                        }
                        if v < 0 {
                            return Err(fail("argument must be a memory or percent value"));
                        }
                        format!("{v}%")
                    }
                    None => parse_memory(raw)
                        .ok_or_else(|| fail("argument must be a memory or percent value"))?
                        .to_string(),
                },
                Kind::Bool => match raw.to_ascii_lowercase().as_str() {
                    "yes" => "yes".into(),
                    "no" => "no".into(),
                    _ => return Err(fail("argument must be 'yes' or 'no'")),
                },
                Kind::Enum(opts) => {
                    let lower = raw.to_ascii_lowercase();
                    if !opts.contains(&lower.as_str()) {
                        return Err(fail(&format!(
                            "argument(s) must be one of the following: {}",
                            opts.join(", ")
                        )));
                    }
                    lower
                }
                Kind::Str => {
                    if p.name == "notify-keyspace-events" {
                        // Stored normalized, as Redis reports it (KA -> AK).
                        match crate::notification::parse_flags(raw) {
                            Some(flags) => {
                                notify_flags = Some(flags);
                                crate::notification::flags_to_string(flags)
                            }
                            None => {
                                return Err(fail(
                                    "Invalid event class character. Use 'Ag$lshzxeKEtmdn'.",
                                ));
                            }
                        }
                    } else {
                        raw.clone()
                    }
                }
            };
            if fixed_at_startup && self.value(p.name).as_deref() != Some(canonical.as_str()) {
                return Err(fail("can't change this config at runtime"));
            }
            validated.push((p, canonical));
        }

        // Port / bind changes take effect by listening anew before anything
        // is applied, so a failure leaves every setting as it was.
        let new_of = |name: &str| {
            validated
                .iter()
                .find(|(p, _)| p.name == name)
                .map(|(_, v)| v.clone())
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

        let mut values = self
            .values
            .write()
            .map_err(|_| "ERR internal error".to_string())?;
        for (p, v) in validated {
            match p.name {
                "maxmemory" => self
                    .maxmemory
                    .store(v.parse().unwrap_or(0), Ordering::Relaxed),
                "maxmemory-samples" => self
                    .maxmemory_samples
                    .store(v.parse().unwrap_or(5), Ordering::Relaxed),
                "lfu-log-factor" => self
                    .lfu_log_factor
                    .store(v.parse().unwrap_or(10), Ordering::Relaxed),
                "lfu-decay-time" => self
                    .lfu_decay_time
                    .store(v.parse().unwrap_or(1), Ordering::Relaxed),
                "slowlog-log-slower-than" => self
                    .slowlog_log_slower_than
                    .store(v.parse().unwrap_or(10000), Ordering::Relaxed),
                "slowlog-max-len" => self
                    .slowlog_max_len
                    .store(v.parse().unwrap_or(128), Ordering::Relaxed),
                "min-replicas-to-write" => self
                    .min_replicas_to_write
                    .store(v.parse().unwrap_or(0), Ordering::Relaxed),
                "min-replicas-max-lag" => self
                    .min_replicas_max_lag
                    .store(v.parse().unwrap_or(10), Ordering::Relaxed),
                "zset-max-listpack-entries" => self
                    .zset_max_listpack_entries
                    .store(v.parse().unwrap_or(128), Ordering::Relaxed),
                "zset-max-listpack-value" => self
                    .zset_max_listpack_value
                    .store(v.parse().unwrap_or(64), Ordering::Relaxed),
                "notify-keyspace-events" => {
                    crate::notification::set_flags(notify_flags.unwrap_or(0))
                }
                "requirepass" => {
                    crate::command::acl::set_default_password((!v.is_empty()).then_some(v.as_str()))
                }
                "acllog-max-len" => crate::command::acl::set_log_max_len(v.parse().unwrap_or(128)),
                "import-mode" => crate::storage::pause::set_import_mode(v == "yes"),
                "acl-pubsub-default" => {
                    crate::command::acl::set_pubsub_default_all(v == "allchannels")
                }
                _ => {}
            }
            values.insert(p.name, v);
        }
        Ok(())
    }

    pub fn maxmemory_policy(&self) -> String {
        self.value("maxmemory-policy")
            .unwrap_or_else(|| "noeviction".into())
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
    fn set_and_get_with_aliases() {
        let c = rc();
        c.set(&[pair("hash-max-ziplist-entries", "10")]).unwrap();
        assert_eq!(c.int("hash-max-listpack-entries"), 10);
        let got = c.get_matching(&["hash-max-*-entries".into()]);
        assert!(got.contains(&("hash-max-listpack-entries".into(), "10".into())));
        assert!(got.contains(&("hash-max-ziplist-entries".into(), "10".into())));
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
        // Startup-only here but runtime in Redis: the current value is a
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
        // Atomic: one bad pair applies nothing.
        assert!(c.set(&[pair("maxmemory", "100"), pair("hz", "0")]).is_err());
        assert_eq!(c.maxmemory(), 0);
    }

    #[test]
    fn memory_units_and_hot_values() {
        let c = rc();
        c.set(&[
            pair("maxmemory", "2mb"),
            pair("slowlog-log-slower-than", "0"),
        ])
        .unwrap();
        assert_eq!(c.maxmemory(), 2 * 1024 * 1024);
        assert_eq!(c.slowlog_log_slower_than(), 0);
        assert_eq!(c.value("maxmemory").unwrap(), "2097152");
    }
}
