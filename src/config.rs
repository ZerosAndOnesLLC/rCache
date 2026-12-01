/// Server configuration.
#[derive(Clone)]
pub struct Config {
    pub bind: String,
    pub port: u16,
    pub databases: usize,
    pub maxclients: usize,
    pub requirepass: Option<String>,
    pub hz: u64,
    pub maxmemory: usize,
    pub maxmemory_policy: String,
    pub maxmemory_samples: usize,
    pub rdb_filename: String,
    pub aof_enabled: bool,
    pub aof_filename: String,
    pub appendfsync: String,
    /// LFU logarithmic factor -- higher values slow counter growth.
    pub lfu_log_factor: u64,
    /// LFU decay time in minutes -- counter decremented every N minutes of inactivity.
    pub lfu_decay_time: u64,
    /// Optional HTTP/REST API port. None = disabled.
    pub http_port: Option<u16>,
    /// Optional TLS port. If set, a TLS listener is started on this port.
    pub tls_port: Option<u16>,
    /// Path to the TLS certificate file (PEM format).
    pub tls_cert_file: Option<String>,
    /// Path to the TLS private key file (PEM format).
    pub tls_key_file: Option<String>,
    /// Compression: minimum byte size to trigger compression.
    pub compression_threshold: usize,
    /// Whether transparent compression is enabled.
    pub compression_enabled: bool,
    /// Slowlog: minimum execution time in microseconds to log (default 10000).
    pub slowlog_log_slower_than: i64,
    /// Maximum number of slow log entries to keep.
    pub slowlog_max_len: usize,
    /// Protected mode: when enabled and no authentication is configured, only
    /// loopback clients are accepted. Mirrors Redis's protected-mode default.
    pub protected_mode: bool,
    /// ACL settings: `aclfile`, `acl-pubsub-default`, `acllog-max-len` and
    /// `user` directives.
    pub acl: crate::command::acl::AclConfig,
    /// Other `--name value` settings, applied to the runtime configuration
    /// at startup (any parameter CONFIG SET knows, immutable ones too).
    pub extra: Vec<(String, String)>,
    /// `lua-enable-insecure-api` (alias `lua-enable-deprecated-api`):
    /// expose setfenv/getfenv/newproxy to scripts.
    pub lua_enable_insecure_api: bool,
    /// `--worker-threads`: threads serving connections (`None`: the
    /// default, see `default_worker_threads`).
    pub worker_threads: Option<usize>,
}

impl std::fmt::Debug for Config {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // Redact requirepass so it never lands in a `{:?}` log line.
        let requirepass = self.requirepass.as_ref().map(|_| "***");
        f.debug_struct("Config")
            .field("bind", &self.bind)
            .field("port", &self.port)
            .field("databases", &self.databases)
            .field("maxclients", &self.maxclients)
            .field("requirepass", &requirepass)
            .field("hz", &self.hz)
            .field("maxmemory", &self.maxmemory)
            .field("maxmemory_policy", &self.maxmemory_policy)
            .field("maxmemory_samples", &self.maxmemory_samples)
            .field("rdb_filename", &self.rdb_filename)
            .field("aof_enabled", &self.aof_enabled)
            .field("aof_filename", &self.aof_filename)
            .field("appendfsync", &self.appendfsync)
            .field("lfu_log_factor", &self.lfu_log_factor)
            .field("lfu_decay_time", &self.lfu_decay_time)
            .field("http_port", &self.http_port)
            .field("tls_port", &self.tls_port)
            .field("tls_cert_file", &self.tls_cert_file)
            .field("tls_key_file", &self.tls_key_file)
            .field("compression_threshold", &self.compression_threshold)
            .field("compression_enabled", &self.compression_enabled)
            .field("slowlog_log_slower_than", &self.slowlog_log_slower_than)
            .field("slowlog_max_len", &self.slowlog_max_len)
            .field("protected_mode", &self.protected_mode)
            .field("aclfile", &self.acl.aclfile)
            .field("acl_pubsub_default_all", &self.acl.pubsub_default_all)
            .field("acllog_max_len", &self.acl.log_max_len)
            .field("users", &self.acl.users.len())
            .field("extra", &self.extra.len())
            .field("worker_threads", &self.worker_threads)
            .finish()
    }
}

impl Default for Config {
    fn default() -> Self {
        Self {
            bind: "0.0.0.0".to_string(),
            port: 6379,
            databases: 16,
            maxclients: 10000,
            requirepass: None,
            hz: 10,
            maxmemory: 0, // 0 = no limit
            maxmemory_policy: "noeviction".to_string(),
            maxmemory_samples: 5,
            rdb_filename: "dump.rdb".to_string(),
            aof_enabled: false,
            aof_filename: "appendonly.aof".to_string(),
            appendfsync: "everysec".to_string(),
            lfu_log_factor: 10,
            lfu_decay_time: 1,
            http_port: None,
            tls_port: None,
            tls_cert_file: None,
            tls_key_file: None,
            compression_threshold: 1024,
            compression_enabled: false,
            slowlog_log_slower_than: 10000,
            slowlog_max_len: 128,
            protected_mode: true,
            acl: crate::command::acl::AclConfig {
                log_max_len: 128,
                ..Default::default()
            },
            extra: Vec::new(),
            lua_enable_insecure_api: false,
            worker_threads: None,
        }
    }
}

/// Reject filenames that escape the working directory or are absolute.
/// Returns the original on success, or an error message describing the violation.
fn validate_persistence_filename(name: &str, field: &str) -> Result<String, String> {
    if name.is_empty() {
        return Err(format!("{} cannot be empty", field));
    }
    let path = std::path::Path::new(name);
    if path.is_absolute() {
        return Err(format!(
            "{} must be a relative filename, not an absolute path",
            field
        ));
    }
    for component in path.components() {
        match component {
            std::path::Component::ParentDir => {
                return Err(format!("{} must not contain '..' components", field));
            }
            std::path::Component::RootDir | std::path::Component::Prefix(_) => {
                return Err(format!("{} must be a relative filename", field));
            }
            _ => {}
        }
    }
    Ok(name.to_string())
}

impl Config {
    pub fn from_args() -> Self {
        let mut config = Self::default();
        let args: Vec<String> = std::env::args().collect();
        let mut i = 1;
        while i < args.len() {
            match args[i].as_str() {
                "--version" | "-v" => {
                    println!("rcache {}", env!("CARGO_PKG_VERSION"));
                    std::process::exit(0);
                }
                "--bind" => {
                    i += 1;
                    if i < args.len() {
                        config.bind = args[i].clone();
                    }
                }
                "--port" => {
                    i += 1;
                    if i < args.len() {
                        config.port = args[i].parse().unwrap_or(6379);
                    }
                }
                "--databases" => {
                    i += 1;
                    if i < args.len() {
                        config.databases = args[i].parse().unwrap_or(16);
                    }
                }
                "--maxclients" => {
                    i += 1;
                    if i < args.len() {
                        config.maxclients = args[i].parse().unwrap_or(10000);
                    }
                }
                "--requirepass" => {
                    i += 1;
                    if i < args.len() {
                        config.requirepass = Some(args[i].clone());
                    }
                }
                "--maxmemory-policy" => {
                    i += 1;
                    if i < args.len() {
                        config.maxmemory_policy = args[i].clone();
                    }
                }
                "--maxmemory-samples" => {
                    i += 1;
                    if i < args.len() {
                        config.maxmemory_samples = args[i].parse().unwrap_or(5);
                    }
                }
                "--dbfilename" => {
                    i += 1;
                    if i < args.len() {
                        match validate_persistence_filename(&args[i], "--dbfilename") {
                            Ok(name) => config.rdb_filename = name,
                            Err(e) => {
                                eprintln!("Invalid configuration: {}", e);
                                std::process::exit(1);
                            }
                        }
                    }
                }
                "--appendonly" => {
                    i += 1;
                    if i < args.len() {
                        config.aof_enabled = args[i] == "yes";
                    }
                }
                "--protected-mode" => {
                    i += 1;
                    if i < args.len() {
                        config.protected_mode = args[i] == "yes";
                    }
                }
                "--appendfilename" => {
                    i += 1;
                    if i < args.len() {
                        match validate_persistence_filename(&args[i], "--appendfilename") {
                            Ok(name) => config.aof_filename = name,
                            Err(e) => {
                                eprintln!("Invalid configuration: {}", e);
                                std::process::exit(1);
                            }
                        }
                    }
                }
                "--appendfsync" => {
                    i += 1;
                    if i < args.len() {
                        config.appendfsync = args[i].clone();
                    }
                }
                "--maxmemory" => {
                    i += 1;
                    if i < args.len() {
                        config.maxmemory = args[i].parse().unwrap_or(0);
                    }
                }
                "--lfu-log-factor" => {
                    i += 1;
                    if i < args.len() {
                        config.lfu_log_factor = args[i].parse().unwrap_or(10);
                    }
                }
                "--lfu-decay-time" => {
                    i += 1;
                    if i < args.len() {
                        config.lfu_decay_time = args[i].parse().unwrap_or(1);
                    }
                }
                "--worker-threads" => {
                    i += 1;
                    match args.get(i).and_then(|v| v.parse::<usize>().ok()) {
                        Some(n) if (1..=1024).contains(&n) => config.worker_threads = Some(n),
                        _ => {
                            eprintln!("Invalid configuration: --worker-threads must be 1-1024");
                            std::process::exit(1);
                        }
                    }
                }
                "--http-port" => {
                    i += 1;
                    if i < args.len() {
                        config.http_port = args[i].parse().ok();
                    }
                }
                "--tls-port" => {
                    i += 1;
                    if i < args.len() {
                        config.tls_port = args[i].parse().ok();
                    }
                }
                "--tls-cert-file" => {
                    i += 1;
                    if i < args.len() {
                        config.tls_cert_file = Some(args[i].clone());
                    }
                }
                "--tls-key-file" => {
                    i += 1;
                    if i < args.len() {
                        config.tls_key_file = Some(args[i].clone());
                    }
                }
                "--compression-enabled" => {
                    i += 1;
                    if i < args.len() {
                        config.compression_enabled = args[i] == "yes";
                    }
                }
                "--compression-threshold" => {
                    i += 1;
                    if i < args.len() {
                        config.compression_threshold = args[i].parse().unwrap_or(1024);
                    }
                }
                "--slowlog-log-slower-than" => {
                    i += 1;
                    if i < args.len() {
                        config.slowlog_log_slower_than = args[i].parse().unwrap_or(10000);
                    }
                }
                "--aclfile" => {
                    i += 1;
                    if i < args.len() {
                        config.acl.aclfile = Some(args[i].clone());
                    }
                }
                "--acl-pubsub-default" => {
                    i += 1;
                    if i < args.len() {
                        match args[i].to_ascii_lowercase().as_str() {
                            "allchannels" => config.acl.pubsub_default_all = true,
                            "resetchannels" => config.acl.pubsub_default_all = false,
                            other => {
                                eprintln!(
                                    "Invalid configuration: acl-pubsub-default must be allchannels or resetchannels, not '{}'",
                                    other
                                );
                                std::process::exit(1);
                            }
                        }
                    }
                }
                "--acllog-max-len" => {
                    i += 1;
                    if i < args.len() {
                        config.acl.log_max_len = args[i].parse().unwrap_or(128);
                    }
                }
                "--user" => {
                    // One user definition: `name rule rule ...` (a redis.conf
                    // `user` line without the keyword).
                    i += 1;
                    if i < args.len() {
                        let def = crate::command::acl::split_config_args(args[i].as_bytes())
                            .unwrap_or_default();
                        let checked = if def.is_empty() {
                            Err("Error in user declaration: missing username".to_string())
                        } else {
                            crate::command::acl::validate_config_user(
                                &def,
                                &config.acl.users,
                                config.acl.pubsub_default_all,
                            )
                        };
                        if let Err(e) = checked {
                            eprintln!(
                                "\n*** FATAL CONFIG ERROR ***\n>>> 'user {}'\n{}",
                                args[i], e
                            );
                            std::process::exit(1);
                        }
                        config.acl.users.push(def);
                    }
                }
                "--lua-enable-insecure-api" | "--lua-enable-deprecated-api" => {
                    i += 1;
                    if i < args.len() {
                        config.lua_enable_insecure_api = args[i].eq_ignore_ascii_case("yes");
                    }
                }
                "--role" => {
                    // One role definition: `name rule rule ...` (a config
                    // `role` line without the keyword).
                    i += 1;
                    if i < args.len() {
                        let def = crate::command::acl::split_config_args(args[i].as_bytes())
                            .unwrap_or_default();
                        let checked = if def.is_empty() {
                            Err("Error in role declaration: missing role name".to_string())
                        } else {
                            crate::command::acl::validate_config_role(
                                &def,
                                &config.acl.roles,
                                config.acl.pubsub_default_all,
                            )
                        };
                        if let Err(e) = checked {
                            eprintln!(
                                "\n*** FATAL CONFIG ERROR ***\n>>> 'role {}'\n{}",
                                args[i], e
                            );
                            std::process::exit(1);
                        }
                        config.acl.roles.push(def);
                    }
                }
                "--slowlog-max-len" => {
                    i += 1;
                    if i < args.len() {
                        config.slowlog_max_len = args[i].parse().unwrap_or(128);
                    }
                }
                other => {
                    // Any other `--name value [value ...]` (values up to the
                    // next `--option`), as valkey-server accepts it.
                    if let Some(name) = other.strip_prefix("--") {
                        let mut values = Vec::new();
                        while i + 1 < args.len() && !args[i + 1].starts_with("--") {
                            i += 1;
                            values.push(args[i].clone());
                        }
                        config.extra.push((name.to_string(), values.join(" ")));
                    }
                }
            }
            i += 1;
        }
        config
    }
}
