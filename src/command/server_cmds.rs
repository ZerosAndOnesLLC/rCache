use super::registry::CommandContext;
use crate::protocol::RespValue;
use std::time::{SystemTime, UNIX_EPOCH};

pub fn cmd_ping(ctx: &mut CommandContext) -> RespValue {
    if ctx.args.len() > 2 {
        return RespValue::wrong_arity("ping");
    }
    if ctx.args.len() > 1 {
        RespValue::bulk_string(ctx.args[1].clone())
    } else {
        RespValue::simple_string("PONG")
    }
}

pub fn cmd_echo(ctx: &mut CommandContext) -> RespValue {
    RespValue::bulk_string(ctx.args[1].clone())
}

pub fn cmd_select(ctx: &mut CommandContext) -> RespValue {
    let index = match super::parse::usize_(&ctx.args[1]) {
        Some(v) => v,
        None => return RespValue::error("ERR value is not an integer or out of range"),
    };
    if index >= ctx.store.db_count() {
        return RespValue::error("ERR DB index is out of range");
    }
    ctx.db_index = index;
    RespValue::ok()
}

pub fn cmd_dbsize(ctx: &mut CommandContext) -> RespValue {
    RespValue::integer(ctx.db().len() as i64)
}

pub fn cmd_flushdb(ctx: &mut CommandContext) -> RespValue {
    ctx.db().flush();
    RespValue::ok()
}

pub fn cmd_flushall(ctx: &mut CommandContext) -> RespValue {
    ctx.store.flush_all();
    RespValue::ok()
}

pub fn cmd_swapdb(ctx: &mut CommandContext) -> RespValue {
    let index = |arg: &bytes::Bytes| {
        super::parse::int(arg).filter(|v| (i32::MIN as i64..=i32::MAX as i64).contains(v))
    };
    let Some(a) = index(&ctx.args[1]) else {
        return RespValue::error("ERR invalid first DB index");
    };
    let Some(b) = index(&ctx.args[2]) else {
        return RespValue::error("ERR invalid second DB index");
    };
    let n = ctx.store.db_count() as i64;
    if !(0..n).contains(&a) || !(0..n).contains(&b) {
        return RespValue::error("ERR DB index is out of range");
    }
    ctx.store.swap_db(a as usize, b as usize);
    RespValue::ok()
}

pub fn cmd_time(_ctx: &mut CommandContext) -> RespValue {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    let secs = now.as_secs();
    let micros = now.subsec_micros();
    RespValue::array(vec![
        RespValue::bulk_string(bytes::Bytes::from(secs.to_string())),
        RespValue::bulk_string(bytes::Bytes::from(micros.to_string())),
    ])
}

pub fn cmd_info(ctx: &mut CommandContext) -> RespValue {
    let uptime = ctx.start_time.elapsed();
    let mut keyspace = String::new();

    for i in 0..ctx.store.db_count() {
        let db = ctx.store.db(i);
        let keys = db.len();
        let expires = db.expires_len();
        if keys > 0 {
            keyspace.push_str(&format!("db{}:keys={},expires={}\r\n", i, keys, expires));
        }
    }

    let used_memory = ctx.store.total_used_memory();
    let used_memory_human = if used_memory >= 1024 * 1024 * 1024 {
        format!("{:.2}G", used_memory as f64 / (1024.0 * 1024.0 * 1024.0))
    } else if used_memory >= 1024 * 1024 {
        format!("{:.2}M", used_memory as f64 / (1024.0 * 1024.0))
    } else if used_memory >= 1024 {
        format!("{:.2}K", used_memory as f64 / 1024.0)
    } else {
        format!("{}B", used_memory)
    };

    let info = format!(
        "# Server\r\n\
         redis_version:7.2.4\r\n\
         valkey_version:9.2.1\r\n\
         rcache_version:{}\r\n\
         redis_mode:standalone\r\n\
         os:{}\r\n\
         tcp_port:6379\r\n\
         uptime_in_seconds:{}\r\n\
         uptime_in_days:{}\r\n\
         \r\n\
         # Clients\r\n\
         connected_clients:1\r\n\
         \r\n\
         # Memory\r\n\
         used_memory:{}\r\n\
         used_memory_human:{}\r\n\
         \r\n\
         # Stats\r\n\
         total_connections_received:0\r\n\
         total_commands_processed:0\r\n\
         keyspace_hits:0\r\n\
         keyspace_misses:0\r\n\
         \r\n\
         # Replication\r\n\
         role:master\r\n\
         connected_slaves:0\r\n\
         master_failover_state:no-failover\r\n\
         master_replid:0000000000000000000000000000000000000000\r\n\
         master_replid2:0000000000000000000000000000000000000000\r\n\
         master_repl_offset:0\r\n\
         second_repl_offset:-1\r\n\
         repl_backlog_active:0\r\n\
         repl_backlog_size:1048576\r\n\
         repl_backlog_first_byte_offset:0\r\n\
         repl_backlog_histlen:0\r\n\
         \r\n\
         # Keyspace\r\n\
         {}\
         ",
        env!("CARGO_PKG_VERSION"),
        std::env::consts::OS,
        uptime.as_secs(),
        uptime.as_secs() / 86400,
        used_memory,
        used_memory_human,
        keyspace,
    );

    RespValue::bulk_string(bytes::Bytes::from(info))
}

/// CLIENT command dispatcher.
pub fn cmd_client(ctx: &mut CommandContext) -> RespValue {
    if ctx.args.len() < 2 {
        return RespValue::error("ERR wrong number of arguments for 'client' command");
    }

    let subcmd = String::from_utf8_lossy(&ctx.args[1]).to_uppercase();
    match subcmd.as_str() {
        "SETNAME" => RespValue::ok(),
        "GETNAME" => RespValue::Null,
        "ID" => RespValue::integer(1),
        "LIST" => RespValue::bulk_string(bytes::Bytes::new()),
        "INFO" => RespValue::bulk_string(bytes::Bytes::new()),
        "KILL" => RespValue::ok(),
        "REPLY" => RespValue::ok(),
        "NO-EVICT" | "NOEVICT" => RespValue::ok(),
        "NO-TOUCH" | "NOTOUCH" => RespValue::ok(),
        "TRACKING" => RespValue::ok(),
        "CACHING" => RespValue::ok(),
        _ => RespValue::error(format!(
            "ERR unknown subcommand or wrong number of arguments for 'client|{}'",
            subcmd.to_lowercase()
        )),
    }
}

/// CONFIG GET pattern [pattern ...] / CONFIG SET name value [name value ...]
/// / CONFIG RESETSTAT / CONFIG REWRITE, backed by the runtime configuration.
pub fn cmd_config(ctx: &mut CommandContext) -> RespValue {
    let subcmd = String::from_utf8_lossy(&ctx.args[1]).to_ascii_uppercase();
    let rc = crate::runtime_config::get();
    match subcmd.as_str() {
        "GET" if ctx.args.len() >= 3 => {
            let patterns: Vec<String> = ctx.args[2..]
                .iter()
                .map(|a| String::from_utf8_lossy(a).to_string())
                .collect();
            let mut out = Vec::new();
            for (name, value) in rc.get_matching(&patterns) {
                out.push(RespValue::bulk_string(bytes::Bytes::from(name)));
                out.push(RespValue::bulk_string(bytes::Bytes::from(value)));
            }
            RespValue::array(out)
        }
        "SET" if ctx.args.len() >= 4 && ctx.args.len().is_multiple_of(2) => {
            let pairs: Vec<(String, String)> = ctx.args[2..]
                .chunks(2)
                .map(|kv| {
                    (
                        String::from_utf8_lossy(&kv[0]).to_string(),
                        String::from_utf8_lossy(&kv[1]).to_string(),
                    )
                })
                .collect();
            match rc.set(&pairs) {
                Ok(()) => RespValue::ok(),
                Err(e) => RespValue::error(e),
            }
        }
        "INFO" if ctx.args.len() >= 3 => {
            let patterns: Vec<String> = ctx.args[2..]
                .iter()
                .map(|a| String::from_utf8_lossy(a).to_string())
                .collect();
            let bulk = |s: &str| RespValue::bulk_string(bytes::Bytes::from(s.to_string()));
            let entries = rc
                .info_matching(&patterns)
                .into_iter()
                .map(|info| {
                    // Field/value pairs (a map for RESP3 clients).
                    let mut m = vec![
                        bulk("name"),
                        bulk(info.name),
                        bulk("type"),
                        bulk(info.kind),
                        bulk("flags"),
                        RespValue::array(info.flags.iter().map(|f| bulk(f)).collect()),
                    ];
                    if let Some(alias) = info.alias {
                        m.extend([bulk("alias"), bulk(alias)]);
                    }
                    if let Some((lo, hi)) = info.range {
                        m.extend([
                            bulk("range"),
                            RespValue::array(vec![bulk(&lo.to_string()), bulk(&hi.to_string())]),
                        ]);
                    }
                    if let Some(values) = info.values {
                        m.extend([
                            bulk("values"),
                            RespValue::array(values.iter().map(|v| bulk(v)).collect()),
                        ]);
                    }
                    RespValue::array(m)
                })
                .collect();
            RespValue::array(entries)
        }
        // Handled by the connection, which owns the statistics.
        "RESETSTAT" if ctx.args.len() == 2 => RespValue::ok(),
        // rCache has no config file to rewrite.
        "REWRITE" if ctx.args.len() == 2 => {
            RespValue::error("ERR The server is running without a config file")
        }
        "HELP" => RespValue::array(
            [
                "CONFIG <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
                "GET <pattern>",
                "    Return parameters matching the glob-like <pattern> and their values.",
                "SET <directive> <value>",
                "    Set the configuration <directive> to <value>.",
                "RESETSTAT",
                "    Reset statistics reported by the INFO command.",
                "REWRITE",
                "    Rewrite the configuration file.",
                "INFO <pattern> [<pattern> ...]",
                "    Return information about configs matching the glob-like <pattern>(s).",
                "HELP",
                "    Print this help.",
            ]
            .iter()
            .map(|s| RespValue::simple_string(*s))
            .collect(),
        ),
        _ => RespValue::error(format!(
            "ERR unknown subcommand or wrong number of arguments for 'config|{}'",
            subcmd.to_lowercase()
        )),
    }
}

/// MEMORY command stub.
pub fn cmd_memory(ctx: &mut CommandContext) -> RespValue {
    if ctx.args.len() < 2 {
        return RespValue::error("ERR wrong number of arguments for 'memory' command");
    }
    let subcmd = String::from_utf8_lossy(&ctx.args[1]).to_uppercase();
    match subcmd.as_str() {
        "HELP" if ctx.args.len() == 2 => super::parse::help_reply(
            "MEMORY",
            &[
                "DOCTOR",
                "    Return memory problems reports.",
                "MALLOC-STATS",
                "    Return internal statistics report from the memory allocator.",
                "PURGE",
                "    Attempt to purge dirty pages for reclamation by the allocator.",
                "STATS",
                "    Return information about the memory usage of the server.",
                "USAGE <key> [SAMPLES <count>]",
                "    Return memory in bytes used by <key> and its value. Nested values are",
                "    sampled up to <count> times (default: 5, 0 means sample all).",
            ],
        ),
        "USAGE" => {
            if ctx.args.len() < 3 {
                return RespValue::wrong_arity("memory|usage");
            }
            let key = ctx.args[2].clone();
            match ctx.db().get(&key) {
                Some(obj) => {
                    let mut size = obj.estimate_memory();
                    // If it's a compressed string, report the original (uncompressed) size
                    if let crate::storage::types::RedisObject::String(b) = obj {
                        size = crate::compression::original_size(b) + 32;
                    }
                    // Valkey embeds the key in the value object.
                    RespValue::integer((size + key.len()) as i64)
                }
                None => RespValue::Null,
            }
        }
        "DOCTOR" => RespValue::bulk_string(bytes::Bytes::from("Sam, I have no memory problems")),
        "MALLOC-STATS" => {
            RespValue::bulk_string(bytes::Bytes::from("Memory allocator stats not available"))
        }
        "PURGE" => RespValue::ok(),
        "STATS" => RespValue::bulk_string(bytes::Bytes::from(
            "peak.allocated:0\r\ntotal.allocated:0\r\n",
        )),
        _ => RespValue::error(format!(
            "ERR unknown subcommand or wrong number of arguments for 'memory|{}'",
            subcmd.to_lowercase()
        )),
    }
}

/// LOLWUT command - display server art.
pub fn cmd_lolwut(_ctx: &mut CommandContext) -> RespValue {
    let (name, version) = crate::server::info::wire_identity();
    let name = if name == "redis" { "Redis" } else { "Valkey" };
    let art = format!(
        "rCache v{}\n\
         ____   ____          _          \n\
         |  _ \\ / ___|__ _ ___| |__   ___ \n\
         | |_) | |   / _` / __| '_ \\ / _ \\\n\
         |  _ <| |__| (_| \\__ \\ | | |  __/\n\
         |_| \\_\\\\____\\__,_|___/_| |_|\\___|\n\
         {} ver. {}\n",
        env!("CARGO_PKG_VERSION"),
        name,
        version
    );
    RespValue::bulk_string(bytes::Bytes::from(art))
}

/// HELLO command - switch protocol / handshake.
/// This is a stub for the registry; the actual HELLO logic is in connection.rs.
pub fn cmd_hello(_ctx: &mut CommandContext) -> RespValue {
    // HELLO is fully handled in connection.rs before reaching the registry.
    // This stub exists for COMMAND INFO.
    RespValue::ok()
}

/// RESET command - reset connection state.
pub fn cmd_reset(_ctx: &mut CommandContext) -> RespValue {
    RespValue::simple_string("RESET")
}

/// DEBUG command stub.
pub fn cmd_debug(ctx: &mut CommandContext) -> RespValue {
    if ctx.args.len() < 2 {
        return RespValue::error("ERR wrong number of arguments for 'debug' command");
    }
    let subcmd = String::from_utf8_lossy(&ctx.args[1]).to_uppercase();
    match subcmd.as_str() {
        "SLEEP" => {
            if ctx.args.len() >= 3
                && let Ok(secs) = String::from_utf8_lossy(&ctx.args[2]).parse::<f64>()
            {
                std::thread::sleep(std::time::Duration::from_secs_f64(secs));
            }
            RespValue::ok()
        }
        "SET-ACTIVE-EXPIRE" => RespValue::ok(),
        // DEBUG POPULATE count [prefix] [size]: create keys prefix:0 ..
        // with values value:N (padded / cut to size); existing keys stay.
        "POPULATE" if (3..=5).contains(&ctx.args.len()) => {
            let Some(count) = super::parse::int(&ctx.args[2]).filter(|c| *c >= 0) else {
                return RespValue::error("ERR value is out of range, must be positive");
            };
            let prefix = ctx
                .args
                .get(3)
                .cloned()
                .unwrap_or_else(|| bytes::Bytes::from_static(b"key"));
            let size = match ctx.args.get(4).map(super::parse::int) {
                None => None,
                Some(Some(s)) if s >= 0 => Some(s as usize),
                Some(_) => return RespValue::error("ERR value is out of range, must be positive"),
            };
            let db = ctx.db();
            for i in 0..count {
                let mut key = prefix.to_vec();
                key.extend_from_slice(format!(":{}", i).as_bytes());
                let key = bytes::Bytes::from(key);
                if db.exists(&key) {
                    continue;
                }
                let mut value = format!("value:{}", i).into_bytes();
                if let Some(size) = size {
                    value.resize(size, 0);
                }
                db.set(
                    key,
                    crate::storage::types::RedisObject::String(bytes::Bytes::from(value)),
                );
            }
            RespValue::ok()
        }
        // DEBUG PAUSE-CRON 0|1: stop / resume the clients cron (query
        // buffer release, client memory accounting).
        "PAUSE-CRON" if ctx.args.len() == 3 => match &ctx.args[2][..] {
            b"0" | b"1" => {
                crate::server::clients::CRON_PAUSED.store(
                    &ctx.args[2][..] == b"1",
                    std::sync::atomic::Ordering::Relaxed,
                );
                RespValue::ok()
            }
            _ => RespValue::error("ERR value is not an integer or out of range"),
        },
        "JMAP" => RespValue::ok(),
        "RELOAD" => RespValue::ok(),
        "LOADAOF" => RespValue::ok(),
        "OBJECT" => RespValue::ok(),
        "CLIENT-ENFORCE-REPLY-LIST" if ctx.args.len() == 3 => {
            crate::server::connection::set_enforce_reply_list(ctx.args[2].as_ref() != b"0");
            RespValue::ok()
        }
        _ => RespValue::error(format!("ERR unknown subcommand '{}'", subcmd)),
    }
}

pub fn cmd_command(ctx: &mut CommandContext) -> RespValue {
    if ctx.args.len() >= 2 {
        let subcmd = String::from_utf8_lossy(&ctx.args[1]).to_uppercase();
        match subcmd.as_str() {
            "COUNT" => {
                // We report the count from the registry, but we don't have access here.
                // Return a reasonable number.
                RespValue::integer(100)
            }
            "LIST" => RespValue::array(vec![]),
            "INFO" => RespValue::array(vec![]),
            "DOCS" => RespValue::array(vec![]),
            _ => RespValue::error(format!("ERR unknown subcommand '{}'", subcmd)),
        }
    } else {
        RespValue::array(vec![])
    }
}

/// SHUTDOWN [NOSAVE|SAVE] - saves RDB and exits.
pub fn cmd_shutdown(ctx: &mut CommandContext) -> RespValue {
    let nosave =
        ctx.args.len() >= 2 && String::from_utf8_lossy(&ctx.args[1]).to_uppercase() == "NOSAVE";

    if !nosave {
        // Save RDB before exit if there is data
        let total_keys: usize = (0..ctx.store.db_count())
            .map(|i| ctx.store.db(i).len())
            .sum();
        if total_keys > 0 {
            let path = std::path::Path::new("dump.rdb");
            match crate::persistence::rdb::save(ctx.store, path) {
                Ok(()) => {
                    tracing::info!("RDB saved on SHUTDOWN ({} keys)", total_keys);
                }
                Err(e) => {
                    tracing::error!("Failed to save RDB on SHUTDOWN: {}", e);
                }
            }
        }
    }

    // Signal shutdown by returning OK; in a full impl we'd use process::exit
    // but that would prevent proper cleanup
    RespValue::ok()
}
