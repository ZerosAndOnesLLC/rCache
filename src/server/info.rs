//! INFO: server state in Valkey's section format.
//!
//! rCache presents itself the way Valkey 9.2 does for compatibility:
//! `redis_version:7.2.4` (what Valkey reports for Redis clients) and
//! `valkey_version:9.2.1` (the Valkey release whose behaviour rCache
//! follows; valkey-cli reads it to decide which commands to offer), with
//! `server_name:rcache` and `rcache_version` for rCache itself.

use std::fmt::Write as _;
use std::sync::atomic::Ordering;

use super::SharedState;
use super::clients::flag;
use crate::storage::Store;

const DEFAULT_SECTIONS: &[&str] = &[
    "server",
    "clients",
    "memory",
    "persistence",
    "stats",
    "replication",
    "cpu",
    "modules",
    "errorstats",
    "cluster",
    "keyspace",
];
const ALL_SECTIONS: &[&str] = &[
    "server",
    "tls",
    "clients",
    "memory",
    "persistence",
    "stats",
    "replication",
    "cpu",
    "modules",
    "commandstats",
    "errorstats",
    "latencystats",
    "cluster",
    "keyspace",
    // Only when asked for by name.
    "debug",
];

/// Counts gathered outside the store lock (they need other async locks).
pub struct Extra {
    pub pubsub_channels: usize,
    pub pubsub_patterns: usize,
    pub pubsubshard_channels: usize,
    pub tcp_port: u16,
}

/// Redis version reported for compatibility (as Valkey does).
pub const REDIS_COMPAT_VERSION: &str = "7.2.4";
/// Valkey release whose behaviour rCache follows.
pub const VALKEY_COMPAT_VERSION: &str = "9.2.1";

/// Name and version rCache gives in HELLO and LOLWUT: `rcache` with the
/// Valkey version it matches, or with `extended-redis-compatibility yes`
/// Redis's (as Valkey does for old clients). INFO also reports
/// `server_name` and `rcache_version`.
pub fn wire_identity() -> (&'static str, &'static str) {
    if redis_compat() {
        ("redis", REDIS_COMPAT_VERSION)
    } else {
        // rCache's own name, with the Valkey release whose behaviour it
        // matches as the version (clients gate features on the version).
        ("rcache", VALKEY_COMPAT_VERSION)
    }
}

/// `extended-redis-compatibility` is on.
pub fn redis_compat() -> bool {
    crate::runtime_config::get()
        .value("extended-redis-compatibility")
        .as_deref()
        == Some("yes")
}

/// Resolve INFO arguments to the list of sections to print, in Redis order.
fn wanted_sections(args: &[String]) -> Vec<&'static str> {
    if args.is_empty() {
        return DEFAULT_SECTIONS.to_vec();
    }
    let mut want: Vec<&'static str> = Vec::new();
    for a in args {
        match a.to_ascii_lowercase().as_str() {
            "default" => want.extend(DEFAULT_SECTIONS),
            "all" | "everything" => want.extend(ALL_SECTIONS.iter().filter(|s| **s != "debug")),
            other => {
                if let Some(s) = ALL_SECTIONS.iter().find(|s| **s == other) {
                    want.push(s);
                }
            }
        }
    }
    ALL_SECTIONS
        .iter()
        .copied()
        .filter(|s| want.contains(s))
        .collect()
}

fn human(bytes: u64) -> String {
    let b = bytes as f64;
    if b >= 1024.0 * 1024.0 * 1024.0 {
        format!("{:.2}G", b / (1024.0 * 1024.0 * 1024.0))
    } else if b >= 1024.0 * 1024.0 {
        format!("{:.2}M", b / (1024.0 * 1024.0))
    } else if b >= 1024.0 {
        format!("{:.2}K", b / 1024.0)
    } else {
        format!("{}B", bytes)
    }
}

/// Resident set size in bytes (Linux); 0 elsewhere.
fn rss_bytes() -> u64 {
    std::fs::read_to_string("/proc/self/statm")
        .ok()
        .and_then(|s| s.split_whitespace().nth(1)?.parse::<u64>().ok())
        .map(|pages| pages * 4096)
        .unwrap_or(0)
}

/// (user, system) CPU seconds of this process (Linux); zeros elsewhere.
fn cpu_seconds() -> (f64, f64) {
    let Ok(stat) = std::fs::read_to_string("/proc/self/stat") else {
        return (0.0, 0.0);
    };
    // Fields after the parenthesised command name; utime/stime are 14/15.
    let after = stat.rsplit_once(')').map(|(_, r)| r).unwrap_or("");
    let fields: Vec<&str> = after.split_whitespace().collect();
    let ticks = |i: usize| {
        fields
            .get(i)
            .and_then(|v| v.parse::<f64>().ok())
            .unwrap_or(0.0)
            / 100.0
    };
    (ticks(11), ticks(12))
}

pub fn build(state: &SharedState, store: &Store, args: &[String], extra: &Extra) -> String {
    let rc = crate::runtime_config::get();
    let mut out = String::new();
    for (i, section) in wanted_sections(args).into_iter().enumerate() {
        if i > 0 {
            out.push_str("\r\n");
        }
        match section {
            "server" => {
                let uptime = state.start_time.elapsed().as_secs();
                let now = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap_or_default();
                let bind = rc.value("bind").unwrap_or_default();
                let binds: String = bind
                    .split_whitespace()
                    .map(|b| format!(",bind={}", b))
                    .collect();
                let _ = write!(
                    out,
                    "# Server\r\nredis_version:{REDIS_COMPAT_VERSION}\r\nserver_name:rcache\r\n\
                     valkey_version:{VALKEY_COMPAT_VERSION}\r\nvalkey_release_stage:ga\r\nrcache_version:{}\r\n\
                     redis_git_sha1:00000000\r\nredis_git_dirty:0\r\nredis_build_id:0\r\n\
                     {}_mode:standalone\r\nos:{} {}\r\n\
                     arch_bits:{}\r\nmonotonic_clock:POSIX clock_gettime\r\nmultiplexing_api:{}\r\n\
                     atomicvar_api:c11-builtin\r\ngcc_version:0.0.0\r\nprocess_id:{}\r\nprocess_supervised:no\r\n\
                     run_id:{}\r\ntcp_port:{}\r\nserver_time_usec:{}\r\nuptime_in_seconds:{}\r\n\
                     uptime_in_days:{}\r\nhz:{}\r\nconfigured_hz:{}\r\nclients_hz:{}\r\nlru_clock:{}\r\nexecutable:{}\r\n\
                     config_file:\r\nio_threads_active:0\r\navailability_zone:{}\r\n\
                     listener0:name=tcp{},port={}\r\n",
                    env!("CARGO_PKG_VERSION"),
                    if redis_compat() { "redis" } else { "server" },
                    std::env::consts::OS,
                    std::env::consts::ARCH,
                    usize::BITS,
                    if cfg!(target_os = "linux") { "epoll" } else { "kqueue" },
                    std::process::id(),
                    state.run_id,
                    extra.tcp_port,
                    now.as_micros(),
                    uptime,
                    uptime / 86400,
                    rc.int("hz"),
                    rc.int("hz"),
                    rc.int("hz"),
                    now.as_secs() & 0xFF_FFFF,
                    std::env::current_exe().map(|p| p.display().to_string()).unwrap_or_default(),
                    rc.value("availability-zone").unwrap_or_default(),
                    binds,
                    extra.tcp_port,
                );
            }
            "tls" => out.push_str(
                "# TLS\r\ntls_server_cert_serial:none\r\ntls_server_cert_expires_in_seconds:0\r\n\
                 tls_server_alt_cert_serial:none\r\ntls_server_alt_cert_expires_in_seconds:0\r\n\
                 tls_client_cert_serial:none\r\ntls_client_cert_expires_in_seconds:0\r\n\
                 tls_ca_cert_serial:none\r\ntls_ca_cert_expires_in_seconds:0\r\n",
            ),
            "clients" => {
                let all = state.clients.all();
                let watching = all
                    .iter()
                    .filter(|h| h.watch.load(Ordering::Relaxed) > 0)
                    .count();
                let watched: usize = all.iter().map(|h| h.watch.load(Ordering::Relaxed)).sum();
                let (reason, actions, remaining) = match state.active_pause() {
                    Some((until, all)) => (
                        "client_pause",
                        if all { "all" } else { "write" },
                        until
                            .saturating_duration_since(std::time::Instant::now())
                            .as_millis(),
                    ),
                    None => ("none", "none", 0),
                };
                let _ = write!(
                    out,
                    "# Clients\r\nconnected_clients:{}\r\nconnected_priority_clients:{}\r\n\
                     cluster_connections:0\r\nmaxclients:{}\r\n\
                     client_recent_max_input_buffer:0\r\nclient_recent_max_output_buffer:0\r\n\
                     blocked_clients:{}\r\ntracking_clients:{}\r\npubsub_clients:{}\r\n\
                     watching_clients:{watching}\r\nclients_in_timeout_table:{}\r\n\
                     total_watched_keys:{watched}\r\ntotal_blocking_keys:{}\r\n\
                     total_blocking_keys_on_nokey:{}\r\npaused_reason:{reason}\r\n\
                     paused_actions:{actions}\r\npaused_timeout_milliseconds:{remaining}\r\n",
                    all.len(),
                    super::admission::PRIORITY_CLIENTS.load(Ordering::Relaxed),
                    rc.int("maxclients"),
                    state.clients.count_flag(flag::BLOCKED),
                    state.clients.count_flag(flag::TRACKING),
                    state.clients.count_flag(flag::PUBSUB),
                    state.clients.count_flag(flag::BLOCKED),
                    state.blocking.keys_count(),
                    state.blocking.nokey_keys_count(),
                );
            }
            "memory" => {
                let used = crate::memory::used() as u64;
                let peak = crate::memory::peak() as u64;
                let dataset = store.total_used_memory() as u64;
                let rss = rss_bytes();
                let maxmemory = rc.maxmemory() as u64;
                let (funcs, libs) = crate::scripting_engine::functions::counts();
                let (vm_eval, scripts_eval) = crate::scripting_engine::eval::memory();
                let (vm_functions, scripts_functions) =
                    crate::scripting_engine::functions::memory();
                let _ = write!(
                    out,
                    "# Memory\r\nused_memory:{used}\r\nused_memory_human:{}\r\nused_memory_rss:{rss}\r\n\
                     used_memory_rss_human:{}\r\nused_memory_peak:{peak}\r\nused_memory_peak_human:{}\r\n\
                     used_memory_dataset:{dataset}\r\nmaxmemory:{maxmemory}\r\nmaxmemory_human:{}\r\n\
                     maxmemory_policy:{}\r\nmem_fragmentation_ratio:{:.2}\r\nmem_not_counted_for_evict:0\r\n\
                     mem_clients_slaves:0\r\nmem_clients_normal:{}\r\nmem_allocator:rust\r\n\
                     lazyfree_pending_objects:0\r\nlazyfreed_objects:0\r\n\
                     used_memory_lua:{vm_eval}\r\nused_memory_vm_eval:{vm_eval}\r\nused_memory_lua_human:{}\r\n\
                     used_memory_scripts_eval:{scripts_eval}\r\n\
                     number_of_cached_scripts:{}\r\nnumber_of_functions:{}\r\nnumber_of_libraries:{}\r\n\
                     used_memory_vm_functions:{vm_functions}\r\nused_memory_vm_total:{}\r\n\
                     used_memory_vm_total_human:{}\r\nused_memory_functions:{scripts_functions}\r\n\
                     used_memory_scripts:{}\r\nused_memory_scripts_human:{}\r\n",
                    human(used),
                    human(rss),
                    human(peak),
                    human(maxmemory),
                    rc.maxmemory_policy(),
                    if used > 0 { rss as f64 / used as f64 } else { 1.0 },
                    state.clients.total_memory(),
                    human(vm_eval as u64),
                    crate::scripting_engine::eval::cached_script_count(),
                    funcs,
                    libs,
                    vm_eval + vm_functions,
                    human((vm_eval + vm_functions) as u64),
                    scripts_eval + scripts_functions,
                    human((scripts_eval + scripts_functions) as u64),
                );
            }
            "persistence" => {
                let _ = write!(
                    out,
                    "# Persistence\r\nloading:0\r\nasync_loading:0\r\ncurrent_cow_peak:0\r\n\
                     rdb_changes_since_last_save:{}\r\nrdb_bgsave_in_progress:0\r\nrdb_last_save_time:{}\r\n\
                     rdb_last_bgsave_status:ok\r\naof_enabled:{}\r\naof_rewrite_in_progress:0\r\n\
                     aof_rewrite_scheduled:0\r\naof_last_bgrewrite_status:ok\r\naof_last_write_status:ok\r\n",
                    store.dirty(),
                    store.last_save,
                    u8::from(state.aof_active),
                );
            }
            "stats" => {
                let (cycles_ps, cycle_us, ops, in_kbps, out_kbps) =
                    super::eventloop::instantaneous();
                let (hits, misses, expired, evicted) = store.key_stats();
                let expired_fields: u64 = (0..store.db_count())
                    .map(|i| store.db(i).expired_fields())
                    .sum();
                let tracking = state.tracking().totals();
                let acl_denied = crate::command::acl::denied_counts();
                let _ = write!(
                    out,
                    "# Stats\r\ntotal_connections_received:{}\r\ntotal_commands_processed:{}\r\n\
                     instantaneous_ops_per_sec:{ops}\r\ntotal_net_input_bytes:{}\r\ntotal_net_output_bytes:{}\r\n\
                     instantaneous_input_kbps:{in_kbps:.2}\r\ninstantaneous_output_kbps:{out_kbps:.2}\r\n\
                     rejected_connections:{}\r\nrejected_priority_connections:{}\r\nsync_full:0\r\n\
                     sync_partial_ok:0\r\nsync_partial_err:0\r\n\
                     expired_keys:{expired}\r\nexpired_fields:{expired_fields}\r\nexpired_stale_perc:0.00\r\n\
                     expired_time_cap_reached_count:0\r\n\
                     evicted_keys:{evicted}\r\nevicted_clients:{}\r\nevicted_scripts:{}\r\nkeyspace_hits:{hits}\r\n\
                     keyspace_misses:{misses}\r\npubsub_channels:{}\r\npubsub_patterns:{}\r\n\
                     pubsubshard_channels:{}\r\nlatest_fork_usec:0\r\ntotal_forks:0\r\n\
                     migrate_cached_sockets:0\r\nslave_expires_tracked_keys:0\r\nactive_defrag_hits:0\r\n\
                     tracking_total_keys:{}\r\ntracking_total_items:{}\r\ntracking_total_prefixes:{}\r\n\
                     unexpected_error_replies:0\r\ntotal_error_replies:{}\r\ndump_payload_sanitizations:0\r\n\
                     total_reads_processed:{}\r\ntotal_writes_processed:{}\r\n\
                     client_query_buffer_limit_disconnections:{}\r\nclient_output_buffer_limit_disconnections:{}\r\n\
                     acl_access_denied_auth:{}\r\nacl_access_denied_cmd:{}\r\nacl_access_denied_key:{}\r\n\
                     acl_access_denied_channel:{}\r\nacl_access_denied_tls_cert:0\r\n\
                     acl_access_denied_db:{}\r\neventloop_cycles:{}\r\neventloop_duration_sum:{}\r\n\
                     eventloop_duration_cmd_sum:{}\r\ninstantaneous_eventloop_cycles_per_sec:{cycles_ps}\r\n\
                     instantaneous_eventloop_duration_usec:{cycle_us}\r\n",
                    state.connections_total.load(Ordering::Relaxed),
                    state.commands_processed.load(Ordering::Relaxed),
                    super::clients::NET_INPUT_BYTES.load(Ordering::Relaxed),
                    super::clients::NET_OUTPUT_BYTES.load(Ordering::Relaxed),
                    super::admission::REJECTED.load(Ordering::Relaxed),
                    super::admission::REJECTED_PRIORITY.load(Ordering::Relaxed),
                    super::clients::EVICTED_CLIENTS.load(Ordering::Relaxed),
                    crate::scripting_engine::eval::evicted_scripts(),
                    extra.pubsub_channels,
                    extra.pubsub_patterns,
                    extra.pubsubshard_channels,
                    tracking.keys,
                    tracking.items,
                    tracking.prefixes,
                    state.total_error_replies.load(Ordering::Relaxed),
                    state.commands_processed.load(Ordering::Relaxed),
                    state.commands_processed.load(Ordering::Relaxed),
                    super::clients::QBUF_LIMIT_DISCONNECTIONS.load(Ordering::Relaxed),
                    super::clients::OBUF_DISCONNECTIONS.load(Ordering::Relaxed),
                    acl_denied.auth,
                    acl_denied.cmd,
                    acl_denied.key,
                    acl_denied.channel,
                    acl_denied.db,
                    super::eventloop::CYCLES.load(Ordering::Relaxed),
                    super::eventloop::DURATION_US.load(Ordering::Relaxed),
                    super::eventloop::CMD_DURATION_US.load(Ordering::Relaxed),
                );
            }
            "replication" => out.push_str(
                "# Replication\r\nrole:master\r\nconnected_slaves:0\r\nmaster_failover_state:no-failover\r\n\
                 master_replid:0000000000000000000000000000000000000000\r\n\
                 master_replid2:0000000000000000000000000000000000000000\r\nmaster_repl_offset:0\r\n\
                 second_repl_offset:-1\r\nrepl_backlog_active:0\r\nrepl_backlog_size:1048576\r\n\
                 repl_backlog_first_byte_offset:0\r\nrepl_backlog_histlen:0\r\n",
            ),
            "cpu" => {
                let (user, sys) = cpu_seconds();
                // Time spent running commands (Valkey: time the main thread
                // was busy rather than waiting for events).
                let active_us: u64 = state
                    .latency_stats
                    .try_lock()
                    .map(|stats| stats.values().map(|s| s.total_us).sum())
                    .unwrap_or(0);
                let active = active_us as f64 / 1e6;
                let _ = write!(
                    out,
                    "# CPU\r\nused_cpu_sys:{sys:.6}\r\nused_cpu_user:{user:.6}\r\n\
                     used_cpu_sys_children:0.000000\r\nused_cpu_user_children:0.000000\r\n\
                     used_cpu_sys_main_thread:{sys:.6}\r\nused_cpu_user_main_thread:{user:.6}\r\n\
                     used_active_time_main_thread:{active:.6}\r\n"
                );
            }
            "modules" => out.push_str("# Modules\r\n"),
            "commandstats" => {
                out.push_str("# Commandstats\r\n");
                if let Ok(stats) = state.latency_stats.try_lock() {
                    let mut names: Vec<&String> = stats.keys().collect();
                    names.sort();
                    for name in names {
                        let s = &stats[name];
                        let _ = write!(
                            out,
                            "cmdstat_{}:calls={},usec={},usec_per_call={:.2},rejected_calls={},failed_calls={}\r\n",
                            name.to_lowercase(),
                            s.count,
                            s.total_us,
                            if s.count > 0 { s.total_us as f64 / s.count as f64 } else { 0.0 },
                            s.rejected,
                            s.failed,
                        );
                    }
                }
            }
            "errorstats" => {
                out.push_str("# Errorstats\r\n");
                if let Ok(stats) = state.error_stats.lock() {
                    let mut names: Vec<(&String, &u64)> = stats.iter().collect();
                    names.sort();
                    for (prefix, count) in names {
                        let _ = write!(out, "errorstat_{}:count={}\r\n", prefix, count);
                    }
                }
            }
            "latencystats" => {
                out.push_str("# Latencystats\r\n");
                let percentiles = rc.latency_percentiles();
                if let Ok(stats) = state.latency_stats.try_lock() {
                    let mut names: Vec<&String> = stats
                        .iter()
                        .filter(|(_, s)| !s.histogram.is_empty())
                        .map(|(n, _)| n)
                        .collect();
                    names.sort();
                    for name in names {
                        let h = &stats[name].histogram;
                        let values: Vec<String> = percentiles
                            .iter()
                            .map(|p| format!("p{}={:.3}", p, h.percentile(*p)))
                            .collect();
                        let _ = write!(
                            out,
                            "latency_percentiles_usec_{}:{}\r\n",
                            name,
                            values.join(",")
                        );
                    }
                }
            }
            "cluster" => out.push_str("# Cluster\r\ncluster_enabled:0\r\n"),
            "debug" => {
                use super::eventloop as el;
                let _ = write!(
                    out,
                    "# Debug\r\neventloop_duration_aof_sum:0\r\neventloop_duration_cron_sum:{}\r\n\
                     eventloop_duration_max:{}\r\neventloop_cmd_per_cycle_max:{}\r\n\
                     eventloop_priority_duration_max:0\r\neventloop_priority_cmd_per_cycle_max:0\r\n",
                    el::CRON_DURATION_US.load(Ordering::Relaxed),
                    el::DURATION_MAX_US.load(Ordering::Relaxed),
                    el::CMD_PER_CYCLE_MAX.load(Ordering::Relaxed),
                );
            }
            "keyspace" => {
                out.push_str("# Keyspace\r\n");
                for i in 0..store.db_count() {
                    let db = store.db(i);
                    if !db.is_empty() {
                        let _ = write!(
                            out,
                            "db{}:keys={},expires={},avg_ttl=0,keys_with_volatile_items={}\r\n",
                            i,
                            db.len(),
                            db.expires_len(),
                            db.keys_with_volatile_items()
                        );
                    }
                }
            }
            _ => {}
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn section_selection() {
        assert_eq!(wanted_sections(&[]), DEFAULT_SECTIONS.to_vec());
        assert!(wanted_sections(&["all".into()]).contains(&"commandstats"));
        assert_eq!(
            wanted_sections(&["keyspace".into(), "server".into()]),
            vec!["server", "keyspace"]
        );
        assert!(wanted_sections(&["nonexistent".into()]).is_empty());
    }
}
