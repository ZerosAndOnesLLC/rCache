//! INFO: server state in Redis's section format.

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
];

/// Counts gathered outside the store lock (they need other async locks).
pub struct Extra {
    pub pubsub_channels: usize,
    pub pubsub_patterns: usize,
    pub pubsubshard_channels: usize,
    pub tcp_port: u16,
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
            "all" | "everything" => want.extend(ALL_SECTIONS),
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
                let _ = write!(
                    out,
                    "# Server\r\nredis_version:7.2.0\r\nrcache_version:{}\r\nredis_git_sha1:00000000\r\n\
                     redis_git_dirty:0\r\nredis_build_id:0\r\nredis_mode:standalone\r\nos:{} {}\r\n\
                     arch_bits:{}\r\nmonotonic_clock:POSIX clock_gettime\r\nmultiplexing_api:{}\r\n\
                     atomicvar_api:c11-builtin\r\ngcc_version:0.0.0\r\nprocess_id:{}\r\nprocess_supervised:no\r\n\
                     run_id:{}\r\ntcp_port:{}\r\nserver_time_usec:{}\r\nuptime_in_seconds:{}\r\n\
                     uptime_in_days:{}\r\nhz:{}\r\nconfigured_hz:{}\r\nlru_clock:{}\r\nexecutable:{}\r\n\
                     config_file:\r\nio_threads_active:0\r\n",
                    env!("CARGO_PKG_VERSION"),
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
                    now.as_secs() & 0xFF_FFFF,
                    std::env::current_exe().map(|p| p.display().to_string()).unwrap_or_default(),
                );
            }
            "clients" => {
                let _ = write!(
                    out,
                    "# Clients\r\nconnected_clients:{}\r\ncluster_connections:0\r\nmaxclients:{}\r\n\
                     client_recent_max_input_buffer:0\r\nclient_recent_max_output_buffer:0\r\n\
                     blocked_clients:{}\r\ntracking_clients:{}\r\nclients_in_timeout_table:{}\r\n\
                     total_blocking_keys:{}\r\ntotal_blocking_keys_on_nokey:{}\r\n",
                    state.clients.count(),
                    rc.int("maxclients"),
                    state.clients.count_flag(flag::BLOCKED),
                    state.clients.count_flag(flag::TRACKING),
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
                     maxmemory_policy:{}\r\nmem_fragmentation_ratio:{:.2}\r\nmem_not_counted_for_evict:0\r\nmem_allocator:rust\r\n\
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
                let (hits, misses, expired, evicted) = store.key_stats();
                let expired_fields: u64 = (0..store.db_count())
                    .map(|i| store.db(i).expired_fields())
                    .sum();
                let tracking = state.tracking().totals();
                let acl_denied = crate::command::acl::denied_counts();
                let _ = write!(
                    out,
                    "# Stats\r\ntotal_connections_received:{}\r\ntotal_commands_processed:{}\r\n\
                     instantaneous_ops_per_sec:0\r\ntotal_net_input_bytes:0\r\ntotal_net_output_bytes:0\r\n\
                     rejected_connections:0\r\nsync_full:0\r\nsync_partial_ok:0\r\nsync_partial_err:0\r\n\
                     expired_keys:{expired}
expired_fields:{expired_fields}
expired_stale_perc:0.00
expired_time_cap_reached_count:0
\
                     evicted_keys:{evicted}
evicted_clients:0
evicted_scripts:{}
keyspace_hits:{hits}
\
                     keyspace_misses:{misses}\r\npubsub_channels:{}\r\npubsub_patterns:{}\r\n\
                     pubsubshard_channels:{}\r\nlatest_fork_usec:0\r\ntotal_forks:0\r\n\
                     migrate_cached_sockets:0\r\nslave_expires_tracked_keys:0\r\nactive_defrag_hits:0\r\n\
                     tracking_total_keys:{}\r\ntracking_total_items:{}\r\ntracking_total_prefixes:{}\r\n\
                     unexpected_error_replies:0\r\ntotal_error_replies:{}\r\ndump_payload_sanitizations:0\r\n\
                     total_reads_processed:{}\r\ntotal_writes_processed:{}\r\n\
                     client_query_buffer_limit_disconnections:0\r\nclient_output_buffer_limit_disconnections:0\r\n\
                     acl_access_denied_auth:{}\r\nacl_access_denied_cmd:{}\r\nacl_access_denied_key:{}\r\n\
                     acl_access_denied_channel:{}\r\nacl_access_denied_tls_cert:0\r\n\
                     acl_access_denied_db:{}\r\n",
                    state.connections_total.load(Ordering::Relaxed),
                    state.commands_processed.load(Ordering::Relaxed),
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
                    acl_denied.auth,
                    acl_denied.cmd,
                    acl_denied.key,
                    acl_denied.channel,
                    acl_denied.db,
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
                let _ = write!(
                    out,
                    "# CPU\r\nused_cpu_sys:{sys:.6}\r\nused_cpu_user:{user:.6}\r\n\
                     used_cpu_sys_children:0.000000\r\nused_cpu_user_children:0.000000\r\n\
                     used_cpu_sys_main_thread:{sys:.6}\r\nused_cpu_user_main_thread:{user:.6}\r\n"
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
            "latencystats" => out.push_str("# Latencystats\r\n"),
            "cluster" => out.push_str("# Cluster\r\ncluster_enabled:0\r\n"),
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
