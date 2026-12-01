#![warn(dead_code)]

mod command;
pub mod compression;
mod config;
mod hex;
mod http;
mod memory;
mod notification;
pub mod persistence;
mod protocol;
mod runtime_config;
pub mod scripting_engine;
mod server;
mod storage;

use config::Config;
use server::Server;
use storage::Store;
use tracing_subscriber::EnvFilter;

fn main() {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::from_default_env().add_directive("rcache=info".parse().unwrap()),
        )
        .init();

    let config = Config::from_args();
    let workers = config.worker_threads.unwrap_or_else(default_worker_threads);
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(workers)
        .enable_all()
        .build()
        .unwrap_or_else(|e| {
            eprintln!("Cannot start the runtime: {}", e);
            std::process::exit(1);
        });
    runtime.block_on(serve(config));
}

/// Threads serving connections when `--worker-threads` is not given.
/// Commands run one at a time (under the store lock), so threads beyond a
/// few only add contention for it: they parse and write in parallel but
/// spend more time waiting for the lock than they save.
fn default_worker_threads() -> usize {
    std::thread::available_parallelism()
        .map_or(1, |n| n.get())
        .min(DEFAULT_MAX_WORKER_THREADS)
}

const DEFAULT_MAX_WORKER_THREADS: usize = 4;

async fn serve(config: Config) {
    if let Err(e) = runtime_config::init(&config) {
        eprintln!("\n*** FATAL CONFIG ERROR ***\n>>> {}", e);
        std::process::exit(1);
    }
    // requirepass is the default user's password; `user` directives and the
    // ACL file are applied after it (they may redefine the default user).
    if let Some(pass) = config.requirepass.as_deref() {
        command::acl::set_default_password(Some(pass));
    }
    command::acl::set_databases(config.databases);
    if let Err(e) = command::acl::init(&config.acl) {
        eprintln!("ACL configuration error: {}", e);
        std::process::exit(1);
    }
    tracing::info!("Starting rCache on {}:{}", config.bind, config.port);

    // MEMORY STATS startup.allocated: before the dataset loads.
    memory::mark_startup();
    let store = load_on_startup(&config);

    let server = Server::new(config, store);
    if let Err(e) = server.run().await {
        tracing::error!("Server error: {}", e);
        std::process::exit(1);
    }
}

fn load_on_startup(config: &Config) -> Store {
    let aof_path = std::path::Path::new(&config.aof_filename);
    let rdb_path = std::path::Path::new(&config.rdb_filename);

    if config.aof_enabled && aof_path.exists() {
        tracing::info!("Loading data from AOF file: {}", config.aof_filename);
        let mut store = Store::new(config.databases);
        match persistence::aof::replay(aof_path, &mut store) {
            Ok(count) => {
                tracing::info!("AOF replay complete: {} commands replayed", count);
                return store;
            }
            Err(e) => {
                tracing::error!("Failed to replay AOF: {}", e);
            }
        }
    }

    if rdb_path.exists() {
        tracing::info!("Loading data from RDB file: {}", config.rdb_filename);
        match persistence::rdb::load(rdb_path, config.databases) {
            Ok(store) => {
                let total_keys: usize = (0..store.db_count()).map(|i| store.db(i).len()).sum();
                tracing::info!("RDB load complete: {} keys loaded", total_keys);
                return store;
            }
            Err(e) => {
                tracing::error!("Failed to load RDB: {}", e);
            }
        }
    }

    tracing::info!("Starting with empty dataset");
    Store::new(config.databases)
}
