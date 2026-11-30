use super::registry::CommandContext;
use crate::protocol::RespValue;
use std::time::{SystemTime, UNIX_EPOCH};

/// SAVE command - blocking foreground RDB save.
pub fn cmd_save(ctx: &mut CommandContext) -> RespValue {
    let path = std::path::Path::new("dump.rdb");
    match crate::persistence::rdb::save(ctx.store, path) {
        Ok(()) => {
            ctx.store.last_save = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_secs();
            RespValue::ok()
        }
        Err(e) => RespValue::error(format!("ERR saving RDB: {}", e)),
    }
}

/// BGSAVE command - background RDB save.
/// We clone the store data, then serialize in a background tokio task.
/// The actual spawning is done in the connection handler since we need the Arc<SharedState>.
/// Here we just do the foreground clone + save as a simplification since
/// command handlers are synchronous. The connection handler will release the lock
/// after this returns.
pub fn cmd_bgsave(ctx: &mut CommandContext) -> RespValue {
    // We mark that a background save was requested.
    // The actual background save is coordinated by returning a special marker.
    // For simplicity, we do the snapshot (clone data) synchronously here,
    // then the save happens. Since command handlers hold the store lock,
    // we do the save inline (store is already locked).
    let path = std::path::Path::new("dump.rdb");
    match crate::persistence::rdb::save(ctx.store, path) {
        Ok(()) => {
            ctx.store.last_save = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_secs();
            RespValue::simple_string("Background saving started")
        }
        Err(e) => RespValue::error(format!("ERR background save failed: {}", e)),
    }
}

/// LASTSAVE command - return unix timestamp of last successful save.
pub fn cmd_lastsave(ctx: &mut CommandContext) -> RespValue {
    RespValue::integer(ctx.store.last_save as i64)
}

/// BGREWRITEAOF - handled at the connection level, which owns the AOF writer.
/// Reached only when queued inside MULTI.
pub fn cmd_bgrewriteaof(_ctx: &mut CommandContext) -> RespValue {
    RespValue::error("ERR BGREWRITEAOF is not allowed inside MULTI")
}
