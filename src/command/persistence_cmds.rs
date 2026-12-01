use super::registry::CommandContext;
use crate::persistence::bgsave::{self, Cancelled, StartError};
use crate::protocol::RespValue;
use std::time::{SystemTime, UNIX_EPOCH};

/// Save the RDB snapshot to the configured `dbfilename` and reset the
/// change counter.
fn save_snapshot(ctx: &mut CommandContext) -> Result<(), std::io::Error> {
    let file = crate::runtime_config::get()
        .value("dbfilename")
        .unwrap_or_else(|| "dump.rdb".to_string());
    crate::persistence::rdb::save(ctx.store, std::path::Path::new(&file))?;
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    ctx.store.mark_saved(now);
    Ok(())
}

/// SAVE - blocking foreground RDB save.
pub fn cmd_save(ctx: &mut CommandContext) -> RespValue {
    if bgsave::in_progress() {
        return RespValue::error("ERR Background save already in progress");
    }
    bgsave::count_save();
    match save_snapshot(ctx) {
        Ok(()) => RespValue::ok(),
        Err(e) => RespValue::error(format!("ERR saving RDB: {}", e)),
    }
}

/// BGSAVE [SCHEDULE] | BGSAVE CANCEL (Valkey 9.2). The snapshot point is
/// taken now, under the store lock; the data is written in the background
/// (see `persistence::bgsave`). Inside EXEC the save is scheduled for after
/// the transaction.
pub fn cmd_bgsave(ctx: &mut CommandContext) -> RespValue {
    for arg in &ctx.args[1..] {
        if arg.eq_ignore_ascii_case(b"SCHEDULE") {
            continue;
        }
        if arg.eq_ignore_ascii_case(b"CANCEL") {
            if ctx.args.len() != 2 {
                return RespValue::error("ERR Cancel cannot be combined with other options");
            }
            return match bgsave::cancel(ctx.store) {
                Cancelled::Running => RespValue::simple_string("Background saving cancelled"),
                Cancelled::Scheduled => {
                    RespValue::simple_string("Scheduled background saving cancelled")
                }
                Cancelled::Nothing => RespValue::error(
                    "ERR Background saving is currently not in progress or scheduled",
                ),
            };
        }
        return RespValue::error("ERR syntax error");
    }
    if bgsave::in_progress() {
        return RespValue::error("ERR Background save already in progress");
    }
    if ctx.store.in_exec() {
        bgsave::schedule();
        return RespValue::simple_string("Background saving scheduled");
    }
    match bgsave::start(ctx.store) {
        Ok(()) => RespValue::simple_string("Background saving started"),
        Err(StartError::InProgress) => RespValue::error("ERR Background save already in progress"),
        Err(StartError::Io(e)) => RespValue::error(format!("ERR background save failed: {}", e)),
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
