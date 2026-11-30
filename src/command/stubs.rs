use super::registry::CommandContext;
use crate::protocol::RespValue;
use bytes::Bytes;

// ============================================================
// Group 1: Connection-level command stubs
// These commands are intercepted in connection.rs before reaching
// the registry, but we register them so COMMAND INFO reports them.
// ============================================================

pub fn cmd_auth_stub(_ctx: &mut CommandContext) -> RespValue {
    RespValue::error("ERR AUTH handled at connection level")
}

pub fn cmd_multi_stub(_ctx: &mut CommandContext) -> RespValue {
    RespValue::error("ERR MULTI handled at connection level")
}

pub fn cmd_exec_stub(_ctx: &mut CommandContext) -> RespValue {
    RespValue::error("ERR EXEC handled at connection level")
}

pub fn cmd_discard_stub(_ctx: &mut CommandContext) -> RespValue {
    RespValue::error("ERR DISCARD handled at connection level")
}

pub fn cmd_watch_stub(_ctx: &mut CommandContext) -> RespValue {
    RespValue::error("ERR WATCH handled at connection level")
}

pub fn cmd_unwatch_stub(_ctx: &mut CommandContext) -> RespValue {
    RespValue::error("ERR UNWATCH handled at connection level")
}

pub fn cmd_subscribe_stub(_ctx: &mut CommandContext) -> RespValue {
    RespValue::error("ERR SUBSCRIBE handled at connection level")
}

pub fn cmd_unsubscribe_stub(_ctx: &mut CommandContext) -> RespValue {
    RespValue::error("ERR UNSUBSCRIBE handled at connection level")
}

pub fn cmd_psubscribe_stub(_ctx: &mut CommandContext) -> RespValue {
    RespValue::error("ERR PSUBSCRIBE handled at connection level")
}

pub fn cmd_punsubscribe_stub(_ctx: &mut CommandContext) -> RespValue {
    RespValue::error("ERR PUNSUBSCRIBE handled at connection level")
}

/// PUBLISH channel message
pub fn cmd_publish(ctx: &mut CommandContext) -> RespValue {
    let (channel, message) = (ctx.args[1].clone(), ctx.args[2].clone());
    RespValue::integer(ctx.store.publish(&channel, &message))
}

pub fn cmd_pubsub_stub(_ctx: &mut CommandContext) -> RespValue {
    RespValue::error("ERR PUBSUB handled at connection level")
}

pub fn cmd_quit_stub(_ctx: &mut CommandContext) -> RespValue {
    RespValue::ok()
}

// ============================================================
// Group 4: Other missing command stubs
// ============================================================

/// MIGRATE - handled at connection level (needs network I/O). Reached only
/// when queued inside MULTI, where blocking network I/O is not supported.
pub fn cmd_migrate_stub(_ctx: &mut CommandContext) -> RespValue {
    RespValue::error("ERR MIGRATE is not supported inside MULTI")
}

/// MONITOR - handled at connection level. Reached only when queued inside MULTI.
pub fn cmd_monitor(_ctx: &mut CommandContext) -> RespValue {
    RespValue::error("ERR MONITOR is not allowed inside MULTI")
}

/// WAITAOF numlocal numreplicas timeout, where blocking is not allowed
/// (inside MULTI or a script). The connection layer handles the blocking
/// form; here, like Valkey, reply at once without waiting. The local fsync
/// state is not visible from here, so local acks are reported as 0.
pub fn cmd_waitaof(ctx: &mut CommandContext) -> RespValue {
    let parse = |b: &Bytes| -> Option<i64> { std::str::from_utf8(b).ok()?.parse().ok() };
    let (Some(numlocal), Some(numreplicas)) = (parse(&ctx.args[1]), parse(&ctx.args[2])) else {
        return RespValue::error("ERR value is not an integer or out of range");
    };
    if numlocal < 0 || numreplicas < 0 {
        return RespValue::error("ERR value is out of range, must be positive");
    }
    match parse(&ctx.args[3]) {
        Some(t) if t >= 0 => {}
        Some(_) => return RespValue::error("ERR timeout is negative"),
        None => return RespValue::error("ERR timeout is not an integer or out of range"),
    }
    let aof = crate::runtime_config::try_get()
        .and_then(|c| c.value("appendonly"))
        .is_some_and(|v| v == "yes");
    if numlocal > 0 && !aof {
        return RespValue::error(
            "ERR WAITAOF cannot be used when numlocal is set but appendonly is disabled.",
        );
    }
    RespValue::array(vec![RespValue::integer(0), RespValue::integer(0)])
}

/// SPUBLISH shardchannel message
pub fn cmd_spublish(ctx: &mut CommandContext) -> RespValue {
    let (channel, message) = (ctx.args[1].clone(), ctx.args[2].clone());
    RespValue::integer(ctx.store.spublish(&channel, &message))
}

/// SSUBSCRIBE - sharded subscribe stub
pub fn cmd_ssubscribe_stub(_ctx: &mut CommandContext) -> RespValue {
    RespValue::error("ERR SSUBSCRIBE handled at connection level")
}

/// SUNSUBSCRIBE - sharded unsubscribe stub
pub fn cmd_sunsubscribe_stub(_ctx: &mut CommandContext) -> RespValue {
    RespValue::error("ERR SUNSUBSCRIBE handled at connection level")
}

/// COMMANDLOG subcommand - stub
pub fn cmd_commandlog(ctx: &mut CommandContext) -> RespValue {
    if ctx.args.len() < 2 {
        return RespValue::wrong_arity("commandlog");
    }
    let subcmd = String::from_utf8_lossy(&ctx.args[1]).to_uppercase();
    match subcmd.as_str() {
        "GET" => RespValue::array(vec![]),
        "LEN" => RespValue::integer(0),
        "RESET" => RespValue::ok(),
        _ => RespValue::error(format!(
            "ERR unknown subcommand or wrong number of arguments for 'commandlog|{}'",
            subcmd.to_lowercase()
        )),
    }
}

/// PFSELFTEST - stub returning OK
pub fn cmd_pfselftest(_ctx: &mut CommandContext) -> RespValue {
    RespValue::ok()
}

/// FAILOVER - stub returning OK
pub fn cmd_failover(_ctx: &mut CommandContext) -> RespValue {
    RespValue::ok()
}

/// SYNC - stub returning error (not supported)
pub fn cmd_sync(_ctx: &mut CommandContext) -> RespValue {
    RespValue::error("ERR SYNC not supported")
}

/// NAMESPACE - handled at connection level
pub fn cmd_namespace_stub(_ctx: &mut CommandContext) -> RespValue {
    RespValue::error("ERR NAMESPACE handled at connection level")
}
