//! SHUTDOWN [NOSAVE | SAVE] [NOW] [FORCE] [ABORT] (Valkey 9.2).
//!
//! Saves the dataset when asked to (SAVE), or by default unless NOSAVE or
//! saving was turned off (`save ""`), syncs the append-only file, and exits
//! the process, which closes every client. If the save fails the server
//! keeps running and the caller gets an error, unless FORCE is given.

use bytes::Bytes;

use super::SharedState;
use crate::protocol::RespValue;

/// SHUTDOWN. Returns only when the server does not shut down.
pub async fn shutdown(state: &SharedState, args: &[Bytes]) -> RespValue {
    let (mut nosave, mut save, mut force, mut abort, mut failover) =
        (false, false, false, false, false);
    let mut other_flags = false;
    for a in &args[1..] {
        match a.to_ascii_uppercase().as_slice() {
            b"NOSAVE" => nosave = true,
            b"SAVE" => save = true,
            b"NOW" | b"SAFE" => other_flags = true,
            b"FORCE" => force = true,
            b"ABORT" => abort = true,
            b"FAILOVER" => failover = true,
            _ => return RespValue::error("ERR syntax error"),
        }
    }
    if (abort && (nosave || save || force || failover || other_flags)) || (nosave && save) {
        return RespValue::error("ERR syntax error");
    }
    if failover {
        return RespValue::error("ERR SHUTDOWN FAILOVER is only supported in cluster mode.");
    }
    if abort {
        // Shutdowns complete at once here: there is never one to abort.
        return RespValue::error("ERR No shutdown in progress.");
    }

    // A script past busy-reply-threshold holds the dataset: only NOSAVE
    // may shut down (as in Valkey).
    let threshold = crate::runtime_config::get().int("lua-time-limit").max(0) as u64;
    if !nosave
        && let Some(is_eval) =
            crate::scripting_engine::run::busy_script(std::time::Duration::from_millis(threshold))
    {
        return RespValue::error(if is_eval {
            "BUSY Redis is busy running a script. You can only call SCRIPT KILL or SHUTDOWN NOSAVE."
        } else {
            "BUSY Redis is busy running a script. You can only call FUNCTION KILL or SHUTDOWN NOSAVE."
        });
    }

    tracing::warn!("User requested shutdown...");
    let save = save || (!nosave && !crate::runtime_config::saving_disabled());
    finish(state, save, force).await;
    RespValue::error("ERR Errors trying to SHUTDOWN. Check logs.")
}

/// Save (if `save`), sync the AOF and exit the process. Returns only if
/// saving or syncing failed (and not `force`): the server keeps running.
async fn finish(state: &SharedState, save: bool, force: bool) {
    // A background save in progress is abandoned (its temp file removed),
    // as Valkey kills its save child.
    if crate::persistence::bgsave::in_progress() {
        tracing::warn!("There is a background save in progress. Cancelling it!");
        crate::persistence::bgsave::cancel(&mut *state.store.lock().await);
    }
    if save {
        let file = crate::runtime_config::get()
            .value("dbfilename")
            .unwrap_or_else(|| "dump.rdb".into());
        tracing::info!("Saving the final RDB snapshot before exiting.");
        let store = state.store.lock().await;
        if let Err(e) = crate::persistence::rdb::save(&store, std::path::Path::new(&file)) {
            if !force {
                tracing::warn!("Error trying to save the DB, can't exit: {}", e);
                return;
            }
            tracing::warn!("Error trying to save the DB, exiting anyway (FORCE): {}", e);
        }
    }
    if let Some(writer) = state.aof_writer.lock().await.as_mut()
        && let Err(e) = writer.fsync_now()
    {
        if !force {
            tracing::warn!("Error syncing the AOF, can't exit: {}", e);
            return;
        }
        tracing::warn!("Error syncing the AOF, exiting anyway (FORCE): {}", e);
    }
    tracing::warn!("rCache is now ready to exit, bye bye...");
    std::process::exit(0)
}

/// SIGTERM / SIGINT: shut down as `shutdown-on-sigterm` / `shutdown-on-sigint`
/// say (`default`: save unless saving is off; `save`, `nosave`, `force`).
/// If that fails the server keeps running.
#[cfg(unix)]
pub async fn handle_signals(state: std::sync::Arc<SharedState>) {
    use tokio::signal::unix::{SignalKind, signal};
    let (Ok(mut term), Ok(mut int)) = (
        signal(SignalKind::terminate()),
        signal(SignalKind::interrupt()),
    ) else {
        return;
    };
    loop {
        let param = tokio::select! {
            _ = term.recv() => "shutdown-on-sigterm",
            _ = int.recv() => "shutdown-on-sigint",
        };
        tracing::warn!(
            "Received {}, scheduling shutdown...",
            if param.ends_with("sigterm") {
                "SIGTERM"
            } else {
                "SIGINT"
            }
        );
        let flags = crate::runtime_config::get()
            .value(param)
            .unwrap_or_default();
        let has = |f: &str| flags.split_whitespace().any(|w| w == f);
        let save = has("save") || (!has("nosave") && !crate::runtime_config::saving_disabled());
        finish(&state, save, has("force")).await;
    }
}
