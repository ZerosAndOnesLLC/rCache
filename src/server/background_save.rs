//! Runs background saves (`persistence::bgsave`) on the server's runtime,
//! then an AOF rewrite that was scheduled while the save ran.

use std::sync::{Arc, Weak};

use super::SharedState;
use crate::persistence::bgsave::{self, Job};

/// Let BGSAVE start background saves on this server.
pub(crate) fn install(state: &Arc<SharedState>) {
    let weak: Weak<SharedState> = Arc::downgrade(state);
    bgsave::set_spawner(Box::new(move |job| {
        if let Some(state) = weak.upgrade() {
            tokio::spawn(run(state, job));
        }
    }));
}

async fn run(state: Arc<SharedState>, job: Option<Job>) {
    let job = match job {
        Some(job) => job,
        // Scheduled (BGSAVE inside EXEC): the lock is free once the
        // transaction is over.
        None => match bgsave::begin_scheduled(&mut *state.store.lock().await) {
            Some(job) => job,
            None => return,
        },
    };
    let id = job.id();
    // In its own task, so a panic is contained and the save cleaned up
    // (otherwise writes would keep copying keys for a dead save).
    let writer = Arc::clone(&state);
    let handle = tokio::spawn(async move { bgsave::drive(&writer.store, job).await });
    if handle.await.is_err() {
        bgsave::fail(
            &mut *state.store.lock().await,
            id,
            "background save task panicked",
        );
    }
    if bgsave::take_aof_rewrite_scheduled() {
        let store = state.store.lock().await;
        let mut aof = state.aof_writer.lock().await;
        if let Some(writer) = aof.as_mut() {
            match writer.rewrite(&store) {
                Ok(()) => tracing::info!("Background append only file rewriting (scheduled) done"),
                Err(e) => tracing::warn!("Scheduled AOF rewrite failed: {}", e),
            }
        }
    }
}
