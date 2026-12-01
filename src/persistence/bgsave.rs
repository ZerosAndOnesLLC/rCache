//! BGSAVE without fork: a point-in-time snapshot written in the background
//! while clients keep being served (Valkey 9.2's "forkless" save).
//!
//! BGSAVE records the snapshot point under the store lock and writes the
//! header to a temp file; a task then writes the keyspace in bounded batches
//! (`Store::snapshot_step`), taking the store lock only to serialize a batch
//! and doing the file I/O without it. Keys about to change are copied on
//! write (see `storage::snapshot`), so the file holds exactly the data of
//! the snapshot point. On success the temp file is synced and renamed over
//! `dbfilename`; on failure or cancel it is removed.
//!
//! The magic depends on the content (path hashes and hash field TTLs need
//! Valkey's RDB 80/81), which a background save only knows at the end: it
//! writes the Redis 7.2 magic first, then rewrites it and fixes the checksum
//! (CRC-64 is linear, see `crc64_zeros`).
//!
//! SAVE and SHUTDOWN stay synchronous (`rdb::save`). INFO reports the save
//! as Valkey reports a forkless one (`rdb_bgsave_in_progress`,
//! `forkless_*`, ...).

use std::io::{self, SeekFrom};
use std::path::{Path, PathBuf};
use std::sync::{LazyLock, Mutex as StdMutex, MutexGuard, OnceLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use tokio::io::{AsyncSeekExt, AsyncWriteExt};
use tokio::sync::Notify;

use super::crc64::{crc64, crc64_update, crc64_zeros};
use super::rdb;
use crate::storage::Store;
use crate::storage::snapshot::{StepBudget, StepState};

/// Keys per batch when no `rdb-key-save-delay` is set. With the byte and
/// time limits below, a batch holds the store lock for well under a
/// millisecond unless a single value is huge.
const BATCH_KEYS: usize = 512;
const BATCH_BYTES: usize = 256 << 10;
const BATCH_TIME: Duration = Duration::from_micros(200);

/// A background save between `begin` and `drive`.
pub struct Job {
    id: u64,
    file: std::fs::File,
    temp_path: PathBuf,
    final_path: PathBuf,
    header: Vec<u8>,
    /// `Store::modifications()` at the snapshot point.
    modifications: u64,
}

impl Job {
    pub fn id(&self) -> u64 {
        self.id
    }
}

/// The save in progress.
struct Running {
    id: u64,
    temp_path: PathBuf,
    started: Instant,
    keys_total: u64,
    /// Entries serialized for the file / written to it.
    queued: u64,
    processed: u64,
    /// When the entry being written started (None between batches).
    item_started: Option<Instant>,
    /// Keys per batch now (`forkless_queue_length_target`).
    batch_target: u64,
}

struct Control {
    next_id: u64,
    running: Option<Running>,
    /// BGSAVE ran inside EXEC: it starts once the transaction is over.
    scheduled: bool,
    /// BGREWRITEAOF arrived during a save: it runs once the save is over.
    aof_rewrite_scheduled: bool,
    saves: u64,
    last_ok: bool,
    /// Seconds the last background save took (-1: none yet).
    last_secs: i64,
    /// A background save has finished (rdb_last_bgsave_type).
    any_finished: bool,
}

static CONTROL: StdMutex<Control> = StdMutex::new(Control {
    next_id: 1,
    running: None,
    scheduled: false,
    aof_rewrite_scheduled: false,
    saves: 0,
    last_ok: true,
    last_secs: -1,
    any_finished: false,
});

/// Wakes a save sleeping in `rdb-key-save-delay` when it is cancelled.
static CANCELLED: LazyLock<Notify> = LazyLock::new(Notify::new);

fn control() -> MutexGuard<'static, Control> {
    CONTROL.lock().unwrap_or_else(|e| e.into_inner())
}

/// Runs a save in the background: `Some(job)` drives a save already
/// begun, `None` starts the scheduled one. Installed by the server.
pub type Spawner = Box<dyn Fn(Option<Job>) + Send + Sync>;
static SPAWNER: OnceLock<Spawner> = OnceLock::new();

/// Install the function that runs saves in the background (server start).
pub fn set_spawner(spawner: Spawner) {
    let _ = SPAWNER.set(spawner);
}

fn unix_now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

fn dbfilename() -> PathBuf {
    PathBuf::from(
        crate::runtime_config::get()
            .value("dbfilename")
            .unwrap_or_else(|| "dump.rdb".to_string()),
    )
}

/// A background save is running (INFO rdb_bgsave_in_progress).
pub fn in_progress() -> bool {
    control().running.is_some()
}

/// Count a synchronous SAVE (INFO rdb_saves).
pub fn count_save() {
    control().saves += 1;
}

/// Why BGSAVE did not start.
#[derive(Debug)]
pub enum StartError {
    InProgress,
    Io(io::Error),
}

/// Record the snapshot point and create the temp file. The caller holds the
/// store lock; `drive` writes the data.
pub fn begin(store: &mut Store) -> Result<Job, StartError> {
    begin_to(store, dbfilename())
}

/// `begin`, saving to `final_path`.
pub fn begin_to(store: &mut Store, final_path: PathBuf) -> Result<Job, StartError> {
    let mut c = control();
    if c.running.is_some() {
        return Err(StartError::InProgress);
    }
    let (file, temp_path) = super::util::create_temp_file(&final_path).map_err(StartError::Io)?;
    let id = c.next_id;
    c.next_id += 1;
    c.saves += 1;
    let start = store.snapshot_begin(id);
    c.running = Some(Running {
        id,
        temp_path: temp_path.clone(),
        started: Instant::now(),
        keys_total: start.keys,
        queued: 0,
        processed: 0,
        item_started: None,
        batch_target: BATCH_KEYS as u64,
    });
    tracing::info!("Background saving started (forkless)");
    Ok(Job {
        id,
        file,
        temp_path,
        final_path,
        header: start.header,
        modifications: store.modifications(),
    })
}

/// BGSAVE: begin a save and hand it to the background runner (or, without
/// one, e.g. in unit tests, write it before returning).
pub fn start(store: &mut Store) -> Result<(), StartError> {
    let job = begin(store)?;
    match SPAWNER.get() {
        Some(spawn) => spawn(Some(job)),
        None => run_inline(store, job),
    }
    Ok(())
}

/// BGSAVE inside EXEC: run once the transaction is over.
pub fn schedule() {
    control().scheduled = true;
    if let Some(spawn) = SPAWNER.get() {
        spawn(None);
    }
}

/// Start the scheduled save, if it is still scheduled (the runner calls
/// this once it holds the store lock, after the transaction).
pub fn begin_scheduled(store: &mut Store) -> Option<Job> {
    {
        let mut c = control();
        if !c.scheduled || c.running.is_some() {
            return None;
        }
        c.scheduled = false;
    }
    match begin(store) {
        Ok(job) => Some(job),
        Err(e) => {
            tracing::warn!("Scheduled background save failed to start: {:?}", e);
            None
        }
    }
}

/// What BGSAVE CANCEL did.
#[derive(Debug, PartialEq, Eq)]
pub enum Cancelled {
    Running,
    Scheduled,
    Nothing,
}

/// BGSAVE CANCEL (and SHUTDOWN): stop the save in progress (its temp file is
/// removed) or forget a scheduled one. The caller holds the store lock.
pub fn cancel(store: &mut Store) -> Cancelled {
    let mut c = control();
    if let Some(r) = c.running.take() {
        if store.snapshot_id() == Some(r.id) {
            store.snapshot_end();
        }
        let _ = std::fs::remove_file(&r.temp_path);
        c.last_secs = r.started.elapsed().as_secs() as i64;
        drop(c);
        CANCELLED.notify_waiters();
        tracing::warn!("Background saving cancelled");
        return Cancelled::Running;
    }
    if c.scheduled {
        c.scheduled = false;
        return Cancelled::Scheduled;
    }
    Cancelled::Nothing
}

/// Save `id` died without finishing (its task panicked): drop its state
/// and temp file and record the failure.
pub fn fail(store: &mut Store, id: u64, why: &str) {
    if store.snapshot_id() == Some(id) {
        store.snapshot_end();
    }
    let mut c = control();
    if c.running.as_ref().is_some_and(|r| r.id == id) {
        if let Some(r) = c.running.take() {
            let _ = std::fs::remove_file(&r.temp_path);
            c.last_secs = r.started.elapsed().as_secs() as i64;
        }
        c.last_ok = false;
        c.any_finished = true;
        tracing::warn!("Background saving error: {}", why);
    }
}

/// BGREWRITEAOF: while a save runs the rewrite waits for it (returns true:
/// scheduled).
pub fn schedule_aof_rewrite_if_saving() -> bool {
    let mut c = control();
    if c.running.is_some() {
        c.aof_rewrite_scheduled = true;
        true
    } else {
        false
    }
}

/// Take a scheduled AOF rewrite (the runner, once the save is over).
pub fn take_aof_rewrite_scheduled() -> bool {
    std::mem::take(&mut control().aof_rewrite_scheduled)
}

fn budget(delay: i64) -> StepBudget {
    if delay > 0 {
        // One key per batch, as the delay applies per key.
        StepBudget {
            max_keys: 1,
            max_bytes: usize::MAX,
            max_time: Duration::MAX,
        }
    } else {
        StepBudget {
            max_keys: BATCH_KEYS,
            max_bytes: BATCH_BYTES,
            max_time: BATCH_TIME,
        }
    }
}

/// How a save ended.
#[derive(Debug, PartialEq, Eq)]
pub enum Outcome {
    Saved,
    Cancelled,
    Failed(String),
}

/// The output side of a save: the file and the running checksum.
struct Output {
    file: tokio::io::BufWriter<tokio::fs::File>,
    crc: u64,
    len: u64,
}

impl Output {
    async fn put(&mut self, data: &[u8]) -> io::Result<()> {
        self.crc = crc64_update(self.crc, data);
        self.len += data.len() as u64;
        self.file.write_all(data).await
    }
}

/// Update the progress of save `id` (if it is still the one running).
fn progress(id: u64, f: impl FnOnce(&mut Running)) -> bool {
    let mut c = control();
    match c.running.as_mut() {
        Some(r) if r.id == id => {
            f(r);
            true
        }
        _ => false,
    }
}

/// Write save `job` to its file: batches of the snapshot until it is
/// complete, then the checksum, magic, fsync and rename. The store lock is
/// only held while a batch is serialized.
pub async fn drive(store: &crate::storage::StoreLock, job: Job) -> Outcome {
    let id = job.id;
    let temp_path = job.temp_path.clone();
    let result = write_snapshot(store, job).await;
    let outcome = match result {
        Ok(o) => o,
        Err(e) => Outcome::Failed(e.to_string()),
    };
    if outcome != Outcome::Saved {
        let _ = tokio::fs::remove_file(&temp_path).await;
    }
    let mut guard = store.lock().await;
    if guard.snapshot_id() == Some(id) {
        guard.snapshot_end();
    }
    drop(guard);
    let mut c = control();
    if c.running.as_ref().is_some_and(|r| r.id == id) {
        let r = c.running.take();
        let secs = r.map_or(0, |r| r.started.elapsed().as_secs() as i64);
        c.last_secs = secs;
        match &outcome {
            Outcome::Saved => {
                c.last_ok = true;
                c.any_finished = true;
                tracing::info!("Background saving terminated with success");
            }
            Outcome::Failed(e) => {
                c.last_ok = false;
                c.any_finished = true;
                tracing::warn!("Background saving error: {}", e);
            }
            Outcome::Cancelled => {}
        }
    }
    outcome
}

async fn write_snapshot(store: &crate::storage::StoreLock, job: Job) -> io::Result<Outcome> {
    let Job {
        id,
        file,
        temp_path,
        final_path,
        header,
        modifications,
    } = job;
    let mut out = Output {
        file: tokio::io::BufWriter::with_capacity(1 << 16, tokio::fs::File::from_std(file)),
        crc: 0,
        len: 0,
    };
    out.put(&header).await?;
    drop(header);

    let mut batch: Vec<u8> = Vec::with_capacity(BATCH_BYTES + (64 << 10));
    let flags = loop {
        let delay = crate::runtime_config::get().rdb_key_save_delay();
        let b = budget(delay);
        batch.clear();
        let step = store.lock().await.snapshot_step(id, b, &mut batch);
        let now = Instant::now();
        if !progress(id, |r| {
            r.queued += step.entries;
            r.batch_target = b.max_keys as u64;
            r.item_started = (step.entries > 0).then_some(now);
        }) {
            return Ok(Outcome::Cancelled);
        }
        if !batch.is_empty() {
            out.put(&batch).await?;
        }
        if batch.capacity() > 4 * BATCH_BYTES {
            batch = Vec::with_capacity(BATCH_BYTES + (64 << 10));
        }
        if delay != 0 && step.entries > 0 {
            let wait = if delay > 0 {
                Duration::from_micros(delay as u64 * step.entries)
            } else if rand::random_range(0..delay.unsigned_abs()) == 0 {
                Duration::from_micros(1)
            } else {
                Duration::ZERO
            };
            if !wait.is_zero() {
                let cancelled = CANCELLED.notified();
                tokio::pin!(cancelled);
                cancelled.as_mut().enable();
                if !progress(id, |_| {}) {
                    return Ok(Outcome::Cancelled);
                }
                tokio::select! {
                    _ = tokio::time::sleep(wait) => {}
                    _ = &mut cancelled => {}
                }
            }
        }
        if !progress(id, |r| {
            r.processed += step.entries;
            r.item_started = None;
        }) {
            return Ok(Outcome::Cancelled);
        }
        match step.state {
            StepState::Running => tokio::task::yield_now().await,
            StepState::Done { flags } => break flags,
            StepState::Cancelled => return Ok(Outcome::Cancelled),
            StepState::Failed(e) => return Ok(Outcome::Failed(e)),
        }
    };

    out.put(&[rdb::RDB_EOF]).await?;
    let (magic, crc) = settle(out.crc, out.len, flags);
    let placeholder = rdb::magic(0);
    out.file.write_all(&crc.to_le_bytes()).await?;
    out.file.flush().await?;
    let mut file = out.file.into_inner();
    if magic != placeholder {
        file.seek(SeekFrom::Start(0)).await?;
        file.write_all(&magic).await?;
    }
    file.sync_all().await?;
    drop(file);

    // Rename unless cancelled meanwhile (the check and the rename are atomic
    // with respect to `cancel`).
    {
        let c = control();
        if !c.running.as_ref().is_some_and(|r| r.id == id) {
            return Ok(Outcome::Cancelled);
        }
        std::fs::rename(&temp_path, &final_path)?;
    }
    sync_dir(&final_path).await;
    store.lock().await.mark_saved_at(unix_now(), modifications);
    Ok(Outcome::Saved)
}

/// The final magic of a snapshot with content `flags`, and the checksum of
/// the file once that magic replaces the placeholder: `crc` and `len` cover
/// everything written (placeholder magic through `EOF`).
fn settle(crc: u64, len: u64, flags: u8) -> ([u8; rdb::MAGIC_LEN], u64) {
    let placeholder = rdb::magic(0);
    let magic = rdb::magic(flags);
    if magic == placeholder {
        return (magic, crc);
    }
    let delta: Vec<u8> = placeholder.iter().zip(&magic).map(|(a, b)| a ^ b).collect();
    let fixed = crc ^ crc64_zeros(crc64(&delta), len - rdb::MAGIC_LEN as u64);
    (magic, fixed)
}

/// Make the rename durable (best effort).
async fn sync_dir(path: &Path) {
    let dir = match path.parent() {
        Some(p) if !p.as_os_str().is_empty() => p.to_path_buf(),
        _ => PathBuf::from("."),
    };
    if let Ok(d) = tokio::fs::File::open(&dir).await {
        let _ = d.sync_all().await;
    }
}

/// Without a background runner (unit tests): write the whole save now.
fn run_inline(store: &mut Store, job: Job) {
    use std::io::{Seek, Write};
    let id = job.id;
    let result = (|| -> io::Result<u8> {
        let mut file = std::io::BufWriter::new(&job.file);
        let mut crc = crc64(&job.header);
        let mut len = job.header.len() as u64;
        file.write_all(&job.header)?;
        let mut batch = Vec::new();
        let flags = loop {
            batch.clear();
            let step = store.snapshot_step(id, budget(0), &mut batch);
            crc = crc64_update(crc, &batch);
            len += batch.len() as u64;
            file.write_all(&batch)?;
            match step.state {
                StepState::Running => {}
                StepState::Done { flags } => break flags,
                StepState::Cancelled => return Err(io::Error::other("cancelled")),
                StepState::Failed(e) => return Err(io::Error::other(e)),
            }
        };
        crc = crc64_update(crc, &[rdb::RDB_EOF]);
        len += 1;
        file.write_all(&[rdb::RDB_EOF])?;
        let (magic, crc) = settle(crc, len, flags);
        file.write_all(&crc.to_le_bytes())?;
        file.flush()?;
        drop(file);
        let mut f = &job.file;
        f.seek(SeekFrom::Start(0))?;
        f.write_all(&magic)?;
        job.file.sync_all()?;
        std::fs::rename(&job.temp_path, &job.final_path)?;
        Ok(flags)
    })();
    if store.snapshot_id() == Some(id) {
        store.snapshot_end();
    }
    let mut c = control();
    let secs = c
        .running
        .take()
        .map_or(0, |r| r.started.elapsed().as_secs() as i64);
    c.last_secs = secs;
    c.any_finished = true;
    c.last_ok = result.is_ok();
    if result.is_ok() {
        store.mark_saved_at(unix_now(), job.modifications);
    } else {
        let _ = std::fs::remove_file(&job.temp_path);
    }
}

/// INFO persistence: the save fields, in Valkey's order (`dirty` and
/// `last_save` come from the store).
pub fn info_persistence(out: &mut String, dirty: u64, last_save: u64) {
    use std::fmt::Write;
    let c = control();
    let (current_secs, processed, total) = match &c.running {
        Some(r) => (
            r.started.elapsed().as_secs() as i64,
            r.processed,
            r.keys_total,
        ),
        None => (-1, 0, 0),
    };
    let _ = write!(
        out,
        "current_save_keys_processed:{processed}\r\ncurrent_save_keys_total:{total}\r\n\
         rdb_changes_since_last_save:{dirty}\r\n\
         rdb_bgsave_in_progress:{}\r\nrdb_current_bgsave_type:{}\r\nrdb_last_bgsave_type:{}\r\n\
         rdb_last_save_time:{last_save}\r\nrdb_last_bgsave_status:{}\r\n\
         rdb_last_bgsave_time_sec:{}\r\nrdb_current_bgsave_time_sec:{current_secs}\r\n\
         rdb_saves:{}\r\n",
        u8::from(c.running.is_some()),
        if c.running.is_some() {
            "forkless"
        } else {
            "none"
        },
        if c.any_finished { "forkless" } else { "none" },
        if c.last_ok { "ok" } else { "err" },
        c.last_secs,
        c.saves,
    );
}

/// INFO persistence `aof_rewrite_scheduled`.
pub fn aof_rewrite_scheduled() -> bool {
    control().aof_rewrite_scheduled
}

/// INFO persistence, last line: `forkless_estimated_seconds_remaining`.
pub fn info_estimate(out: &mut String) {
    use std::fmt::Write;
    let c = control();
    let estimate = match &c.running {
        Some(r) if r.processed > 0 => {
            let remaining = r.keys_total.saturating_sub(r.processed);
            let runtime_ms = r.started.elapsed().as_millis() as u64;
            (remaining * runtime_ms / r.processed / 1000) as i64
        }
        _ => -1,
    };
    let _ = write!(out, "forkless_estimated_seconds_remaining:{estimate}\r\n");
}

/// INFO debug: Valkey's forkless iteration metrics (-1 / 0 when idle).
pub fn info_debug(out: &mut String) {
    use std::fmt::Write;
    let c = control();
    let (item_ms, queue, target, queued, processed) = match &c.running {
        Some(r) => (
            r.item_started.map_or(0, |t| t.elapsed().as_millis() as i64),
            r.queued.saturating_sub(r.processed),
            r.batch_target,
            r.queued,
            r.processed,
        ),
        None => (-1, 0, 0, 0, 0),
    };
    let _ = write!(
        out,
        "forkless_fallbacks_module:0\r\nforkless_fallbacks_slot_import:0\r\n\
         forkless_fallbacks_exclude_data:0\r\nforkless_fallbacks_missing_inband_repl:0\r\n\
         forkless_fallbacks_compression:0\r\nforkless_current_item_ms:{item_ms}\r\n\
         forkless_current_queue_length:{queue}\r\nforkless_queue_length_target:{target}\r\n\
         forkless_dbentries_queued:{queued}\r\nforkless_dbentries_processed:{processed}\r\n"
    );
}

#[cfg(test)]
#[path = "bgsave_tests.rs"]
mod tests;
