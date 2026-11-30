use bytes::Bytes;
use std::fs::{File, OpenOptions};
use std::io::{self, BufRead, BufReader, BufWriter, Write};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};
use tokio::sync::watch;

use crate::protocol::RespValue;
use crate::storage::Store;

/// Maximum multibulk element count accepted from an AOF entry (mirrors the
/// RESP parser's limit). Guards replay of a tampered/corrupt AOF against
/// allocation-based DoS.
const AOF_MAX_MULTIBULK: usize = 1_048_576;
/// Maximum bulk-argument length accepted from an AOF entry (512 MB).
const AOF_MAX_BULK: usize = 512 * 1024 * 1024;

/// Append-Only File writer.
pub struct AofWriter {
    path: PathBuf,
    writer: BufWriter<File>,
    fsync_mode: FsyncMode,
    last_fsync: Instant,
    /// Logical byte offset of everything appended since open (monotonic,
    /// unaffected by rewrites).
    write_offset: u64,
    /// Database the AOF stream is positioned in (None = unknown, emit SELECT).
    current_db: Option<usize>,
    /// Highest `write_offset` known to be durable on disk. Published to
    /// WAITAOF waiters on every fsync.
    fsynced: watch::Sender<u64>,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum FsyncMode {
    Always,
    Everysec,
    No,
}

impl From<&str> for FsyncMode {
    fn from(s: &str) -> Self {
        match s.to_lowercase().as_str() {
            "always" => FsyncMode::Always,
            "everysec" => FsyncMode::Everysec,
            "no" => FsyncMode::No,
            _ => FsyncMode::Everysec,
        }
    }
}

impl AofWriter {
    /// Open or create the AOF file for appending.
    pub fn open(path: &Path, fsync_mode: FsyncMode) -> io::Result<Self> {
        let mut opts = OpenOptions::new();
        opts.create(true).append(true);
        crate::persistence::util::with_secure_mode(&mut opts);
        let file = opts.open(path)?;

        Ok(Self {
            path: path.to_path_buf(),
            writer: BufWriter::new(file),
            fsync_mode,
            last_fsync: Instant::now(),
            write_offset: 0,
            current_db: None,
            fsynced: watch::Sender::new(0),
        })
    }

    /// The active fsync policy: CONFIG SET appendfsync takes effect
    /// immediately; without a running server, the policy given to `open`.
    pub fn fsync_mode(&self) -> FsyncMode {
        match crate::runtime_config::try_get() {
            Some(rc) => FsyncMode::from(rc.appendfsync().as_str()),
            None => self.fsync_mode,
        }
    }

    /// Offset just past the last appended command.
    pub fn write_offset(&self) -> u64 {
        self.write_offset
    }

    /// Subscribe to the durable (fsynced) offset.
    pub fn subscribe_fsynced(&self) -> watch::Receiver<u64> {
        self.fsynced.subscribe()
    }

    /// True when appended data has not yet been fsynced.
    pub fn has_unsynced(&self) -> bool {
        *self.fsynced.borrow() < self.write_offset
    }

    /// Flush and fsync now, then publish the new durable offset.
    pub fn fsync_now(&mut self) -> io::Result<()> {
        self.writer.flush()?;
        self.writer.get_ref().sync_data()?;
        self.last_fsync = Instant::now();
        self.mark_synced();
        Ok(())
    }

    fn mark_synced(&self) {
        let off = self.write_offset;
        self.fsynced.send_if_modified(|cur| {
            if *cur < off {
                *cur = off;
                true
            } else {
                false
            }
        });
    }

    /// Append a single command in the current database context.
    /// Used for transaction markers (`MULTI`/`EXEC`), which carry no db.
    pub fn append(&mut self, args: &[Bytes]) -> io::Result<()> {
        self.write_command(args)?;
        self.apply_fsync_policy()
    }

    /// Append commands that executed in `db`, emitting `SELECT` when the AOF
    /// stream's current database differs. Optionally wraps them in
    /// `MULTI`/`EXEC` so replay applies them atomically. One fsync-policy
    /// application covers the whole batch.
    pub fn append_batch(
        &mut self,
        entries: &[(usize, Vec<Bytes>)],
        atomic: bool,
    ) -> io::Result<()> {
        if entries.is_empty() {
            return Ok(());
        }
        // Emit the SELECT for the first entry outside MULTI so the block
        // itself starts in the right database.
        let atomic = atomic && entries.len() > 1;
        if atomic {
            self.select_db(entries[0].0)?;
            self.write_command(&[Bytes::from_static(b"MULTI")])?;
        }
        for (db, args) in entries {
            self.select_db(*db)?;
            self.write_command(args)?;
        }
        if atomic {
            self.write_command(&[Bytes::from_static(b"EXEC")])?;
        }
        self.apply_fsync_policy()
    }

    fn select_db(&mut self, db: usize) -> io::Result<()> {
        if self.current_db != Some(db) {
            self.write_command(&[Bytes::from_static(b"SELECT"), Bytes::from(db.to_string())])?;
            self.current_db = Some(db);
        }
        Ok(())
    }

    fn write_command(&mut self, args: &[Bytes]) -> io::Result<()> {
        let mut written = 0u64;
        let header = format!("*{}\r\n", args.len());
        self.writer.write_all(header.as_bytes())?;
        written += header.len() as u64;
        for arg in args {
            let len_line = format!("${}\r\n", arg.len());
            self.writer.write_all(len_line.as_bytes())?;
            self.writer.write_all(arg)?;
            self.writer.write_all(b"\r\n")?;
            written += (len_line.len() + arg.len() + 2) as u64;
        }
        self.write_offset += written;
        Ok(())
    }

    fn apply_fsync_policy(&mut self) -> io::Result<()> {
        match self.fsync_mode() {
            FsyncMode::Always => self.fsync_now(),
            FsyncMode::Everysec => {
                self.writer.flush()?;
                if self.last_fsync.elapsed() >= Duration::from_secs(1) {
                    self.fsync_now()?;
                }
                Ok(())
            }
            // Let the OS decide when to write back.
            FsyncMode::No => self.writer.flush(),
        }
    }

    /// Rewrite the AOF as the minimal command set reproducing `store`:
    /// `FUNCTION LOAD` per function library (Redis's `rewriteFunctions`),
    /// then `SELECT` per non-empty database, then `RESTORE key 0 <payload>` and an
    /// absolute `PEXPIREAT` for keys with a TTL. Written to a temp file,
    /// fsynced, then atomically renamed over the live AOF; this writer then
    /// reopens the new file, so later appends land in it.
    pub fn rewrite(&mut self, store: &Store) -> io::Result<()> {
        // Flush anything buffered for the old file first.
        self.writer.flush()?;

        let (file, temp_path) = crate::persistence::util::create_temp_file(&self.path)?;
        let result = (|| -> io::Result<()> {
            let mut w = BufWriter::new(file);
            for code in crate::scripting_engine::functions::library_codes() {
                write_resp_command(
                    &mut w,
                    &[
                        Bytes::from_static(b"FUNCTION"),
                        Bytes::from_static(b"LOAD"),
                        code,
                    ],
                )?;
            }
            for db_index in 0..store.db_count() {
                let db = store.db(db_index);
                if db.is_empty() {
                    continue;
                }
                write_resp_command(
                    &mut w,
                    &[
                        Bytes::from_static(b"SELECT"),
                        Bytes::from(db_index.to_string()),
                    ],
                )?;
                let now = Instant::now();
                for (key, value) in db.iter() {
                    let expire = db.get_expire(key);
                    if expire.is_some_and(|at| at <= now) {
                        continue; // already expired; don't resurrect
                    }
                    let payload = crate::persistence::dump::serialize(value)?;
                    write_resp_command(
                        &mut w,
                        &[
                            Bytes::from_static(b"RESTORE"),
                            key.clone(),
                            Bytes::from_static(b"0"),
                            Bytes::from(payload),
                        ],
                    )?;
                    if let Some(at) = expire {
                        let ms = crate::storage::clock::instant_to_unix_ms(at);
                        write_resp_command(
                            &mut w,
                            &[
                                Bytes::from_static(b"PEXPIREAT"),
                                key.clone(),
                                Bytes::from(ms.to_string()),
                            ],
                        )?;
                    }
                }
            }
            w.flush()?;
            w.get_ref().sync_data()?;
            Ok(())
        })();
        if let Err(e) = result {
            let _ = std::fs::remove_file(&temp_path);
            return Err(e);
        }

        std::fs::rename(&temp_path, &self.path).inspect_err(|_| {
            let _ = std::fs::remove_file(&temp_path);
        })?;

        let mut opts = OpenOptions::new();
        opts.create(true).append(true);
        crate::persistence::util::with_secure_mode(&mut opts);
        self.writer = BufWriter::new(opts.open(&self.path)?);
        // The rewritten file ends in the last database it selected; force an
        // explicit SELECT before the next append.
        self.current_db = None;
        // The rewritten file is fsynced and reflects every prior write.
        self.last_fsync = Instant::now();
        self.mark_synced();
        Ok(())
    }

    /// Get the path of the AOF file.
    pub fn path(&self) -> &Path {
        &self.path
    }
}

/// Write a single RESP command (array of bulk strings) to a writer.
fn write_resp_command(w: &mut impl Write, args: &[Bytes]) -> io::Result<()> {
    write!(w, "*{}\r\n", args.len())?;
    for arg in args {
        write!(w, "${}\r\n", arg.len())?;
        w.write_all(arg)?;
        w.write_all(b"\r\n")?;
    }
    Ok(())
}

/// Replay an AOF file into `store` through the normal command handlers.
///
/// * Lazy expiry is disabled while loading so every command sees the key
///   state it saw at runtime; expired keys are reaped by active expiry later.
/// * `MULTI` ... `EXEC` blocks are applied only when complete.
/// * A truncated final command (e.g. a crash mid-write) is dropped with a
///   warning instead of failing the whole load, like Redis's
///   `aof-load-truncated yes`.
///
/// Returns the number of commands applied.
pub fn replay(path: &Path, store: &mut Store) -> io::Result<usize> {
    if !path.exists() {
        return Ok(0);
    }
    let registry = crate::command::CommandRegistry::new();
    let mut reader = BufReader::new(File::open(path)?);
    let start_time = Instant::now();

    store.set_loading(true);
    let mut db_index = 0usize;
    let mut applied = 0usize;
    let mut failed = 0usize;
    let mut tx: Option<Vec<Vec<Bytes>>> = None;

    let mut run = |store: &mut Store, db_index: &mut usize, args: Vec<Bytes>| {
        let name = String::from_utf8_lossy(&args[0]).to_ascii_uppercase();
        let mut ctx = crate::command::CommandContext {
            store,
            db_index: *db_index,
            args,
            start_time,
        };
        let result = registry.execute(&mut ctx);
        *db_index = ctx.db_index;
        if let RespValue::Error(e) = result {
            failed += 1;
            tracing::warn!("AOF replay: '{}' failed: {}", name, e);
        }
    };

    let outcome = loop {
        let args = match read_resp_command(&mut reader) {
            Ok(Some(args)) => args,
            Ok(None) => break Ok(()),
            Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => {
                tracing::warn!("AOF replay: truncated final command ignored");
                break Ok(());
            }
            Err(e) => break Err(e),
        };
        if args.is_empty() {
            continue;
        }
        if args[0].eq_ignore_ascii_case(b"MULTI") {
            tx = Some(Vec::new());
            continue;
        }
        if args[0].eq_ignore_ascii_case(b"EXEC") {
            if let Some(queued) = tx.take() {
                for cmd in queued {
                    run(store, &mut db_index, cmd);
                    applied += 1;
                }
            }
            continue;
        }
        match tx.as_mut() {
            Some(queued) => queued.push(args),
            None => {
                run(store, &mut db_index, args);
                applied += 1;
            }
        }
    };

    if let Some(queued) = tx {
        tracing::warn!(
            "AOF replay: discarded incomplete MULTI block ({} commands)",
            queued.len()
        );
    }
    if failed > 0 {
        tracing::warn!("AOF replay: {} commands returned errors", failed);
    }
    store.set_loading(false);
    outcome.map(|()| applied)
}

/// Read one RESP array command. Returns `Ok(None)` at a clean EOF and an
/// `UnexpectedEof` error when the file ends mid-command.
fn read_resp_command(reader: &mut impl BufRead) -> io::Result<Option<Vec<Bytes>>> {
    let truncated = || io::Error::new(io::ErrorKind::UnexpectedEof, "truncated AOF command");
    let invalid = |m: &str| io::Error::new(io::ErrorKind::InvalidData, m.to_string());

    let mut line = Vec::new();
    if reader.read_until(b'\n', &mut line)? == 0 {
        return Ok(None);
    }
    if !line.ends_with(b"\r\n") {
        return Err(truncated());
    }
    let header = &line[..line.len() - 2];
    let count: usize = header
        .strip_prefix(b"*")
        .and_then(|n| std::str::from_utf8(n).ok())
        .and_then(|n| n.parse().ok())
        .ok_or_else(|| invalid("expected AOF multibulk header"))?;
    // Bound the count from a possibly-tampered AOF so a huge `*N` header
    // can't force a giant reservation.
    if count > AOF_MAX_MULTIBULK {
        return Err(invalid("AOF multibulk count exceeds limit"));
    }

    let mut args = Vec::with_capacity(count.min(1024));
    for _ in 0..count {
        line.clear();
        if reader.read_until(b'\n', &mut line)? == 0 || !line.ends_with(b"\r\n") {
            return Err(truncated());
        }
        let size: usize = line[..line.len() - 2]
            .strip_prefix(b"$")
            .and_then(|n| std::str::from_utf8(n).ok())
            .and_then(|n| n.parse().ok())
            .ok_or_else(|| invalid("expected AOF bulk length"))?;
        // Bound the bulk length so a huge `$N` can't pre-allocate gigabytes.
        if size > AOF_MAX_BULK {
            return Err(invalid("AOF bulk length exceeds limit"));
        }
        let mut buf = vec![0u8; size + 2];
        reader.read_exact(&mut buf)?; // UnexpectedEof on truncation
        if &buf[size..] != b"\r\n" {
            return Err(invalid("AOF bulk not terminated by CRLF"));
        }
        buf.truncate(size);
        args.push(Bytes::from(buf));
    }
    Ok(Some(args))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_offsets_track_bytes_and_fsync() {
        let dir = std::env::temp_dir().join("rcache_test_aof_offsets");
        let _ = std::fs::create_dir_all(&dir);
        let path = dir.join("offsets.aof");
        let _ = std::fs::remove_file(&path);

        let mut writer = AofWriter::open(&path, FsyncMode::No).unwrap();
        let rx = writer.subscribe_fsynced();
        writer
            .append(&[Bytes::from("SET"), Bytes::from("k"), Bytes::from("v")])
            .unwrap();
        // *3\r\n $3\r\nSET\r\n $1\r\nk\r\n $1\r\nv\r\n
        assert_eq!(writer.write_offset(), 4 + 9 + 7 + 7);
        assert!(writer.has_unsynced());
        assert_eq!(*rx.borrow(), 0);

        writer.fsync_now().unwrap();
        assert!(!writer.has_unsynced());
        assert_eq!(*rx.borrow(), writer.write_offset());
        assert_eq!(
            std::fs::metadata(&path).unwrap().len(),
            writer.write_offset()
        );
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn test_aof_write_and_replay() {
        let dir = std::env::temp_dir().join("rcache_test_aof");
        let _ = std::fs::create_dir_all(&dir);
        let path = dir.join("test.aof");

        // Remove any existing file
        let _ = std::fs::remove_file(&path);

        // Write some commands
        {
            let mut writer = AofWriter::open(&path, FsyncMode::Always).unwrap();
            writer
                .append(&[
                    Bytes::from("SET"),
                    Bytes::from("key1"),
                    Bytes::from("value1"),
                ])
                .unwrap();
            writer
                .append(&[
                    Bytes::from("SET"),
                    Bytes::from("key2"),
                    Bytes::from("value2"),
                ])
                .unwrap();
            writer
                .append(&[Bytes::from("DEL"), Bytes::from("key1")])
                .unwrap();
        }

        // Replay
        let mut store = Store::new(16);
        let count = replay(&path, &mut store).unwrap();
        assert_eq!(count, 3);
        assert_eq!(store.db(0).len(), 1); // key1 deleted, key2 remains

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_aof_rewrite() {
        let dir = std::env::temp_dir().join("rcache_test_aof_rewrite");
        let _ = std::fs::create_dir_all(&dir);
        let path = dir.join("test.aof");
        let _ = std::fs::remove_file(&path);

        // Write lots of commands, then rewrite from state
        {
            let mut writer = AofWriter::open(&path, FsyncMode::Always).unwrap();
            // Set and overwrite many times
            for i in 0..100 {
                writer
                    .append(&[
                        Bytes::from("SET"),
                        Bytes::from("counter"),
                        Bytes::from(i.to_string()),
                    ])
                    .unwrap();
            }

            // Now rewrite from store state
            let mut store = Store::new(16);
            store.db_mut(0).set_raw(
                Bytes::from("counter"),
                crate::storage::RedisObject::String(Bytes::from("99")),
            );
            writer.rewrite(&store).unwrap();
        }

        // Replay the rewritten AOF should give us just the final state
        let mut store = Store::new(16);
        replay(&path, &mut store).unwrap();
        assert_eq!(store.db(0).len(), 1);
        match store.db_mut(0).get(&Bytes::from("counter")) {
            Some(crate::storage::types::RedisObject::String(v)) => {
                assert_eq!(v, &Bytes::from("99"))
            }
            _ => panic!("counter not restored"),
        }

        let _ = std::fs::remove_dir_all(&dir);
    }
}
