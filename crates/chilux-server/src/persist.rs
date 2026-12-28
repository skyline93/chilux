//! Persistence: snapshot format, append-only journal and crash recovery.
//!
//! A write command produces an absolute-effect record while it still holds its segment
//! lock. Records carry a per-segment sequence number, so the single journal thread can
//! restore the order in which mutations became visible even though writes execute on
//! several threads. Journal batches are framed with a length and CRC32C; replay stops at
//! the first incomplete or corrupt batch and truncates the file there, which makes a
//! `kill -9` at any point recoverable.
//!
//! Snapshots are also written shard by shard: the writer copies one shard under its read
//! lock, releases the lock, and then writes the section. There is no `fork`, so the
//! process image is not duplicated; a shard is the largest write stall.

use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::{self, BufReader, BufWriter, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use crossbeam_channel::{Receiver, RecvTimeoutError, Sender};

use crate::dispatch::{Db, ShardRecords};
use crate::replication::Replication;

/// Snapshot file magic.
const SNAPSHOT_MAGIC: &[u8; 8] = b"CHLXSNP1";
/// Snapshot footer magic.
const SNAPSHOT_END: &[u8; 8] = b"CHLXEND1";
/// Journal file magic.
const AOF_MAGIC: &[u8; 8] = b"CHLXAOF1";
/// On-disk format version of the journal; bump when the record encoding changes.
const FORMAT_VERSION: u32 = 1;
/// Snapshot format version: 2 adds the replication and journal metadata after the
/// fixed header. Version 1 files are still read.
const SNAPSHOT_VERSION: u32 = 2;
/// Bytes of the snapshot metadata block: replication id, epoch, stream offset and
/// journal watermark.
const SNAPSHOT_METADATA_LEN: usize = 40 + 8 + 8 + 8;
/// Largest accepted journal batch or snapshot section. A corrupt length must not make the
/// loader allocate unbounded memory.
pub const MAX_SECTION_LEN: usize = 512 * 1024 * 1024;
/// Maximum key length accepted from disk (matches the protocol layer).
const MAX_KEY_LEN: usize = 64 * 1024;

/// How often `appendfsync always` waits for the journal thread, and how often a write
/// under that policy waits before giving up on the ack (a dead journal thread must not
/// hang a client forever).
const ACK_TIMEOUT_MS: u64 = 10_000;

/// `appendfsync` policy.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum FsyncPolicy {
    /// fsync after every batch, before the reply leaves.
    Always,
    /// fsync once per second in the background.
    #[default]
    EverySec,
    /// Leave flushing to the operating system.
    No,
}

impl FsyncPolicy {
    /// Parse `always`, `everysec` or `no`.
    pub fn parse(s: &str) -> Option<Self> {
        match s.to_ascii_lowercase().as_str() {
            "always" => Some(Self::Always),
            "everysec" => Some(Self::EverySec),
            "no" => Some(Self::No),
            _ => None,
        }
    }

    /// Canonical name.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Always => "always",
            Self::EverySec => "everysec",
            Self::No => "no",
        }
    }

    /// Compact form used by INFO and CONFIG.
    pub const fn as_u8(self) -> u8 {
        match self {
            Self::Always => 0,
            Self::EverySec => 1,
            Self::No => 2,
        }
    }

    /// Inverse of [`Self::as_u8`].
    pub const fn from_u8(value: u8) -> Self {
        match value {
            0 => Self::Always,
            2 => Self::No,
            _ => Self::EverySec,
        }
    }
}

impl core::fmt::Display for FsyncPolicy {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// One absolute effect of a write command.
///
/// The replay path never re-evaluates a command: it applies the value, expiry or deletion
/// that the command produced. That keeps concurrent `INCR` / `APPEND` deterministic.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Record {
    /// Key holds `value` until `expire_unix_ms` (`0` = no expiry).
    Set {
        /// Key.
        key: Vec<u8>,
        /// Value.
        value: Vec<u8>,
        /// Absolute expiry in Unix milliseconds; `0` means none.
        expire_unix_ms: u64,
    },
    /// Key was deleted.
    Del {
        /// Key.
        key: Vec<u8>,
    },
    /// Key's expiry was changed; `0` removes it.
    Expire {
        /// Key.
        key: Vec<u8>,
        /// Absolute expiry in Unix milliseconds; `0` means none.
        expire_unix_ms: u64,
    },
    /// Move `src` to `dst`; both the value and the expiry travel with the record so replay
    /// does not depend on the source key still being present.
    Rename {
        /// Source key.
        src: Vec<u8>,
        /// Destination key.
        dst: Vec<u8>,
        /// Value that moved.
        value: Vec<u8>,
        /// Absolute expiry in Unix milliseconds; `0` means none.
        expire_unix_ms: u64,
    },
    /// Remove every key.
    Flush,
}

impl Record {
    fn encode(&self, out: &mut Vec<u8>) {
        match self {
            Self::Set {
                key,
                value,
                expire_unix_ms,
            } => {
                out.push(1);
                put_bytes(out, key);
                put_bytes(out, value);
                out.extend_from_slice(&expire_unix_ms.to_le_bytes());
            }
            Self::Del { key } => {
                out.push(2);
                put_bytes(out, key);
            }
            Self::Expire {
                key,
                expire_unix_ms,
            } => {
                out.push(3);
                put_bytes(out, key);
                out.extend_from_slice(&expire_unix_ms.to_le_bytes());
            }
            Self::Rename {
                src,
                dst,
                value,
                expire_unix_ms,
            } => {
                out.push(5);
                put_bytes(out, src);
                put_bytes(out, dst);
                put_bytes(out, value);
                out.extend_from_slice(&expire_unix_ms.to_le_bytes());
            }
            Self::Flush => out.push(4),
        }
    }

    fn decode(input: &mut &[u8]) -> Option<Self> {
        let tag = take_u8(input)?;
        Some(match tag {
            1 => Self::Set {
                key: take_bytes(input)?,
                value: take_bytes(input)?,
                expire_unix_ms: take_u64(input)?,
            },
            2 => Self::Del {
                key: take_bytes(input)?,
            },
            3 => Self::Expire {
                key: take_bytes(input)?,
                expire_unix_ms: take_u64(input)?,
            },
            4 => Self::Flush,
            5 => Self::Rename {
                src: take_bytes(input)?,
                dst: take_bytes(input)?,
                value: take_bytes(input)?,
                expire_unix_ms: take_u64(input)?,
            },
            _ => return None,
        })
    }
}

/// Acknowledgement of a durable journal write.
///
/// `Err` carries the operating-system error that made the write or the fsync fail,
/// so the client can be told that the record did not reach the disk.
pub type Ack = Result<(), String>;

/// A sequenced record handed to the journal thread.
#[derive(Debug)]
pub struct LogEntry {
    /// Segment that produced the record.
    pub seg: u32,
    /// Per-segment sequence number; ordering is restored by the pump.
    pub seq: u64,
    /// The effect.
    pub record: Record,
    /// `appendfsync always`: acknowledged after the batch is fsynced.
    pub ack: Option<Sender<Ack>>,
}

/// Messages from write paths to the ordering pump.
pub enum LogMsg {
    /// One effect.
    Entry(LogEntry),
    /// Everything sent before this marker has been applied; the marker itself must be
    /// applied after them.
    Flush {
        /// Present under `appendfsync always`.
        ack: Option<Sender<Ack>>,
    },
    /// Reset per-segment expectations (used when logging is first enabled).
    Reset {
        /// Next sequence expected for each segment.
        next: Vec<u64>,
    },
}

/// Messages for the journal writer thread.
pub enum JournalMsg {
    /// One ordered effect.
    Entry(LogEntry),
    /// Write and fsync everything queued, acknowledge, and wait for the journal
    /// to be replaced before writing again.
    Pause(Sender<io::Result<()>>),
    /// Continue writing to the journal at this path.
    Resume(PathBuf),
}

/// Cloneable handle stored in a segment.
#[derive(Clone)]
pub struct LogHandle {
    /// Channel to the pump.
    pub tx: Sender<LogMsg>,
    /// Whether writes wait for an fsync acknowledgement.
    pub durable: bool,
}

/// Counters exposed by `INFO persistence` and `INFO replication`.
#[derive(Debug, Default)]
pub struct PersistStatus {
    /// `appendonly yes`.
    pub aof_enabled: AtomicBool,
    /// `appendfsync` policy, see [`FsyncPolicy::as_u8`].
    pub aof_policy: AtomicU8,
    /// Last journal write succeeded.
    pub aof_ok: AtomicBool,
    /// Message of the last journal write or fsync failure; empty when healthy.
    pub aof_last_error: std::sync::Mutex<String>,
    /// Number of journal write or fsync failures.
    pub aof_write_errors: AtomicU64,
    /// Bytes appended to the journal.
    pub aof_bytes: AtomicU64,
    /// Number of fsync calls.
    pub aof_fsyncs: AtomicU64,
    /// Unix time of the last successful save.
    pub last_save_unix: AtomicU64,
    /// Result of the last save.
    pub last_save_ok: AtomicBool,
    /// A background save is running.
    pub bgsave_in_progress: AtomicBool,
    /// Number of snapshots written.
    pub saves: AtomicU64,
    /// Duration of the last snapshot in milliseconds.
    pub last_save_ms: AtomicU64,
    /// Startup is replaying data.
    pub loading: AtomicBool,
    /// An append-only rewrite is running.
    pub aof_rewrite_in_progress: AtomicBool,
    /// Result of the last rewrite.
    pub aof_rewrite_ok: AtomicBool,
    /// Number of rewrites started.
    pub aof_rewrites: AtomicU64,
    /// Duration of the last rewrite in milliseconds.
    pub last_aof_rewrite_ms: AtomicU64,
    /// Journal size at the end of the last rewrite, the base of the automatic trigger.
    pub aof_base_size: AtomicU64,
}

/// Configuration shared by SAVE/BGSAVE and the journal thread.
#[derive(Debug, Clone)]
pub struct PersistConfig {
    /// Directory for snapshots and the journal.
    pub dir: PathBuf,
    /// Snapshot file name.
    pub dbfilename: String,
    /// Journal file name.
    pub appendfilename: String,
    /// Whether the journal is enabled.
    pub appendonly: bool,
    /// Journal fsync policy.
    pub appendfsync: FsyncPolicy,
}

impl PersistConfig {
    /// Path of the snapshot file.
    pub fn snapshot_path(&self) -> PathBuf {
        self.dir.join(&self.dbfilename)
    }

    /// Path of the journal file.
    pub fn aof_path(&self) -> PathBuf {
        self.dir.join(&self.appendfilename)
    }
}

/// Persistence state attached to one `Db`.
pub struct Persistence {
    /// Files and policies.
    pub cfg: PersistConfig,
    /// Counters.
    pub status: Arc<PersistStatus>,
    /// Channel to the ordering pump; clones live in the segments.
    pub tx: Sender<LogMsg>,
    /// Whether writes wait for fsync.
    pub durable: bool,
    /// Replication hub (always present; logging starts on demand).
    pub repl: Arc<Replication>,
    /// Channel to the journal writer, when the journal is enabled.
    aof_tx: Option<Sender<JournalMsg>>,
    /// Rewrite when the journal has grown by this percentage since the last rewrite.
    pub auto_rewrite_percentage: AtomicU64,
    /// Only rewrite when the journal is at least this large.
    pub auto_rewrite_min_size: AtomicU64,
    /// Set once the `Db` is inside an `Arc`.
    weak: std::sync::OnceLock<std::sync::Weak<Db>>,
}

impl Persistence {
    /// Attach the `Db` so commands that need a long-lived reference (BGSAVE, REPLICAOF)
    /// can upgrade it.
    pub fn bind(&self, db: &Arc<Db>) {
        let _ = self.weak.set(Arc::downgrade(db));
    }

    /// Upgrade the weak reference to the database.
    pub fn db(&self) -> Option<Arc<Db>> {
        self.weak.get().and_then(std::sync::Weak::upgrade)
    }

    /// Whether the journal is enabled.
    pub fn aof_enabled(&self) -> bool {
        self.status.aof_enabled.load(Ordering::Relaxed)
    }

    /// Current size of the journal file in bytes.
    pub fn aof_current_size(&self) -> u64 {
        std::fs::metadata(self.cfg.aof_path())
            .map(|metadata| metadata.len())
            .unwrap_or(0)
    }

    /// Whether the automatic rewrite threshold has been reached.
    pub fn rewrite_due(&self) -> bool {
        if self.status.aof_rewrite_in_progress.load(Ordering::Acquire) {
            return false;
        }
        let current = self.aof_current_size();
        let base = self.status.aof_base_size.load(Ordering::Relaxed);
        let percentage = self.auto_rewrite_percentage.load(Ordering::Relaxed);
        let min_size = self.auto_rewrite_min_size.load(Ordering::Relaxed);
        let target = base.saturating_add(base.saturating_mul(percentage) / 100);
        current >= min_size && current >= target
    }

    /// Rewrite the journal from the live data set.
    ///
    /// The writer is paused first: everything queued so far is written and
    /// fsynced to the current journal, and only then is the data set copied.
    /// Every effect that happened before the pause is therefore in memory when
    /// the copy starts, and every effect after it is still queued for the new
    /// journal, so no effect is lost across the switch.
    pub fn rewrite_aof(self: &Arc<Self>) -> io::Result<u64> {
        let Some(aof_tx) = self.aof_tx.clone() else {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "the append-only journal is not enabled",
            ));
        };
        if self
            .status
            .aof_rewrite_in_progress
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return Err(io::Error::other(
                "an append-only rewrite is already running",
            ));
        }
        struct Reset(Arc<PersistStatus>);
        impl Drop for Reset {
            fn drop(&mut self) {
                self.0
                    .aof_rewrite_in_progress
                    .store(false, Ordering::Release);
            }
        }
        let _reset = Reset(Arc::clone(&self.status));
        let started = std::time::Instant::now();
        self.status.aof_rewrites.fetch_add(1, Ordering::Relaxed);

        let Some(db) = self.db() else {
            self.status.aof_rewrite_ok.store(false, Ordering::Release);
            return Err(io::Error::new(
                io::ErrorKind::NotConnected,
                "the journal is not bound to a database",
            ));
        };
        let result = self.rewrite_aof_inner(&aof_tx, &db);
        self.status
            .last_aof_rewrite_ms
            .store(started.elapsed().as_millis() as u64, Ordering::Relaxed);
        self.status
            .aof_rewrite_ok
            .store(result.is_ok(), Ordering::Release);
        if result.is_ok() {
            self.status
                .aof_base_size
                .store(self.aof_current_size(), Ordering::Relaxed);
        }
        result
    }

    fn rewrite_aof_inner(&self, aof_tx: &Sender<JournalMsg>, db: &Arc<Db>) -> io::Result<u64> {
        // 1. Pause the writer so the journal on disk matches memory.
        let (pause_tx, pause_rx) = crossbeam_channel::bounded(1);
        aof_tx
            .send(JournalMsg::Pause(pause_tx))
            .map_err(|_| io::Error::new(io::ErrorKind::BrokenPipe, "the journal writer is gone"))?;
        match pause_rx.recv_timeout(std::time::Duration::from_secs(60)) {
            Ok(Ok(())) => {}
            Ok(Err(message)) => {
                // Resume before returning: the journal keeps writing.
                let _ = aof_tx.send(JournalMsg::Resume(self.cfg.aof_path()));
                return Err(io::Error::other(message));
            }
            Err(_) => {
                let _ = aof_tx.send(JournalMsg::Resume(self.cfg.aof_path()));
                return Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "the journal writer did not acknowledge the pause",
                ));
            }
        }

        // 2. Copy the live data set, shard by shard, into a fresh journal image.
        let target = self.cfg.aof_path();
        let tmp = temp_path(&target);
        let written = (|| -> io::Result<u64> {
            db.tick();
            let mut count = 0u64;
            {
                let file = File::create(&tmp)?;
                let mut out = BufWriter::new(file);
                write_aof_header_into(&mut out)?;
                for shard in 0..db.segment_count() {
                    let (_, records) = db.snapshot_shard(shard);
                    for (index, (key, value, expire)) in records.into_iter().enumerate() {
                        let entry = LogEntry {
                            seg: shard as u32,
                            seq: index as u64,
                            record: Record::Set {
                                key,
                                value,
                                expire_unix_ms: expire,
                            },
                            ack: None,
                        };
                        let mut bytes = Vec::new();
                        write_batch(&mut bytes, &entry);
                        out.write_all(&bytes)?;
                        count += 1;
                    }
                }
                out.flush()?;
                out.get_ref().sync_all()?;
            }
            fs::rename(&tmp, &target)?;
            sync_dir(&target)?;
            Ok(count)
        })();

        // 3. Continue writing to the new journal, whatever happened above.
        let _ = aof_tx.send(JournalMsg::Resume(target.clone()));
        if written.is_err() {
            let _ = fs::remove_file(&tmp);
        }
        written
    }
}

/// Start the ordering pump, the optional journal writer and the replication hub.
///
/// The segments' sequence counters must already match what the pump expects; callers
/// enable logging through [`crate::dispatch::Db::enable_logging`] afterwards.
pub fn start(db: &Arc<Db>, cfg: PersistConfig) -> io::Result<Arc<Persistence>> {
    let status = Arc::new(PersistStatus::default());
    status.aof_enabled.store(cfg.appendonly, Ordering::Relaxed);
    status
        .aof_policy
        .store(cfg.appendfsync.as_u8(), Ordering::Relaxed);
    status.aof_ok.store(true, Ordering::Relaxed);
    status.last_save_ok.store(true, Ordering::Relaxed);

    let (tx, rx) = crossbeam_channel::unbounded::<LogMsg>();
    let repl = Arc::new(Replication::new(db.run_id().to_owned()));
    repl.bind_self(&repl);
    repl.bind(db);

    let aof_tx = if cfg.appendonly {
        let (aof_tx, aof_rx) = crossbeam_channel::unbounded::<JournalMsg>();
        let path = cfg.aof_path();
        let policy = cfg.appendfsync;
        let counters = Arc::clone(&status);
        std::thread::Builder::new()
            .name("chilux-aof".into())
            .spawn(move || aof_writer(&path, policy, counters, aof_rx))?;
        Some(aof_tx)
    } else {
        None
    };

    let repl_pump = Arc::clone(&repl);
    let pump_tx = tx.clone();
    let pump_aof = aof_tx.clone();
    std::thread::Builder::new()
        .name("chilux-journal".into())
        .spawn(move || pump(rx, pump_aof, repl_pump, pump_tx))?;

    let durable = cfg.appendfsync == FsyncPolicy::Always && cfg.appendonly;
    status.aof_base_size.store(
        cfg.aof_path().metadata().map(|m| m.len()).unwrap_or(0),
        Ordering::Relaxed,
    );
    let persistence = Arc::new(Persistence {
        cfg,
        status,
        tx,
        durable,
        repl,
        aof_tx,
        auto_rewrite_percentage: AtomicU64::new(100),
        auto_rewrite_min_size: AtomicU64::new(64 * 1024 * 1024),
        weak: std::sync::OnceLock::new(),
    });
    persistence.bind(db);
    start_auto_rewrite(db, &persistence);
    Ok(persistence)
}

/// Start the thread that rewrites the journal once it has grown enough.
///
/// The threshold is the Redis rule: the journal is rewritten once it is larger
/// than `auto-aof-rewrite-min-size` and has grown by `auto-aof-rewrite-percentage`
/// percent since the last rewrite. The thread holds only a weak reference, so
/// it cannot keep the persistence state alive.
fn start_auto_rewrite(db: &Arc<Db>, persistence: &Arc<Persistence>) {
    if !persistence.aof_enabled() {
        return;
    }
    let weak = Arc::downgrade(persistence);
    let db = Arc::downgrade(db);
    let _ = std::thread::Builder::new()
        .name("chilux-aof-rewrite".into())
        .spawn(move || {
            loop {
                std::thread::sleep(std::time::Duration::from_secs(1));
                let Some(persistence) = weak.upgrade() else {
                    break;
                };
                if db.strong_count() == 0 {
                    break;
                }
                if persistence.aof_enabled() && persistence.rewrite_due() {
                    let next = Arc::clone(&persistence);
                    let _ = std::thread::Builder::new()
                        .name("chilux-aof-rewrite-job".into())
                        .spawn(move || {
                            let _ = next.rewrite_aof();
                        });
                }
            }
        });
}

// ── Pump ──────────────────────────────────────────────────────────────────────────────

/// Restore per-segment order and fan the stream out to the journal and replication.
fn pump(
    rx: Receiver<LogMsg>,
    aof: Option<Sender<JournalMsg>>,
    repl: Arc<Replication>,
    _keepalive: Sender<LogMsg>,
) {
    let mut next: Vec<u64> = Vec::new();
    let mut buffered: Vec<BTreeMap<u64, LogEntry>> = Vec::new();

    let emit = |entry: LogEntry,
                next: &mut Vec<u64>,
                buffered: &mut Vec<BTreeMap<u64, LogEntry>>,
                aof: &Option<Sender<JournalMsg>>,
                repl: &Arc<Replication>| {
        let idx = entry.seg as usize;
        if let Some(n) = next.get_mut(idx) {
            if entry.seq > *n {
                buffered
                    .get_mut(idx)
                    .expect("buffered follows next")
                    .insert(entry.seq, entry);
                return;
            }
            *n += 1;
        }
        forward(entry, aof, repl);
        // Emit whatever became contiguous.
        if let Some(map) = buffered.get_mut(idx) {
            while let Some(seq) = next.get(idx).copied() {
                let Some(ready) = map.remove(&seq) else {
                    break;
                };
                next[idx] = seq + 1;
                forward(ready, aof, repl);
            }
        }
    };

    while let Ok(msg) = rx.recv() {
        match msg {
            LogMsg::Reset { next: seqs } => {
                next = seqs;
                buffered = (0..next.len()).map(|_| BTreeMap::new()).collect();
            }
            LogMsg::Entry(entry) => {
                emit(entry, &mut next, &mut buffered, &aof, &repl);
            }
            LogMsg::Flush { ack } => {
                // The marker is queued after every effect that happened before the flush,
                // so everything already buffered can be emitted without waiting. A gap
                // would mean a lost message; skip it rather than stalling forever.
                for idx in 0..buffered.len() {
                    while let Some(seq) = next.get(idx).copied() {
                        let Some(entry) = buffered[idx].remove(&seq) else {
                            break;
                        };
                        next[idx] = seq + 1;
                        forward(entry, &aof, &repl);
                    }
                }
                forward(
                    LogEntry {
                        seg: u32::MAX,
                        seq: 0,
                        record: Record::Flush,
                        ack,
                    },
                    &aof,
                    &repl,
                );
            }
        }
    }
}

/// Hand an ordered entry to the journal and the replicas.
///
/// The acknowledgement belongs to whichever consumer actually makes the write durable:
/// the journal writer under `appendfsync always`. Replication receives a copy without an
/// ack, so dropping that copy cannot disconnect the waiting client.
fn forward(entry: LogEntry, aof: &Option<Sender<JournalMsg>>, repl: &Arc<Replication>) {
    match aof {
        Some(tx) => {
            let replica_copy = clone_entry(&entry);
            let _ = tx.send(JournalMsg::Entry(entry));
            repl.publish(&replica_copy);
        }
        None => {
            let mut entry = entry;
            if let Some(ack) = entry.ack.take() {
                let _ = ack.send(Ok(()));
            }
            repl.publish(&entry);
        }
    }
}

fn clone_entry(entry: &LogEntry) -> LogEntry {
    LogEntry {
        seg: entry.seg,
        seq: entry.seq,
        record: entry.record.clone(),
        ack: None,
    }
}

// ── Journal writer ────────────────────────────────────────────────────────────────────

fn aof_writer(
    path: &Path,
    policy: FsyncPolicy,
    status: Arc<PersistStatus>,
    rx: Receiver<JournalMsg>,
) {
    let mut file = match OpenOptions::new().create(true).append(true).open(path) {
        Ok(f) => f,
        Err(err) => {
            eprintln!(
                "chilux: cannot open the append-only file {}: {err}",
                path.display()
            );
            record_aof_failure(&status, &err.to_string());
            return;
        }
    };

    let mut last_sync = std::time::Instant::now();
    let mut pending: Vec<LogEntry> = Vec::new();
    loop {
        let first = match rx.recv_timeout(std::time::Duration::from_millis(100)) {
            Ok(message) => message,
            Err(RecvTimeoutError::Timeout) => {
                // `everysec` must not depend on a later write to trigger its fsync.
                if policy == FsyncPolicy::EverySec && last_sync.elapsed().as_millis() >= 900 {
                    match file.sync_data() {
                        Ok(()) => {
                            status.aof_fsyncs.fetch_add(1, Ordering::Relaxed);
                            last_sync = std::time::Instant::now();
                        }
                        Err(err) => {
                            eprintln!("chilux: append-only fsync failed: {err}");
                            record_aof_failure(&status, &err.to_string());
                        }
                    }
                }
                continue;
            }
            Err(RecvTimeoutError::Disconnected) => break,
        };

        pending.clear();
        let mut pause = None;
        let mut resume = None;
        let mut next = Some(first);
        while let Some(message) = next {
            match message {
                JournalMsg::Entry(entry) => pending.push(entry),
                JournalMsg::Pause(ack) => {
                    pause = Some(ack);
                    break;
                }
                JournalMsg::Resume(new_path) => {
                    resume = Some(new_path);
                    break;
                }
            }
            next = rx.try_recv().ok();
        }

        // Everything queued before a `Pause` has to reach the old journal.
        if !pending.is_empty() {
            let mut bytes = Vec::with_capacity(256 * pending.len());
            for entry in &pending {
                write_batch(&mut bytes, entry);
            }
            match write_and_sync(&mut file, &bytes, policy, &status, &mut last_sync) {
                Ok(()) => {
                    for entry in pending.drain(..) {
                        if let Some(ack) = entry.ack {
                            let _ = ack.send(Ok(()));
                        }
                    }
                }
                Err(message) => {
                    for entry in pending.drain(..) {
                        if let Some(ack) = entry.ack {
                            let _ = ack.send(Err(message.clone()));
                        }
                    }
                }
            }
        }

        if let Some(new_path) = resume {
            match OpenOptions::new().create(true).append(true).open(&new_path) {
                Ok(reopened) => {
                    file = reopened;
                    last_sync = std::time::Instant::now();
                    status.aof_ok.store(true, Ordering::Relaxed);
                    clear_aof_error(&status);
                }
                Err(err) => {
                    eprintln!(
                        "chilux: cannot reopen the append-only file {}: {err}",
                        new_path.display()
                    );
                    record_aof_failure(&status, &err.to_string());
                }
            }
        }

        if let Some(ack) = pause {
            // The journal is durable before the rewrite renames over it.
            let result = file.sync_data();
            match &result {
                Ok(()) => {
                    status.aof_fsyncs.fetch_add(1, Ordering::Relaxed);
                }
                Err(err) => record_aof_failure(&status, &err.to_string()),
            }
            let _ = ack.send(result);
        }
    }
    let _ = file.sync_data();
}

/// Append one batch and apply the fsync policy; the client is acknowledged only
/// when the batch is durable.
fn write_and_sync(
    file: &mut File,
    bytes: &[u8],
    policy: FsyncPolicy,
    status: &Arc<PersistStatus>,
    last_sync: &mut std::time::Instant,
) -> Result<(), String> {
    if let Err(err) = file.write_all(bytes) {
        eprintln!("chilux: append-only write failed: {err}");
        let message = err.to_string();
        record_aof_failure(status, &message);
        return Err(message);
    }
    status
        .aof_bytes
        .fetch_add(bytes.len() as u64, Ordering::Relaxed);
    let sync_needed = policy == FsyncPolicy::Always
        || (policy == FsyncPolicy::EverySec && last_sync.elapsed().as_millis() >= 900);
    if sync_needed {
        match file.sync_data() {
            Ok(()) => {
                status.aof_fsyncs.fetch_add(1, Ordering::Relaxed);
                *last_sync = std::time::Instant::now();
            }
            Err(err) => {
                eprintln!("chilux: append-only fsync failed: {err}");
                let message = err.to_string();
                record_aof_failure(status, &message);
                return Err(message);
            }
        }
    }
    status.aof_ok.store(true, Ordering::Relaxed);
    clear_aof_error(status);
    Ok(())
}

/// Record a journal failure so `INFO persistence` and the write path can report it.
fn record_aof_failure(status: &Arc<PersistStatus>, message: &str) {
    status.aof_ok.store(false, Ordering::Relaxed);
    status.aof_write_errors.fetch_add(1, Ordering::Relaxed);
    let mut slot = status
        .aof_last_error
        .lock()
        .expect("aof error lock poisoned");
    if slot.is_empty() {
        *slot = message.to_owned();
    }
}

/// Clear the journal failure after a successful write and fsync.
fn clear_aof_error(status: &Arc<PersistStatus>) {
    let mut slot = status
        .aof_last_error
        .lock()
        .expect("aof error lock poisoned");
    slot.clear();
}

fn write_batch(out: &mut Vec<u8>, entry: &LogEntry) {
    let mut payload = Vec::with_capacity(32);
    payload.extend_from_slice(&entry.seg.to_le_bytes());
    payload.extend_from_slice(&entry.seq.to_le_bytes());
    payload.push(1); // one record per batch
    entry.record.encode(&mut payload);
    out.extend_from_slice(&(payload.len() as u32).to_le_bytes());
    out.extend_from_slice(&crc32c(&payload).to_le_bytes());
    out.extend_from_slice(&payload);
}

// ── Journal replay ────────────────────────────────────────────────────────────────────

/// Result of replaying a journal file.
#[derive(Debug, Default)]
pub struct ReplayStats {
    /// Batches applied.
    pub batches: u64,
    /// Effects applied.
    pub records: u64,
    /// The file was truncated at a torn tail.
    pub truncated: bool,
}

/// Replay `path` into `db`, truncating an incomplete or corrupt tail.
///
/// A missing file is not an error; it means "no journal yet".
pub fn replay_aof(path: &Path, db: &Db) -> io::Result<ReplayStats> {
    let mut file = match OpenOptions::new().read(true).write(true).open(path) {
        Ok(f) => f,
        Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(ReplayStats::default()),
        Err(err) => return Err(err),
    };
    let len = file.metadata()?.len();
    if len == 0 {
        write_aof_header(&mut file)?;
        file.sync_all()?;
        return Ok(ReplayStats::default());
    }
    if len < (AOF_MAGIC.len() + 4) as u64 {
        // A crash during the very first header write.
        file.set_len(0)?;
        file.seek(SeekFrom::Start(0))?;
        write_aof_header(&mut file)?;
        file.sync_all()?;
        return Ok(ReplayStats {
            truncated: true,
            ..ReplayStats::default()
        });
    }

    let mut rd = BufReader::new(&mut file);
    let mut header = [0u8; 12];
    if rd.read_exact(&mut header).is_err() || &header[..8] != AOF_MAGIC {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("{} is not a chilux append-only file", path.display()),
        ));
    }
    let version = u32::from_le_bytes(header[8..12].try_into().expect("4 bytes"));
    if version != FORMAT_VERSION {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("unsupported append-only format version {version}"),
        ));
    }

    let mut stats = ReplayStats::default();
    let mut good_end = 12u64;
    loop {
        let mut frame = [0u8; 8];
        match rd.read_exact(&mut frame) {
            Ok(()) => {}
            Err(err) if err.kind() == io::ErrorKind::UnexpectedEof => break,
            Err(err) => return Err(err),
        }
        let payload_len = u32::from_le_bytes(frame[..4].try_into().expect("4 bytes")) as usize;
        let want_crc = u32::from_le_bytes(frame[4..].try_into().expect("4 bytes"));
        if payload_len == 0 || payload_len > MAX_SECTION_LEN {
            stats.truncated = true;
            break;
        }
        let mut payload = vec![0u8; payload_len];
        if rd.read_exact(&mut payload).is_err() {
            stats.truncated = true;
            break;
        }
        if crc32c(&payload) != want_crc {
            stats.truncated = true;
            break;
        }
        let Some(entry) = decode_batch(&payload) else {
            stats.truncated = true;
            break;
        };
        db.replay_record(&entry.record);
        db.note_log_seq(entry.seg, entry.seq);
        stats.batches += 1;
        stats.records += 1;
        good_end += 8 + payload_len as u64;
    }
    drop(rd);

    // A partial frame is also a torn tail even though `read_exact` only reports an
    // unexpected end of file.
    if file.metadata()?.len() > good_end {
        stats.truncated = true;
    }
    if stats.truncated {
        file.set_len(good_end)?;
        file.sync_all()?;
    }
    Ok(stats)
}

fn write_aof_header(file: &mut File) -> io::Result<()> {
    let mut buf = Vec::with_capacity(12);
    buf.extend_from_slice(AOF_MAGIC);
    buf.extend_from_slice(&FORMAT_VERSION.to_le_bytes());
    file.write_all(&buf)
}

fn decode_batch(payload: &[u8]) -> Option<LogEntry> {
    let mut input = payload;
    let seg = take_u32(&mut input)?;
    let seq = take_u64(&mut input)?;
    let count = take_u8(&mut input)?;
    if count != 1 {
        return None;
    }
    let record = Record::decode(&mut input)?;
    if !input.is_empty() {
        return None;
    }
    Some(LogEntry {
        seg,
        seq,
        record,
        ack: None,
    })
}

/// Open the database, recover its contents and start persistence.
///
/// The journal, when enabled, is authoritative: if it exists it is replayed and the
/// snapshot is ignored (Redis has the same precedence). With `appendonly yes` and no
/// journal yet, an existing snapshot is loaded and written back out as a fresh journal,
/// so the next start does not lose the snapshot's contents.
pub fn open_database(cfg: &crate::config::Config, nthreads: usize) -> io::Result<Arc<Db>> {
    let nsegs = crate::shared::segment_count(nthreads);
    let db = Db::sharded(cfg.maxmemory, nsegs);
    db.set_policy(cfg.maxmemory_policy);
    db.set_port(cfg.port);
    db.set_threads(nthreads);

    let pcfg = PersistConfig {
        dir: PathBuf::from(&cfg.dir),
        dbfilename: cfg.dbfilename.clone(),
        appendfilename: cfg.appendfilename.clone(),
        appendonly: cfg.appendonly,
        appendfsync: cfg.appendfsync,
    };
    let snapshot_path = pcfg.snapshot_path();
    let aof_path = pcfg.aof_path();

    let aof_has_data = cfg.appendonly
        && fs::metadata(&aof_path)
            .map(|m| m.len() > 0)
            .unwrap_or(false);

    if aof_has_data {
        replay_aof(&aof_path, &db)?;
    } else {
        if snapshot_path.exists() {
            load_snapshot_file(&snapshot_path, &db)?;
        }
        if cfg.appendonly {
            if let Some(parent) = aof_path.parent() {
                if !parent.as_os_str().is_empty() {
                    fs::create_dir_all(parent)?;
                }
            }
            write_aof_image(&aof_path, &db)?;
        }
    }

    let db = Arc::new(db);
    let persistence = start(&db, pcfg)?;
    db.set_persistence(Arc::clone(&persistence));
    if cfg.appendonly {
        db.enable_logging();
    }
    Ok(db)
}

/// Write the current database as a fresh journal (used when `appendonly` is enabled and
/// the journal does not exist yet but a snapshot does).
pub fn write_aof_image(path: &Path, db: &Db) -> io::Result<u64> {
    db.tick();
    let tmp = temp_path(path);
    let mut count = 0u64;
    {
        let file = File::create(&tmp)?;
        let mut out = BufWriter::new(file);
        write_aof_header_into(&mut out)?;
        for shard in 0..db.segment_count() {
            let (_, records) = db.snapshot_shard(shard);
            for (i, (key, value, expire)) in records.into_iter().enumerate() {
                let entry = LogEntry {
                    seg: shard as u32,
                    seq: i as u64,
                    record: Record::Set {
                        key,
                        value,
                        expire_unix_ms: expire,
                    },
                    ack: None,
                };
                let mut bytes = Vec::new();
                write_batch(&mut bytes, &entry);
                out.write_all(&bytes)?;
                count += 1;
            }
        }
        out.flush()?;
        out.get_ref().sync_all()?;
    }
    fs::rename(&tmp, path)?;
    sync_dir(path)?;
    Ok(count)
}

fn write_aof_header_into<W: Write>(w: &mut W) -> io::Result<()> {
    w.write_all(AOF_MAGIC)?;
    w.write_all(&FORMAT_VERSION.to_le_bytes())
}

// ── Snapshot ──────────────────────────────────────────────────────────────────────────

/// One shard section of a snapshot.
#[derive(Debug, Default)]
pub struct SnapshotSection {
    /// Segment index this section was written from.
    pub shard: u32,
    /// First sequence number the segment had not yet used when the section was copied.
    pub next_seq: u64,
    /// Live entries: key, value, absolute Unix expiry (`0` = none).
    pub records: Vec<(Vec<u8>, Vec<u8>, u64)>,
}

/// Snapshot read from disk or streamed by a master.
#[derive(Debug, Default)]
pub struct Snapshot {
    /// Created-at Unix milliseconds.
    pub created_unix_ms: u64,
    /// Replication id of the lineage the snapshot was taken from.
    pub replid: String,
    /// Replication epoch (`0` until epochs are used).
    pub epoch: u64,
    /// Replication stream offset at the time of the snapshot.
    pub offset: u64,
    /// Bytes written to the journal at the time of the snapshot.
    pub aof_watermark: u64,
    /// Shard sections.
    pub sections: Vec<SnapshotSection>,
}

/// The metadata block of a version 2 snapshot header.
fn encode_metadata(db: &Db) -> [u8; SNAPSHOT_METADATA_LEN] {
    let mut out = [0u8; SNAPSHOT_METADATA_LEN];
    let replid = db
        .replication()
        .map(|replication| replication.replid())
        .unwrap_or_default();
    let bytes = replid.as_bytes();
    let n = bytes.len().min(40);
    out[..n].copy_from_slice(&bytes[..n]);
    let offset = db
        .replication()
        .map_or(0, |replication| replication.offset());
    let watermark = db
        .persistence()
        .map_or(0, |persistence| persistence.aof_current_size());
    out[40..48].copy_from_slice(&0u64.to_le_bytes());
    out[48..56].copy_from_slice(&offset.to_le_bytes());
    out[56..64].copy_from_slice(&watermark.to_le_bytes());
    out
}

/// Decode the metadata block of a version 2 snapshot header.
fn decode_metadata(bytes: &[u8; SNAPSHOT_METADATA_LEN]) -> (String, u64, u64, u64) {
    let replid = String::from_utf8_lossy(&bytes[..40])
        .trim_end_matches('\0')
        .to_owned();
    let epoch = u64::from_le_bytes(bytes[40..48].try_into().expect("8 bytes"));
    let offset = u64::from_le_bytes(bytes[48..56].try_into().expect("8 bytes"));
    let watermark = u64::from_le_bytes(bytes[56..64].try_into().expect("8 bytes"));
    (replid, epoch, offset, watermark)
}

/// Write a snapshot to `cfg.dir/cfg.dbfilename` via a temporary file and an atomic rename.
pub fn write_snapshot(db: &Db, cfg: &PersistConfig) -> io::Result<u64> {
    db.tick();
    let target = cfg.snapshot_path();
    let tmp = temp_path(&target);
    let now = wall_now_ms_u64();
    let shards = db.segment_count();
    let mut total = 0u64;

    {
        let file = OpenOptions::new()
            .create(true)
            .truncate(true)
            .write(true)
            .open(&tmp)?;
        let mut out = BufWriter::new(file);
        out.write_all(SNAPSHOT_MAGIC)?;
        out.write_all(&SNAPSHOT_VERSION.to_le_bytes())?;
        out.write_all(&(shards as u32).to_le_bytes())?;
        out.write_all(&now.to_le_bytes())?;
        out.write_all(&encode_metadata(db))?;

        // Without a journal that is replayed on restart the snapshot is the
        // only durability, so it must be a real point in time: stream every
        // shard under all read locks, materialising one shard at a time. With
        // an AOF enabled the sequence watermark lets replicas catch up and the
        // shard-at-a-time copy stays cheap.
        let journal_replayed = db
            .persistence()
            .is_some_and(|persistence| persistence.cfg.appendonly);
        if journal_replayed {
            for shard in 0..shards {
                let (next_seq, records) = db.snapshot_shard(shard);
                write_section(&mut out, shard, next_seq, records, &mut total)?;
            }
        } else {
            db.snapshot_consistent_into(|shard, next_seq, records| {
                write_section(&mut out, shard, next_seq, records, &mut total)
            })?;
        }
        out.write_all(SNAPSHOT_END)?;
        out.write_all(&total.to_le_bytes())?;
        out.flush()?;
        out.get_ref().sync_all()?;
    }

    fs::rename(&tmp, &target)?;
    sync_dir(&target)?;
    Ok(total)
}

fn write_section<W: io::Write>(
    out: &mut W,
    shard: usize,
    next_seq: u64,
    records: ShardRecords,
    total: &mut u64,
) -> io::Result<()> {
    let section = SnapshotSection {
        shard: shard as u32,
        next_seq,
        records,
    };
    let mut payload = Vec::with_capacity(32 + section.records.len() * 32);
    encode_section(&section, &mut payload);
    out.write_all(&(payload.len() as u32).to_le_bytes())?;
    out.write_all(&crc32c(&payload).to_le_bytes())?;
    out.write_all(&payload)?;
    *total += section.records.len() as u64;
    Ok(())
}

fn encode_section(section: &SnapshotSection, out: &mut Vec<u8>) {
    out.extend_from_slice(&section.shard.to_le_bytes());
    out.extend_from_slice(&section.next_seq.to_le_bytes());
    out.extend_from_slice(&(section.records.len() as u32).to_le_bytes());
    for (key, value, expire) in &section.records {
        put_bytes(out, key);
        put_bytes(out, value);
        out.extend_from_slice(&expire.to_le_bytes());
    }
}

fn decode_section(payload: &[u8]) -> Option<SnapshotSection> {
    let mut input = payload;
    let shard = take_u32(&mut input)?;
    let next_seq = take_u64(&mut input)?;
    let count = take_u32(&mut input)? as usize;
    // A record is at least 24 bytes; reject absurd counts before allocating.
    if count > payload.len() / 24 + 1 {
        return None;
    }
    let mut records = Vec::with_capacity(count);
    for _ in 0..count {
        let key = take_bytes(&mut input)?;
        let value = take_bytes(&mut input)?;
        let expire = take_u64(&mut input)?;
        if key.len() > MAX_KEY_LEN {
            return None;
        }
        records.push((key, value, expire));
    }
    if !input.is_empty() {
        return None;
    }
    Some(SnapshotSection {
        shard,
        next_seq,
        records,
    })
}

/// Stream a snapshot file into `db`, one section at a time.
///
/// The file is never held in memory as a whole, so restoring a large snapshot does not
/// need a second copy of the data set. The database is expected to be empty.
pub fn load_snapshot_file(path: &Path, db: &Db) -> io::Result<u64> {
    let file = File::open(path)?;
    let mut rd = BufReader::new(file);
    let mut header = [0u8; 24];
    rd.read_exact(&mut header)?;
    if &header[..8] != SNAPSHOT_MAGIC {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("{} is not a chilux snapshot", path.display()),
        ));
    }
    let version = u32::from_le_bytes(header[8..12].try_into().expect("4 bytes"));
    if version != 1 && version != SNAPSHOT_VERSION {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("unsupported snapshot format version {version}"),
        ));
    }
    if version >= 2 {
        let mut metadata = [0u8; SNAPSHOT_METADATA_LEN];
        rd.read_exact(&mut metadata)?;
    }
    let shards = u32::from_le_bytes(header[12..16].try_into().expect("4 bytes")) as usize;
    if shards == 0 || shards > 1_000_000 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "snapshot shard count is invalid",
        ));
    }

    let mut loaded = 0u64;
    for _ in 0..shards {
        let mut frame = [0u8; 8];
        rd.read_exact(&mut frame)?;
        let len = u32::from_le_bytes(frame[..4].try_into().expect("4 bytes")) as usize;
        let want = u32::from_le_bytes(frame[4..].try_into().expect("4 bytes"));
        if len == 0 || len > MAX_SECTION_LEN {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "snapshot section is too large",
            ));
        }
        let mut payload = vec![0u8; len];
        rd.read_exact(&mut payload)?;
        if crc32c(&payload) != want {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "snapshot section CRC mismatch",
            ));
        }
        let section = decode_section(&payload).ok_or_else(|| {
            io::Error::new(io::ErrorKind::InvalidData, "malformed snapshot section")
        })?;
        drop(payload);
        for (key, value, expire_unix_ms) in section.records {
            db.replay_record(&Record::Set {
                key,
                value,
                expire_unix_ms,
            });
            loaded += 1;
        }
    }
    let mut end = [0u8; 16];
    rd.read_exact(&mut end)?;
    if &end[..8] != SNAPSHOT_END {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "snapshot footer is missing",
        ));
    }
    let declared = u64::from_le_bytes(end[8..16].try_into().expect("8 bytes"));
    if declared != loaded {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "snapshot footer record count mismatch",
        ));
    }
    Ok(loaded)
}

/// Read and validate a snapshot file.
pub fn read_snapshot(path: &Path) -> io::Result<Snapshot> {
    let file = File::open(path)?;
    let mut rd = BufReader::new(file);
    let mut header = [0u8; 24];
    rd.read_exact(&mut header)?;
    if &header[..8] != SNAPSHOT_MAGIC {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("{} is not a chilux snapshot", path.display()),
        ));
    }
    let version = u32::from_le_bytes(header[8..12].try_into().expect("4 bytes"));
    if version != 1 && version != SNAPSHOT_VERSION {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("unsupported snapshot format version {version}"),
        ));
    }
    let (replid, epoch, offset, aof_watermark) = if version >= 2 {
        let mut metadata = [0u8; SNAPSHOT_METADATA_LEN];
        rd.read_exact(&mut metadata)?;
        decode_metadata(&metadata)
    } else {
        (String::new(), 0, 0, 0)
    };
    let shards = u32::from_le_bytes(header[12..16].try_into().expect("4 bytes")) as usize;
    let created_unix_ms = u64::from_le_bytes(header[16..24].try_into().expect("8 bytes"));
    if shards == 0 || shards > 1_000_000 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "snapshot shard count is invalid",
        ));
    }

    let mut sections = Vec::with_capacity(shards);
    for _ in 0..shards {
        let mut frame = [0u8; 8];
        rd.read_exact(&mut frame)?;
        let len = u32::from_le_bytes(frame[..4].try_into().expect("4 bytes")) as usize;
        let want = u32::from_le_bytes(frame[4..].try_into().expect("4 bytes"));
        if len == 0 || len > MAX_SECTION_LEN {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "snapshot section is too large",
            ));
        }
        let mut payload = vec![0u8; len];
        rd.read_exact(&mut payload)?;
        if crc32c(&payload) != want {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "snapshot section CRC mismatch",
            ));
        }
        let section = decode_section(&payload).ok_or_else(|| {
            io::Error::new(io::ErrorKind::InvalidData, "malformed snapshot section")
        })?;
        sections.push(section);
    }
    let mut end = [0u8; 16];
    rd.read_exact(&mut end)?;
    if &end[..8] != SNAPSHOT_END {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "snapshot footer is missing",
        ));
    }
    let declared = u64::from_le_bytes(end[8..16].try_into().expect("8 bytes"));
    let actual: u64 = sections.iter().map(|s| s.records.len() as u64).sum();
    if declared != actual {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "snapshot footer record count mismatch",
        ));
    }
    Ok(Snapshot {
        created_unix_ms,
        replid,
        epoch,
        offset,
        aof_watermark,
        sections,
    })
}

/// Encode a section for the replication handshake, in the same format as a snapshot
/// section (length and CRC framed by the caller).
pub fn encode_section_payload(section: &SnapshotSection) -> Vec<u8> {
    let mut payload = Vec::new();
    encode_section(section, &mut payload);
    payload
}

/// Decode a section received from a master.
pub fn decode_section_payload(payload: &[u8]) -> Option<SnapshotSection> {
    decode_section(payload)
}

// ── Helpers ───────────────────────────────────────────────────────────────────────────

/// Path for a temporary sibling of `target`.
fn temp_path(target: &Path) -> PathBuf {
    let name = target
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_else(|| "chilux.tmp".to_owned());
    let counter = TEMP_ID.fetch_add(1, Ordering::Relaxed);
    target.with_file_name(format!(".{name}.tmp.{}.{counter}", std::process::id()))
}

static TEMP_ID: AtomicU64 = AtomicU64::new(0);

/// fsync the directory so the rename itself survives a crash.
fn sync_dir(path: &Path) -> io::Result<()> {
    let Some(dir) = path.parent() else {
        return Ok(());
    };
    let dir = if dir.as_os_str().is_empty() {
        Path::new(".")
    } else {
        dir
    };
    match File::open(dir) {
        Ok(f) => f.sync_all(),
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(err) => Err(err),
    }
}

/// Wait for an `appendfsync always` acknowledgement.
///
/// Returns the failure message when the journal could not write or fsync the batch, or
/// when the journal thread did not answer in time. `None` means the batch is durable.
pub fn wait_ack(rx: Option<Receiver<Ack>>) -> Option<String> {
    let rx = rx?;
    match rx.recv_timeout(std::time::Duration::from_millis(ACK_TIMEOUT_MS)) {
        Ok(Ok(())) => None,
        Ok(Err(message)) => Some(message),
        Err(_) => Some("timed out waiting for the append-only file".to_owned()),
    }
}

/// Current wall-clock time in Unix milliseconds.
pub fn wall_now_ms_u64() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64)
}

/// Convert a monotonic expiry (milliseconds since this process's epoch) to Unix
/// milliseconds.
pub fn expire_to_unix(now_ms: u64, expire_ms: u64) -> u64 {
    expire_to_unix_at(wall_now_ms_u64(), now_ms, expire_ms)
}

/// [`expire_to_unix`] with a caller-supplied wall clock, for loops that convert many
/// entries in one pass.
pub fn expire_to_unix_at(wall_now_ms: u64, now_ms: u64, expire_ms: u64) -> u64 {
    if expire_ms == 0 {
        0
    } else {
        wall_now_ms.saturating_add(expire_ms.saturating_sub(now_ms))
    }
}

fn put_bytes(out: &mut Vec<u8>, bytes: &[u8]) {
    out.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
    out.extend_from_slice(bytes);
}

fn take_u8(input: &mut &[u8]) -> Option<u8> {
    let (&first, rest) = input.split_first()?;
    *input = rest;
    Some(first)
}

fn take_u32(input: &mut &[u8]) -> Option<u32> {
    if input.len() < 4 {
        return None;
    }
    let value = u32::from_le_bytes(input[..4].try_into().ok()?);
    *input = &input[4..];
    Some(value)
}

fn take_u64(input: &mut &[u8]) -> Option<u64> {
    if input.len() < 8 {
        return None;
    }
    let value = u64::from_le_bytes(input[..8].try_into().ok()?);
    *input = &input[8..];
    Some(value)
}

fn take_bytes(input: &mut &[u8]) -> Option<Vec<u8>> {
    let len = take_u32(input)? as usize;
    if len > input.len() {
        return None;
    }
    let (head, rest) = input.split_at(len);
    *input = rest;
    Some(head.to_vec())
}

/// CRC32C (Castagnoli), reflected polynomial `0x82F63B78`, table-driven.
pub fn crc32c(data: &[u8]) -> u32 {
    let mut crc = u32::MAX;
    for &byte in data {
        crc = (crc >> 8) ^ CRC_TABLE[((crc ^ u32::from(byte)) & 0xFF) as usize];
    }
    !crc
}

static CRC_TABLE: [u32; 256] = build_crc_table();

const fn build_crc_table() -> [u32; 256] {
    let mut table = [0u32; 256];
    let mut i = 0;
    while i < 256 {
        let mut crc = i as u32;
        let mut bit = 0;
        while bit < 8 {
            crc = if crc & 1 != 0 {
                (crc >> 1) ^ 0x82F6_3B78
            } else {
                crc >> 1
            };
            bit += 1;
        }
        table[i] = crc;
        i += 1;
    }
    table
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::dispatch::Db;

    struct TempDir(PathBuf);

    impl TempDir {
        fn new(tag: &str) -> Self {
            static NEXT: AtomicU64 = AtomicU64::new(0);
            let path = std::env::temp_dir().join(format!(
                "chilux-{tag}-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            ));
            fs::create_dir_all(&path).expect("create temp dir");
            Self(path)
        }

        fn config(&self, appendonly: bool) -> PersistConfig {
            PersistConfig {
                dir: self.0.clone(),
                dbfilename: "dump.chlx".to_owned(),
                appendfilename: "appendonly.aof".to_owned(),
                appendonly,
                appendfsync: FsyncPolicy::EverySec,
            }
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn crc32c_matches_the_standard_check_value() {
        assert_eq!(crc32c(b"123456789"), 0xE306_9283);
        assert_eq!(crc32c(b""), 0);
    }

    #[test]
    fn record_codes_round_trip() {
        let records = [
            Record::Set {
                key: b"k".to_vec(),
                value: b"v".to_vec(),
                expire_unix_ms: 123,
            },
            Record::Del {
                key: b"gone".to_vec(),
            },
            Record::Expire {
                key: b"t".to_vec(),
                expire_unix_ms: 0,
            },
            Record::Rename {
                src: b"a".to_vec(),
                dst: b"b".to_vec(),
                value: b"v".to_vec(),
                expire_unix_ms: 7,
            },
            Record::Flush,
        ];
        for record in records {
            let mut encoded = Vec::new();
            record.encode(&mut encoded);
            let mut input = encoded.as_slice();
            assert_eq!(Record::decode(&mut input), Some(record));
            assert!(input.is_empty());
        }
    }

    #[test]
    fn snapshot_writes_the_version_two_metadata() {
        let tmp = TempDir::new("snapshot-v2");
        let cfg = tmp.config(false);
        let db = Db::new(0);
        db.tick();
        db.set(b"k", b"v", 0).expect("set");
        write_snapshot(&db, &cfg).expect("snapshot");
        let raw = fs::read(cfg.snapshot_path()).expect("read");
        let version = u32::from_le_bytes(raw[8..12].try_into().expect("4 bytes"));
        assert_eq!(version, 2, "new snapshots are written in version 2");
        let snapshot = read_snapshot(&cfg.snapshot_path()).expect("read");
        assert_eq!(snapshot.epoch, 0);
        assert_eq!(snapshot.offset, 0);
        // The database has no replication or journal attached in this test.
        assert_eq!(snapshot.replid, "");
        assert_eq!(snapshot.aof_watermark, 0);
    }

    #[test]
    fn a_version_one_snapshot_is_still_read() {
        let tmp = TempDir::new("snapshot-v1");
        let cfg = tmp.config(false);
        // Build a version 1 file by hand: no metadata block after the fixed header.
        let section = SnapshotSection {
            shard: 0,
            next_seq: 1,
            records: vec![(b"old".to_vec(), b"value".to_vec(), 0)],
        };
        let payload = encode_section_payload(&section);
        let mut file = Vec::new();
        file.extend_from_slice(SNAPSHOT_MAGIC);
        file.extend_from_slice(&1u32.to_le_bytes());
        file.extend_from_slice(&1u32.to_le_bytes());
        file.extend_from_slice(&42u64.to_le_bytes());
        file.extend_from_slice(&(payload.len() as u32).to_le_bytes());
        file.extend_from_slice(&crc32c(&payload).to_le_bytes());
        file.extend_from_slice(&payload);
        file.extend_from_slice(SNAPSHOT_END);
        file.extend_from_slice(&1u64.to_le_bytes());
        fs::write(cfg.snapshot_path(), &file).expect("write");

        let snapshot = read_snapshot(&cfg.snapshot_path()).expect("read v1");
        assert_eq!(snapshot.created_unix_ms, 42);
        assert_eq!(snapshot.replid, "");
        assert_eq!(snapshot.epoch, 0);
        assert_eq!(snapshot.offset, 0);
        assert_eq!(snapshot.aof_watermark, 0);
        assert_eq!(snapshot.sections.len(), 1);

        let restored = Db::new(0);
        let loaded = load_snapshot_file(&cfg.snapshot_path(), &restored).expect("load v1");
        assert_eq!(loaded, 1);
        assert_eq!(
            restored.get(b"old").map(|v| v.value().to_vec()),
            Some(b"value".to_vec())
        );
    }

    #[test]
    fn snapshot_round_trip_keeps_values_and_expiry() {
        let tmp = TempDir::new("snapshot");
        let cfg = tmp.config(false);
        let db = Db::new(0);
        db.tick();
        db.set(b"plain", b"value", 0).expect("set");
        let expire = db.expire_in_ms(60_000).expect("future");
        db.set(b"ttl", b"soon", expire).expect("set");

        let written = write_snapshot(&db, &cfg).expect("snapshot");
        assert_eq!(written, 2);
        let snapshot = read_snapshot(&cfg.snapshot_path()).expect("read");
        assert_eq!(snapshot.sections.len(), 1);
        let mut records = snapshot.sections[0].records.clone();
        records.sort_by(|a, b| a.0.cmp(&b.0));
        assert_eq!(records.len(), 2);
        assert_eq!(records[0].0, b"plain");
        assert_eq!(records[0].1, b"value");
        assert_eq!(records[0].2, 0);
        assert_eq!(records[1].0, b"ttl");
        assert!(records[1].2 > wall_now_ms_u64());
    }

    #[test]
    fn aof_image_replays_into_a_fresh_database() {
        let tmp = TempDir::new("aof-image");
        let cfg = tmp.config(true);
        let db = Db::new(0);
        db.tick();
        db.set(b"a", b"1", 0).expect("set");
        db.set(b"b", b"2", db.expire_in_ms(60_000).expect("ttl"))
            .expect("set");
        let count = write_aof_image(&cfg.aof_path(), &db).expect("image");
        assert_eq!(count, 2);

        let restored = Db::new(0);
        let stats = replay_aof(&cfg.aof_path(), &restored).expect("replay");
        assert_eq!(stats.records, 2);
        assert!(!stats.truncated);
        assert_eq!(
            restored.get(b"a").map(|v| v.value().to_vec()),
            Some(b"1".to_vec())
        );
        assert!(restored.get(b"b").is_some());
    }

    #[test]
    fn aof_replay_applies_effects_in_order_and_truncates_a_torn_tail() {
        let tmp = TempDir::new("aof-torn");
        let path = tmp.config(true).aof_path();
        let mut file = File::create(&path).expect("create");
        write_aof_header(&mut file).expect("header");
        let entries = [
            LogEntry {
                seg: 0,
                seq: 0,
                record: Record::Set {
                    key: b"k".to_vec(),
                    value: b"one".to_vec(),
                    expire_unix_ms: 0,
                },
                ack: None,
            },
            LogEntry {
                seg: 0,
                seq: 1,
                record: Record::Rename {
                    src: b"k".to_vec(),
                    dst: b"moved".to_vec(),
                    value: b"one".to_vec(),
                    expire_unix_ms: 0,
                },
                ack: None,
            },
            LogEntry {
                seg: 0,
                seq: 2,
                record: Record::Flush,
                ack: None,
            },
            LogEntry {
                seg: 0,
                seq: 3,
                record: Record::Set {
                    key: b"final".to_vec(),
                    value: b"yes".to_vec(),
                    expire_unix_ms: 0,
                },
                ack: None,
            },
        ];
        let mut bytes = Vec::new();
        for entry in &entries {
            write_batch(&mut bytes, entry);
        }
        file.write_all(&bytes).expect("batches");
        file.write_all(b"torn").expect("torn tail");
        let good = file.metadata().expect("meta").len() - 4;
        drop(file);

        let db = Db::new(0);
        let stats = replay_aof(&path, &db).expect("replay");
        assert!(stats.truncated);
        assert_eq!(stats.batches, 4);
        assert_eq!(db.get(b"k").map(|v| v.value().to_vec()), None);
        assert_eq!(db.get(b"moved").map(|v| v.value().to_vec()), None);
        assert_eq!(
            db.get(b"final").map(|v| v.value().to_vec()),
            Some(b"yes".to_vec())
        );
        assert_eq!(fs::metadata(&path).expect("meta").len(), good);
    }

    #[test]
    fn empty_journal_is_initialised() {
        let tmp = TempDir::new("aof-empty");
        let path = tmp.config(true).aof_path();
        File::create(&path).expect("create");
        let stats = replay_aof(&path, &Db::new(0)).expect("replay");
        assert_eq!(stats.batches, 0);
        let len = fs::metadata(&path).expect("meta").len();
        assert_eq!(len, (AOF_MAGIC.len() + 4) as u64);
    }
}
