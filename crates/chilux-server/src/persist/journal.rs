//! The shared state of the journal pipeline: the records handed to the ordering
//! pump, the status counters and the persistence handle.

use std::fs;
use std::fs::File;
use std::io::{self, BufWriter, Write};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, Ordering};

use crossbeam_channel::Sender;

use super::aof::*;
use super::format::*;
use super::util::*;
use crate::dispatch::Db;
use crate::replication::Replication;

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
    /// The connection that caused the write, when a client caused it.
    ///
    /// The tag lets a client learn the offset its own write reached in the
    /// replication stream, which is what `WAIT` waits for.
    pub origin: Option<OriginTag>,
}

/// The connection that caused a logged entry.
#[derive(Debug, Clone)]
pub struct OriginTag {
    /// The origin of the connection.
    pub origin: Arc<crate::wait::WriteOrigin>,
    /// The sequence of the entry within that connection.
    pub seq: u64,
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
    pub(super) aof_tx: Option<Sender<JournalMsg>>,
    /// Rewrite when the journal has grown by this percentage since the last rewrite.
    pub auto_rewrite_percentage: AtomicU64,
    /// Only rewrite when the journal is at least this large.
    pub auto_rewrite_min_size: AtomicU64,
    /// Set once the `Db` is inside an `Arc`.
    pub(super) weak: std::sync::OnceLock<std::sync::Weak<Db>>,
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
        self.run_claimed_rewrite()
    }

    /// Run a rewrite that the caller has already claimed by setting
    /// `aof_rewrite_in_progress` with `compare_exchange`.
    ///
    /// The caller has therefore returned "started" to the client before the
    /// rewrite thread can run, so the status transitions are visible in the
    /// order a polling client expects: the previous result stays readable while
    /// the rewrite runs, and the new result is stored before the in-progress
    /// flag is cleared.
    pub fn run_claimed_rewrite(self: &Arc<Self>) -> io::Result<u64> {
        let Some(aof_tx) = self.aof_tx.clone() else {
            self.status
                .aof_rewrite_in_progress
                .store(false, Ordering::Release);
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "the append-only journal is not enabled",
            ));
        };
        let started = std::time::Instant::now();
        self.status.aof_rewrites.fetch_add(1, Ordering::Relaxed);
        struct Finish(Arc<PersistStatus>);
        impl Drop for Finish {
            fn drop(&mut self) {
                self.0
                    .aof_rewrite_in_progress
                    .store(false, Ordering::Release);
            }
        }
        let _finish = Finish(Arc::clone(&self.status));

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
        if result.is_ok() {
            self.status
                .aof_base_size
                .store(self.aof_current_size(), Ordering::Relaxed);
        }
        self.status
            .aof_rewrite_ok
            .store(result.is_ok(), Ordering::Release);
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
                            origin: None,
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
