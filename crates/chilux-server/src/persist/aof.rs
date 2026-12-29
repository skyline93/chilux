//! The journal writer, the startup replay and the journal image.

use std::fs::{self, File, OpenOptions};
use std::io::{self, BufReader, BufWriter, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::Ordering;

use crossbeam_channel::{Receiver, RecvTimeoutError};

use super::format::*;
use super::journal::*;
use super::pump::start;
use super::snapshot::*;
use super::util::*;
use crate::dispatch::Db;

// ── Journal writer ────────────────────────────────────────────────────────────────────

pub(super) fn aof_writer(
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

pub(super) fn write_batch(out: &mut Vec<u8>, entry: &LogEntry) {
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

pub(super) fn write_aof_header(file: &mut File) -> io::Result<()> {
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
        origin: None,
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
    fs::rename(&tmp, path)?;
    sync_dir(path)?;
    Ok(count)
}

pub(super) fn write_aof_header_into<W: Write>(w: &mut W) -> io::Result<()> {
    w.write_all(AOF_MAGIC)?;
    w.write_all(&FORMAT_VERSION.to_le_bytes())
}
