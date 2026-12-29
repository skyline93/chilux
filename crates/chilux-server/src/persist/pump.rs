//! The ordering pump: restores per-segment order and fans the stream out to the
//! journal and the replicas.

use std::collections::BTreeMap;
use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use crossbeam_channel::{Receiver, Sender};

use super::aof::*;
use super::format::*;
use super::journal::*;
use crate::dispatch::Db;
use crate::replication::Replication;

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
                        origin: None,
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
            publish(&replica_copy, repl);
        }
        None => {
            let mut entry = entry;
            if let Some(ack) = entry.ack.take() {
                let _ = ack.send(Ok(()));
            }
            publish(&entry, repl);
        }
    }
}

/// Publish an entry to the replicas and report the offset it reached.
///
/// The offset is assigned here, so this is where a client learns where its own
/// write ended in the stream.
fn publish(entry: &LogEntry, repl: &Arc<Replication>) {
    let end = repl.publish(entry);
    let Some(tag) = entry.origin.as_ref() else {
        return;
    };
    tag.origin.publish(tag.seq, end);
    // A client may be waiting for this write: ask the replicas to acknowledge
    // it right away instead of waiting for the next tick.
    if repl.has_waiting_client() {
        repl.publish_getack();
    }
}

fn clone_entry(entry: &LogEntry) -> LogEntry {
    LogEntry {
        seg: entry.seg,
        seq: entry.seq,
        record: entry.record.clone(),
        ack: None,
        // The copy that reaches the stream carries the tag, so the offset of
        // the client's write can be reported.
        origin: entry.origin.clone(),
    }
}
