//! The `PSYNC` handshake: partial resynchronisation from the backlog and full
//! synchronisation.

use std::io;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Weak};

use super::full_sync::*;
use super::types::*;

impl Replication {
    /// Handle a `PSYNC` request by registering `sink` and starting the handshake.
    ///
    /// `peer` is the address of the replica; it is recorded for `INFO replication`.
    pub fn serve_psync(
        &self,
        req: PsyncRequest,
        sink: Arc<ReplicaSink>,
        peer: &str,
        listening_port: u16,
    ) -> io::Result<u64> {
        let Some(db) = self.db() else {
            return Err(io::Error::new(
                io::ErrorKind::NotConnected,
                "replication is not bound to a database",
            ));
        };
        // A replication stream only exists if mutations are journaled; enabling logging
        // blocks every write while it switches over, so the snapshot below and the stream
        // join up without a gap.
        db.enable_logging();
        let limits = self.limits();
        let id = self.next_replica_id.fetch_add(1, Ordering::Relaxed);

        {
            let replicas = self.replicas.lock().expect("replicas poisoned");
            if replicas.len() >= limits.max_replicas {
                self.stats.sync_partial_err.fetch_add(1, Ordering::Relaxed);
                return Err(io::Error::other("too many replicas"));
            }
        }

        // Partial resynchronisation: the requested offset is still in the backlog.
        // Lock order is backlog then replicas, matching `publish`; holding the backlog
        // also freezes `offset`, so the byte range cannot move while it is copied.
        let backlog_guard = self.backlog.lock().expect("backlog poisoned");
        let end = self.offset.load(Ordering::Relaxed);
        let offset = req.offset.max(0) as u64;
        let same_lineage = req.replid == *self.replid.read().expect("replid lock poisoned");
        if same_lineage && offset >= backlog_guard.start && offset <= end {
            // Register the replica and send the header under the same lock, so no
            // published byte can precede the `+CONTINUE` header.
            let mut out = Vec::new();
            out.extend_from_slice(b"+CONTINUE\r\n");
            let skip = (offset - backlog_guard.start) as usize;
            out.extend(backlog_guard.buf.iter().skip(skip).copied());
            {
                let mut replicas = self.replicas.lock().expect("replicas poisoned");
                replicas.push(Replica {
                    id,
                    sink: Arc::clone(&sink),
                    synced: false,
                    pending: Vec::new(),
                    pending_bytes: 0,
                    addr: peer.to_owned(),
                    port: listening_port,
                    ack_offset: offset,
                    // The age of the acknowledgement starts when the replica
                    // attaches, so a replica that has not acknowledged yet is
                    // still good for the configured lag window.
                    last_ack_ms: crate::persist::wall_now_ms_u64(),
                });
                if !sink.push(out) {
                    replicas.retain(|replica| replica.id != id);
                    sink.close();
                    drop(replicas);
                    drop(backlog_guard);
                    self.stats.sync_partial_err.fetch_add(1, Ordering::Relaxed);
                    return Err(io::Error::new(io::ErrorKind::BrokenPipe, "replica closed"));
                }
            }
            // Everything published from now on is buffered for this replica and
            // flushed after the backlog, so the byte order stays intact.
            {
                let mut replicas = self.replicas.lock().expect("replicas poisoned");
                if let Some(replica) = replicas.iter_mut().find(|replica| replica.id == id) {
                    replica.synced = true;
                    let pending = std::mem::take(&mut replica.pending);
                    replica.pending_bytes = 0;
                    for (_, _, bytes) in pending {
                        if !replica.sink.push(bytes) {
                            replica.sink.close();
                            break;
                        }
                    }
                }
            }
            drop(backlog_guard);
            self.stats.sync_partial_ok.fetch_add(1, Ordering::Relaxed);
            return Ok(id);
        }
        if req.replid != "?" {
            // The replica asked to resume and could not: the offset is no longer in
            // the backlog or the lineage changed.
            self.stats.sync_partial_err.fetch_add(1, Ordering::Relaxed);
        }

        // Full synchronisation. Register the replica under the backlog lock and take
        // the offset at the same moment, so that every command published from here on
        // is buffered for this replica and the offsets stay in step.
        let start_offset = self.offset.load(Ordering::Relaxed);
        {
            let mut replicas = self.replicas.lock().expect("replicas poisoned");
            replicas.push(Replica {
                id,
                sink: Arc::clone(&sink),
                synced: false,
                pending: Vec::new(),
                pending_bytes: 0,
                addr: peer.to_owned(),
                port: listening_port,
                ack_offset: 0,
                // The age of the acknowledgement starts when the replica
                // attaches, so a replica that has not acknowledged yet is still
                // good for the configured lag window.
                last_ack_ms: crate::persist::wall_now_ms_u64(),
            });
        }
        drop(backlog_guard);

        if self.active_fullsync.load(Ordering::Acquire) >= limits.max_fullsync {
            self.drop_replica(id);
            return Err(io::Error::other("too many replicas are synchronising"));
        }

        let header = format!("+FULLRESYNC {} {}\r\n", self.replid(), start_offset);
        if !sink.push(header.into_bytes()) {
            self.drop_replica(id);
            return Err(io::Error::new(io::ErrorKind::BrokenPipe, "replica closed"));
        }
        let _ = listening_port;

        let db_ref = self.db().expect("checked above");
        let hub = self.weak_self();
        self.active_fullsync.fetch_add(1, Ordering::AcqRel);
        self.stats.sync_full.fetch_add(1, Ordering::Relaxed);
        let spawned = std::thread::Builder::new()
            .name("chilux-fullsync".into())
            .spawn(move || {
                full_sync_worker(db_ref, hub.clone(), id, sink);
                hub.active_fullsync.fetch_sub(1, Ordering::AcqRel);
            });
        if let Err(err) = spawned {
            self.active_fullsync.fetch_sub(1, Ordering::AcqRel);
            self.drop_replica(id);
            return Err(io::Error::other(err));
        }
        Ok(id)
    }

    pub(super) fn weak_self(&self) -> Arc<Replication> {
        // `Replication` is always created inside an `Arc` by `persist::start`; this
        // upgrade is supplied by the persistence layer through `bind_self`.
        self.self_ref
            .get()
            .and_then(Weak::upgrade)
            .expect("replication self reference is not bound")
    }

    /// Test helper: pretend this server follows a master.
    #[cfg(test)]
    pub fn force_replica(&self) {
        self.role.store(1, Ordering::Relaxed);
    }

    /// Test helper: pretend this server is a master.
    #[cfg(test)]
    pub fn clear_replica(&self) {
        self.role.store(0, Ordering::Relaxed);
    }

    /// Set the self reference (called by the persistence layer).
    ///
    /// Also starts the thread that asks attached replicas for their offset once a
    /// second, so the reported lag stays fresh on an idle link. The thread holds
    /// only a weak reference, so it cannot keep the hub alive.
    pub fn bind_self(&self, self_ref: &Arc<Replication>) {
        let _ = self.self_ref.set(Arc::downgrade(self_ref));
        let weak = Arc::downgrade(self_ref);
        let _ = std::thread::Builder::new()
            .name("chilux-repl-getack".into())
            .spawn(move || {
                loop {
                    std::thread::sleep(ACK_INTERVAL);
                    let Some(hub) = weak.upgrade() else {
                        break;
                    };
                    hub.publish_getack();
                    // A replica that stopped acknowledging is disconnected.
                    hub.drop_stale_replicas();
                }
            });
    }

    pub(super) fn drop_replica(&self, id: u64) {
        self.replicas
            .lock()
            .expect("replicas poisoned")
            .retain(|replica| replica.id != id);
    }
}
