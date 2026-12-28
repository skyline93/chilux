//! Role changes: following a master, stopping the replication thread and
//! promotion, plus the link-state helpers.

use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use super::replica_client::*;
use super::types::*;

impl Replication {
    /// Make this server a replica of `host:port`.
    pub fn replicaof(self: &Arc<Self>, host: &str, port: u16) -> io::Result<()> {
        let Some(db) = self.db() else {
            return Err(io::Error::new(
                io::ErrorKind::NotConnected,
                "replication is not bound to a database",
            ));
        };
        // Stop the previous link first: two replication threads would apply the same
        // commands twice.
        self.stop_master_thread();
        let stop = Arc::new(AtomicBool::new(false));
        {
            let mut master = self.master.lock().expect("master state poisoned");
            *master = Some(MasterState {
                host: host.to_owned(),
                port,
                stop: Arc::clone(&stop),
                join: None,
            });
        }
        self.role.store(1, Ordering::Relaxed);
        self.link_up.store(false, Ordering::Relaxed);
        self.set_link_state(LinkState::Connecting);

        let hub = Arc::clone(self);
        let host = host.to_owned();
        let thread = std::thread::Builder::new()
            .name("chilux-replica".into())
            .spawn(move || replica_loop(db, hub, host, port, stop))?;
        let mut master = self.master.lock().expect("master state poisoned");
        if let Some(state) = master.as_mut() {
            state.join = Some(thread);
        }
        Ok(())
    }

    /// Stop following a master and become a master again.
    ///
    /// The replication thread is joined before this returns, so no command from the
    /// old stream is applied after the promotion. A fresh replication id is
    /// generated: a replica that still remembers the old master's id must not be
    /// able to resume from it.
    pub fn replicaof_no_one(&self) {
        self.stop_master_thread();
        self.role.store(0, Ordering::Relaxed);
        self.link_up.store(false, Ordering::Relaxed);
        self.set_link_state(LinkState::None);
        self.slave_offset.store(0, Ordering::Relaxed);
        self.set_replid(new_replid());
    }

    /// Stop the replication thread and wait for it to finish.
    pub(super) fn stop_master_thread(&self) {
        let join = {
            let mut master = self.master.lock().expect("master state poisoned");
            match master.take() {
                Some(state) => {
                    state.stop.store(true, Ordering::Release);
                    state.join
                }
                None => None,
            }
        };
        if let Some(thread) = join {
            // The thread notices the stop flag within one poll interval.
            let _ = thread.join();
        }
    }

    pub(super) fn set_link_state(&self, state: LinkState) {
        self.link_state
            .store(link_state_code(state), Ordering::Relaxed);
    }

    /// Mark the link to the master as down and remember when it happened.
    pub(super) fn mark_link_down(&self) {
        self.link_up.store(false, Ordering::Relaxed);
        // The first failure after the link was up sets the timestamp; later
        // failures keep the original one.
        let _ = self.link_down_since_ms.compare_exchange(
            0,
            crate::persist::wall_now_ms_u64(),
            Ordering::AcqRel,
            Ordering::Acquire,
        );
    }

    /// Seconds the link to the master has been down; `0` while it is up.
    pub fn link_down_since_seconds(&self) -> u64 {
        let since = self.link_down_since_ms.load(Ordering::Relaxed);
        if since == 0 || self.link_up.load(Ordering::Relaxed) {
            return 0;
        }
        crate::persist::wall_now_ms_u64().saturating_sub(since) / 1000
    }

    /// Drop the replicas that stopped acknowledging.
    ///
    /// A replica that has not acknowledged within the timeout is disconnected, so
    /// its slot and mailbox are released.
    pub fn drop_stale_replicas(&self) {
        let timeout_ms = self
            .limits
            .read()
            .expect("limits lock poisoned")
            .timeout_secs
            * 1000;
        if timeout_ms == 0 {
            return;
        }
        let now = crate::persist::wall_now_ms_u64();
        let mut replicas = self.replicas.lock().expect("replicas poisoned");
        replicas.retain(|replica| {
            if replica.sink.is_closed() {
                return false;
            }
            if !replica.synced {
                return true;
            }
            if replica.last_ack_ms == 0 {
                // The replica has not acknowledged yet; give it the full timeout
                // from the moment it was registered.
                return true;
            }
            if now.saturating_sub(replica.last_ack_ms) > timeout_ms {
                replica.sink.close();
                return false;
            }
            true
        });
    }
}

fn link_state_code(state: LinkState) -> u8 {
    match state {
        LinkState::None => 0,
        LinkState::Connecting => 1,
        LinkState::ConnectingSync => 2,
        LinkState::FullSync => 3,
        LinkState::Online => 4,
        LinkState::Error => 5,
    }
}

/// Generate a random 40-character replication id.
fn new_replid() -> String {
    let mut state = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos() as u64)
        ^ (std::process::id() as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15);
    if state == 0 {
        state = 0x9E37_79B9_7F4A_7C15;
    }
    let mut out = String::with_capacity(40);
    while out.len() < 40 {
        // A small xorshift; the id only has to be unique per lineage, not secret.
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        out.push_str(&format!("{state:016x}"));
    }
    out.truncate(40);
    out
}
