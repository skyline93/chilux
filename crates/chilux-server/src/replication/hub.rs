//! The hub's state accessors, the ordered publish path and the replica
//! acknowledgements.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock, RwLock, Weak};

use chilux_proto::parse_command;

use super::full_sync::*;
use super::types::*;
use crate::dispatch::Db;
use crate::persist::{LogEntry, Record};

impl Replication {
    /// Create a master with the given replication id.
    pub fn new(replid: String) -> Self {
        Self {
            replid: RwLock::new(replid),
            role: AtomicU8::new(0),
            offset: AtomicU64::new(0),
            backlog: Mutex::new(Backlog {
                start: 0,
                buf: VecDeque::new(),
            }),
            replicas: Mutex::new(Vec::new()),
            next_replica_id: AtomicU64::new(1),
            master: Mutex::new(None),
            link_up: AtomicBool::new(false),
            link_state: AtomicU8::new(0),
            slave_offset: AtomicU64::new(0),
            db: OnceLock::new(),
            self_ref: OnceLock::new(),
            limits: RwLock::new(ReplicationLimits::default()),
            masterauth: RwLock::new(None),
            master_replid: RwLock::new(String::new()),
            last_io_ms: AtomicU64::new(0),
            link_down_since_ms: AtomicU64::new(0),
            active_fullsync: AtomicUsize::new(0),
            last_error: Mutex::new(String::new()),
            stats: ReplicationStats::default(),
        }
    }

    /// Store the database reference used by full syncs and the replica client.
    pub fn bind(&self, db: &Arc<Db>) {
        let _ = self.db.set(Arc::downgrade(db));
    }

    pub(super) fn db(&self) -> Option<Arc<Db>> {
        self.db.get().and_then(Weak::upgrade)
    }

    /// Replication id.
    pub fn replid(&self) -> String {
        self.replid.read().expect("replid lock poisoned").clone()
    }

    /// Replace the replication id.
    ///
    /// A promoted replica gets a fresh id: a replica that still remembers the
    /// old master's id must not be able to resume from it.
    pub fn set_replid(&self, replid: String) {
        *self.replid.write().expect("replid lock poisoned") = replid;
    }

    /// Replication id of the master this server follows.
    pub fn master_replid(&self) -> String {
        self.master_replid
            .read()
            .expect("master replid lock poisoned")
            .clone()
    }

    pub(super) fn set_master_replid(&self, replid: &str) {
        *self
            .master_replid
            .write()
            .expect("master replid lock poisoned") = replid.to_owned();
    }

    /// Seconds since the last byte arrived from the master.
    pub fn last_io_seconds_ago(&self) -> u64 {
        let last = self.last_io_ms.load(Ordering::Relaxed);
        let now = crate::persist::wall_now_ms_u64();
        now.saturating_sub(last) / 1000
    }

    pub(super) fn note_io(&self) {
        self.last_io_ms
            .store(crate::persist::wall_now_ms_u64(), Ordering::Relaxed);
    }

    /// `true` while this server follows a master.
    pub fn is_replica(&self) -> bool {
        self.role.load(Ordering::Relaxed) == 1
    }

    /// Master address when this server is a replica.
    pub fn master(&self) -> Option<(String, u16)> {
        self.master
            .lock()
            .expect("master state poisoned")
            .as_ref()
            .map(|m| (m.host.clone(), m.port))
    }

    /// Whether the link to the master is up.
    pub fn link_up(&self) -> bool {
        self.link_up.load(Ordering::Relaxed)
    }

    /// State of the link to the master.
    pub fn link_state(&self) -> LinkState {
        match self.link_state.load(Ordering::Relaxed) {
            1 => LinkState::Connecting,
            2 => LinkState::ConnectingSync,
            3 => LinkState::FullSync,
            4 => LinkState::Online,
            5 => LinkState::Error,
            _ => LinkState::None,
        }
    }

    /// Message of the last replication failure.
    pub fn last_error(&self) -> String {
        self.last_error
            .lock()
            .expect("last error lock poisoned")
            .clone()
    }

    pub(super) fn set_last_error(&self, message: &str) {
        let mut slot = self.last_error.lock().expect("last error lock poisoned");
        *slot = sanitize_error(message);
    }

    /// Number of replicas that acknowledged the given stream offset.
    ///
    /// Only replicas that finished their initial synchronisation count: a
    /// replica that is still catching up has not applied the stream yet.
    pub fn count_acks(&self, target: u64) -> usize {
        self.replicas
            .lock()
            .expect("replicas poisoned")
            .iter()
            .filter(|replica| {
                replica.synced && !replica.sink.is_closed() && replica.ack_offset >= target
            })
            .count()
    }

    /// Number of replicas that acknowledged recently enough to be trusted.
    ///
    /// A replica counts as good when it is online and acknowledged within
    /// `max_lag_secs`. A limit of `0` accepts every online replica.
    pub fn good_replicas(&self, max_lag_secs: u64) -> usize {
        let now = crate::persist::wall_now_ms_u64();
        let replicas = self.replicas.lock().expect("replicas poisoned");
        replicas
            .iter()
            .filter(|replica| {
                if !replica.synced || replica.sink.is_closed() {
                    return false;
                }
                if max_lag_secs == 0 {
                    return true;
                }
                // A replica that has not acknowledged yet is not good: it may
                // have been attached a moment ago and still be catching up.
                if replica.last_ack_ms == 0 {
                    return false;
                }
                now.saturating_sub(replica.last_ack_ms) <= max_lag_secs.saturating_mul(1000)
            })
            .count()
    }

    /// Offset applied from the master.
    pub fn slave_offset(&self) -> u64 {
        self.slave_offset.load(Ordering::Relaxed)
    }

    /// Master stream offset.
    pub fn offset(&self) -> u64 {
        self.offset.load(Ordering::Relaxed)
    }

    /// Number of connected replicas.
    pub fn connected_replicas(&self) -> usize {
        self.replicas.lock().expect("replicas poisoned").len()
    }

    /// Backlog length in bytes.
    pub fn backlog_len(&self) -> usize {
        self.backlog.lock().expect("backlog poisoned").buf.len()
    }

    /// First byte still in the backlog.
    pub fn backlog_start(&self) -> u64 {
        self.backlog.lock().expect("backlog poisoned").start
    }

    /// Configured backlog capacity in bytes.
    pub fn backlog_size(&self) -> usize {
        self.limits
            .read()
            .expect("limits lock poisoned")
            .backlog_size
    }

    /// Apply the resource limits.
    pub fn set_limits(&self, limits: ReplicationLimits) {
        *self.limits.write().expect("limits lock poisoned") = limits;
    }

    /// Resource limits in force.
    pub fn limits(&self) -> ReplicationLimits {
        *self.limits.read().expect("limits lock poisoned")
    }

    /// Set the password used to authenticate against the master.
    pub fn set_masterauth(&self, password: Option<Vec<u8>>) {
        *self.masterauth.write().expect("masterauth lock poisoned") = password;
    }

    /// The configured master password, for `CONFIG REWRITE`.
    pub fn masterauth_value(&self) -> Option<String> {
        self.masterauth
            .read()
            .expect("masterauth lock poisoned")
            .as_ref()
            .map(|password| String::from_utf8_lossy(password).into_owned())
    }

    /// Whether a master password is configured.
    pub fn has_masterauth(&self) -> bool {
        self.masterauth
            .read()
            .expect("masterauth lock poisoned")
            .is_some()
    }

    /// Publish one ordered effect to the backlog and to every replica.
    ///
    /// Returns the offset the entry reached in the stream, which is where the
    /// entry ends.
    pub fn publish(&self, entry: &LogEntry) -> u64 {
        self.publish_bytes(
            encode_command(&entry.record),
            matches!(entry.record, Record::Flush),
        )
    }

    /// Publish a raw command to the replication stream.
    ///
    /// `REPLCONF GETACK *` travels in the stream like any other command, so it
    /// advances the offset and a replica that resumes from the backlog sees it.
    pub fn publish_getack(&self) {
        if !self.has_synced_replica() {
            return;
        }
        self.publish_bytes(encode_command_bytes(&[b"REPLCONF", b"GETACK", b"*"]), false);
    }

    pub(super) fn has_synced_replica(&self) -> bool {
        self.replicas
            .lock()
            .expect("replicas poisoned")
            .iter()
            .any(|replica| replica.synced && !replica.sink.is_closed())
    }

    pub(super) fn publish_bytes(&self, bytes: Vec<u8>, is_flush: bool) -> u64 {
        let mut backlog = self.backlog.lock().expect("backlog poisoned");
        let mut replicas = self.replicas.lock().expect("replicas poisoned");
        let limits = self.limits.read().expect("limits lock poisoned");

        let len = bytes.len();
        backlog.buf.extend(bytes.iter().copied());
        while backlog.buf.len() > limits.backlog_size {
            backlog.buf.pop_front();
            backlog.start += 1;
        }
        let end = self.offset.fetch_add(len as u64, Ordering::Relaxed) + len as u64;

        replicas.retain_mut(|replica| {
            if replica.sink.is_closed() {
                return false;
            }
            if replica.synced {
                replica.sink.push(bytes.clone());
                true
            } else {
                if is_flush {
                    // A flush in the middle of a snapshot would make the replica's
                    // watermark filtering ambiguous; force a fresh full sync.
                    replica.sink.close();
                    return false;
                }
                // A replica that cannot keep up with the backlog cannot catch up
                // from it either; disconnect it so it starts a fresh sync.
                if replica.pending_bytes + bytes.len() > limits.pending_limit {
                    replica.sink.close();
                    return false;
                }
                replica.pending_bytes += bytes.len();
                replica.pending.push((0, 0, bytes.clone()));
                true
            }
        });
        end
    }

    /// Record the offset a replica acknowledged.
    pub fn note_ack(&self, id: u64, offset: u64) {
        {
            let mut replicas = self.replicas.lock().expect("replicas poisoned");
            if let Some(replica) = replicas.iter_mut().find(|replica| replica.id == id) {
                // An acknowledgement may never move backwards.
                if offset > replica.ack_offset {
                    replica.ack_offset = offset;
                }
                replica.last_ack_ms = crate::persist::wall_now_ms_u64();
            }
        }
        // A client may be waiting for exactly this acknowledgement.
        self.evaluate_waits();
    }

    /// Whether a client waits for a replica to acknowledge.
    pub fn has_waiting_client(&self) -> bool {
        self.db().is_some_and(|db| !db.waits().is_empty())
    }

    /// Complete the clients whose condition is met.
    fn evaluate_waits(&self) {
        let Some(db) = self.db() else {
            return;
        };
        db.waits().evaluate(&|target| self.count_acks(target));
    }

    /// Consume the bytes a replica sent on its replication link.
    ///
    /// `REPLCONF ACK <offset>` updates the replica's acknowledged offset; anything
    /// else is ignored. Returns how many bytes were consumed; malformed input is
    /// dropped rather than left to block the link.
    pub fn consume_replica_input(&self, id: u64, buf: &[u8]) -> usize {
        let mut consumed = 0usize;
        while consumed < buf.len() {
            match parse_command(buf, consumed) {
                Ok(Some((cmd, used))) => {
                    if cmd.len() >= 3
                        && cmd.name().eq_ignore_ascii_case(b"replconf")
                        && cmd
                            .get(1)
                            .is_some_and(|arg| arg.eq_ignore_ascii_case(b"ack"))
                    {
                        if let Some(offset) = cmd
                            .get(2)
                            .and_then(|raw| std::str::from_utf8(raw).ok())
                            .and_then(|raw| raw.parse::<i64>().ok())
                        {
                            self.note_ack(id, offset.max(0) as u64);
                        }
                    }
                    consumed += used;
                }
                Ok(None) => break,
                Err(_) => {
                    // Unparseable input cannot be resynchronised; drop it all.
                    consumed = buf.len();
                    break;
                }
            }
        }
        consumed
    }

    /// The attached replicas, for `INFO replication`.
    pub fn replica_info(&self) -> Vec<ReplicaInfo> {
        self.replicas
            .lock()
            .expect("replicas poisoned")
            .iter()
            .map(|replica| ReplicaInfo {
                addr: replica.addr.clone(),
                port: replica.port,
                state: if replica.synced {
                    ReplicaState::Online
                } else if replica.pending_bytes > 0 || replica.sink.is_empty() {
                    ReplicaState::SendBulk
                } else {
                    ReplicaState::WaitBgsave
                },
                ack_offset: replica.ack_offset,
                last_ack_ms: replica.last_ack_ms,
            })
            .collect()
    }
}

/// Clean a replication error before it is reported.
///
/// The message reaches `INFO replication` and the log, so control characters
/// are replaced and the text is capped. Nothing else is changed: the message
/// has to stay recognisable for the operator.
fn sanitize_error(message: &str) -> String {
    const MAX_CHARS: usize = 200;
    let cleaned: String = message
        .chars()
        .map(|c| if c.is_control() { ' ' } else { c })
        .collect();
    let cleaned = cleaned.trim();
    if cleaned.chars().count() <= MAX_CHARS {
        return cleaned.to_owned();
    }
    let mut out: String = cleaned.chars().take(MAX_CHARS).collect();
    out.push_str("...");
    out
}
