//! Replication: full synchronisation, an incremental command stream and a `PSYNC`
//! subset.
//!
//! The master keeps a bounded backlog of the encoded command stream. A replica connects
//! to the ordinary port and sends `PSYNC`; the master replies with `+FULLRESYNC` plus a
//! chunked snapshot, or with `+CONTINUE` plus the requested backlog range. After the
//! handshake the connection is output-only: the event-loop worker drains a per-replica
//! mailbox into the socket.
//!
//! The full-sync payload is a sequence of frames
//! `[u32 length][u32 crc32c][section]`, terminated by a zero-length frame; each section is
//! the same shard section the snapshot file uses. A replica stages the sections and only
//! installs them once the whole stream has been validated, so the old data set stays
//! readable while the new one is on its way. Afterwards the command stream (`SET ... PXAT`,
//! `DEL`, `PEXPIREAT`, `PERSIST`, `FLUSHALL`) is applied.

use std::collections::VecDeque;
use std::io::{self, Read, Write};
use std::net::{TcpStream, ToSocketAddrs};
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, OnceLock, RwLock, Weak};
use std::thread::JoinHandle;
use std::time::Duration;

use chilux_proto::{RespVersion, Writer, parse_command};

use crate::dispatch::{ConnCtx, Db, dispatch_internal};
use crate::evloop::Waker;
use crate::persist::{
    LogEntry, Record, SnapshotSection, crc32c, decode_section_payload, encode_section_payload,
};

/// Default backlog capacity in bytes (`--repl-backlog-size`).
pub const DEFAULT_BACKLOG_SIZE: usize = 16 * 1024 * 1024;
/// Per-replica mailbox cap. A replica that cannot drain this much is disconnected rather
/// than exhausting server memory.
const REPLICA_QUEUE_LIMIT: usize = 64 * 1024 * 1024;
/// Amount moved from a mailbox into the connection write buffer per loop turn.
pub const DRAIN_CHUNK: usize = 256 * 1024;
/// How long the replica client blocks on a read before checking the stop flag.
const REPLICA_POLL: Duration = Duration::from_secs(1);
/// How long the replica client waits for stream data before checking the stop flag.
///
/// Short enough that a promotion can join the thread without waiting for a
/// slow peer.
const STREAM_POLL: Duration = Duration::from_millis(200);
/// Shortest delay before a reconnect attempt.
const RECONNECT_MIN_DELAY: Duration = Duration::from_millis(100);
/// Longest delay before a reconnect attempt.
const RECONNECT_MAX_DELAY: Duration = Duration::from_secs(5);
/// How often a replica acknowledges its applied offset without being asked.
const ACK_INTERVAL: Duration = Duration::from_secs(1);
/// Records copied per full-sync section.
const FULL_SYNC_CHUNK: usize = 512;
/// Largest amount of unread input a replication link may buffer.
///
/// The only thing a replica sends is `REPLCONF ACK <offset>`, so anything beyond
/// this is dropped instead of being buffered.
pub const REPLICA_INPUT_LIMIT: usize = 64 * 1024;

/// Limits that bound the resources one master spends on its replicas.
#[derive(Debug, Clone, Copy)]
pub struct ReplicationLimits {
    /// Bytes retained in the replication backlog.
    pub backlog_size: usize,
    /// Bytes buffered for a replica that has not finished its initial sync.
    pub pending_limit: usize,
    /// Maximum number of attached replicas.
    pub max_replicas: usize,
    /// Maximum number of full synchronisations running at the same time.
    pub max_fullsync: usize,
    /// Seconds without traffic before a link is considered dead.
    pub timeout_secs: u64,
}

impl Default for ReplicationLimits {
    fn default() -> Self {
        Self {
            backlog_size: DEFAULT_BACKLOG_SIZE,
            pending_limit: DEFAULT_BACKLOG_SIZE,
            max_replicas: 64,
            max_fullsync: 4,
            timeout_secs: 60,
        }
    }
}

/// `PSYNC` request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PsyncRequest {
    /// Replication id sent by the replica (`?` on a first connection).
    pub replid: String,
    /// Byte offset sent by the replica (`-1` on a first connection).
    pub offset: i64,
}

/// State of the link to the master, as reported by `INFO replication`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LinkState {
    /// Not following a master.
    None,
    /// Connecting to the master.
    Connecting,
    /// Connected; the handshake is in progress.
    ConnectingSync,
    /// Receiving the initial data set.
    FullSync,
    /// Streaming the command stream.
    Online,
    /// The last attempt failed.
    Error,
}

impl LinkState {
    /// Name used by `INFO replication`.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::Connecting => "connecting",
            Self::ConnectingSync => "connecting_sync",
            Self::FullSync => "full_sync",
            Self::Online => "online",
            Self::Error => "error",
        }
    }
}

/// Outgoing mailbox for one replica connection.
pub struct ReplicaSink {
    queue: Mutex<VecDeque<Vec<u8>>>,
    space: Condvar,
    queued: AtomicU64,
    closed: AtomicBool,
    waker: Waker,
}

impl ReplicaSink {
    /// Create a mailbox that wakes `waker` when bytes are queued.
    pub fn new(waker: Waker) -> Arc<Self> {
        Arc::new(Self {
            queue: Mutex::new(VecDeque::new()),
            space: Condvar::new(),
            queued: AtomicU64::new(0),
            closed: AtomicBool::new(false),
            waker,
        })
    }

    /// Queue bytes and wake the owning worker. Returns `false` when the replica has been
    /// closed or has fallen too far behind.
    pub fn push(&self, bytes: Vec<u8>) -> bool {
        if self.closed.load(Ordering::Acquire) {
            return false;
        }
        let len = bytes.len() as u64;
        if self.queued.fetch_add(len, Ordering::AcqRel) + len > REPLICA_QUEUE_LIMIT as u64 {
            self.close();
            return false;
        }
        self.queue
            .lock()
            .expect("replica queue poisoned")
            .push_back(bytes);
        let _ = self.waker.wake();
        true
    }

    /// Queue bytes for a full synchronisation, waiting while the mailbox is full.
    ///
    /// The snapshot producer can outrun the network; blocking keeps the mailbox bounded
    /// without disconnecting a replica that is merely receiving a large data set.
    pub fn push_blocking(&self, bytes: Vec<u8>) -> bool {
        let len = bytes.len() as u64;
        let mut queue = self.queue.lock().expect("replica queue poisoned");
        while self.queued.load(Ordering::Acquire) + len > REPLICA_QUEUE_LIMIT as u64
            && !self.closed.load(Ordering::Acquire)
        {
            queue = self.space.wait(queue).expect("replica condvar poisoned");
        }
        if self.closed.load(Ordering::Acquire) {
            return false;
        }
        self.queued.fetch_add(len, Ordering::AcqRel);
        queue.push_back(bytes);
        drop(queue);
        let _ = self.waker.wake();
        true
    }

    /// Move up to `max` bytes into `out`.
    pub fn drain_into(&self, out: &mut Vec<u8>, max: usize) -> usize {
        let mut queue = self.queue.lock().expect("replica queue poisoned");
        let mut moved = 0usize;
        while moved < max {
            let Some(front) = queue.front() else {
                break;
            };
            let take = front.len().min(max - moved);
            out.extend_from_slice(&front[..take]);
            moved += take;
            if take == front.len() {
                queue.pop_front();
            } else {
                queue[0] = front[front.len() - take..].to_vec();
            }
        }
        self.queued.fetch_sub(moved as u64, Ordering::AcqRel);
        drop(queue);
        if moved > 0 {
            self.space.notify_all();
        }
        moved
    }

    /// Whether the mailbox has no pending bytes.
    pub fn is_empty(&self) -> bool {
        self.queued.load(Ordering::Acquire) == 0
    }

    /// Mark the replica closed; further pushes fail.
    pub fn close(&self) {
        self.closed.store(true, Ordering::Release);
        self.queue.lock().expect("replica queue poisoned").clear();
        self.queued.store(0, Ordering::Release);
        self.space.notify_all();
    }

    /// Whether the mailbox is closed.
    pub fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }
}

struct Backlog {
    start: u64,
    buf: VecDeque<u8>,
}

/// State of an attached replica, as reported by `INFO replication`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReplicaState {
    /// Registered and waiting for its full synchronisation to start.
    WaitBgsave,
    /// Receiving the full synchronisation.
    SendBulk,
    /// Streaming the command stream.
    Online,
}

impl ReplicaState {
    /// Name used by `INFO replication`.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::WaitBgsave => "wait_bgsave",
            Self::SendBulk => "send_bulk",
            Self::Online => "online",
        }
    }
}

/// One attached replica, as reported by `INFO replication`.
#[derive(Debug, Clone)]
pub struct ReplicaInfo {
    /// Peer address.
    pub addr: String,
    /// Port the replica listens on, as announced by `REPLCONF listening-port`.
    pub port: u16,
    /// Current state.
    pub state: ReplicaState,
    /// Offset the replica last acknowledged.
    pub ack_offset: u64,
    /// Unix milliseconds of the last acknowledgement.
    pub last_ack_ms: u64,
}

struct Replica {
    id: u64,
    sink: Arc<ReplicaSink>,
    synced: bool,
    /// Bytes buffered for a replica that has not finished its initial sync.
    pending: Vec<(u32, u64, Vec<u8>)>,
    pending_bytes: usize,
    /// Peer address.
    addr: String,
    /// Port the replica listens on.
    port: u16,
    /// Offset the replica last acknowledged.
    ack_offset: u64,
    /// Unix milliseconds of the last acknowledgement.
    last_ack_ms: u64,
}

struct MasterState {
    host: String,
    port: u16,
    stop: Arc<AtomicBool>,
    join: Option<JoinHandle<()>>,
}

/// Counters and state of the replication link.
#[derive(Debug, Default)]
pub struct ReplicationStats {
    /// Full synchronisations started.
    pub sync_full: AtomicU64,
    /// Partial synchronisations that succeeded.
    pub sync_partial_ok: AtomicU64,
    /// Partial synchronisations that were refused or failed.
    pub sync_partial_err: AtomicU64,
    /// Streamed commands that could not be applied.
    pub apply_errors: AtomicU64,
    /// Connection attempts towards the master.
    pub reconnects: AtomicU64,
}

/// Replication hub shared by the data plane and the journal pump.
pub struct Replication {
    replid: RwLock<String>,
    role: AtomicU8,
    offset: AtomicU64,
    backlog: Mutex<Backlog>,
    replicas: Mutex<Vec<Replica>>,
    next_replica_id: AtomicU64,
    master: Mutex<Option<MasterState>>,
    link_up: AtomicBool,
    link_state: AtomicU8,
    slave_offset: AtomicU64,
    db: OnceLock<Weak<Db>>,
    self_ref: OnceLock<Weak<Replication>>,
    limits: RwLock<ReplicationLimits>,
    /// Password used to authenticate against the master.
    masterauth: RwLock<Option<Vec<u8>>>,
    /// Replication id of the master this server follows.
    master_replid: RwLock<String>,
    /// Milliseconds since the process started at the last byte received from the master.
    last_io_ms: AtomicU64,
    /// Unix milliseconds at which the link to the master went down.
    link_down_since_ms: AtomicU64,
    /// Number of full synchronisations running at the same time.
    active_fullsync: AtomicUsize,
    /// Message of the last replication failure; empty when healthy.
    last_error: Mutex<String>,
    /// Counters.
    pub stats: ReplicationStats,
}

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

    fn db(&self) -> Option<Arc<Db>> {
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

    fn set_master_replid(&self, replid: &str) {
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

    fn note_io(&self) {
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

    fn set_last_error(&self, message: &str) {
        let mut slot = self.last_error.lock().expect("last error lock poisoned");
        *slot = message.to_owned();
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
    pub fn publish(&self, entry: &LogEntry) {
        self.publish_bytes(
            encode_command(&entry.record),
            matches!(entry.record, Record::Flush),
        );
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

    fn has_synced_replica(&self) -> bool {
        self.replicas
            .lock()
            .expect("replicas poisoned")
            .iter()
            .any(|replica| replica.synced && !replica.sink.is_closed())
    }

    fn publish_bytes(&self, bytes: Vec<u8>, is_flush: bool) {
        let mut backlog = self.backlog.lock().expect("backlog poisoned");
        let mut replicas = self.replicas.lock().expect("replicas poisoned");
        let limits = self.limits.read().expect("limits lock poisoned");

        let len = bytes.len();
        backlog.buf.extend(bytes.iter().copied());
        while backlog.buf.len() > limits.backlog_size {
            backlog.buf.pop_front();
            backlog.start += 1;
        }
        self.offset.fetch_add(len as u64, Ordering::Relaxed);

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
    }

    /// Record the offset a replica acknowledged.
    pub fn note_ack(&self, id: u64, offset: u64) {
        let mut replicas = self.replicas.lock().expect("replicas poisoned");
        if let Some(replica) = replicas.iter_mut().find(|replica| replica.id == id) {
            // An acknowledgement may never move backwards.
            if offset > replica.ack_offset {
                replica.ack_offset = offset;
            }
            replica.last_ack_ms = crate::persist::wall_now_ms_u64();
        }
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
                    last_ack_ms: 0,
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
                last_ack_ms: 0,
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

    fn weak_self(&self) -> Arc<Replication> {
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

    fn drop_replica(&self, id: u64) {
        self.replicas
            .lock()
            .expect("replicas poisoned")
            .retain(|replica| replica.id != id);
    }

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
    fn stop_master_thread(&self) {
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

    fn set_link_state(&self, state: LinkState) {
        self.link_state
            .store(link_state_code(state), Ordering::Relaxed);
    }

    /// Mark the link to the master as down and remember when it happened.
    fn mark_link_down(&self) {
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

fn full_sync_worker(db: Arc<Db>, hub: Arc<Replication>, id: u64, sink: Arc<ReplicaSink>) {
    for shard in 0..db.segment_count() {
        // The shard is streamed in bounded chunks, so one in-flight synchronisation
        // never holds a whole shard in memory.
        db.snapshot_shard_chunks(shard, FULL_SYNC_CHUNK, |records| {
            let section = SnapshotSection {
                shard: shard as u32,
                next_seq: 0,
                records,
            };
            let payload = encode_section_payload(&section);
            let mut frame = Vec::with_capacity(payload.len() + 8);
            frame.extend_from_slice(&(payload.len() as u32).to_le_bytes());
            frame.extend_from_slice(&crc32c(&payload).to_le_bytes());
            frame.extend_from_slice(&payload);
            if !sink.push_blocking(frame) {
                hub.drop_replica(id);
            }
        });
    }
    if !sink.push_blocking(vec![0u8; 8]) {
        hub.drop_replica(id);
        return;
    }

    // The sections are on their way; now stream everything that happened during the
    // copy. The buffered commands are replayed in order, so the replica's offset
    // stays in step with the master's.
    let mut replicas = hub.replicas.lock().expect("replicas poisoned");
    let Some(replica) = replicas.iter_mut().find(|replica| replica.id == id) else {
        return;
    };
    let pending = std::mem::take(&mut replica.pending);
    replica.pending_bytes = 0;
    for (_, _, bytes) in pending {
        if !replica.sink.push(bytes) {
            replica.sink.close();
            break;
        }
    }
    replica.synced = true;
    if replica.sink.is_closed() {
        replicas.retain(|replica| replica.id != id);
    }
}

fn encode_command(record: &Record) -> Vec<u8> {
    let mut out = Vec::with_capacity(32);
    {
        let mut w = Writer::new(&mut out, RespVersion::V2);
        match record {
            Record::Set {
                key,
                value,
                expire_unix_ms,
            } => {
                if *expire_unix_ms == 0 {
                    w.array(3);
                    w.bulk(b"SET");
                    w.bulk(key);
                    w.bulk(value);
                } else {
                    w.array(5);
                    w.bulk(b"SET");
                    w.bulk(key);
                    w.bulk(value);
                    w.bulk(b"PXAT");
                    w.bulk(expire_unix_ms.to_string().as_bytes());
                }
            }
            Record::Del { key } => {
                w.array(2);
                w.bulk(b"DEL");
                w.bulk(key);
            }
            Record::Expire {
                key,
                expire_unix_ms,
            } => {
                if *expire_unix_ms == 0 {
                    w.array(2);
                    w.bulk(b"PERSIST");
                    w.bulk(key);
                } else {
                    w.array(3);
                    w.bulk(b"PEXPIREAT");
                    w.bulk(key);
                    w.bulk(expire_unix_ms.to_string().as_bytes());
                }
            }
            Record::Rename {
                src,
                dst,
                value,
                expire_unix_ms,
            } => {
                // Absolute effect: write the destination value first, then drop the
                // source. Both commands are emitted together, and the replica's byte
                // offset makes a broken connection resume at the first unapplied command.
                if *expire_unix_ms == 0 {
                    w.array(3);
                    w.bulk(b"SET");
                    w.bulk(dst);
                    w.bulk(value);
                } else {
                    w.array(5);
                    w.bulk(b"SET");
                    w.bulk(dst);
                    w.bulk(value);
                    w.bulk(b"PXAT");
                    w.bulk(expire_unix_ms.to_string().as_bytes());
                }
                w.array(2);
                w.bulk(b"DEL");
                w.bulk(src);
            }
            Record::Flush => {
                w.array(1);
                w.bulk(b"FLUSHALL");
            }
        }
    }
    out
}

// ── Replica client ────────────────────────────────────────────────────────────────────

struct Conn {
    stream: TcpStream,
    buf: Vec<u8>,
    pos: usize,
}

impl Conn {
    fn new(stream: TcpStream) -> Self {
        Self {
            stream,
            buf: Vec::with_capacity(64 * 1024),
            pos: 0,
        }
    }

    /// Read more bytes; returns `Ok(0)` on EOF and `Err(WouldBlock)` on timeout.
    fn fill(&mut self) -> io::Result<usize> {
        if self.pos > 0 && self.pos == self.buf.len() {
            self.buf.clear();
            self.pos = 0;
        }
        let mut chunk = [0u8; 32 * 1024];
        loop {
            match self.stream.read(&mut chunk) {
                Ok(n) => {
                    self.buf.extend_from_slice(&chunk[..n]);
                    return Ok(n);
                }
                Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
                Err(err) => return Err(err),
            }
        }
    }

    fn available(&self) -> &[u8] {
        &self.buf[self.pos..]
    }

    fn consume(&mut self, n: usize) {
        self.pos += n;
        if self.pos == self.buf.len() {
            self.buf.clear();
            self.pos = 0;
        }
    }

    fn read_line(&mut self) -> io::Result<Option<String>> {
        loop {
            if let Some(idx) = self.available().windows(2).position(|w| w == b"\r\n") {
                let line = String::from_utf8_lossy(&self.available()[..idx]).into_owned();
                self.consume(idx + 2);
                return Ok(Some(line));
            }
            if self.fill()? == 0 {
                return Ok(None);
            }
        }
    }

    fn read_exact_vec(&mut self, len: usize) -> io::Result<Vec<u8>> {
        while self.available().len() < len {
            if self.fill()? == 0 {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "replication stream ended",
                ));
            }
        }
        let out = self.available()[..len].to_vec();
        self.consume(len);
        Ok(out)
    }
}

/// The replica's own view of the link it is following.
struct ReplicaLink {
    /// Replication id of the master, empty before the first handshake.
    replid: String,
    /// Offset applied so far.
    offset: i64,
    /// Delay before the next connection attempt.
    backoff: Duration,
}

/// Tell the master which offset this replica has applied.
fn send_ack(conn: &mut Conn, offset: i64) -> io::Result<()> {
    let applied = offset.max(0).to_string();
    conn.stream.write_all(&encode_command_bytes(&[
        b"REPLCONF",
        b"ACK",
        applied.as_bytes(),
    ]))
}

/// Encode a command as a RESP array.
fn encode_command_bytes(args: &[&[u8]]) -> Vec<u8> {
    let mut out = Vec::with_capacity(32 + args.iter().map(|a| a.len() + 16).sum::<usize>());
    out.extend_from_slice(format!("*{}\r\n", args.len()).as_bytes());
    for arg in args {
        out.extend_from_slice(format!("${}\r\n", arg.len()).as_bytes());
        out.extend_from_slice(arg);
        out.extend_from_slice(b"\r\n");
    }
    out
}

fn replica_loop(
    db: Arc<Db>,
    hub: Arc<Replication>,
    host: String,
    port: u16,
    stop: Arc<AtomicBool>,
) {
    let mut link = ReplicaLink {
        replid: String::new(),
        offset: -1,
        backoff: RECONNECT_MIN_DELAY,
    };
    let mut rng = seed_rng();
    while !stop.load(Ordering::Acquire) {
        hub.stats.reconnects.fetch_add(1, Ordering::Relaxed);
        match connect_and_sync(&db, &hub, &host, port, &mut link, &stop) {
            Ok(()) => {
                // The link was closed because the server is shutting down or the
                // replica was promoted.
                hub.mark_link_down();
                hub.set_link_state(LinkState::None);
                break;
            }
            Err(err) => {
                hub.mark_link_down();
                hub.set_link_state(LinkState::Error);
                hub.set_last_error(&err.to_string());
                if !stop.load(Ordering::Acquire) {
                    eprintln!("chilux: replica link to {host}:{port} failed: {err}");
                }
            }
        }
        if stop.load(Ordering::Acquire) {
            break;
        }
        // Wait before the next attempt, with jitter so that several replicas that
        // lost the same master do not reconnect in lockstep.
        std::thread::sleep(jittered(link.backoff, &mut rng));
        link.backoff = (link.backoff * 2).min(RECONNECT_MAX_DELAY);
    }
    hub.mark_link_down();
}

/// A per-thread seed for the jitter.
fn seed_rng() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0x9E37_79B9_7F4A_7C15, |d| d.as_nanos() as u64)
        ^ (std::process::id() as u64).wrapping_mul(0xBF58_476D_1CE4_E5B9)
}

/// Spread a delay by +/- 20 %.
fn jittered(delay: Duration, rng: &mut u64) -> Duration {
    *rng ^= *rng << 13;
    *rng ^= *rng >> 7;
    *rng ^= *rng << 17;
    let span = 40u32;
    let offset = (*rng % u64::from(span)) as i64 - 20;
    let percent = 100 + offset;
    delay.mul_f32(percent as f32 / 100.0)
}

fn connect_and_sync(
    db: &Arc<Db>,
    hub: &Arc<Replication>,
    host: &str,
    port: u16,
    link: &mut ReplicaLink,
    stop: &Arc<AtomicBool>,
) -> io::Result<()> {
    let addr = format!("{host}:{port}")
        .to_socket_addrs()?
        .next()
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "no address"))?;
    let stream = TcpStream::connect_timeout(&addr, Duration::from_secs(5))?;
    stream.set_nodelay(true)?;
    stream.set_read_timeout(Some(REPLICA_POLL))?;
    stream.set_write_timeout(Some(Duration::from_secs(5)))?;
    let mut conn = Conn::new(stream);
    hub.set_link_state(LinkState::ConnectingSync);

    // Authenticate before the handshake: a master with `requirepass` rejects every
    // command that is not preceded by a successful AUTH.
    if let Some(password) = hub
        .masterauth
        .read()
        .expect("masterauth lock poisoned")
        .clone()
    {
        conn.stream
            .write_all(&encode_command_bytes(&[b"AUTH", b"default", &password]))?;
        let line = conn
            .read_line()?
            .ok_or_else(|| io::Error::new(io::ErrorKind::UnexpectedEof, "master closed"))?;
        if !line.starts_with("+OK") {
            // The reply never contains the password.
            return Err(io::Error::other(format!(
                "master rejected the replica credentials: {line}"
            )));
        }
    }

    // Tell the master which port this replica listens on, so it can be reported in
    // `INFO replication`.
    let listening_port = db.port().to_string();
    conn.stream.write_all(&encode_command_bytes(&[
        b"REPLCONF",
        b"listening-port",
        listening_port.as_bytes(),
    ]))?;
    let _ = conn.read_line()?;

    let request = if link.replid.is_empty() {
        "PSYNC ? -1\r\n".to_owned()
    } else {
        format!("PSYNC {} {}\r\n", link.replid, link.offset.max(0))
    };
    conn.stream.write_all(request.as_bytes())?;

    let line = conn
        .read_line()?
        .ok_or_else(|| io::Error::new(io::ErrorKind::UnexpectedEof, "master closed"))?;
    if let Some(rest) = line.strip_prefix("+FULLRESYNC ") {
        let mut parts = rest.split_whitespace();
        let id = parts.next().unwrap_or_default().to_owned();
        let start: i64 = parts.next().and_then(|s| s.parse().ok()).unwrap_or(0);
        hub.set_link_state(LinkState::FullSync);
        // The sections are staged first: the live data set is only replaced once the
        // whole snapshot has been received and validated.
        let mut staged: Vec<(Vec<u8>, Vec<u8>, u64)> = Vec::new();
        let mut sections = 0u64;
        loop {
            let frame = conn.read_exact_vec(8)?;
            let len = u32::from_le_bytes(frame[..4].try_into().expect("4 bytes")) as usize;
            let want = u32::from_le_bytes(frame[4..].try_into().expect("4 bytes"));
            if len == 0 {
                break;
            }
            if len > crate::persist::MAX_SECTION_LEN {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "full-sync section is too large",
                ));
            }
            let payload = conn.read_exact_vec(len)?;
            if crc32c(&payload) != want {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "full-sync section CRC mismatch",
                ));
            }
            let Some(section) = decode_section_payload(&payload) else {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "malformed full-sync section",
                ));
            };
            sections += 1;
            staged.extend(section.records);
        }
        if sections == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "full sync produced no sections",
            ));
        }
        // Everything arrived and every checksum matched: swap the data set in.
        db.install_records(staged);
        link.replid = id.clone();
        link.offset = start;
        hub.set_master_replid(&id);
        hub.slave_offset
            .store(start.max(0) as u64, Ordering::Relaxed);
        hub.link_up.store(true, Ordering::Relaxed);
        hub.note_io();
    } else if line.starts_with("+CONTINUE") {
        hub.link_up.store(true, Ordering::Relaxed);
    } else {
        return Err(io::Error::other(format!("unexpected PSYNC reply: {line}")));
    }

    // The stream is polled in short intervals so that a promotion can stop the
    // thread quickly.
    conn.stream.set_read_timeout(Some(STREAM_POLL))?;
    hub.set_link_state(LinkState::Online);
    // The link works, so a later failure starts from the shortest delay again.
    link.backoff = RECONNECT_MIN_DELAY;
    hub.link_down_since_ms.store(0, Ordering::Release);
    let timeout = Duration::from_secs(hub.limits().timeout_secs);

    let mut ctx = ConnCtx::new(0, format!("{host}:{port}"), String::new());
    let mut last_ack = std::time::Instant::now();
    loop {
        if stop.load(Ordering::Acquire) {
            return Ok(());
        }
        // An idle link still acknowledges, so the master's lag figure stays fresh.
        if last_ack.elapsed() >= ACK_INTERVAL {
            send_ack(&mut conn, link.offset)?;
            last_ack = std::time::Instant::now();
        }
        // A master that stopped sending data has gone away.
        if !timeout.is_zero() && hub.last_io_seconds_ago() > timeout.as_secs() {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "the master stopped sending data",
            ));
        }
        // Apply every complete command already buffered.
        loop {
            if conn.available().is_empty() {
                break;
            }
            if stop.load(Ordering::Acquire) {
                return Ok(());
            }
            let parsed = {
                let available = conn.available();
                match parse_command(available, 0) {
                    Ok(Some((cmd, used))) => {
                        // `REPLCONF GETACK *` travels in the stream like any other
                        // command and asks for an immediate acknowledgement.
                        let getack = cmd.len() >= 3
                            && cmd.name().eq_ignore_ascii_case(b"replconf")
                            && cmd
                                .get(1)
                                .is_some_and(|arg| arg.eq_ignore_ascii_case(b"getack"));
                        let mut reply = Vec::new();
                        let mut w = Writer::new(&mut reply, RespVersion::V2);
                        let hash = if cmd.len() >= 2 {
                            db.hash(cmd.get(1).expect("len >= 2"))
                        } else {
                            0
                        };
                        // The master's stream is applied through the internal path: it
                        // bypasses the authentication and the read-only gate, but keeps
                        // the ordinary command semantics.
                        dispatch_internal(db, &cmd, &mut w, &mut ctx, hash);
                        if reply.first() == Some(&b'-') {
                            // The command could not be applied, so the data set and the
                            // stream offset no longer agree.
                            Err(io::Error::other(format!(
                                "replicated command failed: {}",
                                String::from_utf8_lossy(&reply[1..]).trim_end()
                            )))
                        } else {
                            Ok(Some((used, getack)))
                        }
                    }
                    Ok(None) => Ok(None),
                    Err(err) => Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!("replication stream parse error: {err}"),
                    )),
                }
            };
            match parsed {
                Ok(Some((used, getack))) => {
                    conn.consume(used);
                    link.offset += used as i64;
                    hub.slave_offset
                        .store(link.offset.max(0) as u64, Ordering::Relaxed);
                    hub.note_io();
                    if getack {
                        send_ack(&mut conn, link.offset)?;
                        last_ack = std::time::Instant::now();
                    }
                }
                Ok(None) => break,
                Err(err) => {
                    // A command that could not be applied means the data set and the
                    // stream offset no longer agree. The link is dropped so the next
                    // attempt starts a full synchronisation instead of skipping bytes.
                    hub.stats.apply_errors.fetch_add(1, Ordering::Relaxed);
                    link.replid = String::new();
                    link.offset = -1;
                    return Err(err);
                }
            }
        }
        match conn.fill() {
            Ok(0) => {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "master closed the connection",
                ));
            }
            Ok(_) => {}
            Err(err)
                if err.kind() == io::ErrorKind::WouldBlock
                    || err.kind() == io::ErrorKind::TimedOut =>
            {
                if stop.load(Ordering::Acquire) {
                    return Ok(());
                }
            }
            Err(err) => return Err(err),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::dispatch::Db;

    /// A sink whose wake handle points at a real event loop.
    fn test_sink() -> Arc<ReplicaSink> {
        let loop_handle = crate::evloop::new().expect("event loop");
        let waker = loop_handle.waker();
        // The event loop is kept alive by the waker's file descriptor.
        std::mem::forget(loop_handle);
        ReplicaSink::new(waker)
    }

    fn test_replication() -> (Arc<Replication>, Arc<Db>) {
        let db = Arc::new(Db::new(0));
        let repl = Arc::new(Replication::new("a".repeat(40)));
        repl.bind_self(&repl);
        repl.bind(&db);
        (repl, db)
    }

    fn set_entry(seq: u64, key: &[u8], value: &[u8]) -> LogEntry {
        LogEntry {
            seg: 0,
            seq,
            record: Record::Set {
                key: key.to_vec(),
                value: value.to_vec(),
                expire_unix_ms: 0,
            },
            ack: None,
        }
    }

    fn drain(sink: &ReplicaSink) -> Vec<u8> {
        let mut out = Vec::new();
        sink.drain_into(&mut out, 1 << 20);
        out
    }

    #[test]
    fn partial_resync_sends_the_header_before_any_published_byte() {
        let (repl, _db) = test_replication();
        repl.publish(&set_entry(0, b"k", b"v"));
        let sink = test_sink();
        let req = PsyncRequest {
            replid: repl.replid(),
            offset: 0,
        };
        repl.serve_psync(req, Arc::clone(&sink), "127.0.0.1:1234", 0)
            .expect("partial resync");

        // A command published after the replica attached must not precede the header.
        repl.publish(&set_entry(1, b"j", b"w"));
        let out = drain(&sink);
        assert!(out.starts_with(b"+CONTINUE\r\n"), "{out:?}");
        let header_end = out
            .windows(2)
            .position(|window| window == b"\r\n")
            .expect("header terminator")
            + 2;
        assert!(
            out[header_end..].starts_with(b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n"),
            "{out:?}"
        );
        // The command published later follows the backlog.
        assert!(out.windows(3).any(|window| window == b"j\r\n"), "{out:?}");
    }

    #[test]
    fn partial_resync_accepts_only_offsets_inside_the_backlog() {
        let (repl, _db) = test_replication();
        let mut limits = repl.limits();
        limits.backlog_size = 32;
        repl.set_limits(limits);
        repl.publish(&set_entry(0, b"k", b"v"));
        repl.publish(&set_entry(1, b"k", b"v"));
        repl.publish(&set_entry(2, b"k", b"v"));
        let end = repl.offset();
        let start = repl.backlog_start();
        assert!(start > 0, "the backlog must have dropped its oldest bytes");

        // An offset before the backlog start cannot be served from it.
        let sink = test_sink();
        repl.serve_psync(
            PsyncRequest {
                replid: repl.replid(),
                offset: (start - 1) as i64,
            },
            Arc::clone(&sink),
            "127.0.0.1:1234",
            0,
        )
        .expect("full resync");
        assert!(
            drain(&sink).starts_with(b"+FULLRESYNC "),
            "an offset before the backlog forces a full sync"
        );

        // An offset past the end of the backlog cannot be served either.
        let sink = test_sink();
        repl.serve_psync(
            PsyncRequest {
                replid: repl.replid(),
                offset: (end + 1) as i64,
            },
            Arc::clone(&sink),
            "127.0.0.1:1234",
            0,
        )
        .expect("full resync");
        assert!(drain(&sink).starts_with(b"+FULLRESYNC "));

        // The end of the backlog is a valid resume point.
        let sink = test_sink();
        repl.serve_psync(
            PsyncRequest {
                replid: repl.replid(),
                offset: end as i64,
            },
            Arc::clone(&sink),
            "127.0.0.1:1234",
            0,
        )
        .expect("partial resync");
        let out = drain(&sink);
        assert!(out.starts_with(b"+CONTINUE\r\n"), "{out:?}");
        assert_eq!(out.len(), "+CONTINUE\r\n".len());
    }

    #[test]
    fn a_closed_replica_is_not_left_attached() {
        let (repl, _db) = test_replication();
        let sink = test_sink();
        sink.close();
        let result = repl.serve_psync(
            PsyncRequest {
                replid: repl.replid(),
                offset: 0,
            },
            Arc::clone(&sink),
            "127.0.0.1:1234",
            0,
        );
        assert!(result.is_err());
        assert_eq!(repl.connected_replicas(), 0);
    }

    #[test]
    fn a_promoted_replica_gets_a_new_replication_id() {
        let (repl, _db) = test_replication();
        let before = repl.replid();
        repl.replicaof_no_one();
        let after = repl.replid();
        assert_ne!(before, after);
        assert_eq!(after.len(), 40);
        assert!(!repl.is_replica());
    }

    #[test]
    fn the_backlog_is_bounded_by_its_configured_size() {
        let (repl, _db) = test_replication();
        let mut limits = repl.limits();
        limits.backlog_size = 32;
        repl.set_limits(limits);
        for i in 0..10u64 {
            repl.publish(&set_entry(i, b"key", b"value"));
        }
        assert!(repl.backlog_len() <= 32);
        assert!(repl.backlog_start() > 0, "old bytes must be dropped");
    }
}
