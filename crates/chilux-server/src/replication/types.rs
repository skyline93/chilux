//! The types of the replication hub: limits, requests, link state, the replica
//! mailbox and the hub itself.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, OnceLock, RwLock, Weak};
use std::thread::JoinHandle;
use std::time::Duration;

use crate::dispatch::Db;
use crate::evloop::Waker;

/// Default backlog capacity in bytes (`--repl-backlog-size`).
pub const DEFAULT_BACKLOG_SIZE: usize = 16 * 1024 * 1024;
/// Per-replica mailbox cap. A replica that cannot drain this much is disconnected rather
/// than exhausting server memory.
pub(super) const REPLICA_QUEUE_LIMIT: usize = 64 * 1024 * 1024;
/// Amount moved from a mailbox into the connection write buffer per loop turn.
pub const DRAIN_CHUNK: usize = 256 * 1024;
/// How long the replica client blocks on a read before checking the stop flag.
pub(super) const REPLICA_POLL: Duration = Duration::from_secs(1);
/// How long the replica client waits for stream data before checking the stop flag.
///
/// Short enough that a promotion can join the thread without waiting for a
/// slow peer.
pub(super) const STREAM_POLL: Duration = Duration::from_millis(200);
/// Shortest delay before a reconnect attempt.
pub(super) const RECONNECT_MIN_DELAY: Duration = Duration::from_millis(100);
/// Longest delay before a reconnect attempt.
pub(super) const RECONNECT_MAX_DELAY: Duration = Duration::from_secs(5);
/// How often a replica acknowledges its applied offset without being asked.
pub(super) const ACK_INTERVAL: Duration = Duration::from_secs(1);
/// Records copied per full-sync section.
pub(super) const FULL_SYNC_CHUNK: usize = 512;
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

pub(super) struct Backlog {
    pub(super) start: u64,
    pub(super) buf: VecDeque<u8>,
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

pub(super) struct Replica {
    pub(super) id: u64,
    pub(super) sink: Arc<ReplicaSink>,
    pub(super) synced: bool,
    /// Bytes buffered for a replica that has not finished its initial sync.
    pub(super) pending: Vec<(u32, u64, Vec<u8>)>,
    pub(super) pending_bytes: usize,
    /// Peer address.
    pub(super) addr: String,
    /// Port the replica listens on.
    pub(super) port: u16,
    /// Offset the replica last acknowledged.
    pub(super) ack_offset: u64,
    /// Unix milliseconds of the last acknowledgement.
    pub(super) last_ack_ms: u64,
}

pub(super) struct MasterState {
    pub(super) host: String,
    pub(super) port: u16,
    pub(super) stop: Arc<AtomicBool>,
    pub(super) join: Option<JoinHandle<()>>,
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
    pub(super) replid: RwLock<String>,
    pub(super) role: AtomicU8,
    pub(super) offset: AtomicU64,
    pub(super) backlog: Mutex<Backlog>,
    pub(super) replicas: Mutex<Vec<Replica>>,
    pub(super) next_replica_id: AtomicU64,
    pub(super) master: Mutex<Option<MasterState>>,
    pub(super) link_up: AtomicBool,
    pub(super) link_state: AtomicU8,
    pub(super) slave_offset: AtomicU64,
    pub(super) db: OnceLock<Weak<Db>>,
    pub(super) self_ref: OnceLock<Weak<Replication>>,
    pub(super) limits: RwLock<ReplicationLimits>,
    /// Password used to authenticate against the master.
    pub(super) masterauth: RwLock<Option<Vec<u8>>>,
    /// Replication id of the master this server follows.
    pub(super) master_replid: RwLock<String>,
    /// Milliseconds since the process started at the last byte received from the master.
    pub(super) last_io_ms: AtomicU64,
    /// Unix milliseconds at which the link to the master went down.
    pub(super) link_down_since_ms: AtomicU64,
    /// Number of full synchronisations running at the same time.
    pub(super) active_fullsync: AtomicUsize,
    /// Message of the last replication failure; empty when healthy.
    pub(super) last_error: Mutex<String>,
    /// Counters.
    pub stats: ReplicationStats,
}

/// Encode a command as a RESP array.
pub(super) fn encode_command_bytes(args: &[&[u8]]) -> Vec<u8> {
    let mut out = Vec::with_capacity(32 + args.iter().map(|a| a.len() + 16).sum::<usize>());
    out.extend_from_slice(format!("*{}\r\n", args.len()).as_bytes());
    for arg in args {
        out.extend_from_slice(format!("${}\r\n", arg.len()).as_bytes());
        out.extend_from_slice(arg);
        out.extend_from_slice(b"\r\n");
    }
    out
}
