//! Shared data-plane types and connection metadata.

use super::*;

mod segment;
pub use segment::*;

/// Mutable per-connection state (protocol version, name, and so on).
#[derive(Debug, Clone)]
pub struct ConnCtx {
    /// Connection id, returned by `CLIENT ID`.
    pub id: u64,
    /// Current protocol version.
    pub version: RespVersion,
    /// Name set by `CLIENT SETNAME`.
    pub name: Vec<u8>,
    /// Peer address, used by `CLIENT INFO`.
    pub peer: String,
    /// Local address.
    pub local: String,
    /// Set after `QUIT`: the connection closes once the reply is written.
    pub closing: bool,
    /// Set by `PSYNC`: the event loop takes over the connection after dispatch returns.
    pub psync: Option<PsyncRequest>,
    /// Port announced by `REPLCONF listening-port` before the handshake.
    pub listening_port: u16,
    /// Socket descriptor, reported by `CLIENT INFO`.
    pub fd: i32,
    /// Read-buffer length and capacity at the start of the current batch.
    pub rbuf_len: usize,
    pub rbuf_cap: usize,
    /// Write-buffer length and capacity at the end of the current batch.
    pub wbuf_len: usize,
    pub wbuf_cap: usize,
    /// When the connection was accepted, and when it last did I/O.
    pub created: Instant,
    pub last_active: Instant,
    /// The command this connection ran last, reported by `CLIENT LIST`.
    pub last_cmd: Vec<u8>,
    /// Whether `AUTH` succeeded, and the credential generation it used.
    /// Rotating `requirepass` bumps the generation and invalidates sessions
    /// authenticated with the old password.
    pub authenticated: bool,
    pub auth_generation: u64,
    /// The origin of this connection's writes, used by `WAIT` to learn the
    /// offset its own write reached in the replication stream.
    pub origin: Option<Arc<crate::wait::WriteOrigin>>,
    /// The deferred reply, while the connection waits for a condition.
    pub blocked: Option<Arc<crate::wait::WaitEntry>>,
}

impl ConnCtx {
    /// A new connection, defaulting to RESP2.
    pub fn new(id: u64, peer: String, local: String) -> Self {
        Self {
            id,
            version: RespVersion::V2,
            name: Vec::new(),
            peer,
            local,
            closing: false,
            psync: None,
            listening_port: 0,
            fd: -1,
            rbuf_len: 0,
            rbuf_cap: 0,
            wbuf_len: 0,
            wbuf_cap: 0,
            created: Instant::now(),
            last_active: Instant::now(),
            authenticated: false,
            auth_generation: 0,
            last_cmd: Vec::new(),
            origin: None,
            blocked: None,
        }
    }
}

/// Conservative per-timer overhead reserved with the entry: one wheel node
/// plus the key copy. The wheel's sync releases any overestimate.
/// One shard's live records for a snapshot or full synchronisation:
/// `(key, value, absolute Unix expiry)`.
pub type ShardRecords = Vec<(Vec<u8>, Vec<u8>, u64)>;

/// One staged record: `(key, value, absolute Unix expiry)`, where an expiry of
/// `0` means the key does not expire.
pub type StagedRecord = (Vec<u8>, Vec<u8>, u64);

/// Memory breakdown for `INFO memory` (bytes).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct MemoryBreakdown {
    /// Entry storage itself (header + key + value).
    pub entries: usize,
    /// Slot array.
    pub slots: usize,
    /// Timing-wheel nodes and buckets.
    pub wheel: usize,
}

impl MemoryBreakdown {
    /// Total.
    pub const fn total(&self) -> usize {
        self.entries + self.slots + self.wheel
    }
}

/// Data plane: a hash table sharded by key hash plus one shared coarse clock.
///
/// The segment count is fixed at construction, and a key always lands in the same
/// segment. In shared mode (`--threads N > 1`) all threads share one `Db` (wrapped
/// in an `Arc`); a command runs on the thread where its connection arrives and
/// locks only the segment it hits — there is a single copy of the data and no
/// cross-core messages. The single-threaded path uses one segment, where an
/// uncontended lock costs just two atomic instructions.
/// Password and credential generation, updated together.
pub(super) struct AuthState {
    pub(super) password: Option<Vec<u8>>,
    pub(super) generation: u64,
}

pub struct Db {
    pub(super) segs: Box<[SegLock<Segment>]>,
    pub(super) hasher: ahash::RandomState,
    pub(super) epoch: std::time::Instant,
    pub(super) now_ms: AtomicU64,
    pub(super) expires: Arc<AtomicUsize>,
    /// Earliest armed expiry (milliseconds), shared with the segments.
    pub(super) next_expire: Arc<AtomicU64>,
    pub(super) budget: MemoryBudget,
    pub(super) policy: AtomicU8,
    pub(super) maxclients: AtomicUsize,
    pub(super) timeout_secs: AtomicU64,
    pub(super) client_output_buffer_limit: AtomicUsize,
    pub(super) bind: std::sync::Mutex<String>,
    pub(super) proto_max_bulk_len: AtomicUsize,
    pub(super) auth: std::sync::Mutex<AuthState>,
    pub(super) requirepass_set: AtomicBool,
    pub(super) debug_command: AtomicBool,
    pub(super) error_replies: AtomicU64,
    pub(super) active_expire: AtomicBool,
    pub(super) active_scan_at: AtomicU64,
    pub(super) rand: AtomicU64,
    pub(super) expired_keys: AtomicU64,
    pub(super) evicted_keys: AtomicU64,
    pub(super) keyspace_hits: AtomicU64,
    pub(super) keyspace_misses: AtomicU64,
    pub(super) total_commands: AtomicU64,
    pub(super) total_connections: AtomicU64,
    pub(super) rejected_connections: AtomicU64,
    pub(super) connected_clients: AtomicUsize,
    pub(super) port: AtomicU16,
    pub(super) threads: AtomicUsize,
    pub(super) slowlog: Slowlog,
    pub(super) backend: AtomicU8,
    pub(super) net_input_bytes: AtomicU64,
    pub(super) net_output_bytes: AtomicU64,
    pub(super) reads_processed: AtomicU64,
    pub(super) writes_processed: AtomicU64,
    /// Scratch space for `instantaneous_*` rates. Only touched on INFO and
    /// metrics scrapes, so a mutex is cheaper than atomics that every worker
    /// would otherwise share without synchronization.
    pub(super) rates: std::sync::Mutex<RateSample>,
    pub(super) run_id: String,
    pub(super) persistence: OnceLock<Arc<Persistence>>,
    pub(super) logging: AtomicBool,
    /// Reject writes while this server follows a master.
    pub(super) replica_read_only: AtomicBool,
    /// Number of good replicas a master needs before it accepts a write; `0`
    /// disables the gate.
    pub(super) min_replicas_to_write: AtomicUsize,
    /// How long ago a replica may have acknowledged and still count as good.
    pub(super) min_replicas_max_lag: AtomicU64,
    /// The configuration the server was started with, used by `CONFIG REWRITE`.
    pub(super) startup_config: std::sync::Mutex<Option<crate::config::Config>>,
    /// The registry of open client connections.
    pub(super) clients: Arc<crate::clients::ClientRegistry>,
    /// The clients that wait for a deferred reply.
    pub(super) waits: Arc<crate::wait::WaitRegistry>,
}

/// Previous scrape used to derive `instantaneous_*` values.
#[derive(Debug, Clone, Copy, Default)]
pub(super) struct RateSample {
    pub(super) ms: u64,
    pub(super) commands: u64,
    pub(super) net_input: u64,
    pub(super) net_output: u64,
    pub(super) ops: u64,
    pub(super) in_kbps: f64,
    pub(super) out_kbps: f64,
}

/// A read value: holds the read lock of its segment, so no writer can free the
/// buffer while it is alive.
///
/// Valid only within the statement that calls `get` — writing the same key while
/// holding it deadlocks the same thread in a spin.
pub struct ValueRef<'a> {
    pub(super) _guard: ReadGuard<'a, Segment>,
    pub(super) ptr: *const u8,
    pub(super) len: usize,
}

impl ValueRef<'_> {
    /// Byte slice of the value.
    #[inline]
    pub fn value(&self) -> &[u8] {
        // SAFETY: `_guard` holds the read lock, so the entry buffer is not freed or
        // moved while `self` is alive; the returned slice is tied to `&self` and
        // cannot outlive the guard.
        unsafe { core::slice::from_raw_parts(self.ptr, self.len) }
    }

    /// Value length.
    #[inline]
    pub fn len(&self) -> usize {
        self.len
    }

    /// Whether the value is empty.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }
}

#[derive(Debug, Clone, Copy, Default)]
pub(super) struct LocalCounters {
    pub(super) hits: u64,
    pub(super) misses: u64,
}

thread_local! {
    static LOCAL_STATS: Cell<LocalCounters> = const { Cell::new(LocalCounters { hits: 0, misses: 0 }) };
}

/// Take and clear this thread's hit/miss counters.
pub(super) fn take_local_stats() -> LocalCounters {
    LOCAL_STATS.with(|c| {
        let v = c.get();
        c.set(LocalCounters::default());
        v
    })
}

/// Clear this thread's hit/miss counters (`CONFIG RESETSTAT`).
pub(super) fn reset_local_stats() {
    LOCAL_STATS.with(|c| c.set(LocalCounters::default()));
}

pub(super) fn record_hit() {
    LOCAL_STATS.with(|c| {
        let mut v = c.get();
        v.hits += 1;
        c.set(v);
    });
}

pub(super) fn record_miss() {
    LOCAL_STATS.with(|c| {
        let mut v = c.get();
        v.misses += 1;
        c.set(v);
    });
}

pub(super) fn make_run_id(hasher: &ahash::RandomState) -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos());
    let a = hasher.hash_one((nanos, std::process::id()));
    let b = hasher.hash_one((a, nanos >> 64));
    let c = hasher.hash_one((b, 0x9E37_79B9_7F4A_7C15u64)) as u32;
    format!("{a:016x}{b:016x}{c:08x}")
}

pub(super) fn default_backend_id() -> u8 {
    if cfg!(target_os = "linux") {
        2
    } else if cfg!(target_os = "macos") {
        1
    } else {
        0
    }
}
