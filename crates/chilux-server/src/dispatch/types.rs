//! Shared data-plane types and connection metadata.

use super::*;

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
        }
    }
}

/// Conservative per-timer overhead reserved with the entry: one wheel node
/// plus the key copy. The wheel's sync releases any overestimate.
const TIMER_OVERHEAD_BYTES: usize = 64;

/// Timer stored in the timing wheel: on expiry, the entry is looked up by hash + key.
///
/// The key holds its own copy rather than pointing into the entry — an overwrite
/// cancels the timer first, but the copy means a missed cancel only costs one extra
/// lookup instead of becoming a dangling pointer.
pub(super) struct Timer {
    hash: u64,
    key: Box<[u8]>,
}

/// One segment: a hash table plus that segment's timing wheel.
pub(super) struct Segment {
    pub(super) table: Table,
    pub(super) wheel: Wheel<Timer>,
    /// TTL count shared by the whole database; the event loop uses it to decide whether short-timeout polling is needed.
    pub(super) expires: Arc<AtomicUsize>,
    /// Index inside `Db::segs`, stamped on journal records.
    pub(super) index: u32,
    /// Next sequence number for the journal.
    pub(super) next_seq: u64,
    /// Journal sink; `None` until persistence is enabled.
    pub(super) log: Option<LogHandle>,
    /// Earliest known expiry, shared by every segment so the event loop can set
    /// its timeout from the next real deadline instead of polling.
    pub(super) next_expire: Arc<AtomicU64>,
    /// Memory budget shared with every other segment.
    pub(super) budget: MemoryBudget,
    /// Bytes of timing-wheel storage (nodes, buckets, pending queue) plus the
    /// timer key copies, as last accounted to the budget.
    pub(super) wheel_accounted: usize,
    /// Sum of the timer key copies currently held by the wheel.
    pub(super) timer_bytes: usize,
}

impl Segment {
    pub(super) fn new(
        hasher: ahash::RandomState,
        budget: MemoryBudget,
        expires: Arc<AtomicUsize>,
        next_expire: Arc<AtomicU64>,
        index: u32,
    ) -> Self {
        let wheel = Wheel::new(0);
        let wheel_accounted = wheel.memory_used();
        budget.add_overhead(wheel_accounted);
        Self {
            table: Table::with_budget(hasher, budget.clone()),
            wheel,
            expires,
            next_expire,
            budget,
            wheel_accounted,
            timer_bytes: 0,
            index,
            next_seq: 0,
            log: None,
        }
    }

    /// Reconcile the budget's overhead counter with the wheel's actual storage
    /// after a mutation. Capacity is retained after a removal, so the delta is
    /// usually zero; key copies are released as soon as they are dropped.
    pub(super) fn sync_wheel_memory(&mut self) {
        let now = self.wheel.memory_used() + self.timer_bytes;
        if now >= self.wheel_accounted {
            self.budget.add_overhead(now - self.wheel_accounted);
        } else {
            self.budget.release_overhead(self.wheel_accounted - now);
        }
        self.wheel_accounted = now;
    }

    /// Append an absolute effect to the journal while the segment lock is held.
    ///
    /// Returns the acknowledgement receiver under `appendfsync always`; the caller waits
    /// after releasing the lock.
    pub(super) fn log(&mut self, record: Record) -> Option<Receiver<Ack>> {
        let handle = self.log.as_ref()?;
        let seq = self.next_seq;
        self.next_seq += 1;
        let (ack, rx) = if handle.durable {
            let (tx, rx) = crossbeam_channel::bounded(1);
            (Some(tx), Some(rx))
        } else {
            (None, None)
        };
        let msg = LogMsg::Entry(LogEntry {
            seg: self.index,
            seq,
            record,
            ack,
        });
        if handle.tx.send(msg).is_err() {
            return None;
        }
        rx
    }

    /// Append an absolute effect to the journal with a caller-supplied
    /// acknowledgement channel.
    ///
    /// A bulk operation shares one channel across many records, so the cost of
    /// a full synchronisation does not grow with the number of keys.
    pub(super) fn log_shared(&mut self, record: Record, ack: Option<Sender<Ack>>) {
        let Some(handle) = self.log.as_ref() else {
            return;
        };
        let seq = self.next_seq;
        self.next_seq += 1;
        let msg = LogMsg::Entry(LogEntry {
            seg: self.index,
            seq,
            record,
            ack,
        });
        let _ = handle.tx.send(msg);
    }

    /// Cancel a timer node and release its key copy from the accounting.
    pub(super) fn cancel_timer(&mut self, idx: u32) {
        if let Some(timer) = self.wheel.cancel(idx) {
            self.expires.fetch_sub(1, Ordering::Relaxed);
            self.timer_bytes = self.timer_bytes.saturating_sub(timer.key.len());
            self.sync_wheel_memory();
        }
    }

    /// Attach a timing-wheel node whose bytes were reserved by the caller.
    fn arm_prepaid(&mut self, hash: u64, key: &[u8], expire_ms: u64, prepaid: usize) {
        // These bytes are already in the budget; mark them accounted so the
        // wheel sync only settles the difference.
        self.wheel_accounted = self.wheel_accounted.saturating_add(prepaid);
        self.arm(hash, key, expire_ms);
    }

    /// Attach a timing-wheel node to the current entry.
    pub(super) fn arm(&mut self, hash: u64, key: &[u8], expire_ms: u64) {
        let idx = self.wheel.insert(
            expire_ms,
            Timer {
                hash,
                key: key.to_vec().into_boxed_slice(),
            },
        );
        self.table.set_entry_timer(hash, key, Some(idx));
        self.expires.fetch_add(1, Ordering::Relaxed);
        self.timer_bytes += key.len();
        self.sync_wheel_memory();
        self.next_expire.fetch_min(expire_ms, Ordering::Relaxed);
    }

    /// Cancel the timer attached to an entry. The entry still belongs to the caller.
    pub(super) fn disarm(&mut self, entry: &Entry) {
        if let Some(idx) = entry.timer() {
            self.cancel_timer(idx);
        }
    }

    /// Change the expiry of an existing key and update the timing wheel (`0` = never expires).
    pub(super) fn set_expire(&mut self, hash: u64, key: &[u8], expire_ms: u64) -> bool {
        let Some(timer) = self.table.get(hash, key).map(|e| e.timer()) else {
            return false;
        };
        let prepaid = if expire_ms != 0 {
            key.len().saturating_add(TIMER_OVERHEAD_BYTES)
        } else {
            0
        };
        if prepaid > 0 && !self.budget.try_reserve_with_overhead(0, prepaid) {
            // Keep the old TTL rather than exceeding maxmemory.
            return false;
        }
        if let Some(idx) = timer {
            self.cancel_timer(idx);
        }
        self.table.set_entry_timer(hash, key, None);
        if !self.table.set_expire(hash, key, expire_ms) {
            if prepaid > 0 {
                self.budget.release_overhead(prepaid);
            }
            return false;
        }
        if expire_ms != 0 {
            self.arm_prepaid(hash, key, expire_ms, prepaid);
        }
        true
    }

    /// Take and remove a key, cancelling its timer as well.
    pub(super) fn take_entry(&mut self, hash: u64, key: &[u8]) -> Option<Entry> {
        let timer = self.table.get(hash, key)?.timer();
        if let Some(idx) = timer {
            self.cancel_timer(idx);
        }
        self.table.remove(hash, key)
    }

    /// Insert an entry; evict according to policy when over budget, and return OOM past the limit.
    ///
    /// Returns the overwritten old entry and the number of evictions. The old entry's timer has already been cancelled.
    pub(super) fn insert_entry(
        &mut self,
        mut entry: Entry,
        key: &[u8],
        expire_ms: u64,
        policy: EvictionPolicy,
        now_secs: u64,
    ) -> Result<(Option<Entry>, usize), OutOfMemory> {
        let hash = entry.header().hash;
        let prepaid = if expire_ms != 0 {
            key.len().saturating_add(TIMER_OVERHEAD_BYTES)
        } else {
            0
        };
        let mut evicted = 0;
        loop {
            match self.table.insert_with_overhead(entry, prepaid) {
                Ok(old) => {
                    if let Some(old) = &old {
                        self.disarm(old);
                    }
                    if expire_ms != 0 {
                        self.arm_prepaid(hash, key, expire_ms, prepaid);
                    }
                    return Ok((old, evicted));
                }
                Err(back) => {
                    entry = back;
                    if policy == EvictionPolicy::NoEviction || evicted >= MAX_EVICTIONS {
                        return Err(OutOfMemory);
                    }
                    // A volatile policy with no TTL keys anywhere cannot evict:
                    // fail now instead of scanning the segment on every write.
                    if policy.is_volatile() && self.expires.load(Ordering::Relaxed) == 0 {
                        return Err(OutOfMemory);
                    }
                    let Some(victim) = self.table.evict(policy, now_secs, EVICTION_SAMPLES) else {
                        return Err(OutOfMemory);
                    };
                    let victim_key = victim.key().to_vec();
                    self.disarm(&victim);
                    drop(victim);
                    self.log(Record::Del { key: victim_key });
                    evicted += 1;
                }
            }
        }
    }

    /// Insert an entry past `maxmemory`, accounting it without an admission
    /// check. Used by full-sync loading, matching Redis's over-limit replay.
    pub(super) fn insert_force(
        &mut self,
        entry: Entry,
        key: &[u8],
        expire_ms: u64,
    ) -> Option<Entry> {
        let hash = entry.header().hash;
        let new_size = entry.total_len();
        let old_size = self.table.get(hash, key).map_or(0, |old| old.total_len());
        let growth = if self.table.get(hash, key).is_some() {
            0
        } else {
            self.table.slot_growth_for_insert()
        };
        let timer = if expire_ms != 0 {
            key.len().saturating_add(TIMER_OVERHEAD_BYTES)
        } else {
            0
        };
        if old_size > 0 {
            self.budget.release(old_size);
        }
        self.budget
            .reserve_unchecked(new_size, growth.saturating_add(timer));
        let old = self.table.insert_prepaid(entry);
        if let Some(old) = &old {
            self.disarm(old);
        }
        if expire_ms != 0 {
            self.arm_prepaid(hash, key, expire_ms, timer);
        }
        old
    }

    /// Change the expiry past `maxmemory` (replay/full-sync path).
    pub(super) fn set_expire_force(&mut self, hash: u64, key: &[u8], expire_ms: u64) -> bool {
        let Some(timer) = self.table.get(hash, key).map(|entry| entry.timer()) else {
            return false;
        };
        if let Some(idx) = timer {
            self.cancel_timer(idx);
        }
        self.table.set_entry_timer(hash, key, None);
        if !self.table.set_expire(hash, key, expire_ms) {
            return false;
        }
        if expire_ms != 0 {
            let timer = key.len().saturating_add(TIMER_OVERHEAD_BYTES);
            self.budget.reserve_unchecked(0, timer);
            self.arm_prepaid(hash, key, expire_ms, timer);
        }
        true
    }

    /// Insert an entry whose budget cost (including slot and timer growth) was
    /// reserved by the caller.
    pub(super) fn insert_prepaid(
        &mut self,
        entry: Entry,
        key: &[u8],
        expire_ms: u64,
    ) -> Option<Entry> {
        let hash = entry.header().hash;
        let old = self.table.insert_prepaid(entry);
        if let Some(old) = &old {
            self.disarm(old);
        }
        if expire_ms != 0 {
            self.arm(hash, key, expire_ms);
        }
        old
    }

    /// Advance the timing wheel and remove expired entries, examining at most `budget` nodes.
    pub(super) fn expire_due(&mut self, now_ms: u64, budget: usize) -> usize {
        self.wheel.advance(now_ms);
        let mut removed = 0;
        let mut examined = 0;
        let mut freed_key_bytes = 0usize;
        while examined < budget {
            let Some((_, timer)) = self.wheel.pop_expired() else {
                break;
            };
            examined += 1;
            self.expires.fetch_sub(1, Ordering::Relaxed);
            freed_key_bytes += timer.key.len();
            let expired = self
                .table
                .get(timer.hash, &timer.key)
                .is_some_and(|e| e.is_expired(now_ms));
            if expired {
                self.table.remove(timer.hash, &timer.key);
                removed += 1;
            }
        }
        if freed_key_bytes > 0 {
            self.timer_bytes = self.timer_bytes.saturating_sub(freed_key_bytes);
            self.sync_wheel_memory();
        }
        removed
    }

    /// Clear the table and the timing wheel.
    pub(super) fn clear(&mut self) {
        self.table.clear();
        let n = self.wheel.len();
        self.wheel.clear();
        self.timer_bytes = 0;
        self.sync_wheel_memory();
        if n > 0 {
            self.expires.fetch_sub(n, Ordering::Relaxed);
        }
    }
}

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
    /// The configuration the server was started with, used by `CONFIG REWRITE`.
    pub(super) startup_config: std::sync::Mutex<Option<crate::config::Config>>,
    /// The registry of open client connections.
    pub(super) clients: Arc<crate::clients::ClientRegistry>,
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
