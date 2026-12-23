//! Command dispatch and the in-memory data plane.
//!
//! `Db` is sharded shared storage: a key always lands in the same segment, and a
//! command only locks the segment it hits. The single-threaded path has just one
//! segment (uncontended lock); in shared mode all threads share one `Db`.
//!
//! Error text matches Redis byte for byte — client libraries and operational
//! scripts match on these strings.

use core::time::Duration;
use std::cell::Cell;
use std::sync::Arc;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU16, AtomicU64, AtomicUsize, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use chilux_proto::{Command, RespVersion, Writer};
use chilux_store::{Entry, EvictionPolicy, OutOfMemory, ReadGuard, SegLock, Table};
use chilux_time::Wheel;
use crossbeam_channel::Receiver;

use crate::persist::{
    LogEntry, LogHandle, LogMsg, Persistence, Record, expire_to_unix, expire_to_unix_at, wait_ack,
};
use crate::replication::{PsyncRequest, Replication};
use crate::slowlog::Slowlog;

/// Error reply when memory is over the limit under `noeviction`.
pub const OOM_REPLY: &[u8] = b"OOM command not allowed when used memory > 'maxmemory'.";

/// Maximum number of keys one write command tries to evict before returning OOM (same as Redis).
const MAX_EVICTIONS: usize = 64;

/// Number of candidates sampled per eviction round.
const EVICTION_SAMPLES: usize = 8;

/// Active-expire budget per minute (per segment). Redis defaults to hz=10; here a round runs every 100 ms.
const ACTIVE_EXPIRE_BUDGET: usize = 200;

/// Minimum interval between active-expire scans (milliseconds).
const ACTIVE_EXPIRE_INTERVAL_MS: u64 = 100;

/// Slots copied per lock acquisition while a snapshot iterates a shard.
const SNAPSHOT_BATCH_SLOTS: usize = 64;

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
        }
    }
}

/// Timer stored in the timing wheel: on expiry, the entry is looked up by hash + key.
///
/// The key holds its own copy rather than pointing into the entry — an overwrite
/// cancels the timer first, but the copy means a missed cancel only costs one extra
/// lookup instead of becoming a dangling pointer.
struct Timer {
    hash: u64,
    key: Box<[u8]>,
}

/// One segment: a hash table plus that segment's timing wheel.
struct Segment {
    table: Table,
    wheel: Wheel<Timer>,
    /// TTL count shared by the whole database; the event loop uses it to decide whether short-timeout polling is needed.
    expires: Arc<AtomicUsize>,
    /// Index inside `Db::segs`, stamped on journal records.
    index: u32,
    /// Next sequence number for the journal.
    next_seq: u64,
    /// Journal sink; `None` until persistence is enabled.
    log: Option<LogHandle>,
}

impl Segment {
    fn new(
        limit: usize,
        hasher: ahash::RandomState,
        expires: Arc<AtomicUsize>,
        index: u32,
    ) -> Self {
        Self {
            table: Table::with_hasher(limit, hasher),
            wheel: Wheel::new(0),
            expires,
            index,
            next_seq: 0,
            log: None,
        }
    }

    /// Append an absolute effect to the journal while the segment lock is held.
    ///
    /// Returns the acknowledgement receiver under `appendfsync always`; the caller waits
    /// after releasing the lock.
    fn log(&mut self, record: Record) -> Option<Receiver<()>> {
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

    /// Attach a timing-wheel node to the current entry.
    fn arm(&mut self, hash: u64, key: &[u8], expire_ms: u64) {
        let idx = self.wheel.insert(
            expire_ms,
            Timer {
                hash,
                key: key.to_vec().into_boxed_slice(),
            },
        );
        self.table.set_entry_timer(hash, key, Some(idx));
        self.expires.fetch_add(1, Ordering::Relaxed);
    }

    /// Cancel the timer attached to an entry. The entry still belongs to the caller.
    fn disarm(&mut self, entry: &Entry) {
        let Some(idx) = entry.timer() else {
            return;
        };
        if self.wheel.cancel(idx).is_some() {
            self.expires.fetch_sub(1, Ordering::Relaxed);
        }
    }

    /// Change the expiry of an existing key and update the timing wheel (`0` = never expires).
    fn set_expire(&mut self, hash: u64, key: &[u8], expire_ms: u64) -> bool {
        let Some(timer) = self.table.get(hash, key).map(|e| e.timer()) else {
            return false;
        };
        if let Some(idx) = timer {
            if self.wheel.cancel(idx).is_some() {
                self.expires.fetch_sub(1, Ordering::Relaxed);
            }
        }
        self.table.set_entry_timer(hash, key, None);
        if !self.table.set_expire(hash, key, expire_ms) {
            return false;
        }
        if expire_ms != 0 {
            self.arm(hash, key, expire_ms);
        }
        true
    }

    /// Take and remove a key, cancelling its timer as well.
    fn take_entry(&mut self, hash: u64, key: &[u8]) -> Option<Entry> {
        let timer = self.table.get(hash, key)?.timer();
        if let Some(idx) = timer {
            if self.wheel.cancel(idx).is_some() {
                self.expires.fetch_sub(1, Ordering::Relaxed);
            }
        }
        self.table.remove(hash, key)
    }

    /// Insert an entry; evict according to policy when over budget, and return OOM past the limit.
    ///
    /// Returns the overwritten old entry and the number of evictions. The old entry's timer has already been cancelled.
    fn insert_entry(
        &mut self,
        mut entry: Entry,
        key: &[u8],
        expire_ms: u64,
        policy: EvictionPolicy,
        now_secs: u64,
    ) -> Result<(Option<Entry>, usize), OutOfMemory> {
        let hash = entry.header().hash;
        let mut evicted = 0;
        loop {
            match self.table.insert(entry) {
                Ok(old) => {
                    if let Some(old) = &old {
                        self.disarm(old);
                    }
                    if expire_ms != 0 {
                        self.arm(hash, key, expire_ms);
                    }
                    return Ok((old, evicted));
                }
                Err(back) => {
                    entry = back;
                    if policy == EvictionPolicy::NoEviction || evicted >= MAX_EVICTIONS {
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

    /// Advance the timing wheel and remove expired entries, examining at most `budget` nodes.
    fn expire_due(&mut self, now_ms: u64, budget: usize) -> usize {
        self.wheel.advance(now_ms);
        let mut removed = 0;
        let mut examined = 0;
        while examined < budget {
            let Some((_, timer)) = self.wheel.pop_expired() else {
                break;
            };
            examined += 1;
            self.expires.fetch_sub(1, Ordering::Relaxed);
            let expired = self
                .table
                .get(timer.hash, &timer.key)
                .is_some_and(|e| e.is_expired(now_ms));
            if expired {
                self.table.remove(timer.hash, &timer.key);
                removed += 1;
            }
        }
        removed
    }

    /// Clear the table and the timing wheel.
    fn clear(&mut self) {
        self.table.clear();
        let n = self.wheel.len();
        self.wheel.clear();
        if n > 0 {
            self.expires.fetch_sub(n, Ordering::Relaxed);
        }
    }
}

/// One shard's live records for a snapshot or full synchronisation:
/// `(key, value, absolute Unix expiry)`.
pub type ShardRecords = Vec<(Vec<u8>, Vec<u8>, u64)>;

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
pub struct Db {
    segs: Box<[SegLock<Segment>]>,
    hasher: ahash::RandomState,
    epoch: std::time::Instant,
    now_ms: AtomicU64,
    expires: Arc<AtomicUsize>,
    policy: AtomicU8,
    memory_limit: AtomicUsize,
    active_expire: AtomicBool,
    active_scan_at: AtomicU64,
    rand: AtomicU64,
    expired_keys: AtomicU64,
    evicted_keys: AtomicU64,
    keyspace_hits: AtomicU64,
    keyspace_misses: AtomicU64,
    total_commands: AtomicU64,
    total_connections: AtomicU64,
    connected_clients: AtomicUsize,
    port: AtomicU16,
    threads: AtomicUsize,
    slowlog: Slowlog,
    backend: AtomicU8,
    net_input_bytes: AtomicU64,
    net_output_bytes: AtomicU64,
    reads_processed: AtomicU64,
    writes_processed: AtomicU64,
    peak_memory: AtomicUsize,
    sample_commands: AtomicU64,
    sample_ms: AtomicU64,
    instant_ops: AtomicU64,
    run_id: String,
    persistence: OnceLock<Arc<Persistence>>,
    logging: AtomicBool,
}

/// A read value: holds the read lock of its segment, so no writer can free the
/// buffer while it is alive.
///
/// Valid only within the statement that calls `get` — writing the same key while
/// holding it deadlocks the same thread in a spin.
pub struct ValueRef<'a> {
    _guard: ReadGuard<'a, Segment>,
    ptr: *const u8,
    len: usize,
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
struct LocalCounters {
    hits: u64,
    misses: u64,
}

thread_local! {
    static LOCAL_STATS: Cell<LocalCounters> = const { Cell::new(LocalCounters { hits: 0, misses: 0 }) };
}

fn record_hit() {
    LOCAL_STATS.with(|c| {
        let mut v = c.get();
        v.hits += 1;
        c.set(v);
    });
}

fn record_miss() {
    LOCAL_STATS.with(|c| {
        let mut v = c.get();
        v.misses += 1;
        c.set(v);
    });
}

impl Db {
    /// `limit == 0` means no memory limit.
    pub fn new(limit: usize) -> Self {
        Self::with_hasher(limit, ahash::RandomState::new())
    }

    /// Single-segment database (used by the single-threaded path and by each shard in sharded mode).
    pub fn with_hasher(limit: usize, hasher: ahash::RandomState) -> Self {
        Self::sharded_with(limit, 1, hasher)
    }

    /// Multi-segment shared database; `limit` is split evenly across segments (`0` = unlimited).
    pub fn sharded(limit: usize, nsegs: usize) -> Self {
        Self::sharded_with(limit, nsegs, ahash::RandomState::new())
    }

    /// Multi-segment shared database using the given hasher seed.
    pub fn sharded_with(limit: usize, nsegs: usize, hasher: ahash::RandomState) -> Self {
        let n = nsegs.max(1);
        let per = Self::per_segment_limit(limit, n);
        let expires = Arc::new(AtomicUsize::new(0));
        let run_id = make_run_id(&hasher);
        let segs = (0..n)
            .map(|i| {
                SegLock::new(Segment::new(
                    per,
                    hasher.clone(),
                    Arc::clone(&expires),
                    i as u32,
                ))
            })
            .collect::<Vec<_>>()
            .into_boxed_slice();
        Self {
            segs,
            hasher,
            epoch: std::time::Instant::now(),
            now_ms: AtomicU64::new(0),
            expires,
            policy: AtomicU8::new(EvictionPolicy::NoEviction.as_u8()),
            memory_limit: AtomicUsize::new(limit),
            active_expire: AtomicBool::new(true),
            active_scan_at: AtomicU64::new(0),
            rand: AtomicU64::new(0x9E37_79B9_7F4A_7C15),
            expired_keys: AtomicU64::new(0),
            evicted_keys: AtomicU64::new(0),
            keyspace_hits: AtomicU64::new(0),
            keyspace_misses: AtomicU64::new(0),
            total_commands: AtomicU64::new(0),
            total_connections: AtomicU64::new(0),
            connected_clients: AtomicUsize::new(0),
            port: AtomicU16::new(6379),
            threads: AtomicUsize::new(1),
            slowlog: Slowlog::new(10_000, 128),
            backend: AtomicU8::new(default_backend_id()),
            net_input_bytes: AtomicU64::new(0),
            net_output_bytes: AtomicU64::new(0),
            reads_processed: AtomicU64::new(0),
            writes_processed: AtomicU64::new(0),
            peak_memory: AtomicUsize::new(0),
            sample_commands: AtomicU64::new(0),
            sample_ms: AtomicU64::new(0),
            instant_ops: AtomicU64::new(0),
            run_id,
            persistence: OnceLock::new(),
            logging: AtomicBool::new(false),
        }
    }

    fn per_segment_limit(limit: usize, nsegs: usize) -> usize {
        if limit == 0 {
            0
        } else {
            (limit / nsegs).max(1)
        }
    }

    /// Number of shards.
    pub fn segment_count(&self) -> usize {
        self.segs.len()
    }

    /// Attach the persistence state once the database object is shared.
    pub(crate) fn set_persistence(&self, persistence: Arc<Persistence>) {
        let _ = self.persistence.set(persistence);
    }

    /// Persistence state, when startup attached it.
    pub fn persistence(&self) -> Option<&Arc<Persistence>> {
        self.persistence.get()
    }

    /// Replication hub, when persistence is attached.
    pub fn replication(&self) -> Option<&Arc<Replication>> {
        self.persistence.get().map(|p| &p.repl)
    }

    /// Start journaling every mutation.
    ///
    /// Every segment lock is taken, so no write can observe the switch halfway: a mutation
    /// either happened before (and is covered by the snapshot a new replica is about to
    /// receive) or after (and is journaled).
    pub(crate) fn enable_logging(&self) {
        let Some(persistence) = self.persistence.get() else {
            return;
        };
        if self
            .logging
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return;
        }
        let handle = LogHandle {
            tx: persistence.tx.clone(),
            durable: persistence.durable,
        };
        let mut guards: Vec<_> = self.segs.iter().map(|s| s.write()).collect();
        for guard in guards.iter_mut() {
            guard.log = Some(handle.clone());
        }
        let next: Vec<u64> = guards.iter().map(|guard| guard.next_seq).collect();
        let _ = persistence.tx.send(LogMsg::Reset { next });
        drop(guards);
    }

    /// Whether mutations are being journaled.
    pub fn logging_enabled(&self) -> bool {
        self.logging.load(Ordering::Acquire)
    }

    /// Record a journal sequence number restored by replay.
    pub(crate) fn note_log_seq(&self, seg: u32, seq: u64) {
        if let Some(segment) = self.segs.get(seg as usize) {
            let mut guard = segment.write();
            guard.next_seq = guard.next_seq.max(seq.saturating_add(1));
        }
    }

    /// Copy one shard for a snapshot or a full synchronisation.
    ///
    /// `next_seq` is sampled before the scan: every mutation with a lower sequence is
    /// reflected in `records`, so a replication stream can resume from it. Mutations made
    /// during the scan have a sequence at or above `next_seq` and are streamed, which also
    /// corrects any value copied before an in-flight overwrite.
    pub fn snapshot_shard(&self, shard: usize) -> (u64, ShardRecords) {
        let Some(seg) = self.segs.get(shard) else {
            return (0, Vec::new());
        };
        let now = self.now_ms();
        let wall_now = crate::persist::wall_now_ms_u64();

        // Read a few slots per lock instead of holding the shard for the whole copy.
        // Scanning downward is safe against linear-probing with backward-shift deletion:
        // deleted entries move toward lower indices, which are scanned later; insertion
        // does not move existing entries. A table growth changes `slot_count`, which is
        // detected per batch and restarts the shard. A key inserted during the scan may or
        // may not be captured, but its mutation has a sequence at or above `next_seq` and
        // is streamed to replicas; snapshots are deliberately shard-fuzzy, not a global
        // point in time.
        for _ in 0..16 {
            let (slots, next_seq, len) = {
                let guard = seg.read();
                (guard.table.slot_count(), guard.next_seq, guard.table.len())
            };
            if slots == 0 {
                return (next_seq, Vec::new());
            }
            let mut records = Vec::with_capacity(len);
            let mut retry = false;
            let mut end = slots;
            while end > 0 {
                let start = end.saturating_sub(SNAPSHOT_BATCH_SLOTS);
                let guard = seg.read();
                if guard.table.slot_count() != slots {
                    retry = true;
                    break;
                }
                for slot in start..end {
                    let Some(entry) = guard.table.entry_at(slot) else {
                        continue;
                    };
                    if entry.is_expired(now) {
                        continue;
                    }
                    let expire = expire_to_unix_at(wall_now, now, entry.expire_ms());
                    records.push((entry.key().to_vec(), entry.value().to_vec(), expire));
                }
                end = start;
            }
            if !retry {
                return (next_seq, records);
            }
        }

        // The table kept growing; take one lock and finish with a stable snapshot.
        let guard = seg.read();
        let next_seq = guard.next_seq;
        let mut records = Vec::with_capacity(guard.table.len());
        for entry in guard.table.iter() {
            if entry.is_expired(now) {
                continue;
            }
            let expire = expire_to_unix_at(wall_now, now, entry.expire_ms());
            records.push((entry.key().to_vec(), entry.value().to_vec(), expire));
        }
        (next_seq, records)
    }

    /// Replay one absolute write, ignoring `maxmemory` (Redis also loads over the limit).
    fn replay_set(&self, key: &[u8], value: &[u8], expire_unix_ms: u64) {
        let now = self.now_ms();
        if expire_unix_ms != 0 && expire_unix_ms <= wall_now_ms() as u64 {
            return; // already expired: absent after replay
        }
        let expire = if expire_unix_ms == 0 {
            0
        } else {
            self.expire_at_unix_ms(expire_unix_ms as i64)
        };
        let hash = self.hash(key);
        let mut entry = Entry::new(hash, key, value, expire);
        entry.set_lru((now / 1000) as u8);
        let mut seg = self.seg(hash).write();
        let old_limit = seg.table.memory_limit();
        seg.table.set_limit(0);
        let _ = seg.insert_entry(entry, key, expire, EvictionPolicy::NoEviction, now / 1000);
        seg.table.set_limit(old_limit);
    }

    /// Apply one journal effect during startup replay.
    pub(crate) fn replay_record(&self, record: &Record) {
        self.tick();
        match record {
            Record::Set {
                key,
                value,
                expire_unix_ms,
            } => self.replay_set(key, value, *expire_unix_ms),
            Record::Rename {
                src,
                dst,
                value,
                expire_unix_ms,
            } => {
                let src_hash = self.hash(src);
                self.seg(src_hash).write().take_entry(src_hash, src);
                self.replay_set(dst, value, *expire_unix_ms);
            }
            Record::Del { key } => {
                let hash = self.hash(key);
                let mut seg = self.seg(hash).write();
                seg.take_entry(hash, key);
            }
            Record::Expire {
                key,
                expire_unix_ms,
            } => {
                if *expire_unix_ms != 0 && *expire_unix_ms <= wall_now_ms() as u64 {
                    let hash = self.hash(key);
                    self.seg(hash).write().take_entry(hash, key);
                    return;
                }
                let expire = if *expire_unix_ms == 0 {
                    0
                } else {
                    self.expire_at_unix_ms(*expire_unix_ms as i64)
                };
                let hash = self.hash(key);
                self.seg(hash).write().set_expire(hash, key, expire);
            }
            Record::Flush => {
                for seg in &*self.segs {
                    seg.write().clear();
                }
            }
        }
    }

    /// Insert a record received from a master during a full synchronisation.
    ///
    /// Unlike [`Db::replay_record`], this path runs while the server is live, so it goes
    /// through the normal write path and is journaled if journaling is enabled.
    pub fn load_runtime_set(&self, key: &[u8], value: &[u8], expire_unix_ms: u64) {
        if expire_unix_ms != 0 && expire_unix_ms <= wall_now_ms() as u64 {
            self.remove(key);
            return;
        }
        let expire = if expire_unix_ms == 0 {
            0
        } else {
            self.expire_at_unix_ms(expire_unix_ms as i64)
        };
        let _ = self.set(key, value, expire);
    }

    /// Hash of a key. Routing and storage share this one value to stay consistent.
    #[inline]
    pub fn hash(&self, key: &[u8]) -> u64 {
        self.hasher.hash_one(key)
    }

    /// Segment that a hash maps to.
    #[inline]
    fn seg(&self, hash: u64) -> &SegLock<Segment> {
        &self.segs[(hash as usize) % self.segs.len()]
    }

    /// Prefetch the slot for an already computed hash (routing has already hashed the key, so it is not recomputed).
    #[inline]
    pub fn prefetch_hash(&self, hash: u64) {
        self.seg(hash).read().table.prefetch(hash);
    }

    /// Called once per event-loop tick to refresh the coarse clock. Any thread may call it.
    pub fn tick(&self) -> u64 {
        let ms = self.epoch.elapsed().as_millis() as u64;
        self.now_ms.store(ms, Ordering::Relaxed);
        ms
    }

    /// Current coarse clock (milliseconds).
    #[inline]
    pub fn now_ms(&self) -> u64 {
        self.now_ms.load(Ordering::Relaxed)
    }

    /// Test helper: advance the clock.
    #[cfg(test)]
    pub fn advance_ms(&self, delta: u64) {
        self.now_ms.fetch_add(delta, Ordering::Relaxed);
    }

    /// Total memory limit (configured value; 0 = unlimited).
    pub fn memory_limit(&self) -> usize {
        self.memory_limit.load(Ordering::Relaxed)
    }

    /// Change maxmemory at runtime, split evenly across segments.
    pub fn set_memory_limit(&self, limit: usize) {
        self.memory_limit.store(limit, Ordering::Relaxed);
        let per = Self::per_segment_limit(limit, self.segs.len());
        for seg in &*self.segs {
            seg.write().table.set_limit(per);
        }
    }

    /// Current eviction policy.
    pub fn policy(&self) -> EvictionPolicy {
        EvictionPolicy::from_u8(self.policy.load(Ordering::Relaxed))
            .unwrap_or(EvictionPolicy::NoEviction)
    }

    /// Change the eviction policy.
    pub fn set_policy(&self, policy: EvictionPolicy) {
        self.policy.store(policy.as_u8(), Ordering::Relaxed);
    }

    /// Current number of TTLs (approximate, maintained atomically on writes).
    #[inline]
    pub fn expires_count(&self) -> usize {
        self.expires.load(Ordering::Relaxed)
    }

    /// Whether the timing wheel opts into short-timeout polling when a new TTL arrives.
    pub fn set_active_expire(&self, enabled: bool) {
        self.active_expire.store(enabled, Ordering::Relaxed);
    }

    /// Whether active expiry is enabled.
    pub fn active_expire_enabled(&self) -> bool {
        self.active_expire.load(Ordering::Relaxed)
    }

    /// Called on event-loop ticks: once due, a single thread scans every segment.
    ///
    /// A CAS elects the scanner so that worker threads do not all scan the whole
    /// database at once; the budget is per segment, so one round removes at most
    /// `ACTIVE_EXPIRE_BUDGET * segments` keys.
    pub fn expire_tick(&self) -> usize {
        if !self.active_expire_enabled() {
            return 0;
        }
        let now = self.now_ms();
        let next = self.active_scan_at.load(Ordering::Relaxed);
        if now < next {
            return 0;
        }
        if self
            .active_scan_at
            .compare_exchange(
                next,
                now.saturating_add(ACTIVE_EXPIRE_INTERVAL_MS),
                Ordering::Relaxed,
                Ordering::Relaxed,
            )
            .is_err()
        {
            return 0;
        }
        self.scan_expired(now)
    }

    fn scan_expired(&self, now: u64) -> usize {
        let mut removed = 0;
        for seg in &*self.segs {
            removed += seg.write().expire_due(now, ACTIVE_EXPIRE_BUDGET);
        }
        if removed > 0 {
            self.expired_keys
                .fetch_add(removed as u64, Ordering::Relaxed);
        }
        removed
    }

    /// Test helper: run one scan round immediately under the event-loop rules (still gated by DEBUG SET-ACTIVE-EXPIRE).
    #[cfg(test)]
    pub fn scan_expired_now(&self) -> usize {
        if !self.active_expire_enabled() {
            return 0;
        }
        self.scan_expired(self.now_ms())
    }

    /// Memory breakdown.
    pub fn memory_breakdown(&self) -> MemoryBreakdown {
        let mut out = MemoryBreakdown::default();
        for seg in &*self.segs {
            let guard = seg.read();
            out.entries += guard.table.memory_used();
            out.slots += guard.table.slot_bytes();
            out.wheel += guard.wheel.memory_used();
        }
        out
    }

    /// Number of keys (summed across segments).
    pub fn len(&self) -> usize {
        self.segs.iter().map(|s| s.read().table.len()).sum()
    }

    /// Whether the database holds no keys.
    pub fn is_empty(&self) -> bool {
        self.segs.iter().all(|s| s.read().table.is_empty())
    }

    /// Clear everything (FLUSHDB/FLUSHALL).
    pub fn flush(&self) {
        let handle = self.segs.first().and_then(|seg| seg.read().log.clone());
        let Some(handle) = handle else {
            for seg in &*self.segs {
                seg.write().clear();
            }
            return;
        };

        // Take every lock: the flush marker must be ordered after every earlier effect and
        // before every later one.
        let mut guards: Vec<_> = self.segs.iter().map(|seg| seg.write()).collect();
        let (ack, rx) = if handle.durable {
            let (tx, rx) = crossbeam_channel::bounded(1);
            (Some(tx), Some(rx))
        } else {
            (None, None)
        };
        let sent = handle.tx.send(LogMsg::Flush { ack }).is_ok();
        for guard in guards.iter_mut() {
            guard.clear();
        }
        drop(guards);
        if sent {
            wait_ack(rx);
        }
    }

    /// First step of batch prefetching: hash the key and prefetch its starting slot.
    ///
    /// Returns the hash so [`Db::prefetch_entry`] can prefetch the entry once the
    /// slot has arrived. Prefetching is only a hint and does not affect correctness —
    /// dispatch still performs a full table lookup.
    #[inline]
    pub fn prefetch(&self, key: &[u8]) -> u64 {
        let hash = self.hash(key);
        self.prefetch_hash(hash);
        hash
    }

    /// Second step of batch prefetching: the slot should be in L1, so pull in the entry's cache line as well.
    #[inline]
    pub fn prefetch_entry(&self, hash: u64) {
        self.seg(hash).read().table.prefetch_entry(hash);
    }

    /// Read a key, performing lazy expiry along the way. The returned value holds the read lock.
    pub fn get(&self, key: &[u8]) -> Option<ValueRef<'_>> {
        let hash = self.hash(key);
        self.get_hashed(hash, key)
    }

    fn get_hashed(&self, hash: u64, key: &[u8]) -> Option<ValueRef<'_>> {
        let now = self.now_ms();
        let now_secs = now / 1000;
        let seg = self.seg(hash);
        loop {
            let guard = seg.read();
            match guard.table.get(hash, key) {
                None => {
                    record_miss();
                    return None;
                }
                Some(e) if !e.is_expired(now) => {
                    e.touch_lru(now_secs as u8);
                    let ptr = e.value().as_ptr();
                    let len = e.value().len();
                    record_hit();
                    return Some(ValueRef {
                        _guard: guard,
                        ptr,
                        len,
                    });
                }
                Some(_) => {
                    drop(guard);
                    let mut seg = seg.write();
                    let still_expired = seg.table.get(hash, key).is_some_and(|e| e.is_expired(now));
                    if still_expired {
                        seg.take_entry(hash, key);
                        self.expired_keys.fetch_add(1, Ordering::Relaxed);
                        record_miss();
                        return None;
                    }
                    // Another connection replaced the value in the meantime; retry on the read path.
                }
            }
        }
    }

    /// Whether a key exists (expired keys count as missing and are removed).
    pub fn exists(&self, key: &[u8]) -> bool {
        let hash = self.hash(key);
        self.exists_hashed(hash, key)
    }

    fn exists_hashed(&self, hash: u64, key: &[u8]) -> bool {
        let now = self.now_ms();
        let now_secs = now / 1000;
        let seg = self.seg(hash);
        {
            let guard = seg.read();
            match guard.table.get(hash, key) {
                None => return false,
                Some(e) if !e.is_expired(now) => {
                    e.touch_lru(now_secs as u8);
                    return true;
                }
                Some(_) => {}
            }
        }
        let mut seg = seg.write();
        let still_expired = seg.table.get(hash, key).is_some_and(|e| e.is_expired(now));
        if still_expired {
            seg.take_entry(hash, key);
            self.expired_keys.fetch_add(1, Ordering::Relaxed);
            return false;
        }
        // Replaced with a new value in the meantime.
        seg.table.get(hash, key).is_some_and(|e| !e.is_expired(now))
    }

    /// Delete a key; returns whether it was actually removed (expired keys return false).
    pub fn remove(&self, key: &[u8]) -> bool {
        let hash = self.hash(key);
        let now = self.now_ms();
        let mut seg = self.seg(hash).write();
        let expired = match seg.table.get(hash, key) {
            Some(e) => e.is_expired(now),
            None => return false,
        };
        let Some(removed) = seg.take_entry(hash, key) else {
            return false;
        };
        let ack = if expired {
            None
        } else {
            seg.log(Record::Del { key: key.to_vec() })
        };
        drop(removed);
        drop(seg);
        wait_ack(ack);
        if expired {
            self.expired_keys.fetch_add(1, Ordering::Relaxed);
            false
        } else {
            true
        }
    }

    /// Take and remove a key (expired keys count as missing).
    pub fn take(&self, key: &[u8]) -> Option<Entry> {
        let hash = self.hash(key);
        let now = self.now_ms();
        let mut seg = self.seg(hash).write();
        let expired = {
            let e = seg.table.get(hash, key)?;
            e.is_expired(now)
        };
        let entry = seg.take_entry(hash, key);
        let ack = if expired || entry.is_none() {
            None
        } else {
            seg.log(Record::Del { key: key.to_vec() })
        };
        drop(seg);
        wait_ack(ack);
        if expired {
            self.expired_keys.fetch_add(1, Ordering::Relaxed);
            drop(entry);
            None
        } else {
            entry
        }
    }

    /// Write a key (overwriting clears the old TTL).
    pub fn set(
        &self,
        key: &[u8],
        value: &[u8],
        expire_ms: u64,
    ) -> Result<Option<Entry>, OutOfMemory> {
        let hash = self.hash(key);
        let now = self.now_ms();
        let now_secs = now / 1000;
        let policy = self.policy();
        let mut entry = Entry::new(hash, key, value, expire_ms);
        entry.set_lru(now_secs as u8);
        let expire_unix = expire_to_unix(now, expire_ms);
        let mut seg = self.seg(hash).write();
        let (old, evicted) = seg.insert_entry(entry, key, expire_ms, policy, now_secs)?;
        let ack = seg.log(Record::Set {
            key: key.to_vec(),
            value: value.to_vec(),
            expire_unix_ms: expire_unix,
        });
        drop(seg);
        wait_ack(ack);
        if evicted > 0 {
            self.evicted_keys
                .fetch_add(evicted as u64, Ordering::Relaxed);
        }
        // The overwritten old entry may be expired but not yet reclaimed: for the
        // caller it counts as missing (GETSET/SET GET must reply nil, not the old value).
        Ok(old.filter(|e| !e.is_expired(now)))
    }

    /// Expiry of an existing key; returns 0 if missing or already expired.
    pub fn live_expire(&self, key: &[u8]) -> u64 {
        let hash = self.hash(key);
        let now = self.now_ms();
        let mut seg = self.seg(hash).write();
        let live = match seg.table.get(hash, key) {
            Some(e) if !e.is_expired(now) => Some(e.expire_ms()),
            Some(_) => None,
            None => return 0,
        };
        match live {
            Some(expire) => expire,
            None => {
                seg.take_entry(hash, key);
                self.expired_keys.fetch_add(1, Ordering::Relaxed);
                0
            }
        }
    }

    /// Change the expiry of an existing key (`0` = never expires). Returns `false` if the key is missing.
    pub fn set_expire_live(&self, key: &[u8], expire_ms: u64) -> bool {
        let hash = self.hash(key);
        let now = self.now_ms();
        let mut seg = self.seg(hash).write();
        let live = match seg.table.get(hash, key) {
            Some(e) if !e.is_expired(now) => true,
            Some(_) => false,
            None => return false,
        };
        if !live {
            seg.take_entry(hash, key);
            self.expired_keys.fetch_add(1, Ordering::Relaxed);
            return false;
        }
        let changed = seg.set_expire(hash, key, expire_ms);
        let ack = changed.then(|| {
            seg.log(Record::Expire {
                key: key.to_vec(),
                expire_unix_ms: expire_to_unix(now, expire_ms),
            })
        });
        drop(seg);
        wait_ack(ack.flatten());
        changed
    }

    /// Relative expiry: current time + `delta_ms`.
    pub fn expire_in_ms(&self, delta_ms: i64) -> Option<u64> {
        if delta_ms <= 0 {
            return None;
        }
        Some(self.now_ms().saturating_add(delta_ms as u64))
    }

    /// Absolute expiry: convert a Unix millisecond timestamp to this process's
    /// monotonic clock.
    ///
    /// A timestamp in the past returns 1 (guaranteeing `<= now_ms`, i.e. immediate
    /// expiry). Absolute-time commands are not hot paths, so this reads the system
    /// clock directly rather than using a coarse clock that may be stale after a long
    /// idle period.
    pub fn expire_at_unix_ms(&self, ts_ms: i64) -> u64 {
        self.expire_at_unix_ms_raw(ts_ms)
    }

    /// Compute an absolute expiry (negative/past times allowed), used by
    /// EXPIREAT/PEXPIREAT.
    ///
    /// A timestamp already in the past returns the current monotonic time so that
    /// `expire_conditionally` takes the "delete immediately" branch instead of
    /// leaving a key that expires 1 ms later.
    pub fn expire_at_unix_ms_raw(&self, ts_ms: i64) -> u64 {
        let now_mono = self.now_ms();
        let delta = ts_ms.saturating_sub(wall_now_ms());
        if delta <= 0 {
            now_mono
        } else {
            now_mono.saturating_add(delta as u64)
        }
    }

    /// APPEND: returns the length after appending.
    pub fn append(&self, key: &[u8], suffix: &[u8]) -> Result<usize, OutOfMemory> {
        let hash = self.hash(key);
        let now = self.now_ms();
        let now_secs = now / 1000;
        let policy = self.policy();
        let mut seg = self.seg(hash).write();

        let (live, expire, old_len) = match seg.table.get(hash, key) {
            Some(e) if !e.is_expired(now) => (true, e.expire_ms(), e.value().len()),
            Some(_) => (false, 0, 0),
            None => (false, 0, 0),
        };

        let (entry, value_log) = if live {
            let old_val = seg.table.get(hash, key).expect("checked above").value();
            let mut value = Vec::with_capacity(old_val.len() + suffix.len());
            value.extend_from_slice(old_val);
            value.extend_from_slice(suffix);
            let mut entry = Entry::new_concat(hash, key, old_val, suffix, expire);
            entry.set_lru(now_secs as u8);
            (entry, value)
        } else {
            if seg.table.get(hash, key).is_some() {
                seg.take_entry(hash, key);
                self.expired_keys.fetch_add(1, Ordering::Relaxed);
            }
            let mut entry = Entry::new(hash, key, suffix, 0);
            entry.set_lru(now_secs as u8);
            (entry, suffix.to_vec())
        };

        let (_, evicted) = seg.insert_entry(entry, key, expire, policy, now_secs)?;
        let ack = seg.log(Record::Set {
            key: key.to_vec(),
            value: value_log,
            expire_unix_ms: expire_to_unix(now, expire),
        });
        drop(seg);
        wait_ack(ack);
        if evicted > 0 {
            self.evicted_keys
                .fetch_add(evicted as u64, Ordering::Relaxed);
        }
        Ok(old_len + suffix.len())
    }

    /// INCR/DECR family: preserves the TTL.
    pub fn incr_by(&self, key: &[u8], delta: i64) -> Result<i64, IncrError> {
        let hash = self.hash(key);
        let now = self.now_ms();
        let now_secs = now / 1000;
        let policy = self.policy();
        let mut seg = self.seg(hash).write();

        let (cur, expire) = match seg.table.get(hash, key) {
            Some(e) if !e.is_expired(now) => (
                parse_int(e.value()).ok_or(IncrError::NotInteger)?,
                e.expire_ms(),
            ),
            Some(_) => {
                seg.take_entry(hash, key);
                self.expired_keys.fetch_add(1, Ordering::Relaxed);
                (0, 0)
            }
            None => (0, 0),
        };

        let new = cur.checked_add(delta).ok_or(IncrError::Overflow)?;
        let mut buf = [0u8; 20];
        let s = fmt_i64(new, &mut buf);
        let mut entry = Entry::new(hash, key, s, expire);
        entry.set_lru(now_secs as u8);
        let (_, evicted) = seg
            .insert_entry(entry, key, expire, policy, now_secs)
            .map_err(|_| IncrError::Oom)?;
        let ack = seg.log(Record::Set {
            key: key.to_vec(),
            value: s.to_vec(),
            expire_unix_ms: expire_to_unix(now, expire),
        });
        drop(seg);
        wait_ack(ack);
        if evicted > 0 {
            self.evicted_keys
                .fetch_add(evicted as u64, Ordering::Relaxed);
        }
        Ok(new)
    }

    /// Result of a TTL query.
    pub fn ttl_status(&self, key: &[u8]) -> TtlStatus {
        let hash = self.hash(key);
        let now = self.now_ms();
        let mut seg = self.seg(hash).write();
        let expire = match seg.table.get(hash, key) {
            None => return TtlStatus::Missing,
            Some(e) if e.is_expired(now) => {
                seg.take_entry(hash, key);
                self.expired_keys.fetch_add(1, Ordering::Relaxed);
                return TtlStatus::Missing;
            }
            Some(e) => e.expire_ms(),
        };
        if expire == 0 {
            TtlStatus::NoExpire
        } else {
            TtlStatus::Millis(expire.saturating_sub(now))
        }
    }

    /// PERSIST: remove the expiry. Returns whether the key was modified.
    pub fn persist(&self, key: &[u8]) -> bool {
        let hash = self.hash(key);
        let now = self.now_ms();
        let mut seg = self.seg(hash).write();
        let expire = match seg.table.get(hash, key) {
            None => return false,
            Some(e) if e.is_expired(now) => {
                seg.take_entry(hash, key);
                self.expired_keys.fetch_add(1, Ordering::Relaxed);
                return false;
            }
            Some(e) => e.expire_ms(),
        };
        if expire == 0 {
            return false;
        }
        let changed = seg.set_expire(hash, key, 0);
        let ack = changed.then(|| {
            seg.log(Record::Expire {
                key: key.to_vec(),
                expire_unix_ms: 0,
            })
        });
        drop(seg);
        wait_ack(ack.flatten());
        changed
    }

    /// Common entry point for the EXPIRE family. `when_ms` is an absolute monotonic
    /// millisecond timestamp.
    ///
    /// Returns `true` when the expiry was set (or the key was deleted for a past
    /// time); returns `false` when the condition is not satisfied.
    pub fn expire_conditionally(&self, key: &[u8], when_ms: u64, opts: ExpireOpts) -> bool {
        let hash = self.hash(key);
        let now = self.now_ms();
        let mut seg = self.seg(hash).write();
        let current = match seg.table.get(hash, key) {
            None => return false,
            Some(e) if e.is_expired(now) => {
                seg.take_entry(hash, key);
                self.expired_keys.fetch_add(1, Ordering::Relaxed);
                return false;
            }
            Some(e) => e.expire_ms(),
        };
        if !opts.allows(current, when_ms) {
            return false;
        }
        if when_ms <= now {
            seg.take_entry(hash, key);
            let ack = seg.log(Record::Del { key: key.to_vec() });
            drop(seg);
            wait_ack(ack);
            return true;
        }
        let changed = seg.set_expire(hash, key, when_ms);
        let ack = changed.then(|| {
            seg.log(Record::Expire {
                key: key.to_vec(),
                expire_unix_ms: expire_to_unix(now, when_ms),
            })
        });
        drop(seg);
        wait_ack(ack.flatten());
        changed
    }

    /// RENAME / RENAMENX.
    pub fn rename(&self, src: &[u8], dst: &[u8], nx: bool) -> RenameOutcome {
        if src == dst {
            // Redis: RENAME to itself returns OK; RENAMENX to itself treats the destination as existing and returns 0.
            return match (self.exists(src), nx) {
                (false, _) => RenameOutcome::NoSource,
                (true, true) => RenameOutcome::DestinationExists,
                (true, false) => RenameOutcome::Renamed,
            };
        }
        let src_hash = self.hash(src);
        let now = self.now_ms();
        let now_secs = now / 1000;
        let policy = self.policy();

        let (value, expire) = {
            let seg = self.seg(src_hash).read();
            match seg.table.get(src_hash, src) {
                Some(e) if !e.is_expired(now) => (e.value().to_vec(), e.expire_ms()),
                Some(_) => {
                    drop(seg);
                    let mut seg = self.seg(src_hash).write();
                    seg.take_entry(src_hash, src);
                    self.expired_keys.fetch_add(1, Ordering::Relaxed);
                    return RenameOutcome::NoSource;
                }
                None => return RenameOutcome::NoSource,
            }
        };

        // Source existence is checked before the destination: RENAMENX reports an
        // error for a missing source instead of returning 0 because the destination exists.
        if nx && self.exists(dst) {
            return RenameOutcome::DestinationExists;
        }

        let dst_hash = self.hash(dst);
        let mut entry = Entry::new(dst_hash, dst, &value, expire);
        entry.set_lru(now_secs as u8);
        let expire_unix = expire_to_unix(now, expire);
        let (insert, dst_ack) = {
            let mut seg = self.seg(dst_hash).write();
            let insert = seg.insert_entry(entry, dst, expire, policy, now_secs);
            let ack = insert.is_ok().then(|| {
                seg.log(Record::Rename {
                    src: src.to_vec(),
                    dst: dst.to_vec(),
                    value: value.clone(),
                    expire_unix_ms: expire_unix,
                })
            });
            (insert, ack)
        };
        let (_, evicted) = match insert {
            Ok(done) => done,
            Err(_) => return RenameOutcome::Oom,
        };
        if evicted > 0 {
            self.evicted_keys
                .fetch_add(evicted as u64, Ordering::Relaxed);
        }

        {
            let mut src_seg = self.seg(src_hash).write();
            let removed = src_seg.take_entry(src_hash, src);
            drop(removed);
        }
        wait_ack(dst_ack.flatten());
        RenameOutcome::Renamed
    }

    /// Pick a random unexpired key.
    pub fn random_key(&self) -> Option<Vec<u8>> {
        let n = self.segs.len();
        if n == 0 {
            return None;
        }
        let r = self
            .rand
            .fetch_add(0x9E37_79B9_7F4A_7C15, Ordering::Relaxed);
        let now = self.now_ms();
        let start = (r as usize) % n;
        for k in 0..n {
            let seg = &self.segs[(start + k) % n];
            let guard = seg.read();
            let cap = guard.table.slot_count();
            if cap == 0 {
                continue;
            }
            let offset = (r.rotate_left(k as u32 + 1) as usize) % cap;
            for j in 0..cap {
                let i = (offset + j) & (cap - 1);
                if let Some(e) = guard.table.entry_at(i) {
                    if !e.is_expired(now) {
                        return Some(e.key().to_vec());
                    }
                }
            }
        }
        None
    }

    /// Scan up to `count` slots starting at `cursor`, returning the next cursor and
    /// the keys.
    ///
    /// The cursor encodes `segment << 32 | slot`. As with Redis, the guarantee is
    /// weak: when keys are added or removed during the scan, every key need not
    /// appear exactly once, but a key present for the whole scan is eventually
    /// returned.
    pub fn scan(&self, cursor: u64, count: usize) -> (u64, Vec<Vec<u8>>) {
        let n = self.segs.len();
        if n == 0 {
            return (0, Vec::new());
        }
        let mut seg_idx = if cursor == 0 {
            0
        } else {
            ((cursor >> 32) as usize).min(n)
        };
        let mut slot = if cursor == 0 {
            0
        } else {
            (cursor & 0xffff_ffff) as usize
        };
        let now = self.now_ms();
        let count = count.max(1);
        let mut out = Vec::new();
        let mut examined = 0;
        while examined < count && seg_idx < n {
            let guard = self.segs[seg_idx].read();
            let cap = guard.table.slot_count();
            if slot >= cap {
                drop(guard);
                slot = 0;
                seg_idx += 1;
                continue;
            }
            if let Some(e) = guard.table.entry_at(slot) {
                if !e.is_expired(now) {
                    out.push(e.key().to_vec());
                }
            }
            slot += 1;
            examined += 1;
            drop(guard);
            if slot >= cap {
                slot = 0;
                seg_idx += 1;
            }
        }
        let next = if seg_idx >= n {
            0
        } else {
            ((seg_idx as u64) << 32) | slot as u64
        };
        (next, out)
    }

    /// Scan everything and return all unexpired keys (used for RENAME's destination check and by KEYS).
    pub fn keys(&self) -> Vec<Vec<u8>> {
        let mut out = Vec::new();
        let mut cursor = 0;
        loop {
            let (next, batch) = self.scan(cursor, 1024);
            out.extend(batch);
            if next == 0 {
                break;
            }
            cursor = next;
        }
        out
    }

    /// Record a new connection.
    pub fn connection_opened(&self) {
        self.connected_clients.fetch_add(1, Ordering::Relaxed);
        self.total_connections.fetch_add(1, Ordering::Relaxed);
    }

    /// Record a closed connection.
    pub fn connection_closed(&self) {
        self.connected_clients.fetch_sub(1, Ordering::Relaxed);
    }

    /// Record `n` executed commands.
    pub fn add_commands(&self, n: u64) {
        if n > 0 {
            self.total_commands.fetch_add(n, Ordering::Relaxed);
        }
    }

    /// Merge the thread-local hit/miss counters into the global ones.
    pub fn drain_local_stats(&self) {
        let local = LOCAL_STATS.with(|c| {
            let v = c.get();
            c.set(LocalCounters::default());
            v
        });
        if local.hits > 0 {
            self.keyspace_hits.fetch_add(local.hits, Ordering::Relaxed);
        }
        if local.misses > 0 {
            self.keyspace_misses
                .fetch_add(local.misses, Ordering::Relaxed);
        }
    }

    /// Port reported in `INFO server`.
    pub fn set_port(&self, port: u16) {
        self.port.store(port, Ordering::Relaxed);
    }

    /// Configured port.
    pub fn port(&self) -> u16 {
        self.port.load(Ordering::Relaxed)
    }

    /// Configured worker thread count.
    pub fn set_threads(&self, threads: usize) {
        self.threads.store(threads, Ordering::Relaxed);
    }

    /// Configured worker thread count.
    pub fn threads(&self) -> usize {
        self.threads.load(Ordering::Relaxed)
    }

    /// Time since the process started.
    pub fn uptime(&self) -> Duration {
        self.epoch.elapsed()
    }

    /// Counter snapshot used by `INFO stats`.
    pub fn stats(&self) -> DbStats {
        DbStats {
            expired_keys: self.expired_keys.load(Ordering::Relaxed),
            evicted_keys: self.evicted_keys.load(Ordering::Relaxed),
            keyspace_hits: self.keyspace_hits.load(Ordering::Relaxed),
            keyspace_misses: self.keyspace_misses.load(Ordering::Relaxed),
            total_commands: self.total_commands.load(Ordering::Relaxed),
            total_connections: self.total_connections.load(Ordering::Relaxed),
            connected_clients: self.connected_clients.load(Ordering::Relaxed) as u64,
            net_input_bytes: self.net_input_bytes.load(Ordering::Relaxed),
            net_output_bytes: self.net_output_bytes.load(Ordering::Relaxed),
            reads_processed: self.reads_processed.load(Ordering::Relaxed),
            writes_processed: self.writes_processed.load(Ordering::Relaxed),
        }
    }

    /// Count bytes read from client sockets.
    pub fn add_net_input(&self, bytes: usize) {
        self.net_input_bytes
            .fetch_add(bytes as u64, Ordering::Relaxed);
        self.reads_processed.fetch_add(1, Ordering::Relaxed);
    }

    /// Count bytes written to client sockets.
    pub fn add_net_output(&self, bytes: usize) {
        self.net_output_bytes
            .fetch_add(bytes as u64, Ordering::Relaxed);
    }

    /// Count one completed write event.
    pub fn add_write_event(&self) {
        self.writes_processed.fetch_add(1, Ordering::Relaxed);
    }

    /// Random identifier reported as `run_id`.
    pub fn run_id(&self) -> &str {
        &self.run_id
    }

    /// Configured backend, reported as `multiplexing_api`.
    pub fn set_backend_name(&self, name: &str) {
        let id = match name {
            "io_uring" => 3,
            "epoll" => 2,
            "kevent64" | "kqueue" => 1,
            _ => 0,
        };
        self.backend.store(id, Ordering::Relaxed);
    }

    /// Backend name for `INFO server`.
    pub fn backend_name(&self) -> &'static str {
        match self.backend.load(Ordering::Relaxed) {
            3 => "io_uring",
            2 => "epoll",
            1 => "kqueue",
            _ => "none",
        }
    }

    /// Slow log threshold in microseconds; `-1` disables recording.
    pub fn slowlog_threshold_us(&self) -> i64 {
        self.slowlog.threshold_us()
    }

    /// Update the slow log threshold.
    pub fn set_slowlog_threshold(&self, value: i64) {
        self.slowlog.set_threshold_us(value);
    }

    /// Slow log capacity.
    pub fn slowlog_max_len(&self) -> usize {
        self.slowlog.max_len()
    }

    /// Update the slow log capacity.
    pub fn set_slowlog_max_len(&self, value: usize) {
        self.slowlog.set_max_len(value);
    }

    /// Current number of slow log entries.
    pub fn slowlog_len(&self) -> usize {
        self.slowlog.len()
    }

    /// Copy the newest `count` slow log entries.
    pub fn slowlog_entries(&self, count: usize) -> Vec<crate::slowlog::Entry> {
        self.slowlog.entries(count)
    }

    /// Clear the slow log.
    pub fn slowlog_reset(&self) {
        self.slowlog.reset();
    }

    /// Record one command whose execution exceeded the slow log threshold.
    pub fn record_slow(&self, duration_us: u64, cmd: &Command<'_>, ctx: &ConnCtx) {
        self.slowlog.record(duration_us, cmd, ctx);
    }

    /// Update the memory peak with the current accounted size.
    pub fn note_memory_peak(&self, used: usize) -> usize {
        self.peak_memory
            .fetch_max(used, Ordering::Relaxed)
            .max(used)
    }
    /// Commands per second, sampled at most once per 100 ms.
    pub fn ops_per_sec(&self) -> u64 {
        let now = self.epoch.elapsed().as_millis() as u64;
        let total = self.total_commands.load(Ordering::Relaxed);
        let last_ms = self.sample_ms.load(Ordering::Relaxed);
        if now > last_ms && now - last_ms >= 100 {
            let last_total = self.sample_commands.load(Ordering::Relaxed);
            let delta = total.saturating_sub(last_total);
            let ops = delta.saturating_mul(1000) / (now - last_ms);
            self.instant_ops.store(ops, Ordering::Relaxed);
            self.sample_commands.store(total, Ordering::Relaxed);
            self.sample_ms.store(now, Ordering::Relaxed);
            ops
        } else {
            self.instant_ops.load(Ordering::Relaxed)
        }
    }

    /// `CONFIG RESETSTAT`: zero the cumulative counters (the current connection count is kept).
    pub fn reset_stats(&self) {
        for counter in [
            &self.expired_keys,
            &self.evicted_keys,
            &self.keyspace_hits,
            &self.keyspace_misses,
            &self.total_commands,
            &self.total_connections,
            &self.net_input_bytes,
            &self.net_output_bytes,
            &self.reads_processed,
            &self.writes_processed,
        ] {
            counter.store(0, Ordering::Relaxed);
        }
        let _ = LOCAL_STATS.try_with(|c| c.set(LocalCounters::default()));
    }
}

fn make_run_id(hasher: &ahash::RandomState) -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos());
    let a = hasher.hash_one((nanos, std::process::id()));
    let b = hasher.hash_one((a, nanos >> 64));
    let c = hasher.hash_one((b, 0x9E37_79B9_7F4A_7C15u64)) as u32;
    format!("{a:016x}{b:016x}{c:08x}")
}

fn default_backend_id() -> u8 {
    if cfg!(target_os = "linux") {
        2
    } else if cfg!(target_os = "macos") {
        1
    } else {
        0
    }
}

/// Counter snapshot used by `INFO stats`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct DbStats {
    /// Keys removed by expiry.
    pub expired_keys: u64,
    /// Keys evicted due to maxmemory.
    pub evicted_keys: u64,
    /// GET hits.
    pub keyspace_hits: u64,
    /// GET misses.
    pub keyspace_misses: u64,
    /// Commands executed.
    pub total_commands: u64,
    /// Total connections.
    pub total_connections: u64,
    /// Current connections.
    pub connected_clients: u64,
    /// Bytes read from client sockets.
    pub net_input_bytes: u64,
    /// Bytes written to client sockets.
    pub net_output_bytes: u64,
    /// Read events.
    pub reads_processed: u64,
    /// Write events.
    pub writes_processed: u64,
}

/// Result of a TTL query.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TtlStatus {
    /// Key is missing or expired.
    Missing,
    /// Key exists without an expiry.
    NoExpire,
    /// Remaining milliseconds.
    Millis(u64),
}

/// Optional conditions for the EXPIRE family.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ExpireOpts {
    /// Set only when the key has no TTL.
    pub nx: bool,
    /// Set only when the key already has a TTL.
    pub xx: bool,
    /// Set only when the new expiry is later.
    pub gt: bool,
    /// Set only when the new expiry is earlier (no TTL counts as infinity).
    pub lt: bool,
}

impl ExpireOpts {
    fn allows(self, current: u64, new_expire: u64) -> bool {
        if self.nx {
            return current == 0;
        }
        if self.xx && current == 0 {
            return false;
        }
        if self.gt {
            return current != 0 && new_expire > current;
        }
        if self.lt {
            return current == 0 || new_expire < current;
        }
        true
    }
}

/// Result of RENAME.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RenameOutcome {
    /// Success (the destination may have been overwritten).
    Renamed,
    /// Source key is missing.
    NoSource,
    /// RENAMENX with an existing destination.
    DestinationExists,
    /// Out of memory.
    Oom,
}

/// Convert a SET/GETEX expiry argument to milliseconds on this process's
/// monotonic clock.
///
/// Returns `None` for an invalid argument (zero, negative, or overflow); the caller
/// should reply `invalid expire time`.
fn resolve_expire(db: &Db, kind: Expire) -> Option<u64> {
    match kind {
        Expire::Seconds(s) if s > 0 => s.checked_mul(1000).and_then(|ms| db.expire_in_ms(ms)),
        Expire::Millis(ms) if ms > 0 => db.expire_in_ms(ms),
        Expire::AtSeconds(s) if s > 0 => s.checked_mul(1000).map(|ms| db.expire_at_unix_ms(ms)),
        Expire::AtMillis(ms) if ms > 0 => Some(db.expire_at_unix_ms(ms)),
        _ => None,
    }
}

/// Failure reasons for the increment commands.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IncrError {
    /// Existing value is not an integer.
    NotInteger,
    /// Increment overflows i64.
    Overflow,
    /// Memory budget exhausted.
    Oom,
}

/// Dispatch one command. If `ctx.closing` is set on return, the connection layer should close after the write buffer is flushed.
pub fn dispatch(db: &Db, cmd: &Command<'_>, w: &mut Writer<'_>, ctx: &mut ConnCtx) {
    let name = cmd.name();
    if name.is_empty() {
        return; // empty inline line
    }

    match name.len() {
        3 => {
            if eq(name, b"get") {
                cmd_get(db, cmd, w);
            } else if eq(name, b"set") {
                cmd_set(db, cmd, w);
            } else if eq(name, b"del") {
                cmd_del(db, cmd, w);
            } else if eq(name, b"ttl") {
                cmd_ttl(db, cmd, w, false);
            } else {
                unknown_command(cmd, w);
            }
        }
        4 => {
            if eq(name, b"ping") {
                cmd_ping(cmd, w);
            } else if eq(name, b"echo") {
                cmd_echo(cmd, w);
            } else if eq(name, b"quit") {
                cmd_quit(cmd, w, ctx);
            } else if eq(name, b"type") {
                cmd_type(db, cmd, w);
            } else if eq(name, b"mget") {
                cmd_mget(db, cmd, w);
            } else if eq(name, b"mset") {
                cmd_mset(db, cmd, w);
            } else if eq(name, b"incr") {
                cmd_incr(db, cmd, w, 1);
            } else if eq(name, b"decr") {
                cmd_incr(db, cmd, w, -1);
            } else if eq(name, b"time") {
                cmd_time(cmd, w);
            } else if eq(name, b"auth") {
                cmd_auth(w);
            } else if eq(name, b"pttl") {
                cmd_ttl(db, cmd, w, true);
            } else if eq(name, b"keys") {
                cmd_keys(db, cmd, w);
            } else if eq(name, b"scan") {
                cmd_scan(db, cmd, w);
            } else if eq(name, b"info") {
                cmd_info(db, cmd, w);
            } else if eq(name, b"save") {
                cmd_save(db, cmd, w);
            } else {
                unknown_command(cmd, w);
            }
        }
        5 => {
            if eq(name, b"setnx") {
                cmd_setnx(db, cmd, w);
            } else if eq(name, b"getex") {
                cmd_getex(db, cmd, w);
            } else if eq(name, b"setex") {
                cmd_setex(db, cmd, w, true);
            } else if eq(name, b"hello") {
                cmd_hello(cmd, w, ctx);
            } else if eq(name, b"debug") {
                cmd_debug(db, cmd, w);
            } else if eq(name, b"reset") {
                cmd_reset(cmd, w, ctx);
            } else if eq(name, b"psync") {
                cmd_psync(db, cmd, w, ctx);
            } else {
                unknown_command(cmd, w);
            }
        }
        6 => {
            if eq(name, b"append") {
                cmd_append(db, cmd, w);
            } else if eq(name, b"strlen") {
                cmd_strlen(db, cmd, w);
            } else if eq(name, b"exists") {
                cmd_exists(db, cmd, w);
            } else if eq(name, b"getset") {
                cmd_getset(db, cmd, w);
            } else if eq(name, b"getdel") {
                cmd_getdel(db, cmd, w);
            } else if eq(name, b"incrby") {
                cmd_incrby(db, cmd, w);
            } else if eq(name, b"decrby") {
                cmd_decrby(db, cmd, w);
            } else if eq(name, b"unlink") {
                cmd_del(db, cmd, w);
            } else if eq(name, b"psetex") {
                cmd_setex(db, cmd, w, false);
            } else if eq(name, b"select") {
                cmd_select(cmd, w);
            } else if eq(name, b"client") {
                cmd_client(cmd, w, ctx);
            } else if eq(name, b"config") {
                cmd_config(db, cmd, w);
            } else if eq(name, b"dbsize") {
                cmd_dbsize(db, cmd, w);
            } else if eq(name, b"expire") {
                cmd_expire(db, cmd, w, ExpireUnit::Seconds);
            } else if eq(name, b"rename") {
                cmd_rename(db, cmd, w, false);
            } else if eq(name, b"bgsave") {
                cmd_bgsave(db, cmd, w);
            } else {
                unknown_command(cmd, w);
            }
        }
        7 => {
            if eq(name, b"command") {
                cmd_command(cmd, w);
            } else if eq(name, b"flushdb") {
                cmd_flush(db, cmd, w, "flushdb");
            } else if eq(name, b"persist") {
                cmd_persist(db, cmd, w);
            } else if eq(name, b"pexpire") {
                cmd_expire(db, cmd, w, ExpireUnit::Millis);
            } else if eq(name, b"slowlog") {
                cmd_slowlog(db, cmd, w);
            } else if eq(name, b"slaveof") {
                cmd_replicaof(db, cmd, w);
            } else {
                unknown_command(cmd, w);
            }
        }
        8 => {
            if eq(name, b"flushall") {
                cmd_flush(db, cmd, w, "flushall");
            } else if eq(name, b"expireat") {
                cmd_expire(db, cmd, w, ExpireUnit::AtSeconds);
            } else if eq(name, b"renamenx") {
                cmd_rename(db, cmd, w, true);
            } else if eq(name, b"lastsave") {
                cmd_lastsave(db, cmd, w);
            } else if eq(name, b"replconf") {
                cmd_replconf(cmd, w);
            } else {
                unknown_command(cmd, w);
            }
        }
        9 => {
            if eq(name, b"pexpireat") {
                cmd_expire(db, cmd, w, ExpireUnit::AtMillis);
            } else if eq(name, b"randomkey") {
                cmd_randomkey(db, cmd, w);
            } else if eq(name, b"replicaof") {
                cmd_replicaof(db, cmd, w);
            } else {
                unknown_command(cmd, w);
            }
        }
        _ => unknown_command(cmd, w),
    }
}

// ── Command implementations ────────────────────────────────────────────────────────────

fn cmd_get(db: &Db, cmd: &Command<'_>, w: &mut Writer<'_>) {
    if cmd.len() != 2 {
        return arity(w, "get");
    }
    let key = cmd.get(1).expect("arity checked");
    match db.get(key) {
        Some(v) => w.bulk(v.value()),
        None => w.null(),
    }
}

/// Expiry argument for SET.
#[derive(Debug, Clone, Copy)]
enum Expire {
    /// EX seconds
    Seconds(i64),
    /// PX milliseconds
    Millis(i64),
    /// EXAT Unix seconds
    AtSeconds(i64),
    /// PXAT Unix milliseconds
    AtMillis(i64),
}

fn cmd_set(db: &Db, cmd: &Command<'_>, w: &mut Writer<'_>) {
    if cmd.len() < 3 {
        return arity(w, "set");
    }
    let key = cmd.get(1).expect("arity checked");
    let value = cmd.get(2).expect("arity checked");

    let mut nx = false;
    let mut xx = false;
    let mut get = false;
    let mut keep_ttl = false;
    let mut expire: Option<Expire> = None;

    let mut i = 3;
    while i < cmd.len() {
        let opt = cmd.get(i).expect("index in range");
        if eq(opt, b"nx") {
            nx = true;
            i += 1;
        } else if eq(opt, b"xx") {
            xx = true;
            i += 1;
        } else if eq(opt, b"get") {
            get = true;
            i += 1;
        } else if eq(opt, b"keepttl") {
            keep_ttl = true;
            i += 1;
        } else if eq(opt, b"ex") || eq(opt, b"px") || eq(opt, b"exat") || eq(opt, b"pxat") {
            if expire.is_some() || i + 1 >= cmd.len() {
                return syntax_error(w);
            }
            let raw = cmd.get(i + 1).expect("bounds checked");
            let Some(n) = parse_int(raw) else {
                return not_an_integer(w);
            };
            expire = Some(if eq(opt, b"ex") {
                Expire::Seconds(n)
            } else if eq(opt, b"px") {
                Expire::Millis(n)
            } else if eq(opt, b"exat") {
                Expire::AtSeconds(n)
            } else {
                Expire::AtMillis(n)
            });
            i += 2;
        } else {
            return syntax_error(w);
        }
    }

    if (nx && xx) || (keep_ttl && expire.is_some()) {
        return syntax_error(w);
    }

    let expire_ms = match expire {
        None => None,
        Some(kind) => match resolve_expire(db, kind) {
            Some(ms) => Some(ms),
            None => return expire_error(w, "set"),
        },
    };

    let exists = db.exists(key);

    if (nx && exists) || (xx && !exists) {
        if get && exists {
            match db.get(key) {
                Some(v) => w.bulk(v.value()),
                None => w.null(),
            }
        } else {
            w.null();
        }
        return;
    }

    let final_expire = if keep_ttl {
        db.live_expire(key)
    } else {
        expire_ms.unwrap_or(0)
    };

    // The absolute time is already in the past: SET means "expire immediately after
    // writing", which is equivalent to deleting the key. The converted value (now,
    // possibly 0) must not be stored in the entry — 0 is the "never expires" sentinel.
    if expire_ms.is_some_and(|ms| ms <= db.now_ms()) {
        let old = db.take(key);
        if get {
            match old {
                Some(entry) => w.bulk(entry.value()),
                None => w.null(),
            }
        } else {
            w.ok();
        }
        return;
    }

    match db.set(key, value, final_expire) {
        Ok(old) => {
            if get {
                match old {
                    Some(entry) => w.bulk(entry.value()),
                    None => w.null(),
                }
            } else {
                w.ok();
            }
        }
        Err(_) => oom(w),
    }
}

fn cmd_setnx(db: &Db, cmd: &Command<'_>, w: &mut Writer<'_>) {
    if cmd.len() != 3 {
        return arity(w, "setnx");
    }
    let key = cmd.get(1).expect("arity checked");
    let value = cmd.get(2).expect("arity checked");
    if db.exists(key) {
        w.integer(0);
        return;
    }
    match db.set(key, value, 0) {
        Ok(_) => w.integer(1),
        Err(_) => oom(w),
    }
}

fn cmd_setex(db: &Db, cmd: &Command<'_>, w: &mut Writer<'_>, seconds: bool) {
    let name = if seconds { "setex" } else { "psetex" };
    if cmd.len() != 4 {
        return arity(w, name);
    }
    let key = cmd.get(1).expect("arity checked");
    let Some(ttl) = parse_int(cmd.get(2).expect("arity checked")) else {
        return not_an_integer(w);
    };
    let Some(expire_ms) = (if seconds {
        ttl.checked_mul(1000).and_then(|ms| db.expire_in_ms(ms))
    } else {
        db.expire_in_ms(ttl)
    }) else {
        return expire_error(w, name);
    };
    let value = cmd.get(3).expect("arity checked");
    match db.set(key, value, expire_ms) {
        Ok(_) => w.ok(),
        Err(_) => oom(w),
    }
}

fn cmd_getset(db: &Db, cmd: &Command<'_>, w: &mut Writer<'_>) {
    if cmd.len() != 3 {
        return arity(w, "getset");
    }
    let key = cmd.get(1).expect("arity checked");
    let value = cmd.get(2).expect("arity checked");
    match db.set(key, value, 0) {
        Ok(old) => match old {
            Some(entry) => w.bulk(entry.value()),
            None => w.null(),
        },
        Err(_) => oom(w),
    }
}

fn cmd_getdel(db: &Db, cmd: &Command<'_>, w: &mut Writer<'_>) {
    if cmd.len() != 2 {
        return arity(w, "getdel");
    }
    let key = cmd.get(1).expect("arity checked");
    match db.take(key) {
        Some(entry) => w.bulk(entry.value()),
        None => w.null(),
    }
}

fn cmd_getex(db: &Db, cmd: &Command<'_>, w: &mut Writer<'_>) {
    if cmd.len() < 2 {
        return arity(w, "getex");
    }
    let key = cmd.get(1).expect("arity checked");

    // `None` = leave the TTL unchanged; `Some(None)` = PERSIST; `Some(Some(ms))` = new expiry.
    let mut change: Option<Option<u64>> = None;
    let mut i = 2;
    while i < cmd.len() {
        let opt = cmd.get(i).expect("index in range");
        if eq(opt, b"persist") {
            if change.is_some() {
                return syntax_error(w);
            }
            change = Some(None);
            i += 1;
        } else if eq(opt, b"ex") || eq(opt, b"px") || eq(opt, b"exat") || eq(opt, b"pxat") {
            if change.is_some() || i + 1 >= cmd.len() {
                return syntax_error(w);
            }
            let Some(n) = parse_int(cmd.get(i + 1).expect("bounds checked")) else {
                return not_an_integer(w);
            };
            let kind = if eq(opt, b"ex") {
                Expire::Seconds(n)
            } else if eq(opt, b"px") {
                Expire::Millis(n)
            } else if eq(opt, b"exat") {
                Expire::AtSeconds(n)
            } else {
                Expire::AtMillis(n)
            };
            let Some(ms) = resolve_expire(db, kind) else {
                return expire_error(w, "getex");
            };
            change = Some(Some(ms));
            i += 2;
        } else {
            return syntax_error(w);
        }
    }

    let exists = match db.get(key) {
        Some(v) => {
            w.bulk(v.value());
            true
        }
        None => {
            w.null();
            false
        }
    };

    // A missing key does not change the TTL (same as Redis: reply nil, no side effects).
    if exists {
        match change {
            Some(Some(ms)) if ms <= db.now_ms() => {
                // The absolute time has passed: GETEX deletes after reading; it must not store now (0 = never expires).
                db.take(key);
            }
            Some(Some(ms)) => {
                db.set_expire_live(key, ms);
            }
            Some(None) => {
                db.set_expire_live(key, 0);
            }
            None => {}
        }
    }
}

fn cmd_append(db: &Db, cmd: &Command<'_>, w: &mut Writer<'_>) {
    if cmd.len() != 3 {
        return arity(w, "append");
    }
    let key = cmd.get(1).expect("arity checked");
    let suffix = cmd.get(2).expect("arity checked");
    match db.append(key, suffix) {
        Ok(len) => w.integer(len as i64),
        Err(_) => oom(w),
    }
}

fn cmd_strlen(db: &Db, cmd: &Command<'_>, w: &mut Writer<'_>) {
    if cmd.len() != 2 {
        return arity(w, "strlen");
    }
    let key = cmd.get(1).expect("arity checked");
    match db.get(key) {
        Some(v) => w.integer(v.len() as i64),
        None => w.integer(0),
    }
}

fn cmd_del(db: &Db, cmd: &Command<'_>, w: &mut Writer<'_>) {
    if cmd.len() < 2 {
        return arity(
            w,
            if eq(cmd.name(), b"unlink") {
                "unlink"
            } else {
                "del"
            },
        );
    }
    let mut removed = 0i64;
    for i in 1..cmd.len() {
        if db.remove(cmd.get(i).expect("index in range")) {
            removed += 1;
        }
    }
    w.integer(removed);
}

fn cmd_exists(db: &Db, cmd: &Command<'_>, w: &mut Writer<'_>) {
    if cmd.len() < 2 {
        return arity(w, "exists");
    }
    let mut count = 0i64;
    for i in 1..cmd.len() {
        if db.exists(cmd.get(i).expect("index in range")) {
            count += 1;
        }
    }
    w.integer(count);
}

fn cmd_type(db: &Db, cmd: &Command<'_>, w: &mut Writer<'_>) {
    if cmd.len() != 2 {
        return arity(w, "type");
    }
    if db.exists(cmd.get(1).expect("arity checked")) {
        w.simple(b"string");
    } else {
        w.simple(b"none");
    }
}

fn cmd_mget(db: &Db, cmd: &Command<'_>, w: &mut Writer<'_>) {
    if cmd.len() < 2 {
        return arity(w, "mget");
    }
    w.array(cmd.len() - 1);
    for i in 1..cmd.len() {
        match db.get(cmd.get(i).expect("index in range")) {
            Some(v) => w.bulk(v.value()),
            None => w.null(),
        }
    }
}

fn cmd_mset(db: &Db, cmd: &Command<'_>, w: &mut Writer<'_>) {
    if cmd.len() < 3 || cmd.len() % 2 == 0 {
        return arity(w, "mset");
    }
    for pair in 1..cmd.len() / 2 + 1 {
        let key = cmd.get(pair * 2 - 1).expect("arity checked");
        let value = cmd.get(pair * 2).expect("arity checked");
        if db.set(key, value, 0).is_err() {
            return oom(w);
        }
    }
    w.ok();
}

fn cmd_incr(db: &Db, cmd: &Command<'_>, w: &mut Writer<'_>, delta: i64) {
    let name = if delta == 1 { "incr" } else { "decr" };
    if cmd.len() != 2 {
        return arity(w, name);
    }
    let key = cmd.get(1).expect("arity checked");
    incr_reply(db.incr_by(key, delta), w);
}

fn cmd_incrby(db: &Db, cmd: &Command<'_>, w: &mut Writer<'_>) {
    if cmd.len() != 3 {
        return arity(w, "incrby");
    }
    let key = cmd.get(1).expect("arity checked");
    let Some(delta) = parse_int(cmd.get(2).expect("arity checked")) else {
        return not_an_integer(w);
    };
    incr_reply(db.incr_by(key, delta), w);
}

fn cmd_decrby(db: &Db, cmd: &Command<'_>, w: &mut Writer<'_>) {
    if cmd.len() != 3 {
        return arity(w, "decrby");
    }
    let key = cmd.get(1).expect("arity checked");
    let Some(delta) = parse_int(cmd.get(2).expect("arity checked")) else {
        return not_an_integer(w);
    };
    let Some(neg) = delta.checked_neg() else {
        return w.error(b"ERR increment or decrement would overflow");
    };
    incr_reply(db.incr_by(key, neg), w);
}

fn incr_reply(result: Result<i64, IncrError>, w: &mut Writer<'_>) {
    match result {
        Ok(v) => w.integer(v),
        Err(IncrError::NotInteger) => not_an_integer(w),
        Err(IncrError::Overflow) => w.error(b"ERR increment or decrement would overflow"),
        Err(IncrError::Oom) => oom(w),
    }
}

fn cmd_ping(cmd: &Command<'_>, w: &mut Writer<'_>) {
    match cmd.len() {
        1 => w.simple(b"PONG"),
        2 => w.bulk(cmd.get(1).expect("arity checked")),
        _ => arity(w, "ping"),
    }
}

fn cmd_echo(cmd: &Command<'_>, w: &mut Writer<'_>) {
    if cmd.len() != 2 {
        return arity(w, "echo");
    }
    w.bulk(cmd.get(1).expect("arity checked"));
}

fn cmd_quit(cmd: &Command<'_>, w: &mut Writer<'_>, ctx: &mut ConnCtx) {
    if cmd.len() != 1 {
        return arity(w, "quit");
    }
    w.ok();
    ctx.closing = true;
}

fn cmd_select(cmd: &Command<'_>, w: &mut Writer<'_>) {
    if cmd.len() != 2 {
        return arity(w, "select");
    }
    let Some(idx) = parse_int(cmd.get(1).expect("arity checked")) else {
        return not_an_integer(w);
    };
    if idx == 0 {
        w.ok();
    } else {
        w.error(b"ERR DB index is out of range");
    }
}

fn cmd_auth(w: &mut Writer<'_>) {
    w.error(
        b"ERR Client sent AUTH, but no password is set. \
          Did you mean AUTH <username> <password>?",
    );
}

fn cmd_hello(cmd: &Command<'_>, w: &mut Writer<'_>, ctx: &mut ConnCtx) {
    let mut proto = ctx.version;
    let mut setname: Option<&[u8]> = None;
    let mut i = 1;

    if cmd.len() > 1 {
        let Some(v) = parse_int(cmd.get(1).expect("index in range")) else {
            return w.error(b"NOPROTO unsupported protocol version");
        };
        proto = match v {
            2 => RespVersion::V2,
            3 => RespVersion::V3,
            _ => return w.error(b"NOPROTO unsupported protocol version"),
        };
        i = 2;
    }

    while i < cmd.len() {
        let opt = cmd.get(i).expect("index in range");
        if eq(opt, b"auth") {
            // No requirepass configured: AUTH always reports the same error (same as Redis).
            return cmd_auth(w);
        } else if eq(opt, b"setname") {
            if i + 1 >= cmd.len() {
                return syntax_error(w);
            }
            setname = Some(cmd.get(i + 1).expect("bounds checked"));
            i += 2;
        } else {
            return syntax_error(w);
        }
    }

    ctx.version = proto;
    if let Some(n) = setname {
        ctx.name = n.to_vec();
    }
    w.set_version(proto);

    w.map(7);
    w.bulk(b"server");
    w.bulk(b"chilux");
    w.bulk(b"version");
    w.bulk(env!("CARGO_PKG_VERSION").as_bytes());
    w.bulk(b"proto");
    w.integer(match proto {
        RespVersion::V2 => 2,
        RespVersion::V3 => 3,
    });
    w.bulk(b"id");
    w.integer(ctx.id as i64);
    w.bulk(b"mode");
    w.bulk(b"standalone");
    w.bulk(b"role");
    w.bulk(b"master");
    w.bulk(b"modules");
    w.array(0);
}

fn cmd_client(cmd: &Command<'_>, w: &mut Writer<'_>, ctx: &mut ConnCtx) {
    if cmd.len() < 2 {
        return arity(w, "client");
    }
    let sub = cmd.get(1).expect("arity checked");

    if eq(sub, b"id") {
        if cmd.len() != 2 {
            return arity(w, "client|id");
        }
        w.integer(ctx.id as i64);
    } else if eq(sub, b"setname") {
        if cmd.len() != 3 {
            return arity(w, "client|setname");
        }
        ctx.name = cmd.get(2).expect("arity checked").to_vec();
        w.ok();
    } else if eq(sub, b"getname") {
        if cmd.len() != 2 {
            return arity(w, "client|getname");
        }
        w.bulk(&ctx.name);
    } else if eq(sub, b"setinfo") {
        if cmd.len() != 4 {
            return arity(w, "client|setinfo");
        }
        w.ok();
    } else if eq(sub, b"info") {
        if cmd.len() != 2 {
            return arity(w, "client|info");
        }
        let line = format!(
            "id={} addr={} laddr={} fd=0 name={} age=0 idle=0 flags=N db=0 \
             sub=0 psub=0 ssub=0 multi=-1 watch=0 qbuf=0 qbuf-free=0 argv-mem=0 \
             multi-mem=0 rbs=0 rbp=0 obl=0 oll=0 omem=0 tot-mem=0 events=r \
             cmd=client|info user=default redir=-1 resp={} \
             lib-name= lib-ver=",
            ctx.id,
            ctx.peer,
            ctx.local,
            String::from_utf8_lossy(&ctx.name),
            match ctx.version {
                RespVersion::V2 => 2,
                RespVersion::V3 => 3,
            }
        );
        w.bulk(line.as_bytes());
    } else {
        let mut msg = Vec::with_capacity(96);
        msg.extend_from_slice(b"ERR Unknown subcommand or wrong number of arguments for '");
        msg.extend_from_slice(sub);
        msg.extend_from_slice(b"'. Try CLIENT HELP.");
        w.error(&msg);
    }
}

fn cmd_command(cmd: &Command<'_>, w: &mut Writer<'_>) {
    match cmd.get(1) {
        None => w.array(0),
        Some(sub) if eq(sub, b"count") => w.integer(48),
        Some(sub) if eq(sub, b"docs") || eq(sub, b"info") => w.map(0),
        Some(_) => w.array(0),
    }
}

/// Parameter names that `CONFIG GET` can return (kept in sync with the `maxmemory` and `INFO` implementations).
const CONFIG_NAMES: &[&str] = &[
    "maxmemory",
    "maxmemory-policy",
    "maxmemory-samples",
    "save",
    "appendonly",
    "appendfsync",
    "appendfilename",
    "bind",
    "port",
    "databases",
    "timeout",
    "tcp-keepalive",
    "hz",
    "protected-mode",
    "daemonize",
    "logfile",
    "dir",
    "dbfilename",
    "requirepass",
    "proto-max-bulk-len",
    "io-threads",
    "list-max-listpack-size",
    "unixsocket",
    "slowlog-log-slower-than",
    "slowlog-max-len",
];

fn cmd_slowlog(db: &Db, cmd: &Command<'_>, w: &mut Writer<'_>) {
    if cmd.len() < 2 {
        return arity(w, "slowlog");
    }
    let sub = cmd.get(1).expect("arity checked");
    if eq(sub, b"get") {
        if cmd.len() > 3 {
            return arity(w, "slowlog|get");
        }
        let count = match cmd.get(2) {
            None => 10,
            Some(raw) => match parse_int(raw) {
                Some(n) if n < 0 => usize::MAX,
                Some(n) => n as usize,
                None => return not_an_integer(w),
            },
        };
        let entries = db.slowlog_entries(count);
        w.array(entries.len());
        for entry in entries {
            w.array(6);
            w.integer(entry.id as i64);
            w.integer(entry.timestamp as i64);
            w.integer(entry.duration_us as i64);
            w.array(entry.args.len());
            for arg in &entry.args {
                w.bulk(arg);
            }
            w.bulk(entry.peer.as_bytes());
            w.bulk(entry.name.as_bytes());
        }
        return;
    }
    if eq(sub, b"len") {
        if cmd.len() != 2 {
            return arity(w, "slowlog|len");
        }
        return w.integer(db.slowlog_len() as i64);
    }
    if eq(sub, b"reset") {
        if cmd.len() != 2 {
            return arity(w, "slowlog|reset");
        }
        db.slowlog_reset();
        return w.ok();
    }
    if eq(sub, b"help") {
        let help: [&[u8]; 4] = [
            b"SLOWLOG GET [count] -- Return the slow log entries, newest first.",
            b"SLOWLOG LEN -- Return the number of entries.",
            b"SLOWLOG RESET -- Clear the slow log.",
            b"SLOWLOG HELP -- Show this help.",
        ];
        w.array(help.len());
        for line in help {
            w.simple(line);
        }
        return;
    }
    let mut msg = Vec::with_capacity(80);
    msg.extend_from_slice(b"ERR Unknown subcommand or wrong number of arguments for '");
    msg.extend_from_slice(sub);
    msg.extend_from_slice(b"'. Try SLOWLOG HELP.");
    w.error(&msg);
}

fn cmd_config(db: &Db, cmd: &Command<'_>, w: &mut Writer<'_>) {
    if cmd.len() < 2 {
        return arity(w, "config");
    }
    let sub = cmd.get(1).expect("arity checked");
    if eq(sub, b"get") {
        if cmd.len() < 3 {
            return arity(w, "config|get");
        }
        let mut pairs: Vec<(String, String)> = Vec::new();
        for i in 2..cmd.len() {
            let pattern = cmd.get(i).expect("index in range");
            for name in CONFIG_NAMES {
                if glob_match(pattern, name.as_bytes()) && !pairs.iter().any(|(n, _)| n == name) {
                    if let Some(value) = config_value(db, name) {
                        pairs.push(((*name).to_owned(), value));
                    }
                }
            }
        }
        w.array(pairs.len() * 2);
        for (name, value) in pairs {
            w.bulk(name.as_bytes());
            w.bulk(value.as_bytes());
        }
        return;
    }
    if eq(sub, b"set") {
        if cmd.len() < 4 || (cmd.len() - 2) % 2 != 0 {
            return arity(w, "config|set");
        }
        let mut i = 2;
        while i < cmd.len() {
            let name = cmd.get(i).expect("index in range");
            let value = cmd.get(i + 1).expect("bounds checked");
            if eq(name, b"maxmemory") {
                let Some(limit) = parse_memory(value) else {
                    return invalid_config(w, "maxmemory", value);
                };
                db.set_memory_limit(limit);
            } else if eq(name, b"maxmemory-policy") {
                let Ok(policy) = std::str::from_utf8(value)
                    .map_err(|_| ())
                    .and_then(|s| s.parse::<EvictionPolicy>().map_err(|_| ()))
                else {
                    return invalid_config(w, "maxmemory-policy", value);
                };
                db.set_policy(policy);
            } else if eq(name, b"slowlog-log-slower-than") {
                let Some(value) = parse_int(value) else {
                    return not_an_integer(w);
                };
                db.set_slowlog_threshold(value);
            } else if eq(name, b"slowlog-max-len") {
                let Some(value) = parse_int(value) else {
                    return not_an_integer(w);
                };
                if value < 0 {
                    return invalid_config(w, "slowlog-max-len", value.to_string().as_bytes());
                }
                db.set_slowlog_max_len(value as usize);
            } else if eq(name, b"appendonly")
                || eq(name, b"appendfsync")
                || eq(name, b"appendfilename")
                || eq(name, b"dir")
                || eq(name, b"dbfilename")
                || eq(name, b"save")
            {
                // These are read-only at runtime: the journal is opened once at startup,
                // and changing the file names or directory underneath it would split the
                // data set.
                return w.error(b"ERR this parameter is fixed at startup");
            } else if CONFIG_NAMES.iter().any(|n| eq(name, n.as_bytes())) {
                // The remaining parameters accept writes but do not change behavior.
            } else {
                let mut msg = Vec::with_capacity(80);
                msg.extend_from_slice(
                    b"ERR Unknown option or number of arguments for CONFIG SET - '",
                );
                msg.extend_from_slice(name);
                msg.extend_from_slice(b"'");
                return w.error(&msg);
            }
            i += 2;
        }
        return w.ok();
    }
    if eq(sub, b"resetstat") {
        db.reset_stats();
        return w.ok();
    }
    if eq(sub, b"rewrite") {
        return w.error(b"ERR The server is running without a config file");
    }
    let mut msg = Vec::with_capacity(64);
    msg.extend_from_slice(b"ERR Unknown subcommand or wrong number of arguments for '");
    msg.extend_from_slice(sub);
    msg.extend_from_slice(b"'. Try CONFIG HELP.");
    w.error(&msg);
}

fn invalid_config(w: &mut Writer<'_>, name: &str, value: &[u8]) {
    let msg = format!(
        "ERR Invalid argument '{}' for CONFIG SET '{}'",
        String::from_utf8_lossy(value),
        name
    );
    w.error(msg.as_bytes());
}

fn config_value(db: &Db, name: &str) -> Option<String> {
    let value = match name {
        "maxmemory" => db.memory_limit().to_string(),
        "maxmemory-policy" => db.policy().to_string(),
        "maxmemory-samples" => "8".to_owned(),
        "save" => String::new(),
        "appendonly" => match db.persistence() {
            Some(p) if p.aof_enabled() => "yes".to_owned(),
            _ => "no".to_owned(),
        },
        "appendfsync" => db.persistence().map_or_else(
            || "everysec".to_owned(),
            |p| {
                crate::persist::FsyncPolicy::from_u8(p.status.aof_policy.load(Ordering::Relaxed))
                    .to_string()
            },
        ),
        "appendfilename" => db.persistence().map_or_else(
            || "appendonly.aof".to_owned(),
            |p| p.cfg.appendfilename.clone(),
        ),
        "bind" => "0.0.0.0".to_owned(),
        "port" => db.port().to_string(),
        "databases" => "1".to_owned(),
        "timeout" => "0".to_owned(),
        "tcp-keepalive" => "300".to_owned(),
        "hz" => "10".to_owned(),
        "protected-mode" => "no".to_owned(),
        "daemonize" => "no".to_owned(),
        "logfile" => String::new(),
        "dir" => db
            .persistence()
            .map_or_else(|| ".".to_owned(), |p| p.cfg.dir.display().to_string()),
        "dbfilename" => db
            .persistence()
            .map_or_else(|| "dump.rdb".to_owned(), |p| p.cfg.dbfilename.clone()),
        "requirepass" => String::new(),
        "proto-max-bulk-len" => "536870912".to_owned(),
        "io-threads" => db.threads().to_string(),
        "list-max-listpack-size" => "128".to_owned(),
        "unixsocket" => String::new(),
        "slowlog-log-slower-than" => db.slowlog_threshold_us().to_string(),
        "slowlog-max-len" => db.slowlog_max_len().to_string(),
        _ => return None,
    };
    Some(value)
}

fn cmd_dbsize(db: &Db, cmd: &Command<'_>, w: &mut Writer<'_>) {
    if cmd.len() != 1 {
        return arity(w, "dbsize");
    }
    w.integer(db.len() as i64);
}

fn cmd_flush(db: &Db, cmd: &Command<'_>, w: &mut Writer<'_>, name: &str) {
    if cmd.len() > 2 {
        return arity(w, name);
    }
    db.flush();
    w.ok();
}

/// Time unit for the EXPIRE family.
#[derive(Debug, Clone, Copy)]
enum ExpireUnit {
    /// Relative seconds.
    Seconds,
    /// Relative milliseconds.
    Millis,
    /// Unix seconds.
    AtSeconds,
    /// Unix milliseconds.
    AtMillis,
}

impl ExpireUnit {
    fn name(self) -> &'static str {
        match self {
            Self::Seconds => "expire",
            Self::Millis => "pexpire",
            Self::AtSeconds => "expireat",
            Self::AtMillis => "pexpireat",
        }
    }
}

fn cmd_expire(db: &Db, cmd: &Command<'_>, w: &mut Writer<'_>, unit: ExpireUnit) {
    let name = unit.name();
    if cmd.len() < 3 {
        return arity(w, name);
    }
    let key = cmd.get(1).expect("arity checked");
    let Some(raw) = parse_int(cmd.get(2).expect("arity checked")) else {
        return not_an_integer(w);
    };

    let mut opts = ExpireOpts::default();
    let mut i = 3;
    while i < cmd.len() {
        let opt = cmd.get(i).expect("index in range");
        if eq(opt, b"nx") {
            opts.nx = true;
        } else if eq(opt, b"xx") {
            opts.xx = true;
        } else if eq(opt, b"gt") {
            opts.gt = true;
        } else if eq(opt, b"lt") {
            opts.lt = true;
        } else {
            return syntax_error(w);
        }
        i += 1;
    }
    if opts.nx && (opts.xx || opts.gt || opts.lt) {
        return w.error(b"ERR NX and XX, GT or LT options at the same time are not compatible");
    }
    if opts.gt && opts.lt {
        return w.error(b"ERR GT and LT options at the same time are not compatible");
    }

    let now = db.now_ms();
    let when = match unit {
        ExpireUnit::Millis => {
            if raw <= 0 {
                now
            } else {
                now.saturating_add(raw as u64)
            }
        }
        ExpireUnit::Seconds => {
            let Some(ms) = raw.checked_mul(1000) else {
                return expire_error(w, name);
            };
            if ms <= 0 {
                now
            } else {
                now.saturating_add(ms as u64)
            }
        }
        ExpireUnit::AtMillis => db.expire_at_unix_ms_raw(raw),
        ExpireUnit::AtSeconds => {
            let Some(ms) = raw.checked_mul(1000) else {
                return expire_error(w, name);
            };
            db.expire_at_unix_ms_raw(ms)
        }
    };

    w.integer(db.expire_conditionally(key, when, opts) as i64);
}

fn cmd_ttl(db: &Db, cmd: &Command<'_>, w: &mut Writer<'_>, millis: bool) {
    let name = if millis { "pttl" } else { "ttl" };
    if cmd.len() != 2 {
        return arity(w, name);
    }
    match db.ttl_status(cmd.get(1).expect("arity checked")) {
        TtlStatus::Missing => w.integer(-2),
        TtlStatus::NoExpire => w.integer(-1),
        TtlStatus::Millis(ms) => {
            let value = if millis {
                ms as i64
            } else {
                (ms.saturating_add(500) / 1000) as i64
            };
            w.integer(value)
        }
    }
}

fn cmd_persist(db: &Db, cmd: &Command<'_>, w: &mut Writer<'_>) {
    if cmd.len() != 2 {
        return arity(w, "persist");
    }
    w.integer(db.persist(cmd.get(1).expect("arity checked")) as i64);
}

fn cmd_rename(db: &Db, cmd: &Command<'_>, w: &mut Writer<'_>, nx: bool) {
    let name = if nx { "renamenx" } else { "rename" };
    if cmd.len() != 3 {
        return arity(w, name);
    }
    let src = cmd.get(1).expect("arity checked");
    let dst = cmd.get(2).expect("arity checked");
    match db.rename(src, dst, nx) {
        RenameOutcome::Renamed => {
            if nx {
                w.integer(1);
            } else {
                w.ok();
            }
        }
        RenameOutcome::DestinationExists => w.integer(0),
        RenameOutcome::NoSource => w.error(b"ERR no such key"),
        RenameOutcome::Oom => oom(w),
    }
}

fn cmd_randomkey(db: &Db, cmd: &Command<'_>, w: &mut Writer<'_>) {
    if cmd.len() != 1 {
        return arity(w, "randomkey");
    }
    match db.random_key() {
        Some(key) => w.bulk(&key),
        None => w.null(),
    }
}

fn cmd_keys(db: &Db, cmd: &Command<'_>, w: &mut Writer<'_>) {
    if cmd.len() != 2 {
        return arity(w, "keys");
    }
    let pattern = cmd.get(1).expect("arity checked");
    let keys = db.keys();
    let matched: Vec<&[u8]> = keys
        .iter()
        .map(Vec::as_slice)
        .filter(|k| glob_match(pattern, k))
        .collect();
    w.array(matched.len());
    for key in matched {
        w.bulk(key);
    }
}

fn cmd_scan(db: &Db, cmd: &Command<'_>, w: &mut Writer<'_>) {
    if cmd.len() < 2 {
        return arity(w, "scan");
    }
    let Some(cursor) = parse_u64(cmd.get(1).expect("arity checked")) else {
        return w.error(b"ERR invalid cursor");
    };

    let mut pattern: &[u8] = b"*";
    let mut count = 10usize;
    let mut type_filter: Option<&[u8]> = None;
    let mut i = 2;
    while i < cmd.len() {
        let opt = cmd.get(i).expect("index in range");
        if eq(opt, b"match") {
            if i + 1 >= cmd.len() {
                return syntax_error(w);
            }
            pattern = cmd.get(i + 1).expect("bounds checked");
            i += 2;
        } else if eq(opt, b"count") {
            if i + 1 >= cmd.len() {
                return syntax_error(w);
            }
            let Some(n) = parse_int(cmd.get(i + 1).expect("bounds checked")) else {
                return not_an_integer(w);
            };
            if n < 1 {
                return syntax_error(w);
            }
            count = n.min(1_000_000) as usize;
            i += 2;
        } else if eq(opt, b"type") {
            if i + 1 >= cmd.len() {
                return syntax_error(w);
            }
            type_filter = Some(cmd.get(i + 1).expect("bounds checked"));
            i += 2;
        } else {
            return syntax_error(w);
        }
    }

    let (next, keys) = db.scan(cursor, count);
    let matches_type = type_filter.is_none_or(|t| eq(t, b"string"));
    let mut out = Vec::with_capacity(keys.len());
    for key in keys {
        if matches_type && glob_match(pattern, &key) {
            out.push(key);
        }
    }

    let mut buf = [0u8; 20];
    w.array(2);
    w.bulk(fmt_u64(next, &mut buf));
    w.array(out.len());
    for key in &out {
        w.bulk(key);
    }
}

fn cmd_save(db: &Db, cmd: &Command<'_>, w: &mut Writer<'_>) {
    if cmd.len() != 1 {
        return arity(w, "save");
    }
    let Some(persistence) = db.persistence() else {
        return w.error(b"ERR persistence is not configured");
    };
    let started = std::time::Instant::now();
    match crate::persist::write_snapshot(db, &persistence.cfg) {
        Ok(_) => {
            record_save(
                &persistence.status,
                started.elapsed().as_millis() as u64,
                true,
            );
            w.ok();
        }
        Err(err) => {
            record_save(
                &persistence.status,
                started.elapsed().as_millis() as u64,
                false,
            );
            w.error(format!("ERR {err}").as_bytes());
        }
    }
}

fn cmd_bgsave(db: &Db, cmd: &Command<'_>, w: &mut Writer<'_>) {
    if cmd.len() != 1 {
        return arity(w, "bgsave");
    }
    let Some(persistence) = db.persistence() else {
        return w.error(b"ERR persistence is not configured");
    };
    if persistence
        .status
        .bgsave_in_progress
        .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
        .is_err()
    {
        return w.error(b"ERR Background save already in progress");
    }
    let Some(db) = persistence.db() else {
        persistence
            .status
            .bgsave_in_progress
            .store(false, Ordering::Release);
        return w.error(b"ERR persistence is not ready");
    };
    let cfg = persistence.cfg.clone();
    let status = Arc::clone(&persistence.status);
    std::thread::Builder::new()
        .name("chilux-bgsave".into())
        .spawn(move || {
            let started = std::time::Instant::now();
            let ok = crate::persist::write_snapshot(&db, &cfg).is_ok();
            record_save(&status, started.elapsed().as_millis() as u64, ok);
            status.bgsave_in_progress.store(false, Ordering::Release);
        })
        .ok();
    w.simple(b"Background saving started");
}

fn record_save(status: &crate::persist::PersistStatus, duration_ms: u64, ok: bool) {
    status.last_save_ok.store(ok, Ordering::Relaxed);
    status.last_save_ms.store(duration_ms, Ordering::Relaxed);
    if ok {
        status.saves.fetch_add(1, Ordering::Relaxed);
        status.last_save_unix.store(
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map_or(0, |d| d.as_secs()),
            Ordering::Relaxed,
        );
    }
}

fn cmd_lastsave(db: &Db, cmd: &Command<'_>, w: &mut Writer<'_>) {
    if cmd.len() != 1 {
        return arity(w, "lastsave");
    }
    let last = db
        .persistence()
        .map_or(0, |p| p.status.last_save_unix.load(Ordering::Relaxed));
    w.integer(last as i64);
}

fn cmd_replicaof(db: &Db, cmd: &Command<'_>, w: &mut Writer<'_>) {
    if cmd.len() != 3 {
        return arity(w, "replicaof");
    }
    let Some(replication) = db.replication().cloned() else {
        return w.error(b"ERR replication is not configured");
    };
    let host = cmd.get(1).expect("arity checked");
    let port = cmd.get(2).expect("arity checked");
    if eq(host, b"no") && eq(port, b"one") {
        replication.replicaof_no_one();
        return w.ok();
    }
    let Some(port) = parse_int(port).and_then(|p| u16::try_from(p).ok()) else {
        return w.error(b"ERR Invalid master port");
    };
    let host = String::from_utf8_lossy(host).into_owned();
    match replication.replicaof(&host, port) {
        Ok(()) => w.ok(),
        Err(err) => w.error(format!("ERR {err}").as_bytes()),
    }
}

fn cmd_psync(db: &Db, cmd: &Command<'_>, w: &mut Writer<'_>, ctx: &mut ConnCtx) {
    if cmd.len() != 3 {
        return arity(w, "psync");
    }
    if db.replication().is_none() {
        return w.error(b"ERR replication is not configured");
    }
    let replid = String::from_utf8_lossy(cmd.get(1).expect("arity checked")).into_owned();
    let Some(offset) = parse_int(cmd.get(2).expect("arity checked")) else {
        return w.error(b"ERR value is not an integer or out of range");
    };
    ctx.psync = Some(PsyncRequest { replid, offset });
}

fn cmd_replconf(cmd: &Command<'_>, w: &mut Writer<'_>) {
    if cmd.len() < 3 {
        return arity(w, "replconf");
    }
    // Replicas send `REPLCONF listening-port` / `capa` before PSYNC, and `ACK` for the
    // offsets this implementation does not require. Accept all of them.
    w.ok();
}

fn cmd_info(db: &Db, cmd: &Command<'_>, w: &mut Writer<'_>) {
    let requested: Vec<&[u8]> = (1..cmd.len())
        .map(|i| cmd.get(i).expect("index in range"))
        .collect();
    let sections = info_sections(db);
    let mut out = String::with_capacity(2048);
    for (name, body) in &sections {
        let wanted = if requested.is_empty() {
            true
        } else {
            requested.iter().any(|r| {
                eq(r, name.as_bytes()) || eq(r, b"all") || eq(r, b"everything") || eq(r, b"default")
            })
        };
        if wanted {
            out.push_str("# ");
            out.push_str(name);
            out.push_str("\r\n");
            out.push_str(body);
            out.push_str("\r\n");
        }
    }
    w.bulk(out.as_bytes());
}

fn info_sections(db: &Db) -> Vec<(&'static str, String)> {
    let stats = db.stats();
    let breakdown = db.memory_breakdown();
    let used = breakdown.total();
    let peak = db.note_memory_peak(used);
    let limit = db.memory_limit();
    let rss = crate::sys::resident_memory();
    let total_mem = crate::sys::total_memory();
    let (sys_cpu, user_cpu) = crate::sys::cpu_times();
    let uptime = db.uptime().as_secs();
    let keys = db.len();
    let expires = db.expires_count();
    let executable = std::env::current_exe()
        .map(|p| p.display().to_string())
        .unwrap_or_default();
    let now_usec = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_micros());
    let bench = crate::sys::human_bytes;
    let peak_perc = if peak == 0 {
        100.0
    } else {
        used as f64 * 100.0 / peak as f64
    };
    let frag = if used == 0 {
        0.0
    } else {
        rss as f64 / used as f64
    };

    let server = format!(
        "redis_version:7.2.0\r\nchilux_version:{}\r\nredis_git_sha1:00000000\r\n\
         redis_git_dirty:0\r\nredis_build_id:0\r\nredis_mode:standalone\r\n\
         os:{} {}\r\narch_bits:{}\r\nmultiplexing_api:{}\r\n\
         atomicvar_api:atomic-builtin\r\nprocess_id:{}\r\nprocess_supervised:no\r\n\
         run_id:{}\r\ntcp_port:{}\r\nserver_time_usec:{}\r\nuptime_in_seconds:{}\r\n\
         uptime_in_days:{}\r\nhz:10\r\nconfigured_hz:10\r\nlru_clock:0\r\n\
         executable:{}\r\nconfig_file:\r\nio_threads_active:{}\r\n",
        env!("CARGO_PKG_VERSION"),
        std::env::consts::OS,
        std::env::consts::ARCH,
        usize::BITS,
        db.backend_name(),
        std::process::id(),
        db.run_id(),
        db.port(),
        now_usec,
        uptime,
        uptime / 86_400,
        executable,
        u8::from(db.threads() > 1),
    );

    let clients = format!(
        "connected_clients:{}\r\ncluster_connections:0\r\nmaxclients:10000\r\n\
         client_recent_max_input_buffer:0\r\nclient_recent_max_output_buffer:0\r\n\
         blocked_clients:0\r\ntracking_clients:0\r\nclients_in_timeout_table:0\r\n",
        stats.connected_clients,
    );

    let memory = format!(
        "used_memory:{}\r\nused_memory_human:{}\r\nused_memory_rss:{}\r\n\
         used_memory_rss_human:{}\r\nused_memory_peak:{}\r\nused_memory_peak_human:{}\r\n\
         used_memory_peak_perc:{:.2}%\r\nused_memory_overhead:0\r\n\
         used_memory_startup:0\r\nused_memory_dataset:{}\r\nused_memory_dataset_perc:100.00%\r\n\
         allocator_allocated:{}\r\nallocator_active:{}\r\nallocator_resident:{}\r\n\
         total_system_memory:{}\r\ntotal_system_memory_human:{}\r\n\
         maxmemory:{}\r\nmaxmemory_human:{}\r\nmaxmemory_policy:{}\r\n\
         mem_fragmentation_ratio:{:.2}\r\nmem_not_counted_for_evict:0\r\n\
         mem_replication_backlog:0\r\nmem_clients_slaves:0\r\nmem_clients_normal:0\r\n\
         mem_aof_buffer:0\r\nmem_allocator:{}\r\nactive_defrag_running:0\r\n\
         lazyfree_pending_objects:0\r\nlazyfreed_objects:0\r\n",
        used,
        bench(used),
        rss,
        bench(rss),
        peak,
        bench(peak),
        peak_perc,
        used,
        used,
        used,
        rss,
        total_mem,
        bench(total_mem),
        limit,
        bench(limit),
        db.policy(),
        frag,
        crate::metrics::allocator_name(),
    );

    let persistence = if let Some(p) = db.persistence() {
        let status = &p.status;
        let ok = |v: bool| if v { "ok" } else { "err" };
        format!(
            "loading:0\r\nasync_loading:0\r\nrdb_changes_since_last_save:0\r\n\
             rdb_bgsave_in_progress:{}\r\nrdb_last_save_time:{}\r\n\
             rdb_last_bgsave_status:{}\r\nrdb_last_bgsave_time_sec:{}\r\n\
             rdb_current_bgsave_time_sec:-1\r\nrdb_saves:{}\r\n\
             aof_enabled:{}\r\naof_rewrite_in_progress:0\r\naof_rewrite_scheduled:0\r\n\
             aof_last_rewrite_time_sec:-1\r\naof_current_rewrite_time_sec:-1\r\n\
             aof_last_bgrewrite_status:ok\r\naof_last_write_status:{}\r\n\
             aof_rewrites:0\r\naof_fsync_policy:{}\r\naof_current_size:{}\r\n\
             aof_total_fsyncs:{}\r\n",
            u8::from(status.bgsave_in_progress.load(Ordering::Relaxed)),
            status.last_save_unix.load(Ordering::Relaxed),
            ok(status.last_save_ok.load(Ordering::Relaxed)),
            status.last_save_ms.load(Ordering::Relaxed) / 1000,
            status.saves.load(Ordering::Relaxed),
            u8::from(status.aof_enabled.load(Ordering::Relaxed)),
            ok(status.aof_ok.load(Ordering::Relaxed)),
            crate::persist::FsyncPolicy::from_u8(status.aof_policy.load(Ordering::Relaxed)),
            status.aof_bytes.load(Ordering::Relaxed),
            status.aof_fsyncs.load(Ordering::Relaxed),
        )
    } else {
        "loading:0\r\nasync_loading:0\r\nrdb_changes_since_last_save:0\r\n\
         rdb_bgsave_in_progress:0\r\nrdb_last_save_time:0\r\nrdb_last_bgsave_status:ok\r\n\
         rdb_last_bgsave_time_sec:-1\r\nrdb_current_bgsave_time_sec:-1\r\nrdb_saves:0\r\n\
         aof_enabled:0\r\naof_rewrite_in_progress:0\r\naof_rewrite_scheduled:0\r\n\
         aof_last_rewrite_time_sec:-1\r\naof_current_rewrite_time_sec:-1\r\n\
         aof_last_bgrewrite_status:ok\r\naof_last_write_status:ok\r\naof_rewrites:0\r\n"
            .to_owned()
    };

    let stats_body = format!(
        "total_connections_received:{}\r\ntotal_commands_processed:{}\r\n\
         instantaneous_ops_per_sec:{}\r\ntotal_net_input_bytes:{}\r\ntotal_net_output_bytes:{}\r\n\
         instantaneous_input_kbps:0.00\r\ninstantaneous_output_kbps:0.00\r\n\
         rejected_connections:0\r\nsync_full:0\r\nsync_partial_ok:0\r\nsync_partial_err:0\r\n\
         expired_keys:{}\r\nexpired_stale_perc:0.00\r\nexpire_cycle_cpu_milliseconds:0\r\n\
         evicted_keys:{}\r\nevicted_clients:0\r\nkeyspace_hits:{}\r\nkeyspace_misses:{}\r\n\
         pubsub_channels:0\r\npubsub_patterns:0\r\nlatest_fork_usec:0\r\ntotal_forks:0\r\n\
         total_error_replies:0\r\ntotal_reads_processed:{}\r\ntotal_writes_processed:{}\r\n\
         io_threaded_reads_processed:0\r\nio_threaded_writes_processed:0\r\n",
        stats.total_connections,
        stats.total_commands,
        db.ops_per_sec(),
        stats.net_input_bytes,
        stats.net_output_bytes,
        stats.expired_keys,
        stats.evicted_keys,
        stats.keyspace_hits,
        stats.keyspace_misses,
        stats.reads_processed,
        stats.writes_processed,
    );

    let replication = if let Some(repl) = db.replication() {
        if let Some((host, port)) = repl.master() {
            format!(
                "role:slave\r\nmaster_host:{host}\r\nmaster_port:{port}\r\n\
                 master_link_status:{}\r\nmaster_last_io_seconds_ago:-1\r\n\
                 master_sync_in_progress:0\r\nslave_read_only:0\r\n\
                 slave_repl_offset:{}\r\nconnected_slaves:0\r\n\
                 master_replid:{}\r\nmaster_repl_offset:{}\r\n\
                 repl_backlog_active:1\r\nrepl_backlog_size:1048576\r\n\
                 repl_backlog_first_byte_offset:{}\r\nrepl_backlog_histlen:{}\r\n",
                if repl.link_up() { "up" } else { "down" },
                repl.slave_offset(),
                repl.replid(),
                repl.offset(),
                repl.backlog_start(),
                repl.backlog_len(),
            )
        } else {
            format!(
                "role:master\r\nconnected_slaves:{}\r\nmaster_failover_state:no-failover\r\n\
                 master_replid:{}\r\nmaster_replid2:0000000000000000000000000000000000000000\r\n\
                 master_repl_offset:{}\r\nsecond_repl_offset:-1\r\nrepl_backlog_active:1\r\n\
                 repl_backlog_size:1048576\r\nrepl_backlog_first_byte_offset:{}\r\n\
                 repl_backlog_histlen:{}\r\n",
                repl.connected_replicas(),
                repl.replid(),
                repl.offset(),
                repl.backlog_start(),
                repl.backlog_len(),
            )
        }
    } else {
        "role:master\r\nconnected_slaves:0\r\nmaster_failover_state:no-failover\r\n\
         master_replid:0000000000000000000000000000000000000000\r\n\
         master_replid2:0000000000000000000000000000000000000000\r\n\
         master_repl_offset:0\r\nsecond_repl_offset:-1\r\nrepl_backlog_active:0\r\n\
         repl_backlog_size:1048576\r\nrepl_backlog_first_byte_offset:0\r\n\
         repl_backlog_histlen:0\r\n"
            .to_owned()
    };

    let cpu = format!(
        "used_cpu_sys:{sys_cpu:.6}\r\nused_cpu_user:{user_cpu:.6}\r\n\
         used_cpu_sys_children:0.000000\r\nused_cpu_user_children:0.000000\r\n"
    );

    let keyspace = if keys == 0 {
        String::new()
    } else {
        format!("db0:keys={keys},expires={expires},avg_ttl=0\r\n")
    };

    vec![
        ("Server", server),
        ("Clients", clients),
        ("Memory", memory),
        ("Persistence", persistence.to_owned()),
        ("Stats", stats_body),
        ("Replication", replication.to_owned()),
        ("CPU", cpu),
        ("Cluster", "cluster_enabled:0\r\n".to_owned()),
        ("Keyspace", keyspace),
    ]
}

fn cmd_debug(db: &Db, cmd: &Command<'_>, w: &mut Writer<'_>) {
    if cmd.len() < 2 {
        return arity(w, "debug");
    }
    let sub = cmd.get(1).expect("arity checked");

    if eq(sub, b"sleep") {
        if cmd.len() != 3 {
            return arity(w, "debug|sleep");
        }
        let Some(secs) = parse_float(cmd.get(2).expect("arity checked")) else {
            return w.error(b"ERR value is not a valid float");
        };
        if secs > 0.0 && secs.is_finite() {
            std::thread::sleep(Duration::from_secs_f64(secs.min(3600.0)));
        }
        w.ok();
    } else if eq(sub, b"jmap") {
        w.ok();
    } else if eq(sub, b"set-active-expire") {
        if cmd.len() != 3 {
            return arity(w, "debug|set-active-expire");
        }
        let Some(v) = parse_int(cmd.get(2).expect("arity checked")) else {
            return w.error(b"ERR Invalid argument");
        };
        match v {
            0 => {
                db.set_active_expire(false);
                w.ok();
            }
            1 => {
                db.set_active_expire(true);
                w.ok();
            }
            _ => w.error(b"ERR Invalid argument"),
        }
    } else if eq(sub, b"object") {
        if cmd.len() != 3 {
            return arity(w, "debug|object");
        }
        let key = cmd.get(2).expect("arity checked");
        match db.get(key) {
            Some(v) => {
                let line = format!(
                    "Value at:0x0 refcount:1 encoding:raw serializedlength:{} \
                     lru:0 lru_seconds_idle:0",
                    v.len()
                );
                w.simple(line.as_bytes());
            }
            None => w.error(b"ERR no such key"),
        }
    } else {
        let mut msg = Vec::with_capacity(80);
        msg.extend_from_slice(
            b"ERR DEBUG subcommand must be one of: SLEEP, JMAP, \
                                SET-ACTIVE-EXPIRE, OBJECT",
        );
        w.error(&msg);
    }
}

fn cmd_reset(cmd: &Command<'_>, w: &mut Writer<'_>, ctx: &mut ConnCtx) {
    if cmd.len() != 1 {
        return arity(w, "reset");
    }
    ctx.version = RespVersion::V2;
    ctx.name.clear();
    ctx.closing = false;
    w.set_version(RespVersion::V2);
    w.simple(b"RESET");
}

fn cmd_time(cmd: &Command<'_>, w: &mut Writer<'_>) {
    if cmd.len() != 1 {
        return arity(w, "time");
    }
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or(Duration::ZERO);
    w.array(2);
    let mut buf = [0u8; 20];
    let secs = now.as_secs() as i64;
    w.bulk(fmt_i64(secs, &mut buf));
    let mut buf = [0u8; 20];
    w.bulk(fmt_i64(now.subsec_micros() as i64, &mut buf));
}

// ── Error replies ────────────────────────────────────────────────────────────

fn arity(w: &mut Writer<'_>, name: &str) {
    let mut msg = Vec::with_capacity(48);
    msg.extend_from_slice(b"ERR wrong number of arguments for '");
    msg.extend_from_slice(name.as_bytes());
    msg.extend_from_slice(b"' command");
    w.error(&msg);
}

fn syntax_error(w: &mut Writer<'_>) {
    w.error(b"ERR syntax error");
}

fn not_an_integer(w: &mut Writer<'_>) {
    w.error(b"ERR value is not an integer or out of range");
}

fn oom(w: &mut Writer<'_>) {
    w.error(OOM_REPLY);
}

fn expire_error(w: &mut Writer<'_>, name: &str) {
    let msg = format!("ERR invalid expire time in '{name}' command");
    w.error(msg.as_bytes());
}

/// Redis's unknown-command reply.
///
/// The argument list is rendered as `'a' 'b' ` (space-separated, not commas) and
/// stops once it reaches 128 bytes — matching the `sdscatprintf` loop in
/// `server.c`. `%.*s` truncates at a NUL, and the same is done here.
fn unknown_command(cmd: &Command<'_>, w: &mut Writer<'_>) {
    let mut msg = Vec::with_capacity(160);
    msg.extend_from_slice(b"ERR unknown command '");
    msg.extend_from_slice(cmd.name());
    msg.extend_from_slice(b"', with args beginning with: ");

    let mut rendered = Vec::new();
    for arg in &cmd.args()[1..] {
        if rendered.len() >= 128 {
            break;
        }
        rendered.push(b'\'');
        let room = 128 - rendered.len();
        let mut take = arg.len().min(room);
        if let Some(nul) = arg[..take].iter().position(|&b| b == 0) {
            take = nul;
        }
        rendered.extend_from_slice(&arg[..take]);
        rendered.extend_from_slice(b"' ");
    }
    msg.extend_from_slice(&rendered);
    w.error(&msg);
}

// ── Helpers ──────────────────────────────────────────────────────────────

fn eq(a: &[u8], b: &[u8]) -> bool {
    a.eq_ignore_ascii_case(b)
}

/// Equivalent of Redis `stringmatchlen`: `*`, `?`, `[...]`, `[^...]`, and backslash escapes.
fn glob_match(pattern: &[u8], text: &[u8]) -> bool {
    let (mut pi, mut ti) = (0usize, 0usize);
    let mut star: Option<(usize, usize)> = None;

    while ti < text.len() {
        if pi < pattern.len() {
            match pattern[pi] {
                b'*' => {
                    star = Some((pi, ti));
                    pi += 1;
                    continue;
                }
                b'?' => {
                    pi += 1;
                    ti += 1;
                    continue;
                }
                b'[' => {
                    if let Some((true, next)) = match_class(pattern, pi, text[ti]) {
                        pi = next;
                        ti += 1;
                        continue;
                    }
                }
                b'\\' if pi + 1 < pattern.len() => {
                    if pattern[pi + 1] == text[ti] {
                        pi += 2;
                        ti += 1;
                        continue;
                    }
                }
                c if c == text[ti] => {
                    pi += 1;
                    ti += 1;
                    continue;
                }
                _ => {}
            }
        }
        if let Some((sp, st)) = star {
            pi = sp + 1;
            ti = st + 1;
            star = Some((sp, st + 1));
        } else {
            return false;
        }
    }

    while pi < pattern.len() && pattern[pi] == b'*' {
        pi += 1;
    }
    pi == pattern.len()
}

/// Parse `[...]`. Returns `(matched, index after the closing bracket)`; an unclosed class is treated as a literal `[`.
fn match_class(pattern: &[u8], start: usize, c: u8) -> Option<(bool, usize)> {
    let mut i = start + 1;
    let negate = matches!(pattern.get(i), Some(b'^') | Some(b'!'));
    if negate {
        i += 1;
    }
    // `]` is a literal when it is the first character.
    let mut first = true;
    let mut hit = false;
    loop {
        let ch = *pattern.get(i)?;
        if ch == b']' && !first {
            return Some((hit != negate, i + 1));
        }
        first = false;
        let lo = if ch == b'\\' {
            i += 1;
            *pattern.get(i)?
        } else {
            ch
        };
        if pattern.get(i + 1) == Some(&b'-') && pattern.get(i + 2).is_some_and(|&end| end != b']') {
            let end = pattern[i + 2];
            if lo <= c && c <= end {
                hit = true;
            }
            i += 3;
        } else {
            if lo == c {
                hit = true;
            }
            i += 1;
        }
    }
}

/// Parse an unsigned cursor (decimal digits only).
fn parse_u64(bytes: &[u8]) -> Option<u64> {
    if bytes.is_empty() {
        return None;
    }
    let mut v: u64 = 0;
    for &b in bytes {
        if !b.is_ascii_digit() {
            return None;
        }
        v = v.checked_mul(10)?.checked_add(u64::from(b - b'0'))?;
    }
    Some(v)
}

fn fmt_u64(mut v: u64, buf: &mut [u8; 20]) -> &[u8] {
    let mut i = buf.len();
    loop {
        i -= 1;
        buf[i] = b'0' + (v % 10) as u8;
        v /= 10;
        if v == 0 {
            break;
        }
    }
    &buf[i..]
}

fn parse_float(bytes: &[u8]) -> Option<f64> {
    std::str::from_utf8(bytes).ok()?.parse::<f64>().ok()
}

/// Parse a `CONFIG SET maxmemory` value; supports b/k/kb/m/mb/g/gb suffixes.
fn parse_memory(bytes: &[u8]) -> Option<usize> {
    let s = std::str::from_utf8(bytes).ok()?;
    let split = s.find(|c: char| !c.is_ascii_digit()).unwrap_or(s.len());
    if split == 0 {
        return None;
    }
    let base: u64 = s[..split].parse().ok()?;
    let unit = s[split..].to_ascii_lowercase();
    let mult: u64 = match unit.as_str() {
        "" | "b" => 1,
        "k" => 1_000,
        "kb" => 1 << 10,
        "m" => 1_000_000,
        "mb" => 1 << 20,
        "g" => 1_000_000_000,
        "gb" => 1 << 30,
        _ => return None,
    };
    usize::try_from(base.checked_mul(mult)?).ok()
}

/// Integer parsing matching Redis `string2ll`: rejects `+1`, `01`, `-0`, and overflow.
pub fn parse_int(bytes: &[u8]) -> Option<i64> {
    if bytes.is_empty() {
        return None;
    }
    let (neg, digits) = match bytes[0] {
        b'-' => (true, &bytes[1..]),
        b'+' => return None,
        _ => (false, bytes),
    };
    if digits.is_empty() {
        return None;
    }
    if digits.len() > 1 && digits[0] == b'0' {
        return None;
    }
    if neg && digits[0] == b'0' {
        return None;
    }
    let mut v: u64 = 0;
    for &b in digits {
        if !b.is_ascii_digit() {
            return None;
        }
        v = v.checked_mul(10)?.checked_add(u64::from(b - b'0'))?;
    }
    if neg {
        if v > i64::MIN.unsigned_abs() {
            return None;
        }
        Some((v as i64).wrapping_neg())
    } else {
        i64::try_from(v).ok()
    }
}

/// Format an `i64` as decimal and return a borrowed slice (no allocation).
pub fn fmt_i64(v: i64, buf: &mut [u8; 20]) -> &[u8] {
    let mut i = buf.len();
    let neg = v < 0;
    let mut n = v.unsigned_abs();
    loop {
        i -= 1;
        buf[i] = b'0' + (n % 10) as u8;
        n /= 10;
        if n == 0 {
            break;
        }
    }
    if neg {
        i -= 1;
        buf[i] = b'-';
    }
    &buf[i..]
}

fn wall_now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

#[cfg(test)]
mod tests;
