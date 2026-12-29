//! The in-memory data plane: segment layout, key operations and statistics.

use super::*;

mod config_dump;
mod eviction;
mod expire;
mod expiry;
mod flush;
mod keys;
mod persist;
mod rename;
mod stats;

impl Db {
    /// `limit == 0` means no memory limit.
    pub fn new(limit: usize) -> Self {
        Self::with_hasher(limit, ahash::RandomState::new())
    }

    /// Single-segment database (used by the single-threaded path and by each shard in sharded mode).
    pub fn with_hasher(limit: usize, hasher: ahash::RandomState) -> Self {
        Self::sharded_with(limit, 1, hasher)
    }

    /// Multi-segment shared database; `limit` is one global budget (`0` = unlimited).
    pub fn sharded(limit: usize, nsegs: usize) -> Self {
        Self::sharded_with(limit, nsegs, ahash::RandomState::new())
    }

    /// Multi-segment shared database using the given hasher seed.
    pub fn sharded_with(limit: usize, nsegs: usize, hasher: ahash::RandomState) -> Self {
        let n = nsegs.max(1);
        let budget = MemoryBudget::new(limit);
        let expires = Arc::new(AtomicUsize::new(0));
        let next_expire = Arc::new(AtomicU64::new(u64::MAX));
        let run_id = make_run_id(&hasher);
        let segs = (0..n)
            .map(|i| {
                SegLock::new(Segment::new(
                    hasher.clone(),
                    budget.clone(),
                    Arc::clone(&expires),
                    Arc::clone(&next_expire),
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
            next_expire,
            budget,
            policy: AtomicU8::new(EvictionPolicy::NoEviction.as_u8()),
            maxclients: AtomicUsize::new(10_000),
            timeout_secs: AtomicU64::new(0),
            client_output_buffer_limit: AtomicUsize::new(64 * 1024 * 1024),
            bind: std::sync::Mutex::new("127.0.0.1".to_owned()),
            proto_max_bulk_len: AtomicUsize::new(512 * 1024 * 1024),
            auth: std::sync::Mutex::new(AuthState {
                password: None,
                generation: 0,
            }),
            requirepass_set: AtomicBool::new(false),
            debug_command: AtomicBool::new(false),
            error_replies: AtomicU64::new(0),
            active_expire: AtomicBool::new(true),
            active_scan_at: AtomicU64::new(0),
            rand: AtomicU64::new(0x9E37_79B9_7F4A_7C15),
            expired_keys: AtomicU64::new(0),
            evicted_keys: AtomicU64::new(0),
            keyspace_hits: AtomicU64::new(0),
            keyspace_misses: AtomicU64::new(0),
            total_commands: AtomicU64::new(0),
            total_connections: AtomicU64::new(0),
            rejected_connections: AtomicU64::new(0),
            connected_clients: AtomicUsize::new(0),
            port: AtomicU16::new(6379),
            threads: AtomicUsize::new(1),
            slowlog: Slowlog::new(10_000, 128),
            backend: AtomicU8::new(default_backend_id()),
            net_input_bytes: AtomicU64::new(0),
            net_output_bytes: AtomicU64::new(0),
            reads_processed: AtomicU64::new(0),
            writes_processed: AtomicU64::new(0),
            rates: std::sync::Mutex::new(RateSample::default()),
            run_id,
            persistence: OnceLock::new(),
            logging: AtomicBool::new(false),
            replica_read_only: AtomicBool::new(true),
            min_replicas_to_write: AtomicUsize::new(0),
            min_replicas_max_lag: AtomicU64::new(10),
            startup_config: std::sync::Mutex::new(None),
            clients: Arc::new(crate::clients::ClientRegistry::new()),
            waits: Arc::new(crate::wait::WaitRegistry::new()),
        }
    }

    /// The registry of open client connections.
    pub fn clients(&self) -> &Arc<crate::clients::ClientRegistry> {
        &self.clients
    }

    /// The registry of clients that wait for a deferred reply.
    pub fn waits(&self) -> &Arc<crate::wait::WaitRegistry> {
        &self.waits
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

    /// Reject writes while this server follows a master.
    pub fn set_replica_read_only(&self, enabled: bool) {
        self.replica_read_only.store(enabled, Ordering::Release);
    }

    /// Whether the read-only replica gate is enabled.
    ///
    /// The gate only applies to a server that actually follows a master; a
    /// promoted replica accepts writes again.
    pub fn replica_read_only(&self) -> bool {
        self.replica_read_only.load(Ordering::Acquire)
            && self
                .replication()
                .is_some_and(|replication| replication.is_replica())
    }

    /// Number of good replicas a master needs before it accepts a write.
    ///
    /// `0` disables the gate.
    pub fn min_replicas_to_write(&self) -> usize {
        self.min_replicas_to_write.load(Ordering::Acquire)
    }

    /// Change the number of good replicas a master needs before it accepts a write.
    pub fn set_min_replicas_to_write(&self, count: usize) {
        self.min_replicas_to_write.store(count, Ordering::Release);
    }

    /// How long ago a replica may have acknowledged and still count as good.
    pub fn min_replicas_max_lag(&self) -> u64 {
        self.min_replicas_max_lag.load(Ordering::Acquire)
    }

    /// Change how long ago a replica may have acknowledged and still count as good.
    pub fn set_min_replicas_max_lag(&self, seconds: u64) {
        self.min_replicas_max_lag.store(seconds, Ordering::Release);
    }

    /// Whether enough replicas acknowledged recently enough to be trusted.
    ///
    /// The gate is disabled while `min-replicas-to-write` is `0`.
    pub fn enough_good_replicas(&self) -> bool {
        let min = self.min_replicas_to_write();
        if min == 0 {
            return true;
        }
        let good = self.replication().map_or(0, |replication| {
            replication.good_replicas(self.min_replicas_max_lag())
        });
        good >= min
    }

    /// Complete the clients whose wait condition is met.
    pub fn evaluate_waits(&self) {
        let Some(replication) = self.replication() else {
            return;
        };
        self.waits()
            .evaluate(&|target| replication.count_acks(target));
    }

    /// Answer the clients whose wait expired.
    ///
    /// A timeout is not an error: the reply carries the number of replicas that
    /// acknowledged in time.
    pub fn expire_waits(&self) {
        let Some(replication) = self.replication() else {
            return;
        };
        self.waits().expire(
            &|target| replication.count_acks(target),
            crate::persist::wall_now_ms_u64(),
        );
    }

    /// Message of the last append-only file failure, when the journal is unhealthy.
    ///
    /// A write that could not be journaled must be reported as an error, and
    /// later writes stay rejected until the journal recovers.
    pub fn journal_error(&self) -> Option<String> {
        let persistence = self.persistence.get()?;
        let slot = persistence
            .status
            .aof_last_error
            .lock()
            .expect("aof error lock poisoned");
        if slot.is_empty() {
            None
        } else {
            Some(slot.clone())
        }
    }

    /// Whether the journal is currently unhealthy.
    ///
    /// A cheap check that does not copy the error message.
    pub fn journal_failed(&self) -> bool {
        self.persistence
            .get()
            .is_some_and(|persistence| !persistence.status.aof_ok.load(Ordering::Acquire))
    }

    /// Record a journal sequence number restored by replay.
    pub(crate) fn note_log_seq(&self, seg: u32, seq: u64) {
        if let Some(segment) = self.segs.get(seg as usize) {
            let mut guard = segment.write();
            guard.next_seq = guard.next_seq.max(seq.saturating_add(1));
        }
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
        self.budget.limit()
    }

    /// Change maxmemory at runtime; the budget is shared by every segment.
    pub fn set_memory_limit(&self, limit: usize) {
        self.budget.set_limit(limit);
    }

    /// Highest accounted memory since start.
    pub fn memory_peak(&self) -> usize {
        self.budget.peak()
    }

    /// Maximum simultaneous clients (`--maxclients`).
    pub fn set_maxclients(&self, max: usize) {
        self.maxclients.store(max.max(1), Ordering::Relaxed);
    }

    /// Configured maximum simultaneous clients.
    pub fn maxclients(&self) -> usize {
        self.maxclients.load(Ordering::Relaxed)
    }

    /// Client idle timeout in seconds (`--timeout`); `0` disables it.
    pub fn set_timeout_secs(&self, secs: u64) {
        self.timeout_secs.store(secs, Ordering::Relaxed);
    }

    /// Idle timeout in seconds.
    pub fn timeout_secs(&self) -> u64 {
        self.timeout_secs.load(Ordering::Relaxed)
    }

    /// Hard per-client output limit in bytes; `0` disables it.
    pub fn set_client_output_buffer_limit(&self, limit: usize) {
        self.client_output_buffer_limit
            .store(limit, Ordering::Relaxed);
    }

    /// Configured hard per-client output limit.
    pub fn client_output_buffer_limit(&self) -> usize {
        self.client_output_buffer_limit.load(Ordering::Relaxed)
    }

    /// Address the server bound to, as reported by `CONFIG GET bind`.
    pub fn set_bind(&self, bind: &str) {
        *self.bind.lock().expect("bind lock poisoned") = bind.to_owned();
    }

    /// Bound address.
    pub fn bind(&self) -> String {
        self.bind.lock().expect("bind lock poisoned").clone()
    }

    /// Largest accepted bulk string (`--proto-max-bulk-len`).
    pub fn set_proto_max_bulk_len(&self, len: usize) {
        self.proto_max_bulk_len.store(len, Ordering::Relaxed);
    }

    /// Configured maximum bulk string length.
    pub fn proto_max_bulk_len(&self) -> usize {
        self.proto_max_bulk_len.load(Ordering::Relaxed)
    }

    /// Set or clear the password required from new connections.
    ///
    /// The password and generation change under one lock, so a session can
    /// never be stamped with a generation newer than the password it matched.
    pub fn set_requirepass(&self, password: &[u8]) {
        let mut state = self.auth.lock().expect("auth lock poisoned");
        state.password = if password.is_empty() {
            None
        } else {
            Some(password.to_vec())
        };
        state.generation = state.generation.wrapping_add(1);
        // Publish after the state so an enabled flag always sees a password.
        self.requirepass_set
            .store(state.password.is_some(), Ordering::Release);
    }

    /// Enable blocking `DEBUG` subcommands.
    pub fn set_debug_command(&self, enabled: bool) {
        self.debug_command.store(enabled, Ordering::Relaxed);
    }

    /// Whether blocking `DEBUG` subcommands are enabled.
    pub fn debug_command_enabled(&self) -> bool {
        self.debug_command.load(Ordering::Relaxed)
    }

    /// Whether a password is configured (fast path for the command gate).
    pub fn requirepass_enabled(&self) -> bool {
        self.requirepass_set.load(Ordering::Acquire)
    }

    /// Current credential generation, or `None` when authentication is off.
    ///
    /// The enabled state and generation are read under the same lock as the
    /// password, so a rotation cannot produce a torn snapshot.
    pub fn auth_snapshot(&self) -> Option<u64> {
        if !self.requirepass_set.load(Ordering::Acquire) {
            return None;
        }
        let state = self.auth.lock().expect("auth lock poisoned");
        state.password.as_ref().map(|_| state.generation)
    }

    /// Validate a password and return the generation it matched, atomically.
    pub fn authenticate(&self, password: &[u8]) -> Option<u64> {
        let state = self.auth.lock().expect("auth lock poisoned");
        let expected = state.password.as_deref()?;
        if expected.len() != password.len() {
            return None;
        }
        let mut diff = 0u8;
        for (a, b) in expected.iter().zip(password) {
            diff |= a ^ b;
        }
        (diff == 0).then_some(state.generation)
    }

    /// Record client-visible error replies.
    pub fn add_error_replies(&self, n: u64) {
        if n > 0 {
            self.error_replies.fetch_add(n, Ordering::Relaxed);
        }
    }

    /// Total error replies since start.
    pub fn error_replies(&self) -> u64 {
        self.error_replies.load(Ordering::Relaxed)
    }

    /// Rejected connections because `maxclients` was reached.
    pub fn rejected_connections(&self) -> u64 {
        self.rejected_connections.load(Ordering::Relaxed)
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

    /// Memory breakdown.
    pub fn memory_breakdown(&self) -> MemoryBreakdown {
        // Entry bytes live in the shared budget; summing `table.memory_used()`
        // would count the whole database once per segment.
        let mut out = MemoryBreakdown {
            entries: self.budget.used(),
            ..MemoryBreakdown::default()
        };
        for seg in &*self.segs {
            let guard = seg.read();
            out.slots += guard.table.slot_bytes();
            out.wheel += guard.wheel_accounted;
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
}
