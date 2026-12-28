//! The in-memory data plane: segment layout, key operations and statistics.

use super::*;

mod expire;
mod keys;
mod persist;
mod rename;
mod stats;

/// Quote a value so that an empty one survives a round trip.
fn quoted(value: String) -> String {
    if value.is_empty() {
        "\"\"".to_owned()
    } else {
        value
    }
}

/// One `keyword value` line of a configuration file.
fn config_line(out: &mut String, keyword: &str, value: impl std::fmt::Display) {
    out.push_str(keyword);
    out.push(' ');
    out.push_str(&value.to_string());
    out.push('\n');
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
            startup_config: std::sync::Mutex::new(None),
            clients: Arc::new(crate::clients::ClientRegistry::new()),
        }
    }

    /// The registry of open client connections.
    pub fn clients(&self) -> &Arc<crate::clients::ClientRegistry> {
        &self.clients
    }

    /// Remember the configuration the server was started with.
    ///
    /// `CONFIG REWRITE` writes the effective configuration back to the file the
    /// server was started with, so the settings it does not track at runtime
    /// have to be kept.
    pub fn set_startup_config(&self, config: crate::config::Config) {
        *self
            .startup_config
            .lock()
            .expect("startup config lock poisoned") = Some(config);
    }

    /// The configuration the server was started with.
    pub fn startup_config(&self) -> Option<crate::config::Config> {
        self.startup_config
            .lock()
            .expect("startup config lock poisoned")
            .clone()
    }

    /// The effective configuration as a configuration file.
    ///
    /// The values the server can change at runtime are taken from the running
    /// configuration; the rest comes from the configuration the server was
    /// started with.
    pub fn config_dump(&self) -> String {
        let startup = self.startup_config().unwrap_or_default();
        let mut out = String::with_capacity(1024);
        out.push_str("# chilux configuration\n");
        out.push_str(
            "# Written by CONFIG REWRITE; the comments of the original file are not kept.\n",
        );
        config_line(&mut out, "bind", self.bind());
        config_line(&mut out, "port", self.port());
        config_line(&mut out, "threads", self.threads());
        config_line(&mut out, "backend", startup.backend.to_string());
        config_line(&mut out, "maxmemory", self.memory_limit());
        config_line(&mut out, "maxmemory-policy", self.policy().to_string());
        config_line(&mut out, "maxclients", self.maxclients());
        config_line(&mut out, "timeout", self.timeout_secs());
        config_line(
            &mut out,
            "client-output-buffer-limit",
            self.client_output_buffer_limit(),
        );
        config_line(&mut out, "proto-max-bulk-len", self.proto_max_bulk_len());
        // An empty value is written as an empty quoted string, so the file can be
        // read back.
        config_line(
            &mut out,
            "requirepass",
            quoted(self.requirepass_value().unwrap_or_default()),
        );
        config_line(
            &mut out,
            "masterauth",
            quoted(self.masterauth_value().unwrap_or_default()),
        );
        config_line(
            &mut out,
            "slowlog-log-slower-than",
            self.slowlog_threshold_us(),
        );
        config_line(&mut out, "slowlog-max-len", self.slowlog_max_len());
        config_line(&mut out, "metrics-bind", startup.metrics_bind.clone());
        config_line(&mut out, "metrics-port", startup.metrics_port);
        config_line(&mut out, "dir", startup.dir.clone());
        config_line(&mut out, "dbfilename", startup.dbfilename.clone());
        config_line(&mut out, "appendfilename", startup.appendfilename.clone());
        config_line(
            &mut out,
            "appendonly",
            if self
                .persistence()
                .is_some_and(|persistence| persistence.aof_enabled())
            {
                "yes"
            } else {
                "no"
            },
        );
        config_line(&mut out, "appendfsync", startup.appendfsync.to_string());
        match self
            .replication()
            .and_then(|replication| replication.master())
        {
            Some((host, port)) => config_line(&mut out, "replicaof", format!("{host} {port}")),
            None => out.push_str("# replicaof none\n"),
        }
        config_line(
            &mut out,
            "replica-read-only",
            if startup.replica_read_only {
                "yes"
            } else {
                "no"
            },
        );
        config_line(&mut out, "repl-backlog-size", startup.repl_backlog_size);
        config_line(&mut out, "repl-timeout", startup.repl_timeout_secs);
        config_line(&mut out, "max-replicas", startup.max_replicas);
        config_line(&mut out, "repl-max-fullsync", startup.repl_max_fullsync);
        config_line(
            &mut out,
            "repl-pending-limit",
            startup.effective_repl_pending_limit(),
        );
        out
    }

    /// The configured password, for `CONFIG REWRITE`.
    pub(crate) fn requirepass_value(&self) -> Option<String> {
        let state = self.auth.lock().expect("auth lock poisoned");
        state
            .password
            .as_ref()
            .map(|password| String::from_utf8_lossy(password).into_owned())
    }

    /// The configured master password, for `CONFIG REWRITE`.
    pub(crate) fn masterauth_value(&self) -> Option<String> {
        self.replication()?.masterauth_value()
    }

    /// Path of the configuration file, when the server was started with one.
    pub fn config_file(&self) -> Option<std::path::PathBuf> {
        self.startup_config()
            .and_then(|config| config.config_file)
            .map(std::path::PathBuf::from)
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
        // Clear a due (or stale) minimum even when the scan itself is gated,
        // otherwise `expire_poll_timeout` keeps returning zero and spins.
        let floor = now.saturating_add(ACTIVE_EXPIRE_INTERVAL_MS);
        let mut current = self.next_expire.load(Ordering::Relaxed);
        while current <= now {
            match self.next_expire.compare_exchange_weak(
                current,
                floor,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => break,
                Err(seen) => current = seen,
            }
        }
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
        let removed = self.scan_expired(now);
        // A stale minimum (a cancelled timer) must not spin the event loop:
        // after a due wake, the next check is at the normal active-expire
        // cadence. Future deadlines stay where `arm` put them.
        let next = self.next_expire.load(Ordering::Relaxed);
        if next <= now {
            self.next_expire.store(
                now.saturating_add(ACTIVE_EXPIRE_INTERVAL_MS),
                Ordering::Relaxed,
            );
        }
        removed
    }

    /// Event-loop timeout for active expiry, or `None` when no key has a TTL.
    ///
    /// Wakes at the real next deadline instead of polling every 50 ms; the
    /// active-expire interval caps how long one round can wait, and a due
    /// deadline returns zero so the next iteration scans immediately.
    pub fn expire_poll_timeout(&self) -> Option<Duration> {
        if !self.active_expire_enabled() || self.expires_count() == 0 {
            return None;
        }
        let now = self.now_ms();
        let next = self.next_expire.load(Ordering::Relaxed);
        let wait = if next > now {
            (next - now).min(ACTIVE_EXPIRE_INTERVAL_MS)
        } else {
            0
        };
        Some(Duration::from_millis(wait.max(1)))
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

    /// Evict up to [`MAX_EVICTIONS`] keys from any segment until `bytes` fit.
    ///
    /// The budget is global, so a write that lands in a nearly empty segment may
    /// still be over the limit because other segments hold the data. Evicting
    /// only from the target segment would return OOM even though victims exist
    /// elsewhere. It uses `try_write`, so it can never deadlock; callers that
    /// already hold segment write locks must drain the returned acknowledgement
    /// receivers after dropping them.
    pub(super) fn evict_globally(
        &self,
        policy: EvictionPolicy,
        now_secs: u64,
        bytes: usize,
    ) -> Vec<Receiver<Ack>> {
        if policy == EvictionPolicy::NoEviction
            || !self.budget.is_limited()
            || self.budget.deficit(bytes) == 0
        {
            return Vec::new();
        }
        if policy.is_volatile() && self.expires_count() == 0 {
            return Vec::new();
        }
        let n = self.segs.len();
        let start = (self
            .rand
            .fetch_add(0x9E37_79B9_7F4A_7C15, Ordering::Relaxed) as usize)
            % n;
        let mut evicted = 0usize;
        let mut acks = Vec::new();
        while evicted < MAX_GLOBAL_EVICTIONS && self.budget.deficit(bytes) > 0 {
            let mut progressed = false;
            for k in 0..n {
                let seg = &self.segs[(start + k) % n];
                if let Some(mut guard) = seg.try_write() {
                    if let Some(victim) = guard.table.evict(policy, now_secs, EVICTION_SAMPLES) {
                        let key = victim.key().to_vec();
                        guard.disarm(&victim);
                        drop(victim);
                        if let Some(ack) = guard.log(Record::Del { key }) {
                            acks.push(ack);
                        }
                        evicted += 1;
                        progressed = true;
                    }
                }
                if self.budget.deficit(bytes) == 0 {
                    break;
                }
            }
            if !progressed {
                break;
            }
        }
        if evicted > 0 {
            self.evicted_keys
                .fetch_add(evicted as u64, Ordering::Relaxed);
        }
        acks
    }

    /// Admission size for a write: the entry plus the slot growth the segment
    /// will need. Read under a short shared lock.
    fn required_bytes(&self, hash: u64, key: &[u8], value_len: usize) -> usize {
        let guard = self.seg(hash).read();
        // Overwriting an existing key does not grow the slot array.
        let growth = if guard.table.get(hash, key).is_some() {
            0
        } else {
            guard.table.slot_growth_for_insert()
        };
        chilux_store::ENTRY_HEADER_LEN + key.len() + value_len + growth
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
}
