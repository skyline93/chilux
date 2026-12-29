//! One storage segment: its hash table, timing wheel and journal sink.

use super::*;

const TIMER_OVERHEAD_BYTES: usize = 64;

/// Timer stored in the timing wheel: on expiry, the entry is looked up by hash + key.
///
/// The key holds its own copy rather than pointing into the entry — an overwrite
/// cancels the timer first, but the copy means a missed cancel only costs one extra
/// lookup instead of becoming a dangling pointer.
pub struct Timer {
    hash: u64,
    key: Box<[u8]>,
}

/// One segment: a hash table plus that segment's timing wheel.
pub struct Segment {
    pub(crate) table: Table,
    pub(crate) wheel: Wheel<Timer>,
    /// TTL count shared by the whole database; the event loop uses it to decide whether short-timeout polling is needed.
    pub(crate) expires: Arc<AtomicUsize>,
    /// Index inside `Db::segs`, stamped on journal records.
    pub(crate) index: u32,
    /// Next sequence number for the journal.
    pub(crate) next_seq: u64,
    /// Journal sink; `None` until persistence is enabled.
    pub(crate) log: Option<LogHandle>,
    /// Earliest known expiry, shared by every segment so the event loop can set
    /// its timeout from the next real deadline instead of polling.
    pub(crate) next_expire: Arc<AtomicU64>,
    /// Memory budget shared with every other segment.
    pub(crate) budget: MemoryBudget,
    /// Bytes of timing-wheel storage (nodes, buckets, pending queue) plus the
    /// timer key copies, as last accounted to the budget.
    pub(crate) wheel_accounted: usize,
    /// Sum of the timer key copies currently held by the wheel.
    pub(crate) timer_bytes: usize,
}

impl Segment {
    pub(crate) fn new(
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
    pub(crate) fn sync_wheel_memory(&mut self) {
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
    pub(crate) fn log(&mut self, record: Record) -> Option<Receiver<Ack>> {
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
            // The write path tags the entry with the connection that caused
            // it, so the client can learn the offset its write reached in the
            // replication stream.
            origin: crate::wait::current_origin().map(|origin| {
                let seq = origin.allocate();
                crate::persist::OriginTag { origin, seq }
            }),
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
    pub(crate) fn log_shared(&mut self, record: Record, ack: Option<Sender<Ack>>) {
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
            // A bulk operation copies a data set rather than a client write.
            origin: None,
        });
        let _ = handle.tx.send(msg);
    }

    /// Cancel a timer node and release its key copy from the accounting.
    pub(crate) fn cancel_timer(&mut self, idx: u32) {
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
    pub(crate) fn arm(&mut self, hash: u64, key: &[u8], expire_ms: u64) {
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
    pub(crate) fn disarm(&mut self, entry: &Entry) {
        if let Some(idx) = entry.timer() {
            self.cancel_timer(idx);
        }
    }

    /// Change the expiry of an existing key and update the timing wheel (`0` = never expires).
    pub(crate) fn set_expire(&mut self, hash: u64, key: &[u8], expire_ms: u64) -> bool {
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
    pub(crate) fn take_entry(&mut self, hash: u64, key: &[u8]) -> Option<Entry> {
        let timer = self.table.get(hash, key)?.timer();
        if let Some(idx) = timer {
            self.cancel_timer(idx);
        }
        self.table.remove(hash, key)
    }

    /// Insert an entry; evict according to policy when over budget, and return OOM past the limit.
    ///
    /// Returns the overwritten old entry and the number of evictions. The old entry's timer has already been cancelled.
    pub(crate) fn insert_entry(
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
    pub(crate) fn insert_force(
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
    pub(crate) fn set_expire_force(&mut self, hash: u64, key: &[u8], expire_ms: u64) -> bool {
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
    pub(crate) fn insert_prepaid(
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
    pub(crate) fn expire_due(&mut self, now_ms: u64, budget: usize) -> usize {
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
    pub(crate) fn clear(&mut self) {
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
