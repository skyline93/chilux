//! Per-shard hash table: linear-probing open addressing mapping key → entry,
//! with memory accounting.
//!
//! Design tradeoffs:
//!
//! - **Slots are the index**: a `Slot { hash: u64, entry: Option<Entry> }` is 16
//!   bytes, so four slots fit in one cacheline. A probe reads one line, then a
//!   hit reads the entry's cacheline — cutting a cold key's memory accesses from
//!   hashbrown's three (ctrl line, data line, entry line) to two.
//! - **Hash and entry share a slot**: compare the 64-bit hash first, then memcmp
//!   the key, so most probes never touch the entry.
//! - **Prefetchable**: the slot address depends only on `hash & mask`, so the
//!   connection layer can `prefetch` 16 slots before dispatching a batch of
//!   commands, spreading the random-access latency across the whole pipeline.
//! - **Backward-shift deletion**: no tombstones, so probe chains do not grow
//!   after deletions.
//!
//! The caller passes in a precomputed 64-bit hash, so each command hashes once.

use std::sync::atomic::{AtomicU64, Ordering};

use crate::entry::Entry;
use crate::memory::MemoryBudget;
use crate::policy::EvictionPolicy;

mod evict;
mod growth;

#[cfg(test)]
mod tests;

/// Initial slot count (must be a power of two).
const INITIAL_CAPACITY: usize = 1024;

/// Growth threshold: double once the load factor exceeds 5/8, keeping probe
/// chains short.
const LOAD_NUM: usize = 5;
const LOAD_DEN: usize = 8;

/// A slot: hash plus entry ownership. Empty slots have `entry == None`.
struct Slot {
    hash: u64,
    entry: Option<Entry>,
}

impl Slot {
    const EMPTY: Self = Self {
        hash: 0,
        entry: None,
    };
}

/// Per-shard key → entry table.
pub struct Table {
    slots: Vec<Slot>,
    len: usize,
    hasher: ahash::RandomState,
    budget: MemoryBudget,
    /// Number of entries that carry an expiry, so a `volatile-*` policy can
    /// return OOM immediately instead of scanning an all-persistent table.
    volatile_len: usize,
    /// xorshift state used for eviction sampling.
    rand: u64,
}

/// Give each table a different random seed so all shards don't sample the same
/// slots.
static NEXT_TABLE_ID: AtomicU64 = AtomicU64::new(1);

/// Insert failure: the memory budget is exhausted.
///
/// Used only in the `noeviction` case; translated to Redis's
/// `OOM command not allowed...`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OutOfMemory;

/// Number of steps around the ring from `a` forward to `b` (0 when `a == b`).
#[inline]
fn dist(a: usize, b: usize, mask: usize) -> usize {
    b.wrapping_sub(a) & mask
}

impl Table {
    /// `limit == 0` means unlimited memory.
    pub fn new(limit: usize) -> Self {
        Self::with_hasher(limit, ahash::RandomState::new())
    }

    /// Build a table with the given hasher.
    ///
    /// Every shard must share the same `RandomState` (cloned from one source);
    /// otherwise "which shard a key routes to" and "which shard holds it" can
    /// disagree.
    pub fn with_hasher(limit: usize, hasher: ahash::RandomState) -> Self {
        Self::with_budget(hasher, MemoryBudget::new(limit))
    }

    /// Build a table that shares `budget` with the other segments of the database.
    pub fn with_budget(hasher: ahash::RandomState, budget: MemoryBudget) -> Self {
        let id = NEXT_TABLE_ID.fetch_add(1, Ordering::Relaxed);
        let rand = hasher.hash_one(id) | 1;
        Self {
            slots: Vec::new(),
            len: 0,
            hasher,
            budget,
            volatile_len: 0,
            rand,
        }
    }

    /// Clone the hasher with the same seeds for use by other shards.
    pub fn hasher(&self) -> ahash::RandomState {
        self.hasher.clone()
    }

    /// Compute the hash for a key. Lookup/insert/remove all reuse this value.
    pub fn hash(&self, key: &[u8]) -> u64 {
        self.hasher.hash_one(key)
    }

    /// Look up a key. `None` means the key is absent (expiry checks are done by
    /// the caller with the clock).
    #[inline]
    pub fn get(&self, hash: u64, key: &[u8]) -> Option<&Entry> {
        let i = self.probe(hash, key)?;
        self.slots[i].entry.as_ref()
    }

    /// Insert or overwrite.
    ///
    /// On success returns the replaced old entry (the caller drops it or reads
    /// the old value); on failure returns the entry unchanged and does not
    /// account it in memory.
    pub fn insert(&mut self, entry: Entry) -> Result<Option<Entry>, Entry> {
        self.insert_with_overhead(entry, 0)
    }

    /// Insert while reserving `timer_overhead` bytes for a timing-wheel node
    /// and its key copy. The caller marks those bytes as prepaid before arming
    /// the timer, so the wheel's sync does not add them twice.
    pub fn insert_with_overhead(
        &mut self,
        entry: Entry,
        timer_overhead: usize,
    ) -> Result<Option<Entry>, Entry> {
        let hash = entry.header().hash;
        let new_size = entry.total_len();

        if let Some(i) = self.probe(hash, entry.key()) {
            let (old_size, old_expires) = {
                let old = self.slots[i]
                    .entry
                    .as_ref()
                    .expect("probe returned an occupied slot");
                (old.total_len(), old.header().has_expire())
            };
            let new_expires = entry.header().has_expire();
            if timer_overhead > 0 && !self.budget.try_reserve_with_overhead(0, timer_overhead) {
                return Err(entry);
            }
            if !self.budget.try_replace(old_size, new_size) {
                if timer_overhead > 0 {
                    self.budget.release_overhead(timer_overhead);
                }
                return Err(entry);
            }
            let old = self.slots[i].entry.replace(entry);
            if old_expires != new_expires {
                if new_expires {
                    self.volatile_len += 1;
                } else {
                    self.volatile_len -= 1;
                }
            }
            return Ok(old);
        }

        // Reserve the entry and its projected slot growth in one admission
        // decision. A rejected insert therefore allocates nothing, and a
        // concurrent segment cannot push the total past the limit between a
        // check and the growth.
        let growth = self.slot_growth_for_insert();
        if !self
            .budget
            .try_reserve_with_overhead(new_size, growth.saturating_add(timer_overhead))
        {
            return Err(entry);
        }
        self.grow_slots();
        let expires = entry.header().has_expire();

        let mask = self.slots.len() - 1;
        let mut i = (hash as usize) & mask;
        while self.slots[i].entry.is_some() {
            i = (i + 1) & mask;
        }
        self.slots[i] = Slot {
            hash,
            entry: Some(entry),
        };
        self.len += 1;
        if expires {
            self.volatile_len += 1;
        }
        Ok(None)
    }

    /// Insert an entry whose budget cost has already been reserved by the
    /// caller. No admission check or accounting happens here; the caller must
    /// include this entry's bytes and slot growth in its reservation.
    pub fn insert_prepaid(&mut self, entry: Entry) -> Option<Entry> {
        let hash = entry.header().hash;
        let expires = entry.header().has_expire();
        if let Some(i) = self.probe(hash, entry.key()) {
            let old_expires = self.slots[i]
                .entry
                .as_ref()
                .expect("probe returned an occupied slot")
                .header()
                .has_expire();
            let old = self.slots[i].entry.replace(entry);
            if old_expires != expires {
                if expires {
                    self.volatile_len += 1;
                } else {
                    self.volatile_len -= 1;
                }
            }
            return old;
        }
        self.grow_slots();
        let mask = self.slots.len() - 1;
        let mut i = (hash as usize) & mask;
        while self.slots[i].entry.is_some() {
            i = (i + 1) & mask;
        }
        self.slots[i] = Slot {
            hash,
            entry: Some(entry),
        };
        self.len += 1;
        if expires {
            self.volatile_len += 1;
        }
        None
    }

    /// Remove a key and return the old entry.
    pub fn remove(&mut self, hash: u64, key: &[u8]) -> Option<Entry> {
        let i = self.probe(hash, key)?;
        let removed = self.slots[i].entry.take()?;
        self.budget.release(removed.total_len());
        if removed.header().has_expire() {
            self.volatile_len -= 1;
        }
        self.close_hole(i);
        self.len -= 1;
        Some(removed)
    }

    /// Change the expiry of an existing key; returns `false` if the key is absent.
    pub fn set_expire(&mut self, hash: u64, key: &[u8], expire_ms: u64) -> bool {
        match self.probe(hash, key) {
            Some(i) => {
                let entry = self.slots[i]
                    .entry
                    .as_mut()
                    .expect("probe returned an occupied slot");
                let had = entry.header().has_expire();
                entry.set_expire_ms(expire_ms);
                let has = entry.header().has_expire();
                if had != has {
                    if has {
                        self.volatile_len += 1;
                    } else {
                        self.volatile_len -= 1;
                    }
                }
                true
            }
            None => false,
        }
    }

    /// Change the timing-wheel handle of an existing key; returns `false` if the
    /// key is absent.
    pub fn set_entry_timer(&mut self, hash: u64, key: &[u8], timer: Option<u32>) -> bool {
        match self.probe(hash, key) {
            Some(i) => {
                self.slots[i]
                    .entry
                    .as_mut()
                    .expect("probe returned an occupied slot")
                    .set_timer(timer);
                true
            }
            None => false,
        }
    }

    /// Change the memory limit at runtime (CONFIG SET maxmemory).
    pub fn set_limit(&mut self, limit: usize) {
        self.budget.set_limit(limit);
    }

    /// Bytes occupied by the slot array itself (including reserved capacity),
    /// for `INFO memory`.
    pub fn slot_bytes(&self) -> usize {
        self.slots.capacity() * core::mem::size_of::<Slot>()
    }

    /// Length of the slot array. SCAN cursors use it as the bound.
    pub fn slot_count(&self) -> usize {
        self.slots.len()
    }

    /// Bytes the slot array will allocate on the next new-key insert.
    ///
    /// Admission control adds this to the entry size so eviction makes room
    /// for the growth as well; otherwise the first insert into an empty
    /// segment could evict only the entry's bytes and then fail on the slot
    /// allocation.
    pub fn slot_growth_for_insert(&self) -> usize {
        self.slot_growth_for_inserts(1)
    }

    /// Bytes the slot array will allocate if `additional` new keys are added
    /// in one batch. The current array is taken into account, so a batch that
    /// only needs the initial allocation is charged once.
    pub fn slot_growth_for_inserts(&self, additional: usize) -> usize {
        let slot = core::mem::size_of::<Slot>();
        let needed = self.len.saturating_add(additional);
        let mut final_cap = INITIAL_CAPACITY;
        while needed * LOAD_DEN > final_cap * LOAD_NUM {
            final_cap *= 2;
        }
        final_cap
            .saturating_sub(self.slots.len())
            .saturating_mul(slot)
    }

    /// Get the entry at a slot index. Used by SCAN / sampling.
    pub fn entry_at(&self, slot: usize) -> Option<&Entry> {
        self.slots.get(slot)?.entry.as_ref()
    }

    /// Number of keys.
    pub fn len(&self) -> usize {
        self.len
    }

    /// Whether the table is empty.
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// All entries, used by SCAN / active expiry.
    pub fn iter(&self) -> impl Iterator<Item = &Entry> {
        self.slots.iter().filter_map(|s| s.entry.as_ref())
    }

    /// Accounted entry memory in bytes for the whole budget (not just this
    /// table when segments share one budget). Use [`Table::slot_bytes`] for the
    /// slot array.
    pub fn memory_used(&self) -> usize {
        self.budget.used()
    }

    /// Number of entries that carry an expiry.
    pub fn volatile_len(&self) -> usize {
        self.volatile_len
    }

    /// Memory limit; `0` means unlimited.
    pub fn memory_limit(&self) -> usize {
        self.budget.limit()
    }

    /// Remove all entries (FLUSHDB), keeping the slot array.
    ///
    /// Only this table's entry bytes are released: the budget is shared by all
    /// segments, so releasing `budget.used()` would subtract other segments'
    /// live data.
    pub fn clear(&mut self) {
        let mut released = 0usize;
        for slot in &mut self.slots {
            if let Some(entry) = slot.entry.take() {
                released = released.saturating_add(entry.total_len());
            }
        }
        self.len = 0;
        self.volatile_len = 0;
        self.budget.release(released);
    }

    /// Prefetch the starting probe slot for `hash`.
    ///
    /// The connection layer calls this once per command's key before dispatching
    /// a batch, so random-access latency overlaps the whole batch instead of
    /// being awaited one command at a time.
    #[inline]
    pub fn prefetch(&self, hash: u64) {
        if self.slots.is_empty() {
            return;
        }
        let index = (hash as usize) & (self.slots.len() - 1);
        crate::prefetch_read(self.slots.as_ptr().wrapping_add(index).cast());
    }

    /// Prefetch the cacheline of the entry for `hash`.
    ///
    /// Call after [`Table::prefetch`]: the slot is then likely already in L1/L2,
    /// so reading it is cheap, and the entry pointer is issued as well.
    #[inline]
    pub fn prefetch_entry(&self, hash: u64) {
        if self.slots.is_empty() {
            return;
        }
        let index = (hash as usize) & (self.slots.len() - 1);
        let slot = &self.slots[index];
        if slot.hash == hash {
            if let Some(entry) = &slot.entry {
                let ptr = entry.as_ptr().as_ptr();
                let len = entry.total_len();
                // Grab the lines holding the first and last bytes: entries are
                // commonly 80B and this machine's cacheline is 128B, so spanning
                // two lines depends on the allocation's offset within its line.
                // Prefetch only these two lines rather than growing linearly
                // with the value (prefetching a 10KiB value line by line is
                // wasteful).
                crate::prefetch_read(ptr);
                if len > 1 {
                    crate::prefetch_read(ptr.wrapping_add(len - 1));
                }
            }
        }
    }
}

impl core::fmt::Debug for Table {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("Table")
            .field("len", &self.len())
            .field("capacity", &self.slots.len())
            .field("memory_used", &self.memory_used())
            .finish()
    }
}
