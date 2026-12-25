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

    /// Evict one entry according to the policy. `samples` is the number sampled
    /// per round (Redis defaults to 5–8).
    ///
    /// The returned entry still carries its timing-wheel handle; the caller must
    /// cancel the timer before dropping it.
    pub fn evict(
        &mut self,
        policy: EvictionPolicy,
        now_secs: u64,
        samples: usize,
    ) -> Option<Entry> {
        if self.len == 0 || policy == EvictionPolicy::NoEviction || self.slots.is_empty() {
            return None;
        }
        // A volatile policy with no TTL keys anywhere has no candidate; return
        // immediately instead of scanning the whole table on every write.
        if policy.is_volatile() && self.volatile_len == 0 {
            return None;
        }
        let cap = self.slots.len();
        let samples = samples.max(1);

        if matches!(
            policy,
            EvictionPolicy::AllKeysRandom | EvictionPolicy::VolatileRandom
        ) {
            for _ in 0..(samples * 4).min(cap) {
                let i = (self.next_rand() as usize) & (cap - 1);
                let Some(entry) = self.slots[i].entry.as_ref() else {
                    continue;
                };
                if policy.is_volatile() && !entry.header().has_expire() {
                    continue;
                }
                return self.remove_at(i);
            }
            return if policy.is_volatile() {
                self.remove_first_matching(policy)
            } else {
                self.remove_first()
            };
        }

        let now32 = now_secs as u32;
        let mut best: Option<(usize, u64)> = None;
        for _ in 0..samples {
            let i = (self.next_rand() as usize) & (cap - 1);
            let Some(entry) = self.slots[i].entry.as_ref() else {
                continue;
            };
            let header = entry.header();
            let score = match policy {
                EvictionPolicy::AllKeysLru | EvictionPolicy::VolatileLru => {
                    if policy.is_volatile() && !header.has_expire() {
                        continue;
                    }
                    u64::from(now32.wrapping_sub(header.lru()))
                }
                EvictionPolicy::VolatileTtl => {
                    if !header.has_expire() {
                        continue;
                    }
                    // A smaller expire is evicted sooner, so flip it to
                    // "larger score is evicted sooner".
                    u64::MAX - header.expire_ms
                }
                EvictionPolicy::NoEviction
                | EvictionPolicy::AllKeysRandom
                | EvictionPolicy::VolatileRandom => unreachable!(),
            };
            if best.is_none_or(|(_, best_score)| score > best_score) {
                best = Some((i, score));
            }
        }
        if let Some((i, _)) = best {
            return self.remove_at(i);
        }
        // All samples missed (low load, or no sample meets the volatile
        // condition); fall back to scanning.
        self.remove_first_matching(policy)
    }

    fn next_rand(&mut self) -> u64 {
        let mut x = self.rand;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.rand = x;
        x
    }

    fn remove_first(&mut self) -> Option<Entry> {
        for i in 0..self.slots.len() {
            if self.slots[i].entry.is_some() {
                return self.remove_at(i);
            }
        }
        None
    }

    fn remove_first_matching(&mut self, policy: EvictionPolicy) -> Option<Entry> {
        for i in 0..self.slots.len() {
            let Some(entry) = self.slots[i].entry.as_ref() else {
                continue;
            };
            if policy.is_volatile() && !entry.header().has_expire() {
                continue;
            }
            return self.remove_at(i);
        }
        None
    }

    fn remove_at(&mut self, i: usize) -> Option<Entry> {
        let removed = self.slots[i].entry.take()?;
        self.budget.release(removed.total_len());
        if removed.header().has_expire() {
            self.volatile_len -= 1;
        }
        self.close_hole(i);
        self.len -= 1;
        Some(removed)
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

    /// Linear probing: return the slot holding the key.
    ///
    /// The table grows at a 5/8 load factor, so an empty slot always exists and
    /// the loop terminates.
    #[inline]
    fn probe(&self, hash: u64, key: &[u8]) -> Option<usize> {
        if self.slots.is_empty() {
            return None;
        }
        let mask = self.slots.len() - 1;
        let mut i = (hash as usize) & mask;
        loop {
            let slot = &self.slots[i];
            match &slot.entry {
                None => return None,
                Some(entry) if slot.hash == hash && entry.key() == key => return Some(i),
                Some(_) => i = (i + 1) & mask,
            }
        }
    }

    /// Grow: double the size, then rehash every entry into the new slot array.
    fn grow_slots(&mut self) {
        let cap = self.slots.len();
        if cap == 0 {
            self.slots = vec_slots(INITIAL_CAPACITY);
            return;
        }
        // (len + 1) / cap > LOAD_NUM / LOAD_DEN
        if (self.len + 1) * LOAD_DEN <= cap * LOAD_NUM {
            return;
        }

        let new_cap = cap * 2;
        let mut fresh = vec_slots(new_cap);
        let mask = new_cap - 1;
        for mut slot in core::mem::take(&mut self.slots) {
            if let Some(entry) = slot.entry.take() {
                let mut i = (slot.hash as usize) & mask;
                while fresh[i].entry.is_some() {
                    i = (i + 1) & mask;
                }
                fresh[i] = Slot {
                    hash: slot.hash,
                    entry: Some(entry),
                };
            }
        }
        self.slots = fresh;
    }

    /// Backward shift after deletion: move later entries on the probe chain
    /// forward, leaving no tombstones.
    fn close_hole(&mut self, mut hole: usize) {
        let mask = self.slots.len() - 1;
        let mut j = hole;
        loop {
            j = (j + 1) & mask;
            if self.slots[j].entry.is_none() {
                break;
            }
            let home = (self.slots[j].hash as usize) & mask;
            // Entry j can move forward only if the hole lies on the probe path
            // from home to j; otherwise moving it makes this key unlookupable
            // (a lookup hits the empty slot before reaching the new position).
            if dist(home, hole, mask) < dist(home, j, mask) {
                let hash = self.slots[j].hash;
                let entry = self.slots[j].entry.take();
                self.slots[hole] = Slot { hash, entry };
                hole = j;
            }
        }
    }
}

fn vec_slots(n: usize) -> Vec<Slot> {
    let mut v = Vec::with_capacity(n);
    v.resize_with(n, || Slot::EMPTY);
    v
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

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(table: &Table, key: &[u8], value: &[u8], expire_ms: u64) -> Entry {
        Entry::new(table.hash(key), key, value, expire_ms)
    }

    #[test]
    fn insert_get_remove_round_trip() {
        let mut t = Table::new(0);
        let h = t.hash(b"k");
        assert!(t.get(h, b"k").is_none());

        assert!(t.insert(entry(&t, b"k", b"v1", 0)).unwrap().is_none());
        assert_eq!(t.get(h, b"k").unwrap().value(), b"v1");
        assert_eq!(t.len(), 1);

        let old = t.insert(entry(&t, b"k", b"v2", 0)).unwrap().unwrap();
        assert_eq!(old.value(), b"v1");
        assert_eq!(t.get(h, b"k").unwrap().value(), b"v2");
        assert_eq!(t.len(), 1);

        let removed = t.remove(h, b"k").unwrap();
        assert_eq!(removed.value(), b"v2");
        assert!(t.get(h, b"k").is_none());
        assert!(t.is_empty());
    }

    #[test]
    fn memory_accounting_tracks_overwrite_and_remove() {
        let mut t = Table::new(0);
        t.insert(entry(&t, b"key", b"value", 0)).unwrap();
        let after_first = t.memory_used();
        assert_eq!(after_first, crate::ENTRY_HEADER_LEN + 3 + 5);

        t.insert(entry(&t, b"key", b"longer value", 0)).unwrap();
        assert_eq!(t.memory_used(), crate::ENTRY_HEADER_LEN + 3 + 12);

        let removed = t.remove(t.hash(b"key"), b"key").unwrap();
        drop(removed);
        assert_eq!(t.memory_used(), 0);
    }

    #[test]
    fn budget_rejects_inserts_that_do_not_fit() {
        let mut t = Table::new(64);
        let big = Entry::new(t.hash(b"k"), b"k", &[0u8; 100], 0);
        let back = t.insert(big).unwrap_err();
        assert_eq!(back.value().len(), 100);
        assert_eq!(t.memory_used(), 0);
        assert!(t.is_empty());
    }

    #[test]
    fn overwrite_can_shrink_without_tripping_budget() {
        // The limit covers the slot array (16 KiB once the table grows) too.
        let mut t = Table::new(64 * 1024);
        t.insert(entry(&t, b"k", &[1; 20], 0)).unwrap();
        assert!(t.insert(entry(&t, b"k", b"x", 0)).is_ok());
        assert_eq!(t.memory_used(), crate::ENTRY_HEADER_LEN + 1 + 1);
    }

    #[test]
    fn many_keys_and_clear() {
        let mut t = Table::new(0);
        for i in 0..10_000u32 {
            let key = i.to_be_bytes();
            t.insert(entry(&t, &key, b"v", 0)).unwrap();
        }
        assert_eq!(t.len(), 10_000);
        assert!(t.memory_used() > 0);
        t.clear();
        assert!(t.is_empty());
        assert_eq!(t.memory_used(), 0);
    }

    #[test]
    fn set_expire_updates_existing_entry_only() {
        let mut t = Table::new(0);
        let h = t.hash(b"k");
        assert!(!t.set_expire(h, b"k", 10));
        t.insert(entry(&t, b"k", b"v", 0)).unwrap();
        assert!(t.set_expire(h, b"k", 10));
        assert_eq!(t.get(h, b"k").unwrap().expire_ms(), 10);
    }

    #[test]
    fn iter_yields_every_entry() {
        let mut t = Table::new(0);
        for i in 0..100u32 {
            let key = i.to_be_bytes();
            t.insert(entry(&t, &key, b"v", 0)).unwrap();
        }
        let mut seen = 0;
        for e in t.iter() {
            assert_eq!(e.value(), b"v");
            seen += 1;
        }
        assert_eq!(seen, 100);
    }

    #[test]
    fn remove_keeps_probe_chains_intact() {
        // Force collisions: give multiple keys the same hash and verify that
        // deletion-time relocation loses no key.
        let mut t = Table::new(0);
        let keys: Vec<[u8; 4]> = (0..200u32).map(|i| i.to_be_bytes()).collect();
        for k in &keys {
            t.insert(Entry::new(42, k, b"v", 0)).unwrap();
        }
        assert_eq!(t.len(), 200);
        for k in &keys {
            assert!(t.get(42, k).is_some(), "key {k:?} lost after insert");
        }
        for (i, k) in keys.iter().enumerate() {
            let removed = t.remove(42, k).expect("present");
            assert_eq!(removed.value(), b"v");
            assert_eq!(t.len(), 199 - i);
            for rest in &keys[i + 1..] {
                assert!(t.get(42, rest).is_some(), "key {rest:?} lost after remove");
            }
        }
        assert!(t.is_empty());
    }

    #[test]
    fn grows_and_rehashes_all_keys() {
        let mut t = Table::new(0);
        let n = 5_000u32; // exceeds 5/8 of the initial 1024 slots, so growth is guaranteed
        for i in 0..n {
            let key = i.to_be_bytes();
            t.insert(entry(&t, &key, b"payload", 0)).unwrap();
        }
        assert_eq!(t.len(), n as usize);
        assert!(t.slots.len() > n as usize);
        for i in 0..n {
            let key = i.to_be_bytes();
            let h = t.hash(&key);
            assert_eq!(t.get(h, &key).expect("rehash lost key").value(), b"payload");
        }
    }

    #[test]
    fn delete_then_reinsert_same_key() {
        let mut t = Table::new(0);
        let h = t.hash(b"k");
        t.insert(Entry::new(h, b"k", b"v1", 0)).unwrap();
        t.remove(h, b"k").unwrap();
        t.insert(Entry::new(h, b"k", b"v2", 0)).unwrap();
        assert_eq!(t.get(h, b"k").unwrap().value(), b"v2");
        assert_eq!(t.len(), 1);
    }

    #[test]
    fn entry_timer_handle_is_stored_per_entry() {
        let mut t = Table::new(0);
        let h = t.hash(b"k");
        assert!(!t.set_entry_timer(h, b"k", Some(3)));
        t.insert(entry(&t, b"k", b"v", 0)).unwrap();
        assert!(t.set_entry_timer(h, b"k", Some(3)));
        assert_eq!(t.get(h, b"k").unwrap().timer(), Some(3));
        assert!(t.set_entry_timer(h, b"k", None));
        assert_eq!(t.get(h, b"k").unwrap().timer(), None);
    }

    #[test]
    fn slot_bytes_accounts_for_capacity() {
        let mut t = Table::new(0);
        assert_eq!(t.slot_bytes(), 0);
        t.insert(entry(&t, b"k", b"v", 0)).unwrap();
        assert!(t.slot_bytes() >= t.slot_count() * core::mem::size_of::<Slot>());
        assert_eq!(
            t.slot_bytes(),
            t.slot_count() * core::mem::size_of::<Slot>()
        );
    }

    #[test]
    fn eviction_disabled_removes_nothing() {
        let mut t = Table::new(0);
        t.insert(entry(&t, b"k", b"v", 0)).unwrap();
        assert!(t.evict(EvictionPolicy::NoEviction, 10, 8).is_none());
        assert_eq!(t.len(), 1);
    }

    #[test]
    fn allkeys_lru_evicts_oldest_sample() {
        let mut t = Table::new(0);
        for i in 0..100u32 {
            let key = i.to_be_bytes();
            let mut e = entry(&t, &key, b"v", 0);
            e.set_lru(100);
            t.insert(e).unwrap();
        }
        let old_key = 77u32.to_be_bytes();
        let h = t.hash(&old_key);
        // Modify the header's lru field directly; the table only exposes mutable
        // entries through remove/reinsert.
        let mut e = t.remove(h, &old_key).unwrap();
        e.set_lru(1);
        t.insert(e).unwrap();
        assert_eq!(t.len(), 100);

        let evicted = t
            .evict(EvictionPolicy::AllKeysLru, 150, 100_000)
            .expect("evict");
        assert_eq!(evicted.key(), old_key);
        assert_eq!(t.len(), 99);
        assert_eq!(t.memory_used(), 99 * (crate::ENTRY_HEADER_LEN + 4 + 1));
    }

    #[test]
    fn lru_clock_survives_past_256_seconds() {
        // The old 8-bit clock wrapped every 256 s and made an idle entry look
        // newer than a recently used one. With a 32-bit clock the difference is
        // real at t=300: lru 10 is 290 s old, lru 200 is 100 s old.
        let mut t = Table::new(0);
        let old_key = b"old".to_vec();
        let mut old = entry(&t, &old_key, b"v", 0);
        old.set_lru(10);
        t.insert(old).unwrap();
        let mut recent = entry(&t, b"recent", b"v", 0);
        recent.set_lru(200);
        t.insert(recent).unwrap();

        let evicted = t
            .evict(EvictionPolicy::AllKeysLru, 300, 100_000)
            .expect("evict");
        assert_eq!(evicted.key(), old_key.as_slice());
    }

    #[test]
    fn volatile_policy_without_ttl_keys_does_not_scan() {
        // No TTLs: eviction must fail immediately instead of walking the table.
        let mut t = Table::new(0);
        for i in 0..100u32 {
            t.insert(entry(&t, &i.to_be_bytes(), b"v", 0)).unwrap();
        }
        assert!(t.evict(EvictionPolicy::VolatileLru, 0, 100_000).is_none());
        assert_eq!(t.len(), 100);
        assert_eq!(t.volatile_len(), 0);
    }

    #[test]
    fn volatile_lru_only_touches_keys_with_ttl() {
        let mut t = Table::new(0);
        for i in 0..50u32 {
            let key = i.to_be_bytes();
            let expire = if i % 5 == 0 { 10_000 } else { 0 };
            let mut e = entry(&t, &key, b"v", expire);
            e.set_lru(10);
            t.insert(e).unwrap();
        }
        for _ in 0..10 {
            let evicted = t
                .evict(EvictionPolicy::VolatileLru, 20, 100_000)
                .expect("volatile entry");
            assert!(evicted.header().has_expire());
        }
        assert_eq!(t.len(), 40);
        // The remaining volatile keys are exhausted, so another eviction should
        // return None.
        assert!(t.evict(EvictionPolicy::VolatileLru, 20, 8).is_none());
    }

    #[test]
    fn volatile_ttl_prefers_earliest_expiry() {
        let mut t = Table::new(0);
        for i in 0..20u32 {
            let key = i.to_be_bytes();
            t.insert(entry(&t, &key, b"v", 1_000 + u64::from(i)))
                .unwrap();
        }
        let evicted = t
            .evict(EvictionPolicy::VolatileTtl, 0, 100_000)
            .expect("evict");
        assert_eq!(evicted.expire_ms(), 1_000);
    }

    #[test]
    fn allkeys_random_evicts_something() {
        let mut t = Table::new(0);
        for i in 0..10u32 {
            t.insert(entry(&t, &i.to_be_bytes(), b"v", 0)).unwrap();
        }
        assert!(t.evict(EvictionPolicy::AllKeysRandom, 0, 1).is_some());
        assert_eq!(t.len(), 9);
    }

    #[test]
    fn set_limit_is_applied_to_future_inserts() {
        let mut t = Table::new(0);
        t.insert(entry(&t, b"a", &[0u8; 100], 0)).unwrap();
        t.set_limit(50);
        assert_eq!(t.memory_limit(), 50);
        let e = entry(&t, b"b", &[0u8; 100], 0);
        assert!(t.insert(e).is_err());
    }
}
