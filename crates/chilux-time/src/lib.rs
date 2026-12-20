//! Time: the coarse clock (this file) and the hierarchical timing wheel.
//!
//! The hot path must **not** read the system time on every operation: even a
//! `clock_gettime` through the vDSO costs about 20 ns, which is 2% of the CPU on
//! a core doing 1M ops/s. The event loop refreshes [`CoarseClock`] once per tick;
//! the rest of the code only reads the cached value.

#![deny(unsafe_op_in_unsafe_fn)]
#![warn(missing_docs)]

use std::time::{Duration, Instant};

/// Milliseconds per minute, for readability in tests.
pub const MS_PER_MIN: u64 = 60_000;

const LEVELS: usize = 4;
const SLOTS: usize = 256;
const BUCKETS: usize = LEVELS * SLOTS;
const SHIFT: u32 = 8;
const NONE: u32 = u32::MAX;

struct Node<T> {
    expire_ms: u64,
    payload: Option<T>,
    /// Bucket index (`level * SLOTS + slot`); `NONE` means it is in the pending
    /// queue.
    bucket: u32,
    next: u32,
    prev: u32,
}

/// Hierarchical timing wheel with levels L0–L3, 256 slots each, at
/// 1, 256, 65536, and 16777216 ms granularity.
///
/// The four levels cover about 49.7 days (2^32 ms); farther deadlines stay in L3
/// and are re-armed before they expire. Insert and cancel are O(1); expired nodes
/// first enter the pending queue and are popped by the caller under a budget, so
/// the amount of deletion per tick stays bounded.
pub struct Wheel<T> {
    /// Head of each bucket's doubly linked list. `heads[level * SLOTS + slot]`.
    heads: Box<[u32]>,
    nodes: Vec<Node<T>>,
    free: Vec<u32>,
    /// Nodes already due (or inserted already expired); cancelling may leave
    /// empty nodes behind.
    pending: Vec<u32>,
    last_ms: u64,
    len: usize,
}

impl<T> Wheel<T> {
    /// Create a wheel; deadlines at or before `now_ms` enter pending immediately.
    pub fn new(now_ms: u64) -> Self {
        Self {
            heads: vec![NONE; BUCKETS].into_boxed_slice(),
            nodes: Vec::new(),
            free: Vec::new(),
            pending: Vec::new(),
            last_ms: now_ms,
            len: 0,
        }
    }

    /// Insert a timer node and return a handle usable with [`Wheel::cancel`].
    ///
    /// Handles are unique only for up to about 4 billion nodes; exceeding that
    /// panics, and is unreachable in practice.
    pub fn insert(&mut self, expire_ms: u64, payload: T) -> u32 {
        let idx = match self.free.pop() {
            Some(idx) => {
                self.nodes[idx as usize] = Node {
                    expire_ms,
                    payload: Some(payload),
                    bucket: NONE,
                    next: NONE,
                    prev: NONE,
                };
                idx
            }
            None => {
                let idx = u32::try_from(self.nodes.len()).expect("time wheel node limit");
                self.nodes.push(Node {
                    expire_ms,
                    payload: Some(payload),
                    bucket: NONE,
                    next: NONE,
                    prev: NONE,
                });
                idx
            }
        };
        self.len += 1;
        if expire_ms <= self.last_ms {
            self.pending.push(idx);
        } else {
            self.place(idx, expire_ms, self.last_ms);
        }
        idx
    }

    /// Cancel a node and take back its payload. Returns `None` for handles already
    /// cancelled or popped.
    pub fn cancel(&mut self, idx: u32) -> Option<T> {
        let idx_usize = idx as usize;
        if idx_usize >= self.nodes.len() {
            return None;
        }
        let payload = self.nodes[idx_usize].payload.take()?;
        let bucket = self.nodes[idx_usize].bucket;
        if bucket != NONE {
            let next = self.nodes[idx_usize].next;
            let prev = self.nodes[idx_usize].prev;
            if prev == NONE {
                self.heads[bucket as usize] = next;
            } else {
                self.nodes[prev as usize].next = next;
            }
            if next != NONE {
                self.nodes[next as usize].prev = prev;
            }
            self.nodes[idx_usize].bucket = NONE;
            self.nodes[idx_usize].next = NONE;
            self.nodes[idx_usize].prev = NONE;
            self.free.push(idx);
        }
        // Nodes in pending are reclaimed when pop_expired reaches them, avoiding
        // clashes with handles already in the queue.
        self.len -= 1;
        Some(payload)
    }

    /// Advance time to `now_ms`, cascading nodes from every bucket along the way
    /// into pending or a finer level.
    ///
    /// Time only moves forward; going backwards is a no-op.
    pub fn advance(&mut self, now_ms: u64) {
        if now_ms <= self.last_ms {
            return;
        }
        for level in 0..LEVELS {
            let shift = SHIFT * level as u32;
            let from = self.last_ms >> shift;
            let to = now_ms >> shift;
            if to == from {
                continue;
            }
            if to - from >= SLOTS as u64 {
                for slot in 0..SLOTS {
                    self.cascade(level, slot, now_ms);
                }
            } else {
                for bucket in (from + 1)..=to {
                    self.cascade(level, (bucket as usize) & (SLOTS - 1), now_ms);
                }
            }
        }
        self.last_ms = now_ms;
    }

    /// Pop one due node. Callers should loop until `None` or until their budget is
    /// spent.
    pub fn pop_expired(&mut self) -> Option<(u64, T)> {
        while let Some(idx) = self.pending.pop() {
            let idx_usize = idx as usize;
            if let Some(payload) = self.nodes[idx_usize].payload.take() {
                let expire_ms = self.nodes[idx_usize].expire_ms;
                self.free.push(idx);
                self.len -= 1;
                return Some((expire_ms, payload));
            }
            // Empty node left behind by cancel().
            self.free.push(idx);
        }
        None
    }

    /// Number of nodes not yet fired.
    pub const fn len(&self) -> usize {
        self.len
    }

    /// Whether no nodes are waiting to fire.
    pub const fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// The time advanced to so far.
    pub const fn last_ms(&self) -> u64 {
        self.last_ms
    }

    /// Estimated heap memory used by the wheel, for `INFO memory`.
    pub fn memory_used(&self) -> usize {
        let nodes = self.nodes.capacity() * std::mem::size_of::<Node<T>>();
        let free = self.free.capacity() * std::mem::size_of::<u32>();
        let pending = self.pending.capacity() * std::mem::size_of::<u32>();
        nodes + free + pending + self.heads.len() * std::mem::size_of::<u32>()
    }

    /// Remove all nodes and release their slots.
    pub fn clear(&mut self) {
        self.nodes.clear();
        self.free.clear();
        self.pending.clear();
        self.heads.fill(NONE);
        self.len = 0;
    }

    fn place(&mut self, idx: u32, expire_ms: u64, now_ms: u64) {
        let delta = expire_ms.saturating_sub(now_ms);
        let mut level = 0;
        while level + 1 < LEVELS && delta >= 1u64 << (SHIFT * (level as u32 + 1)) {
            level += 1;
        }
        let slot = ((expire_ms >> (SHIFT * level as u32)) & (SLOTS as u64 - 1)) as usize;
        let bucket = level * SLOTS + slot;
        let head = self.heads[bucket];
        let node = &mut self.nodes[idx as usize];
        node.bucket = bucket as u32;
        node.prev = NONE;
        node.next = head;
        if head != NONE {
            self.nodes[head as usize].prev = idx;
        }
        self.heads[bucket] = idx;
    }

    fn cascade(&mut self, level: usize, slot: usize, now_ms: u64) {
        let bucket = level * SLOTS + slot;
        let mut idx = self.heads[bucket];
        self.heads[bucket] = NONE;
        while idx != NONE {
            let next = self.nodes[idx as usize].next;
            let expire_ms = self.nodes[idx as usize].expire_ms;
            self.nodes[idx as usize].bucket = NONE;
            self.nodes[idx as usize].next = NONE;
            self.nodes[idx as usize].prev = NONE;
            if expire_ms <= now_ms {
                self.pending.push(idx);
            } else {
                self.place(idx, expire_ms, now_ms);
            }
            idx = next;
        }
    }
}

impl<T> std::fmt::Debug for Wheel<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Wheel")
            .field("len", &self.len)
            .field("last_ms", &self.last_ms)
            .field("pending", &self.pending.len())
            .finish()
    }
}

/// Millisecond cache over a monotonic clock.
///
/// The time origin is the instant this struct was created; every `expire_ms` is
/// interpreted relative to that origin.
#[derive(Debug, Clone)]
pub struct CoarseClock {
    epoch: Instant,
    now_ms: u64,
}

impl CoarseClock {
    /// Create a clock with the current instant as origin.
    pub fn new() -> Self {
        Self {
            epoch: Instant::now(),
            now_ms: 0,
        }
    }

    /// Construct from a given millisecond value, for test injection and replay.
    pub fn from_millis(now_ms: u64) -> Self {
        Self {
            epoch: Instant::now(),
            now_ms,
        }
    }

    /// Refresh and return the current millisecond value. Called once per event
    /// loop tick.
    pub fn refresh(&mut self) -> u64 {
        self.now_ms = self.epoch.elapsed().as_millis() as u64;
        self.now_ms
    }

    /// The millisecond value from the last refresh. The hot path reads this.
    pub const fn now_ms(&self) -> u64 {
        self.now_ms
    }

    /// Whether `expire_ms` has passed. `0` means it never expires.
    pub const fn is_expired(&self, expire_ms: u64) -> bool {
        expire_ms != 0 && expire_ms <= self.now_ms
    }

    /// Milliseconds until expiry; `None` when no expiry is set, `Some(0)` when
    /// already expired.
    pub const fn ttl_ms(&self, expire_ms: u64) -> Option<u64> {
        if expire_ms == 0 {
            None
        } else {
            Some(expire_ms.saturating_sub(self.now_ms))
        }
    }

    /// Advance the current time; unit tests only.
    pub fn advance_ms(&mut self, delta: u64) {
        self.now_ms = self.now_ms.saturating_add(delta);
    }

    /// Time elapsed since the origin, for converting an `Instant` to milliseconds.
    pub fn elapsed_since_epoch(&self) -> Duration {
        self.epoch.elapsed()
    }
}

impl Default for CoarseClock {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn zero_never_expires() {
        let mut c = CoarseClock::from_millis(10_000);
        c.advance_ms(1_000_000);
        assert!(!c.is_expired(0));
        assert_eq!(c.ttl_ms(0), None);
    }

    #[test]
    fn expiry_is_inclusive() {
        let c = CoarseClock::from_millis(100);
        assert!(c.is_expired(100));
        assert!(!c.is_expired(101));
    }

    #[test]
    fn ttl_counts_down() {
        let c = CoarseClock::from_millis(100);
        assert_eq!(c.ttl_ms(250), Some(150));
        assert_eq!(c.ttl_ms(50), Some(0));
    }

    #[test]
    fn refresh_is_monotonic() {
        let mut c = CoarseClock::new();
        let a = c.refresh();
        let b = c.refresh();
        assert!(b >= a);
    }

    fn drain<T>(w: &mut Wheel<T>) -> Vec<(u64, T)> {
        let mut out = Vec::new();
        while let Some(item) = w.pop_expired() {
            out.push(item);
        }
        out
    }

    #[test]
    fn wheel_fires_at_deadline_only() {
        let mut w = Wheel::new(1_000);
        w.insert(1_500, "a");
        assert_eq!(w.len(), 1);

        w.advance(1_499);
        assert!(w.pop_expired().is_none());

        w.advance(1_500);
        assert_eq!(w.pop_expired(), Some((1_500, "a")));
        assert!(w.pop_expired().is_none());
        assert_eq!(w.len(), 0);
    }

    #[test]
    fn wheel_insert_in_past_fires_immediately() {
        let mut w = Wheel::new(5_000);
        w.insert(4_000, 1);
        w.insert(5_000, 2);
        w.advance(5_000);
        let fired = drain(&mut w);
        assert_eq!(fired.len(), 2);
        assert!(fired.contains(&(4_000, 1)));
        assert!(fired.contains(&(5_000, 2)));
    }

    #[test]
    fn wheel_cascades_across_all_levels() {
        let mut w = Wheel::new(0);
        // Cover L0, L1, L2, L3, and a far-future node beyond 2^32 ms.
        let deadlines = [10u64, 300, 70_000, 20_000_000, 5_000_000_000];
        for (i, deadline) in deadlines.iter().enumerate() {
            w.insert(*deadline, i as u32);
        }
        assert_eq!(w.len(), deadlines.len());

        let mut fired = 0;
        for (i, deadline) in deadlines.iter().enumerate() {
            if i > 0 {
                w.advance(deadline - 1);
                assert_eq!(drain(&mut w).len(), 0, "fired early at {deadline}");
            }
            w.advance(*deadline);
            let now = drain(&mut w);
            assert_eq!(now, vec![(*deadline, i as u32)]);
            fired += 1;
        }
        assert_eq!(fired, deadlines.len());
        assert_eq!(w.len(), 0);
    }

    #[test]
    fn wheel_handles_level_boundaries() {
        let boundaries = [
            255u64,
            256,
            257,
            (1 << 16) - 1,
            1 << 16,
            (1 << 24) - 1,
            1 << 24,
            (1 << 32) - 1,
        ];
        let mut w = Wheel::new(0);
        for (i, deadline) in boundaries.iter().enumerate() {
            w.insert(*deadline, i as u32);
        }
        for (i, deadline) in boundaries.iter().enumerate() {
            w.advance(deadline - 1);
            assert!(w.pop_expired().is_none(), "fired early at {deadline}");
            w.advance(*deadline);
            assert_eq!(w.pop_expired(), Some((*deadline, i as u32)));
        }
        assert!(w.is_empty());
    }

    #[test]
    fn wheel_cancel_linked_and_pending() {
        let mut w = Wheel::new(100);
        let linked = w.insert(10_000, "linked");
        let pending = w.insert(50, "pending");
        let other = w.insert(20_000, "other");

        assert_eq!(w.cancel(linked), Some("linked"));
        assert_eq!(w.cancel(linked), None);
        assert_eq!(w.cancel(pending), Some("pending"));
        assert_eq!(w.len(), 1);

        w.advance(20_000);
        let fired = drain(&mut w);
        assert_eq!(fired, vec![(20_000, "other")]);
        assert!(w.cancel(other).is_none());
        assert!(w.is_empty());
    }

    #[test]
    fn wheel_reuses_cancelled_slots() {
        let mut w = Wheel::new(0);
        let a = w.insert(1_000, 1u32);
        assert_eq!(w.cancel(a), Some(1));
        let b = w.insert(2_000, 2u32);
        assert_eq!(a, b);
        w.advance(2_000);
        assert_eq!(w.pop_expired(), Some((2_000, 2)));
        assert!(w.pop_expired().is_none());
    }

    #[test]
    fn wheel_advance_backwards_is_noop() {
        let mut w = Wheel::new(1_000);
        w.insert(2_000, 1u32);
        w.advance(900);
        assert_eq!(w.last_ms(), 1_000);
        w.advance(2_000);
        assert_eq!(w.pop_expired(), Some((2_000, 1)));
    }

    #[test]
    fn wheel_one_million_timers() {
        let mut w = Wheel::new(0);
        const N: u32 = 1_000_000;
        for i in 0..N {
            let deadline = 1 + (u64::from(i) * 7919) % 3_600_000;
            w.insert(deadline, i);
        }
        assert_eq!(w.len(), N as usize);

        w.advance(3_600_000);
        let mut fired = 0u32;
        while w.pop_expired().is_some() {
            fired += 1;
        }
        assert_eq!(fired, N);
        assert_eq!(w.len(), 0);
    }

    #[test]
    fn wheel_clear_releases_everything() {
        let mut w = Wheel::new(0);
        for i in 0..1_000 {
            w.insert(1 + i, i);
        }
        w.clear();
        assert!(w.is_empty());
        assert_eq!(w.pop_expired(), None);
        let idx = w.insert(1, 7);
        w.advance(1);
        assert_eq!(w.pop_expired(), Some((1, 7)));
        let _ = idx;
    }
}
