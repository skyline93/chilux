//! The hierarchical timing wheel.
//!
//! Insert and cancel are O(1); expired nodes first enter the pending queue and
//! are popped by the caller under a budget, so deletion per tick stays bounded.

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
