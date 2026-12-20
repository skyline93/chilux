/// Memory budget accounting for a single shard.
///
/// Every entry allocation/free must add and subtract through here so that
/// `INFO memory` and eviction logic see trustworthy numbers. This is a **plain
/// struct, not an atomic type**: each shard is exclusively owned by one thread.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MemoryBudget {
    limit: usize,
    used: usize,
}

impl MemoryBudget {
    /// `limit == 0` means unlimited.
    pub const fn new(limit: usize) -> Self {
        Self { limit, used: 0 }
    }

    /// Budget limit; `0` means unlimited.
    pub const fn limit(&self) -> usize {
        self.limit
    }

    /// Change the limit at runtime (CONFIG SET maxmemory). `0` means unlimited.
    pub fn set_limit(&mut self, limit: usize) {
        self.limit = limit;
    }

    /// Bytes currently used.
    pub const fn used(&self) -> usize {
        self.used
    }

    /// Whether a limit is set.
    pub const fn is_limited(&self) -> bool {
        self.limit != 0
    }

    /// Bytes still available; returns `usize::MAX` when unlimited.
    pub const fn remaining(&self) -> usize {
        if self.limit == 0 {
            usize::MAX
        } else {
            self.limit.saturating_sub(self.used)
        }
    }

    /// Account a reservation. Returns `false` when over the limit; the caller
    /// decides whether to evict or return OOM.
    pub fn try_reserve(&mut self, bytes: usize) -> bool {
        if self.is_limited() && self.used.saturating_add(bytes) > self.limit {
            return false;
        }
        self.used += bytes;
        true
    }

    /// Account a release. The caller must not release without a matching
    /// reservation; this saturates to avoid underflow.
    pub fn release(&mut self, bytes: usize) {
        self.used = self.used.saturating_sub(bytes);
    }

    /// How many bytes are still missing to fit `bytes` (0 when within the limit).
    pub fn deficit(&self, bytes: usize) -> usize {
        if !self.is_limited() {
            return 0;
        }
        self.used.saturating_add(bytes).saturating_sub(self.limit)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unlimited_always_accepts() {
        let mut b = MemoryBudget::new(0);
        assert!(b.try_reserve(usize::MAX / 2));
        assert_eq!(b.remaining(), usize::MAX);
        assert!(!b.is_limited());
    }

    #[test]
    fn limit_is_enforced_at_the_boundary() {
        let mut b = MemoryBudget::new(100);
        assert!(b.try_reserve(60));
        assert!(b.try_reserve(40));
        assert!(!b.try_reserve(1));
        assert_eq!(b.used(), 100);
        assert_eq!(b.remaining(), 0);
    }

    #[test]
    fn release_never_underflows() {
        let mut b = MemoryBudget::new(100);
        b.release(10);
        assert_eq!(b.used(), 0);
    }

    #[test]
    fn deficit_reports_the_gap() {
        let mut b = MemoryBudget::new(100);
        b.try_reserve(90);
        assert_eq!(b.deficit(30), 20);
        assert_eq!(b.deficit(5), 0);
    }
}
