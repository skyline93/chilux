//! Memory accounting shared by every segment of one database.
//!
//! When a database is segmented (the shared data plane), all segments must draw
//! from **one** budget: a per-segment split lets a skewed key distribution fill
//! one segment while the others sit idle, and it makes the reported total depend
//! on how the keys happened to hash. The counters here are therefore shared
//! behind `Arc<AtomicUsize>` and updated with plain atomic adds; the reserved
//! size is checked against the limit with an add-then-rollback sequence, which
//! keeps the fast path to one atomic read-modify-write.
//!
//! Two counters are kept apart:
//!
//! - `used` is the bytes of live entry allocations (header + key + value);
//! - `overhead` is the slot arrays and timing-wheel storage, which live as long
//!   as the segment does and must be part of the same limit.
//!
//! Admission checks `used + overhead + new`. A single-threaded table creates its
//! own budget, so the accounting behaves exactly as before there.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

/// Shared memory accounting for one database.
#[derive(Debug, Clone)]
pub struct MemoryBudget {
    limit: Arc<AtomicUsize>,
    /// Entries plus overhead. Admission CASes this one value, so slot or
    /// timing-wheel growth cannot slip past a concurrent reservation.
    total: Arc<AtomicUsize>,
    /// The non-entry part of `total`, kept for `INFO` and diagnostics.
    overhead: Arc<AtomicUsize>,
    peak: Arc<AtomicUsize>,
}

impl MemoryBudget {
    /// `limit == 0` means unlimited.
    pub fn new(limit: usize) -> Self {
        Self {
            limit: Arc::new(AtomicUsize::new(limit)),
            total: Arc::new(AtomicUsize::new(0)),
            overhead: Arc::new(AtomicUsize::new(0)),
            peak: Arc::new(AtomicUsize::new(0)),
        }
    }

    /// Budget limit; `0` means unlimited.
    pub fn limit(&self) -> usize {
        self.limit.load(Ordering::Relaxed)
    }

    /// Change the limit at runtime (CONFIG SET maxmemory). `0` means unlimited.
    pub fn set_limit(&self, limit: usize) {
        self.limit.store(limit, Ordering::Relaxed);
        self.note_peak();
    }

    /// Bytes of live entries currently accounted.
    pub fn used(&self) -> usize {
        self.total()
            .saturating_sub(self.overhead.load(Ordering::Relaxed))
    }

    /// Bytes of slot arrays, timing-wheel nodes and timer key copies.
    pub fn overhead(&self) -> usize {
        self.overhead.load(Ordering::Relaxed)
    }

    /// Total accounted bytes (entries plus overhead).
    pub fn total(&self) -> usize {
        self.total.load(Ordering::Relaxed)
    }

    /// Highest total ever observed, updated on every reservation.
    pub fn peak(&self) -> usize {
        self.peak.load(Ordering::Relaxed)
    }

    /// Whether a limit is set.
    pub fn is_limited(&self) -> bool {
        self.limit() != 0
    }

    /// Bytes still available; returns `usize::MAX` when unlimited.
    pub fn remaining(&self) -> usize {
        let limit = self.limit();
        if limit == 0 {
            usize::MAX
        } else {
            limit.saturating_sub(self.total())
        }
    }

    /// Account a reservation. Returns `false` when over the limit; the caller
    /// decides whether to evict or return OOM.
    ///
    /// The check and the commit are one CAS, so a rejected reservation is never
    /// visible to other segments as transiently used memory.
    pub fn try_reserve(&self, bytes: usize) -> bool {
        self.try_reserve_with_overhead(bytes, 0)
    }

    /// Reserve entry bytes and non-entry bytes in one admission decision.
    ///
    /// The CAS commits the sum to `total`; the overhead counter is updated
    /// afterwards so `used()` may transiently include the overhead, never the
    /// reverse.
    pub fn try_reserve_with_overhead(&self, entry_bytes: usize, overhead_bytes: usize) -> bool {
        let limit = self.limit();
        let add = entry_bytes.saturating_add(overhead_bytes);
        let mut current = self.total.load(Ordering::Relaxed);
        loop {
            if limit != 0 && current.saturating_add(add) > limit {
                return false;
            }
            match self.total.compare_exchange_weak(
                current,
                current.saturating_add(add),
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => {
                    if overhead_bytes > 0 {
                        self.overhead.fetch_add(overhead_bytes, Ordering::Relaxed);
                    }
                    self.note_peak();
                    return true;
                }
                Err(seen) => current = seen,
            }
        }
    }

    /// Whether `bytes` would still fit, without reserving them.
    pub fn would_fit(&self, bytes: usize) -> bool {
        let limit = self.limit();
        limit == 0 || self.total().saturating_add(bytes) <= limit
    }

    /// Account replacing an entry of `old` bytes with one of `new` bytes.
    ///
    /// The delta is one atomic operation, so a shrink cannot be observed as
    /// free space and stolen by another thread before the old entry is
    /// accounted back.
    pub fn try_replace(&self, old: usize, new: usize) -> bool {
        if new <= old {
            self.release(old - new);
            true
        } else {
            self.try_reserve(new - old)
        }
    }

    /// Account a release. The caller must not release without a matching
    /// reservation; this saturates to avoid underflow.
    pub fn release(&self, bytes: usize) {
        subtract_saturating(&self.total, bytes);
    }

    /// Account bytes past the limit. Used when loading a replica's full sync,
    /// where Redis semantics are to load over `maxmemory` rather than fail.
    pub fn reserve_unchecked(&self, entry_bytes: usize, overhead_bytes: usize) {
        let add = entry_bytes.saturating_add(overhead_bytes);
        self.total.fetch_add(add, Ordering::Relaxed);
        if overhead_bytes > 0 {
            self.overhead.fetch_add(overhead_bytes, Ordering::Relaxed);
        }
        self.note_peak();
    }

    /// Add to the non-entry (slot and timing-wheel) accounting.
    pub fn add_overhead(&self, bytes: usize) {
        // Add to `total` first: `used()` may over-report for a moment, but it
        // can never underflow or hide the overhead from admission control.
        self.total.fetch_add(bytes, Ordering::Relaxed);
        self.overhead.fetch_add(bytes, Ordering::Relaxed);
        self.note_peak();
    }

    /// Subtract from the non-entry accounting.
    pub fn release_overhead(&self, bytes: usize) {
        subtract_saturating(&self.overhead, bytes);
        subtract_saturating(&self.total, bytes);
    }

    /// How many bytes are still missing to fit `bytes` (0 when within the limit).
    pub fn deficit(&self, bytes: usize) -> usize {
        let limit = self.limit();
        if limit == 0 {
            return 0;
        }
        self.total().saturating_add(bytes).saturating_sub(limit)
    }

    fn note_peak(&self) {
        let total = self.total();
        self.peak.fetch_max(total, Ordering::Relaxed);
    }
}

/// Subtract without underflowing, using a CAS loop (the atomic fetch-update
/// helper is newer than the workspace MSRV).
fn subtract_saturating(counter: &AtomicUsize, bytes: usize) {
    let mut current = counter.load(Ordering::Relaxed);
    loop {
        let next = current.saturating_sub(bytes);
        match counter.compare_exchange_weak(current, next, Ordering::Relaxed, Ordering::Relaxed) {
            Ok(_) => return,
            Err(seen) => current = seen,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unlimited_always_accepts() {
        let b = MemoryBudget::new(0);
        assert!(b.try_reserve(usize::MAX / 2));
        assert_eq!(b.remaining(), usize::MAX);
        assert!(!b.is_limited());
    }

    #[test]
    fn limit_is_enforced_at_the_boundary() {
        let b = MemoryBudget::new(100);
        assert!(b.try_reserve(60));
        assert!(b.try_reserve(40));
        assert!(!b.try_reserve(1));
        assert_eq!(b.used(), 100);
        assert_eq!(b.remaining(), 0);
    }

    #[test]
    fn release_never_underflows() {
        let b = MemoryBudget::new(100);
        b.release(10);
        assert_eq!(b.used(), 0);
    }

    #[test]
    fn overhead_counts_against_the_limit() {
        let b = MemoryBudget::new(100);
        b.add_overhead(70);
        assert!(!b.try_reserve(31));
        assert!(b.try_reserve(30));
        assert_eq!(b.total(), 100);
        b.release_overhead(70);
        assert!(b.try_reserve(70));
    }

    #[test]
    fn clones_share_one_budget() {
        let a = MemoryBudget::new(100);
        let b = a.clone();
        assert!(a.try_reserve(80));
        assert!(!b.try_reserve(30));
        assert_eq!(b.used(), 80);
    }

    #[test]
    fn deficit_reports_the_gap() {
        let b = MemoryBudget::new(100);
        assert!(b.try_reserve(90));
        assert_eq!(b.deficit(30), 20);
        assert_eq!(b.deficit(5), 0);
    }

    #[test]
    fn peak_tracks_the_high_water_mark() {
        let b = MemoryBudget::new(0);
        assert!(b.try_reserve(40));
        assert!(b.try_reserve(40));
        b.release(40);
        assert_eq!(b.peak(), 80);
        assert_eq!(b.total(), 40);
    }
}
