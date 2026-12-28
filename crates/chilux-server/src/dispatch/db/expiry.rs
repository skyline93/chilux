//! Active expiry: the tick that scans every segment under a budget.

use super::*;

impl Db {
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
}
