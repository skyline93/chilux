//! The coarse clock: the millisecond time source the hot path reads.

use std::time::{Duration, Instant};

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
