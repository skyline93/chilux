//! Time: the coarse clock (this file) and the hierarchical timing wheel.
//!
//! The hot path must **not** read the system time on every operation: even a
//! `clock_gettime` through the vDSO costs about 20 ns, which is 2% of the CPU on
//! a core doing 1M ops/s. The event loop refreshes [`CoarseClock`] once per tick;
//! the rest of the code only reads the cached value.

#![deny(unsafe_op_in_unsafe_fn)]
#![warn(missing_docs)]

mod clock;
mod fast;
mod wheel;

pub use clock::CoarseClock;
pub use fast::now_ns;
pub use wheel::Wheel;

/// Milliseconds per minute, for readability in tests.
pub const MS_PER_MIN: u64 = 60_000;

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
