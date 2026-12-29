//! A cheap monotonic nanosecond clock for per-command timing.
//!
//! The slow log reads the clock once per command. Where the architecture
//! exposes a counter (the TSC on x86_64, the virtual counter on aarch64), the
//! clock reads it directly and converts the count with a factor calibrated once
//! against `Instant`. On other targets, or if calibration fails, it falls back
//! to `Instant::now`.

use std::sync::OnceLock;
use std::time::{Duration, Instant};

enum Source {
    Counter {
        base_ticks: u64,
        /// Nanoseconds per tick in 32.32 fixed point.
        ns_per_tick_q32: u128,
    },
    Instant {
        origin: Instant,
    },
}

static SOURCE: OnceLock<Source> = OnceLock::new();

#[inline]
fn read_counter() -> Option<u64> {
    #[cfg(target_arch = "x86_64")]
    {
        // SAFETY: `rdtsc` is available on every x86_64 CPU.
        Some(unsafe { core::arch::x86_64::_rdtsc() })
    }
    #[cfg(target_arch = "aarch64")]
    {
        let ticks: u64;
        // SAFETY: the virtual counter is readable from EL0 on Linux and macOS.
        unsafe {
            core::arch::asm!(
                "mrs {}, cntvct_el0",
                out(reg) ticks,
                options(nomem, nostack, preserves_flags)
            );
        }
        Some(ticks)
    }
    #[cfg(not(any(target_arch = "x86_64", target_arch = "aarch64")))]
    {
        None
    }
}

/// Measure how many ticks pass in a short, bounded interval.
fn calibrate() -> Option<(u64, u128)> {
    let start_ticks = read_counter()?;
    let start = Instant::now();
    loop {
        if start.elapsed() >= Duration::from_millis(2) {
            break;
        }
        core::hint::spin_loop();
    }
    let end_ticks = read_counter()?;
    let elapsed_ns = start.elapsed().as_nanos();
    let delta = end_ticks.wrapping_sub(start_ticks);
    if delta == 0 || elapsed_ns == 0 {
        return None;
    }
    let ns_per_tick_q32 = (elapsed_ns << 32) / u128::from(delta);
    if ns_per_tick_q32 == 0 {
        return None;
    }
    Some((start_ticks, ns_per_tick_q32))
}

fn source() -> &'static Source {
    SOURCE.get_or_init(|| match calibrate() {
        Some((base_ticks, ns_per_tick_q32)) => Source::Counter {
            base_ticks,
            ns_per_tick_q32,
        },
        None => Source::Instant {
            origin: Instant::now(),
        },
    })
}

/// Nanoseconds since the first call, from a fast monotonic source.
///
/// The epoch is the first call in this process, so values are comparable only
/// within the process. The first call calibrates the counter, which takes about
/// two milliseconds once.
#[inline]
pub fn now_ns() -> u64 {
    match source() {
        Source::Counter {
            base_ticks,
            ns_per_tick_q32,
        } => match read_counter() {
            Some(ticks) => {
                let delta = ticks.wrapping_sub(*base_ticks);
                ((u128::from(delta) * *ns_per_tick_q32) >> 32) as u64
            }
            None => 0,
        },
        Source::Instant { origin } => origin.elapsed().as_nanos() as u64,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn now_ns_is_monotonic_and_advances() {
        let a = now_ns();
        let b = now_ns();
        assert!(b >= a);
        std::thread::sleep(Duration::from_millis(5));
        let c = now_ns();
        assert!(c > b, "{c} should be after {b}");
        // The elapsed time should be in the right order of magnitude (allow for
        // scheduling and calibration error).
        let elapsed_ns = c - b;
        assert!(
            (1_000_000..200_000_000).contains(&elapsed_ns),
            "5 ms sleep measured as {elapsed_ns} ns"
        );
    }
}
