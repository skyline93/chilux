//! Thread scheduling and process accounting helpers.
//!
//! macOS has no hard CPU affinity; the data-plane threads are nudged towards
//! performance cores with a QoS class instead. Linux pins each thread to one
//! CPU from the set allowed by the kernel (respecting cgroups/`taskset`);
//! `CHILUX_NO_AFFINITY=1` disables the pin.

/// Apply a scheduling hint to the current thread.
///
/// A failure only loses a hint; correctness is unaffected, so no error is
/// returned.
pub fn tune_current_thread(index: u16) {
    #[cfg(target_os = "macos")]
    {
        let _ = index;
        // SAFETY: only the QoS class of the current thread is changed.
        // `USER_INTERACTIVE` keeps the thread on performance cores instead of
        // being demoted to efficiency cores.
        let rc = unsafe {
            libc::pthread_set_qos_class_self_np(libc::qos_class_t::QOS_CLASS_USER_INTERACTIVE, 0)
        };
        let _ = rc;
    }

    #[cfg(target_os = "linux")]
    {
        if std::env::var_os("CHILUX_NO_AFFINITY").is_some() {
            return;
        }
        // The allowed set is read from the kernel, so a container's cgroup CPU
        // mask is respected and CPUs numbered above 63 work. `cpu_set_t` has
        // private fields in libc, so a plain bitmap of the same shape is used.
        const WORDS: usize = 16; // 1024 CPUs, matching CPU_SETSIZE
        let mut allowed = [0u64; WORDS];
        // SAFETY: pid 0 means the current thread; the buffer is `WORDS * 8`
        // bytes, the size of a libc `cpu_set_t` on Linux.
        let rc = unsafe {
            libc::sched_getaffinity(
                0,
                std::mem::size_of_val(&allowed),
                allowed.as_mut_ptr().cast(),
            )
        };
        if rc != 0 {
            eprintln!("chilux: sched_getaffinity failed; leaving worker {index} unpinned");
            return;
        }
        let cpus: Vec<usize> = (0..WORDS * 64)
            .filter(|cpu| allowed[cpu / 64] & (1u64 << (cpu % 64)) != 0)
            .collect();
        if cpus.is_empty() {
            return;
        }
        let cpu = cpus[usize::from(index) % cpus.len()];
        let mut mask = [0u64; WORDS];
        mask[cpu / 64] |= 1u64 << (cpu % 64);
        // SAFETY: pid 0 means the current thread and the mask buffer has the
        // same size as the read set.
        let rc = unsafe {
            libc::sched_setaffinity(0, std::mem::size_of_val(&mask), mask.as_ptr().cast())
        };
        if rc != 0 {
            eprintln!("chilux: sched_setaffinity to CPU {cpu} failed for worker {index}");
        }
    }

    #[cfg(not(any(target_os = "macos", target_os = "linux")))]
    {
        let _ = index;
    }
}

/// Default number of data-plane threads.
///
/// On macOS `available_parallelism()` counts efficiency cores as well (a
/// 6P+4E machine reports 10), while an efficiency core delivers a fraction of
/// a performance core's throughput. Threads are therefore sized by the number
/// of performance cores, falling back to `available_parallelism()` when that
/// cannot be read. The result is never zero.
pub fn suggested_threads() -> usize {
    #[cfg(target_os = "macos")]
    if let Some(n) = sysctl_usize(b"hw.perflevel0.physicalcpu\0") {
        if n >= 1 {
            return n;
        }
    }

    std::thread::available_parallelism().map_or(1, |n| n.get())
}

/// Process CPU time as `(system seconds, user seconds)`.
pub fn cpu_times() -> (f64, f64) {
    let mut usage = std::mem::MaybeUninit::<libc::rusage>::uninit();
    // SAFETY: `getrusage` initializes the structure on success.
    let rc = unsafe { libc::getrusage(libc::RUSAGE_SELF, usage.as_mut_ptr()) };
    if rc != 0 {
        return (0.0, 0.0);
    }
    // SAFETY: initialized above; the fields are plain integers.
    let usage = unsafe { usage.assume_init() };
    let seconds = |tv: libc::timeval| tv.tv_sec as f64 + tv.tv_usec as f64 / 1_000_000.0;
    (seconds(usage.ru_stime), seconds(usage.ru_utime))
}

/// Resident set size of the process in bytes.
///
/// Linux reads the current RSS from `/proc/self/statm`; macOS asks the kernel
/// through `task_info(MACH_TASK_BASIC_INFO)`. Both are instantaneous values, so
/// `used_memory_rss` and `mem_fragmentation_ratio` mean the same thing on each
/// platform. If the Mach call fails, the peak RSS from `getrusage` is used as a
/// fallback (an upper bound, not an instantaneous value).
pub fn resident_memory() -> usize {
    #[cfg(target_os = "linux")]
    {
        if let Ok(statm) = std::fs::read_to_string("/proc/self/statm") {
            if let Some(pages) = statm
                .split_whitespace()
                .nth(1)
                .and_then(|s| s.parse::<usize>().ok())
            {
                // SAFETY: `sysconf` has no preconditions.
                let page = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
                if page > 0 {
                    return pages.saturating_mul(page as usize);
                }
            }
        }
        0
    }

    #[cfg(target_os = "macos")]
    {
        let mut info = std::mem::MaybeUninit::<libc::mach_task_basic_info_data_t>::uninit();
        let mut count = libc::MACH_TASK_BASIC_INFO_COUNT;
        // SAFETY: the buffer is sized for MACH_TASK_BASIC_INFO and the kernel
        // initializes `count` natural_t words on success. `mach_task_self` is
        // deprecated in libc in favour of the `mach2` crate, which is a larger
        // dependency than this one call warrants.
        #[allow(deprecated)]
        let rc = unsafe {
            libc::task_info(
                libc::mach_task_self(),
                libc::MACH_TASK_BASIC_INFO,
                info.as_mut_ptr().cast(),
                &mut count,
            )
        };
        if rc == 0 {
            // SAFETY: initialized above.
            let info = unsafe { info.assume_init() };
            return info.resident_size as usize;
        }

        let mut usage = std::mem::MaybeUninit::<libc::rusage>::uninit();
        // SAFETY: `getrusage` initializes the structure on success.
        let rc = unsafe { libc::getrusage(libc::RUSAGE_SELF, usage.as_mut_ptr()) };
        if rc == 0 {
            // SAFETY: initialized above; `ru_maxrss` is a plain integer.
            let usage = unsafe { usage.assume_init() };
            return usage.ru_maxrss.max(0) as usize;
        }
        0
    }

    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    {
        0
    }
}

/// Total physical memory in bytes, or `0` when it cannot be determined.
pub fn total_memory() -> usize {
    #[cfg(target_os = "macos")]
    {
        if let Some(n) = sysctl_usize(b"hw.memsize\0") {
            return n;
        }
        0
    }

    #[cfg(target_os = "linux")]
    {
        if let Ok(meminfo) = std::fs::read_to_string("/proc/meminfo") {
            for line in meminfo.lines() {
                if let Some(rest) = line.strip_prefix("MemTotal:") {
                    let kb = rest
                        .split_whitespace()
                        .next()
                        .and_then(|s| s.parse::<usize>().ok())
                        .unwrap_or(0);
                    return kb.saturating_mul(1024);
                }
            }
        }
        0
    }

    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    {
        0
    }
}

/// Human-readable byte count, matching the `INFO` format (`1.50M`).
pub fn human_bytes(bytes: usize) -> String {
    const UNITS: [&str; 4] = ["B", "K", "M", "G"];
    let mut value = bytes as f64;
    let mut unit = 0;
    while value >= 1024.0 && unit + 1 < UNITS.len() {
        value /= 1024.0;
        unit += 1;
    }
    if unit == 0 {
        format!("{bytes}B")
    } else {
        format!("{value:.2}{}", UNITS[unit])
    }
}

#[cfg(target_os = "macos")]
fn sysctl_usize(name: &[u8]) -> Option<usize> {
    let name = std::ffi::CStr::from_bytes_with_nul(name).ok()?;
    let mut value: u64 = 0;
    let mut size = std::mem::size_of::<u64>();
    // SAFETY: buffer and length follow the `sysctlbyname` contract.
    let rc = unsafe {
        libc::sysctlbyname(
            name.as_ptr(),
            std::ptr::from_mut(&mut value).cast(),
            std::ptr::from_mut(&mut size),
            std::ptr::null_mut(),
            0,
        )
    };
    (rc == 0).then_some(value as usize)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn suggested_threads_is_positive() {
        assert!(suggested_threads() >= 1);
    }

    #[test]
    fn human_bytes_formats_units() {
        assert_eq!(human_bytes(999), "999B");
        assert_eq!(human_bytes(1024), "1.00K");
        assert_eq!(human_bytes(1024 * 1024), "1.00M");
    }

    #[test]
    fn cpu_times_are_not_negative() {
        let (sys, user) = cpu_times();
        assert!(sys >= 0.0 && user >= 0.0);
    }
}
