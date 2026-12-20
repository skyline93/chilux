//! Measure `SegLock` read/write cost without contention and under multithreaded
//! contention.
//!
//! ```text
//! cargo run --release -p chilux-store --example lock_bench
//! ```

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Instant;

use chilux_store::SegLock;

const OPS: u64 = 20_000_000;

fn main() {
    let nthreads = std::thread::available_parallelism()
        .map_or(6, |n| n.get())
        .min(6);
    println!("threads = {nthreads}, ops/thread = {OPS}");

    // Single thread: the lock's own overhead.
    let single = run_once(1);
    println!("1 thread  : {:>8.2} ns/read", single);

    // Multiple threads: all reading the same segment (worst case).
    let shared = run_once(nthreads);
    println!(
        "{nthreads} threads : {:>8.2} ns/read (same segment)",
        shared
    );

    // Each thread reads its own segment (closer to the real segment distribution).
    let segs: Arc<Vec<SegLock<u64>>> = Arc::new((0..nthreads).map(|_| SegLock::new(0)).collect());
    let segs2 = Arc::clone(&segs);
    let ops2 = Arc::new(AtomicU64::new(0));
    let stop = Arc::new(AtomicBool::new(false));
    let mut handles = Vec::new();
    for i in 0..nthreads {
        let segs = Arc::clone(&segs2);
        let ops = Arc::clone(&ops2);
        handles.push(std::thread::spawn(move || {
            let mut n = 0u64;
            for _ in 0..OPS {
                let v = segs[i % nthreads].read();
                n += core::hint::black_box(*v);
            }
            ops.fetch_add(n, Ordering::Relaxed);
        }));
    }
    let _ = stop;
    let t0 = Instant::now();
    for h in handles {
        h.join().unwrap();
    }
    let ns = t0.elapsed().as_nanos() as f64 / (OPS * nthreads as u64) as f64;
    println!(
        "{nthreads} threads : {:>8.2} ns/read (own segment, total {:.1}M/s)",
        ns,
        (OPS as f64 * nthreads as f64) / ns
    );
    let _ = segs;
}

fn run_once(nthreads: usize) -> f64 {
    let lock: Arc<SegLock<u64>> = Arc::new(SegLock::new(0));
    let mut handles = Vec::new();
    for _ in 0..nthreads {
        let lock = Arc::clone(&lock);
        handles.push(std::thread::spawn(move || {
            let mut n = 0u64;
            for _ in 0..OPS {
                let v = lock.read();
                n += core::hint::black_box(*v);
            }
            n
        }));
    }
    let t0 = Instant::now();
    for h in handles {
        h.join().unwrap();
    }
    t0.elapsed().as_nanos() as f64 / (OPS * nthreads as u64) as f64
}
