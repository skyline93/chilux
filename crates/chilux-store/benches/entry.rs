//! Microbenchmark for entry allocation and replacement.
//!
//! The server's SET hot path is "allocate a new entry → write key/value → free
//! the old entry". This measures that piece in isolation, to compare the system
//! malloc, mimalloc, and jemalloc, and to catch regressions after changes to the
//! entry layout or allocation strategy.
//!
//! As in `benches/hashing.rs`, the data is deterministic and comparable across
//! runs.

use std::hint::black_box;

use chilux_store::Entry;
use criterion::{BenchmarkId, Criterion, criterion_group, criterion_main};

/// Same key shape as `bench/matrix.tsv`: `key:<10-digit decimal>`.
fn key_for(i: u32) -> [u8; 16] {
    let s = format!("key:{i:010}");
    let mut k = [0u8; 16];
    k[..s.len()].copy_from_slice(s.as_bytes());
    k
}

fn value_32b() -> [u8; 32] {
    [0x5a; 32]
}

fn value_1k() -> Vec<u8> {
    vec![0xa5; 1024]
}

/// Full lifecycle of one entry: allocate, write, read the length back, free.
fn alloc_free(c: &mut Criterion) {
    let key = key_for(7);
    let mut g = c.benchmark_group("entry/alloc_free");
    for (name, value) in [("32b", value_32b().to_vec()), ("1kb", value_1k())] {
        g.bench_with_input(BenchmarkId::from_parameter(name), &value, |b, value| {
            b.iter(|| {
                let e = Entry::new(black_box(0x1234_5678), &key, black_box(value), 0);
                // The heap pointer must escape, or LLVM optimizes away the
                // whole allocation and free (measuring only total_len()
                // degrades to ~0.4 ns, which is just the empty loop).
                black_box(e.value());
                black_box(e.total_len());
                drop(e);
            })
        });
    }
    g.finish();
}

/// Steady-state SET cost: allocate the new entry first, then free the previous
/// one (the allocator can reuse the block just freed).
fn replace(c: &mut Criterion) {
    let key = key_for(7);
    let mut g = c.benchmark_group("entry/replace");
    for (name, value) in [("32b", value_32b().to_vec()), ("1kb", value_1k())] {
        g.bench_with_input(BenchmarkId::from_parameter(name), &value, |b, value| {
            let mut cur = Entry::new(0x1234_5678, &key, value, 0);
            b.iter(|| {
                let next = Entry::new(black_box(0x1234_5678), &key, black_box(value), 0);
                // The old entry is freed only on assignment, matching the hash
                // table's replace order.
                black_box(cur.value()[0]);
                cur = next;
            });
            black_box(cur.total_len());
        });
    }
    g.finish();
}

criterion_group!(benches, alloc_free, replace);
criterion_main!(benches);
