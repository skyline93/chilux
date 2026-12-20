//! Baseline benchmark for the base cost of hashing and hash-table lookups.
//!
//! This is not a final performance report; it sets a "floor" for tuning: an
//! entry lookup cannot be faster than this, so anything slower later indicates
//! unexpected overhead.

use std::hint::black_box;

use criterion::{Criterion, criterion_group, criterion_main};
use hashbrown::HashMap;

const KEYS: u32 = 1_000_000;

/// Build 16-byte keys deterministically so runs stay comparable.
fn key_for(i: u32) -> [u8; 16] {
    let mut k = [0u8; 16];
    k[0..4].copy_from_slice(&i.to_le_bytes());
    k[4..8].copy_from_slice(&i.rotate_left(13).to_le_bytes());
    k[8..12].copy_from_slice(&i.wrapping_mul(2_654_435_761).to_le_bytes());
    k[12..16].copy_from_slice(&i.rotate_right(7).to_le_bytes());
    k
}

fn hash_bench(c: &mut Criterion) {
    let state = ahash::RandomState::with_seeds(
        0x9e37_79b9_7f4a_7c15,
        0x85eb_ca6b_9080_1b1d,
        0xc2b2_ae35_27d4_eb2f,
        0x27d4_eb2f_1656_67c5,
    );
    let keys: Vec<[u8; 16]> = (0..1024).map(key_for).collect();

    c.bench_function("ahash/16B-key", |b| {
        b.iter(|| {
            let mut acc = 0u64;
            for k in &keys {
                // hash_one is equivalent to build_hasher+write+finish but is not
                // flagged by clippy as a hand-written implementation.
                acc = acc.wrapping_add(state.hash_one(k));
            }
            black_box(acc)
        })
    });
}

fn hashbrown_bench(c: &mut Criterion) {
    let keys: Vec<[u8; 16]> = (0..KEYS).map(key_for).collect();
    let mut map: HashMap<[u8; 16], u32> = HashMap::with_capacity(KEYS as usize);
    for (i, k) in keys.iter().enumerate() {
        map.insert(*k, i as u32);
    }

    c.bench_function("hashbrown/get-1M", |b| {
        b.iter(|| {
            let mut acc = 0u64;
            for k in keys.iter().take(1024) {
                acc = acc.wrapping_add(map.get(k).copied().unwrap_or(0) as u64);
            }
            black_box(acc)
        })
    });
}

/// This implementation's table: the comparison target is not hashbrown but
/// "hashbrown + one extra pointer chase", i.e. Redis's dictEntry → SDS key →
/// robj/SDS value path.
fn table_bench(c: &mut Criterion) {
    use chilux_store::{Entry, Table};

    let keys: Vec<[u8; 16]> = (0..KEYS).map(key_for).collect();
    let mut t = Table::new(0);
    for k in &keys {
        let h = t.hash(k);
        t.insert(Entry::new(h, k, &[0u8; 32], 0)).expect("insert");
    }

    c.bench_function("chilux/get-1M", |b| {
        b.iter(|| {
            let mut acc = 0usize;
            for k in keys.iter().take(1024) {
                let h = t.hash(k);
                acc += t.get(h, k).map_or(0, |e| e.value().len());
            }
            black_box(acc)
        })
    });
}

criterion_group!(benches, hash_bench, hashbrown_bench, table_bench);
criterion_main!(benches);
