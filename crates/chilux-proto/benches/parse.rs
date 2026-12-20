//! Microbenchmarks for the parse hot path.
//!
//! Exercises the `GET <32B>` path: 16 pipelined commands (about 500B) parsed in one
//! pass. Each iteration parses the whole batch of 16; `throughput` counts commands per
//! batch so the result maps directly to ops/s.

use chilux_proto::{Writer, parse_command};
use criterion::{Criterion, Throughput, criterion_group, criterion_main};

/// Same shape as `base-get-32-p16` in `bench/run.sh`: 16 `GET key:<n>` commands.
fn get_pipeline() -> Vec<u8> {
    let mut buf = Vec::with_capacity(512);
    for i in 0..16 {
        let key = format!("key:{i:010}");
        buf.extend_from_slice(b"*2\r\n$3\r\nGET\r\n");
        buf.extend_from_slice(format!("${}\r\n", key.len()).as_bytes());
        buf.extend_from_slice(key.as_bytes());
        buf.extend_from_slice(b"\r\n");
    }
    buf
}

fn bench_parse(c: &mut Criterion) {
    let buf = get_pipeline();
    let mut g = c.benchmark_group("parse");
    g.throughput(Throughput::Elements(16));
    g.bench_function("get_32b_p16", |b| {
        b.iter(|| {
            let mut off = 0;
            let mut n = 0u32;
            while off < buf.len() {
                let (_, used) = parse_command(&buf, off).unwrap().expect("complete");
                off += used;
                n += 1;
            }
            assert_eq!(n, 16);
            n
        });
    });
    g.finish();
}

fn bench_encode(c: &mut Criterion) {
    let value = [b'v'; 32];
    let mut out = Vec::with_capacity(1024);
    let mut g = c.benchmark_group("encode");
    g.throughput(Throughput::Elements(16));
    g.bench_function("bulk_32b_p16", |b| {
        b.iter(|| {
            out.clear();
            let mut w = Writer::new(&mut out, chilux_proto::RespVersion::V2);
            for _ in 0..16 {
                w.bulk(&value);
            }
            out.len()
        });
    });
    g.finish();
}

criterion_group!(benches, bench_parse, bench_encode);
criterion_main!(benches);
