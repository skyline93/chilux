//! MGET throughput benchmark: pipelined MGET of 16 keys, with keys and values of
//! fixed length, so each reply has a fixed size and the client only has to read
//! that many bytes without parsing the protocol.
//!
//! ```text
//! chilux-mget --port 6390 --conns 64 --pipeline 16 --seconds 10
//! ```
//!
//! Outputs MGET commands per second and keys per second; `--keys` sets the key
//! space, and the 16 keys are drawn uniformly at random (spanning multiple
//! segments/shards).

use std::io::{Read, Write};
use std::net::TcpStream;
use std::process::ExitCode;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::thread;
use std::time::{Duration, Instant};

fn main() -> ExitCode {
    let args = Args::parse(std::env::args().skip(1));

    if let Err(e) = preload(&args) {
        eprintln!("chilux-mget: preload failed: {e}");
        return ExitCode::FAILURE;
    }

    let stop = Arc::new(AtomicBool::new(false));
    let ready = Arc::new(AtomicU64::new(0));
    let mut handles = Vec::with_capacity(args.conns);

    for _ in 0..args.conns {
        let args = args.clone();
        let stop = Arc::clone(&stop);
        let ready = Arc::clone(&ready);
        handles.push(thread::spawn(move || -> std::io::Result<u64> {
            let mut stream = TcpStream::connect((args.host.as_str(), args.port))?;
            stream.set_nodelay(true)?;

            // Bytes per MGET reply: `*17\r\n` + 16 × (`$<len>\r\n` + value + `\r\n`).
            let one = 5 + 16 * (args.value_size + 7);
            let expect = one * args.pipeline;

            let mut rng = Rng::new(0x9e37_79b9 ^ (ready.fetch_add(1, Ordering::Relaxed) + 1));
            let mut out = Vec::with_capacity(32 * args.pipeline);
            let mut buf = vec![0u8; expect];
            let mut count = 0u64;

            // Start together once all connections are ready.
            while ready.load(Ordering::Acquire) < args.conns as u64 {
                std::hint::spin_loop();
            }

            while !stop.load(Ordering::Relaxed) {
                out.clear();
                for _ in 0..args.pipeline {
                    encode_mget(&mut out, &args, &mut rng);
                }
                stream.write_all(&out)?;
                stream.read_exact(&mut buf)?;
                count += args.pipeline as u64;
            }
            Ok(count)
        }));
    }

    thread::sleep(Duration::from_millis(50));
    let start = Instant::now();
    thread::sleep(Duration::from_secs(args.seconds));
    stop.store(true, Ordering::Relaxed);

    let mut total = 0u64;
    for h in handles {
        match h.join() {
            Ok(Ok(n)) => total += n,
            Ok(Err(e)) => {
                eprintln!("chilux-mget: client failed: {e}");
                return ExitCode::FAILURE;
            }
            Err(_) => {
                eprintln!("chilux-mget: client panicked");
                return ExitCode::FAILURE;
            }
        }
    }

    let secs = start.elapsed().as_secs_f64();
    println!(
        "MGET16 x{} conns, pipeline {}: {:.0} MGET/s, {:.0} keys/s",
        args.conns,
        args.pipeline,
        total as f64 / secs,
        total as f64 * 16.0 / secs
    );
    ExitCode::SUCCESS
}

/// Fill the key space with pipelined SETs (same fixed-length values as the
/// benchmark).
fn preload(args: &Args) -> std::io::Result<()> {
    let mut stream = TcpStream::connect((args.host.as_str(), args.port))?;
    stream.set_nodelay(true)?;
    let value = vec![b'v'; args.value_size];
    let mut wire = Vec::with_capacity(64 * 64);
    let mut pending = 0usize;
    for i in 0..args.keys {
        encode_set(&mut wire, &key_name(args, i), &value);
        pending += 1;
        if pending == 1024 {
            stream.write_all(&wire)?;
            drain(&mut stream, pending)?;
            wire.clear();
            pending = 0;
        }
    }
    if pending > 0 {
        stream.write_all(&wire)?;
        drain(&mut stream, pending)?;
    }
    Ok(())
}

/// Read and discard `n` `+OK` replies (5 bytes each).
fn drain(stream: &mut TcpStream, n: usize) -> std::io::Result<()> {
    let mut buf = vec![0u8; n * 5];
    stream.read_exact(&mut buf)
}

fn key_name(args: &Args, i: u64) -> Vec<u8> {
    format!("{:0width$}", i, width = args.key_size).into_bytes()
}

fn encode_set(out: &mut Vec<u8>, key: &[u8], value: &[u8]) {
    out.extend_from_slice(b"*3\r\n$3\r\nSET\r\n");
    out.extend_from_slice(format!("${}\r\n", key.len()).as_bytes());
    out.extend_from_slice(key);
    out.extend_from_slice(b"\r\n");
    out.extend_from_slice(format!("${}\r\n", value.len()).as_bytes());
    out.extend_from_slice(value);
    out.extend_from_slice(b"\r\n");
}

fn encode_mget(out: &mut Vec<u8>, args: &Args, rng: &mut Rng) {
    out.extend_from_slice(b"*17\r\n$4\r\nMGET\r\n");
    for _ in 0..16 {
        let k = key_name(args, rng.below(args.keys));
        out.extend_from_slice(format!("${}\r\n", k.len()).as_bytes());
        out.extend_from_slice(&k);
        out.extend_from_slice(b"\r\n");
    }
}

#[derive(Clone)]
struct Args {
    host: String,
    port: u16,
    conns: usize,
    pipeline: usize,
    seconds: u64,
    keys: u64,
    key_size: usize,
    value_size: usize,
}

impl Default for Args {
    fn default() -> Self {
        Self {
            host: "127.0.0.1".into(),
            port: 6390,
            conns: 64,
            pipeline: 16,
            seconds: 10,
            keys: 65_536,
            key_size: 16,
            value_size: 32,
        }
    }
}

impl Args {
    fn parse<I: Iterator<Item = String>>(mut it: I) -> Self {
        let mut a = Self::default();
        while let Some(flag) = it.next() {
            let Some(v) = it.next() else { break };
            match flag.as_str() {
                "--host" => a.host = v,
                "--port" => a.port = v.parse().unwrap_or(a.port),
                "--conns" => a.conns = v.parse().unwrap_or(a.conns),
                "--pipeline" => a.pipeline = v.parse().unwrap_or(a.pipeline),
                "--seconds" => a.seconds = v.parse().unwrap_or(a.seconds),
                "--keys" => a.keys = v.parse().unwrap_or(a.keys),
                "--value-size" => a.value_size = v.parse().unwrap_or(a.value_size),
                other => eprintln!("chilux-mget: ignoring unknown flag {other}"),
            }
        }
        a
    }
}

/// splitmix64, the same PRNG as chilux-diff.
struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Self {
        Self(seed)
    }

    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}
