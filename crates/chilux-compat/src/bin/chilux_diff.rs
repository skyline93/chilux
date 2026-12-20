//! Differential test driver: sends the same command sequence to Redis and to
//! chilux and compares the replies byte for byte.
//!
//! Usage:
//!
//! ```text
//! chilux-diff --redis 127.0.0.1:6379 --chilux 127.0.0.1:6390 --ops 10000 [--seed 42]
//! chilux-diff --redis 127.0.0.1:6379 --chilux 127.0.0.1:6393 --ops 20000 --threads 6
//! ```
//!
//! The command sequence comes from a fixed-seed PRNG, so a failure can be
//! replayed with the same `--seed`. Only deterministic commands are used: no
//! `TIME` (two calls always differ), no `CLIENT ID/INFO` (addresses and ids
//! differ), no TTL reads that depend on the current time (`TTL`/`PTTL`), and no
//! `EXPIRE GT/LT` (they compare absolute expiry instants, and within one
//! millisecond the result depends on whether the real clock crosses a millisecond
//! boundary); `EXAT/PXAT` only use the two fixed timestamps 1 (far past) and
//! 9999999999 (far future).
//!
//! With `--threads N`, each thread opens its own pair of connections and touches
//! only its own key prefix (`t0:`, `t1:`, …), so several worker threads are
//! exercised at once without interfering; `FLUSHDB` is global state and is not
//! generated in multithreaded mode; `DBSIZE` would count not-yet-reclaimed expired
//! keys and is never generated.

use std::io::{self, Read, Write};
use std::net::TcpStream;
use std::process::ExitCode;
use std::time::Duration;

use chilux_compat::compare;

fn main() -> ExitCode {
    let args = Args::parse(std::env::args().skip(1));

    // Both sides start from the same empty database; in multithreaded mode this
    // is the only place it is cleared.
    let flush = b"*1\r\n$8\r\nFLUSHALL\r\n".to_vec();
    if let Err(e) = both_connect(&args, &flush) {
        eprintln!("chilux-diff: handshake failed: {e}");
        return ExitCode::FAILURE;
    }

    if args.threads <= 1 {
        run_worker(&args, 1, String::new())
    } else {
        let mut handles = Vec::with_capacity(args.threads);
        for t in 0..args.threads {
            let args = args.clone();
            handles.push(std::thread::spawn(move || {
                run_worker(&args, t as u64, format!("t{t}:"))
            }));
        }
        let mut code = ExitCode::SUCCESS;
        for h in handles {
            match h.join() {
                Ok(c) if c == ExitCode::SUCCESS => {}
                _ => code = ExitCode::FAILURE,
            }
        }
        if code == ExitCode::SUCCESS {
            println!(
                "chilux-diff: {} threads x {} commands, replies byte-identical (seed {})",
                args.threads, args.ops, args.seed
            );
        }
        code
    }
}

fn both_connect(args: &Args, wire: &[u8]) -> io::Result<()> {
    let mut redis = ReplyReader::connect(&args.redis)?;
    let mut chilux = ReplyReader::connect(&args.chilux)?;
    both(&mut redis, &mut chilux, wire)
}

/// Differential loop within one thread: `seed ^ t` makes each thread's sequence
/// distinct while the whole run stays reproducible.
fn run_worker(args: &Args, t: u64, prefix: String) -> ExitCode {
    let mut redis = match ReplyReader::connect(&args.redis) {
        Ok(c) => c,
        Err(e) => {
            eprintln!(
                "chilux-diff: cannot connect to redis at {}: {e}",
                args.redis
            );
            return ExitCode::FAILURE;
        }
    };
    let mut chilux = match ReplyReader::connect(&args.chilux) {
        Ok(c) => c,
        Err(e) => {
            eprintln!(
                "chilux-diff: cannot connect to chilux at {}: {e}",
                args.chilux
            );
            return ExitCode::FAILURE;
        }
    };

    let mut rng = Rng::new(args.seed ^ t);
    let mut mismatches = 0u32;
    // With CHILUX_DIFF_TRACE=1, keep the most recent commands and print them on a
    // mismatch for reproduction.
    let trace = std::env::var_os("CHILUX_DIFF_TRACE").is_some();
    let mut recent: std::collections::VecDeque<String> = std::collections::VecDeque::new();

    for i in 0..args.ops {
        let argv = generate(&mut rng, &prefix, args.threads > 1);
        let wire = encode(&argv);
        if trace {
            if recent.len() == 20 {
                recent.pop_front();
            }
            recent.push_back(display(&argv));
        }

        let expected = match redis.request(&wire) {
            Ok(r) => r,
            Err(e) => {
                eprintln!("chilux-diff[t{t}]: redis failed at op {i}: {e}");
                return ExitCode::FAILURE;
            }
        };
        let actual = match chilux.request(&wire) {
            Ok(r) => r,
            Err(e) => {
                eprintln!("chilux-diff[t{t}]: chilux failed at op {i}: {e}");
                return ExitCode::FAILURE;
            }
        };

        if let Some(m) = compare(&expected, &actual) {
            mismatches += 1;
            eprintln!(
                "MISMATCH[t{t}] op #{i} `{}`\n  offset {}\n  redis: {:?}\n  chilux  : {:?}",
                display(&argv),
                m.offset,
                String::from_utf8_lossy(&m.expected),
                String::from_utf8_lossy(&m.actual),
            );
            if trace {
                eprintln!("  recent commands:");
                for c in &recent {
                    eprintln!("    {c}");
                }
            }
            if mismatches >= args.max_reports {
                eprintln!("chilux-diff[t{t}]: stopping after {mismatches} mismatches");
                return ExitCode::FAILURE;
            }
        }
    }

    if mismatches == 0 {
        if args.threads <= 1 {
            println!(
                "chilux-diff: {} commands, replies byte-identical (seed {})",
                args.ops, args.seed
            );
        }
        ExitCode::SUCCESS
    } else {
        eprintln!(
            "chilux-diff[t{t}]: {mismatches} mismatches in {} commands",
            args.ops
        );
        ExitCode::FAILURE
    }
}

fn both(a: &mut ReplyReader, b: &mut ReplyReader, wire: &[u8]) -> io::Result<()> {
    a.request(wire)?;
    b.request(wire)?;
    Ok(())
}

// ── Command line ────────────────────────────────────────────────────────

#[derive(Clone)]
struct Args {
    redis: String,
    chilux: String,
    ops: usize,
    seed: u64,
    threads: usize,
    max_reports: u32,
}

impl Default for Args {
    fn default() -> Self {
        Self {
            redis: "127.0.0.1:6379".to_owned(),
            chilux: "127.0.0.1:6390".to_owned(),
            ops: 10_000,
            seed: 0x5eed_1234_abcd_0001,
            threads: 1,
            max_reports: 10,
        }
    }
}

impl Args {
    fn parse<I: Iterator<Item = String>>(mut it: I) -> Self {
        let mut a = Self::default();
        while let Some(flag) = it.next() {
            let Some(value) = it.next() else { break };
            match flag.as_str() {
                "--redis" => a.redis = value,
                "--chilux" => a.chilux = value,
                "--ops" => a.ops = value.parse().unwrap_or(a.ops),
                "--seed" => a.seed = value.parse().unwrap_or(a.seed),
                "--threads" => a.threads = value.parse().unwrap_or(a.threads).max(1),
                "--max-reports" => a.max_reports = value.parse().unwrap_or(a.max_reports),
                other => eprintln!("chilux-diff: ignoring unknown flag {other}"),
            }
        }
        a
    }
}

// ── Connection and reply framing ────────────────────────────────────────

/// One command per request, reading one complete reply. `buf` keeps bytes read but
/// not yet consumed.
struct ReplyReader {
    stream: TcpStream,
    buf: Vec<u8>,
    start: usize,
}

impl ReplyReader {
    fn connect(addr: &str) -> io::Result<Self> {
        let stream = TcpStream::connect(addr)?;
        stream.set_nodelay(true)?;
        stream.set_read_timeout(Some(Duration::from_secs(5)))?;
        Ok(Self {
            stream,
            buf: Vec::with_capacity(8 * 1024),
            start: 0,
        })
    }

    fn request(&mut self, wire: &[u8]) -> io::Result<Vec<u8>> {
        self.stream.write_all(wire)?;
        self.read_reply()
    }

    fn read_reply(&mut self) -> io::Result<Vec<u8>> {
        loop {
            if let Some(len) = reply_len(&self.buf[self.start..]) {
                let out = self.buf[self.start..self.start + len].to_vec();
                self.start += len;
                if self.start == self.buf.len() {
                    self.buf.clear();
                    self.start = 0;
                } else if self.start >= 4096 {
                    self.buf.drain(..self.start);
                    self.start = 0;
                }
                return Ok(out);
            }
            if self.buf.len() - self.start > 64 * 1024 * 1024 {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "reply larger than 64 MiB",
                ));
            }
            let mut chunk = [0u8; 16 * 1024];
            let n = self.stream.read(&mut chunk)?;
            if n == 0 {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "connection closed by peer",
                ));
            }
            self.buf.extend_from_slice(&chunk[..n]);
        }
    }
}

/// Size in bytes of one complete reply; `None` when the data is incomplete.
fn reply_len(buf: &[u8]) -> Option<usize> {
    let &first = buf.first()?;
    match first {
        b'+' | b'-' | b':' | b',' | b'(' | b'#' | b'_' => line_end(buf).map(|i| i + 2),
        b'$' | b'!' | b'=' => {
            let end = line_end(buf)?;
            let n = parse_len(&buf[1..end])?;
            if n < 0 {
                return Some(end + 2);
            }
            let total = end + 2 + n as usize + 2;
            (buf.len() >= total).then_some(total)
        }
        b'*' | b'~' | b'>' => aggregate_len(buf, 1),
        b'%' => aggregate_len(buf, 2),
        _ => None,
    }
}

fn aggregate_len(buf: &[u8], mult: usize) -> Option<usize> {
    let end = line_end(buf)?;
    let n = parse_len(&buf[1..end])?;
    if n < 0 {
        return Some(end + 2);
    }
    let mut off = end + 2;
    let items = usize::try_from(n).ok()?.checked_mul(mult)?;
    for _ in 0..items {
        off += reply_len(&buf[off..])?;
    }
    Some(off)
}

/// Index of the `\r` in `\r\n`.
fn line_end(buf: &[u8]) -> Option<usize> {
    buf.windows(2).position(|w| w == b"\r\n")
}

fn parse_len(bytes: &[u8]) -> Option<i64> {
    let (neg, digits) = match bytes.first()? {
        b'-' => (true, &bytes[1..]),
        _ => (false, bytes),
    };
    if digits.is_empty() {
        return None;
    }
    let mut v = 0i64;
    for &b in digits {
        if !b.is_ascii_digit() {
            return None;
        }
        v = v.checked_mul(10)?.checked_add(i64::from(b - b'0'))?;
    }
    Some(if neg { -v } else { v })
}

// ── Command generation ──────────────────────────────────────────────────

/// splitmix64: with a fixed seed the sequence is identical, so failures can be
/// reproduced.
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

const KEY_POOL: u64 = 64;

fn key(rng: &mut Rng, prefix: &str) -> Vec<u8> {
    format!("{prefix}k{:02}", rng.below(KEY_POOL)).into_bytes()
}

fn value(rng: &mut Rng) -> Vec<u8> {
    const ALPHABET: &[u8] = b"abcXYZ0123456789:.-_";
    let len = rng.below(48) as usize;
    let mut v = Vec::with_capacity(len);
    for _ in 0..len {
        let b = ALPHABET[rng.below(ALPHABET.len() as u64) as usize];
        v.push(b);
    }
    // Occasionally include a binary byte to check binary safety.
    if rng.below(16) == 0 && !v.is_empty() {
        v[0] = 0xFF;
    }
    v
}

fn int_arg(rng: &mut Rng) -> Vec<u8> {
    let n = rng.below(2001) as i64 - 1000;
    n.to_string().into_bytes()
}

/// Generate one command. `prefix` confines keys to this thread's namespace; with
/// `no_global`, global commands whose results other threads could change
/// concurrently (`DBSIZE`/`FLUSHDB`) are not generated.
fn generate(rng: &mut Rng, prefix: &str, no_global: bool) -> Vec<Vec<u8>> {
    let k = key(rng, prefix);
    let k2 = key(rng, prefix);
    let v = value(rng);

    let b = |s: &str| s.as_bytes().to_vec();

    let mut pick = rng.below(57);
    // DBSIZE (39) counts not-yet-reclaimed expired keys, and the two processes
    // reclaim at different times, so it is inherently not byte-comparable; it is
    // replaced with GET. In multithreaded mode FLUSHDB (41) is also changed
    // concurrently by other threads, so it becomes GET as well.
    if pick == 39 || (no_global && pick == 41) {
        pick = 16;
    }
    match pick {
        0 => vec![b("PING")],
        1 => vec![b("PING"), v],
        2 => vec![b("ECHO"), v],
        3 => vec![b("SET"), k, v],
        4 => vec![b("SET"), k, v, b("NX")],
        5 => vec![b("SET"), k, v, b("XX")],
        6 => vec![b("SET"), k, v, b("GET")],
        7 => vec![b("SET"), k, v, b("NX"), b("GET")],
        8 => vec![b("SET"), k, v, b("XX"), b("GET")],
        9 => vec![b("SET"), k, v, b("EX"), b("10000")],
        10 => vec![b("SET"), k, v, b("PX"), b("10000000")],
        11 => vec![b("SET"), k, v, b("KEEPTTL")],
        12 => vec![b("SET"), k, v, b("EX"), b("0")],
        13 => vec![b("SET"), k, v, b("NX"), b("XX")],
        14 => vec![b("SET"), k],
        15 => vec![b("SET"), k, v, b("PX"), b("notanint")],
        16 => vec![b("GET"), k],
        17 => vec![b("GET"), k, k2],
        18 => vec![b("GETEX"), k, b("PX"), b("10000000")],
        19 => vec![b("GETEX"), k, b("PERSIST")],
        20 => vec![b("GETDEL"), k],
        21 => vec![b("GETSET"), k, v],
        22 => vec![b("SETNX"), k, v],
        23 => vec![b("SETEX"), k, b("10000"), v],
        24 => vec![b("PSETEX"), k, b("10000000"), v],
        25 => vec![b("APPEND"), k, v],
        26 => vec![b("STRLEN"), k],
        27 => vec![b("INCR"), k],
        28 => vec![b("DECR"), k],
        29 => vec![b("INCRBY"), k, int_arg(rng)],
        30 => vec![b("DECRBY"), k, int_arg(rng)],
        31 => vec![b("INCRBY"), k, b("abc")],
        32 => vec![b("DEL"), k, k2],
        33 => vec![b("UNLINK"), k],
        34 => vec![b("EXISTS"), k.clone(), k, k2],
        35 => vec![b("TYPE"), k],
        36 => vec![b("MGET"), k, k2, b("missing-key")],
        37 => vec![b("MSET"), k, v.clone(), k2, v],
        38 => vec![b("MSET"), k],
        40 => vec![b("FOO"), k, k2],
        // Expiry family: only the return value is compared, not time-varying reads
        // like TTL/PTTL.
        42 => vec![b("EXPIRE"), k, b("10000")],
        43 => vec![b("EXPIRE"), k, b("-1")],
        44 => vec![b("PEXPIRE"), k, b("10000000")],
        45 => vec![b("EXPIREAT"), k, b("1")],
        46 => vec![b("PEXPIREAT"), k, b("1")],
        47 => vec![b("PERSIST"), k],
        48 => vec![b("EXPIRE"), k, b("10000"), b("NX")],
        49 => vec![b("EXPIRE"), k, b("10000"), b("XX")],
        // GT/LT compare absolute expiry instants; within one millisecond the
        // result versus Redis depends on whether the real clock crosses a
        // millisecond boundary, which chilux's 100 ms coarse clock cannot
        // reproduce, so unit tests cover it instead.
        50 => vec![b("EXPIREAT"), k, b("9999999999")],
        51 => vec![b("SET"), k, v, b("EX"), b("10000"), b("XX")],
        52 => vec![b("GETEX"), k, b("EXAT"), b("9999999999")],
        53 => vec![b("GETEX"), k, b("EXAT"), b("1")],
        54 => vec![b("SET"), k, v, b("EXAT"), b("9999999999")],
        55 => vec![b("SET"), k, v, b("PXAT"), b("1")],
        56 => vec![b("RENAME"), k, k2],
        _ => vec![b("FLUSHDB")],
    }
}

fn encode(argv: &[Vec<u8>]) -> Vec<u8> {
    let mut out = Vec::with_capacity(32);
    out.extend_from_slice(format!("*{}\r\n", argv.len()).as_bytes());
    for arg in argv {
        out.extend_from_slice(format!("${}\r\n", arg.len()).as_bytes());
        out.extend_from_slice(arg);
        out.extend_from_slice(b"\r\n");
    }
    out
}

fn display(argv: &[Vec<u8>]) -> String {
    argv.iter()
        .map(|a| String::from_utf8_lossy(a).into_owned())
        .collect::<Vec<_>>()
        .join(" ")
}
