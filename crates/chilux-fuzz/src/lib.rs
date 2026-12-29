//! Deterministic fuzz harness for the RESP parser, the pipeline state machine and the
//! command dispatcher.
//!
//! The entry points are pure functions of a byte slice, so they can be driven either by
//! a coverage-guided fuzzer (see the standalone `fuzz/` crate) or by the deterministic
//! random runner in this package. All inputs are bounded so a single iteration stays
//! fast.

use chilux_proto::{Command, RespVersion, Writer, parse_command};
use chilux_server::dispatch::{ConnCtx, Db, dispatch};
use chilux_server::pipeline::process_buffer;
use chilux_store::EvictionPolicy;

mod commands;
use commands::*;

/// Small deterministic PRNG (xorshift64*) used by the sequence generator.
struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Self {
        Self(seed | 1)
    }

    fn next(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.0 = x;
        x.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }

    fn below(&mut self, n: usize) -> usize {
        if n == 0 {
            0
        } else {
            (self.next() % n as u64) as usize
        }
    }
}

/// Feed arbitrary bytes to the parser until the input is exhausted or an error or
/// incomplete command is reached. Every successful parse must make progress.
pub fn parse_bytes(data: &[u8]) {
    let mut off = 0usize;
    let mut buf = Vec::new();
    while off < data.len() {
        match parse_command(data, off) {
            Ok(Some((cmd, used))) => {
                assert!(used > 0, "parser reported zero progress");
                assert!(off + used <= data.len(), "parser consumed past the input");
                // Exercise the encoder with the parsed arguments as well.
                for version in [RespVersion::V2, RespVersion::V3] {
                    buf.clear();
                    let mut w = Writer::new(&mut buf, version);
                    for arg in cmd.args() {
                        w.bulk(arg);
                    }
                    w.integer(cmd.len() as i64);
                    w.null();
                    w.null_array();
                    w.array(1);
                    w.map(1);
                    w.boolean(true);
                }
                off += used;
            }
            Ok(None) => break,
            Err(_) => break,
        }
    }
}

/// Feed arbitrary bytes through the connection pipeline in varying chunk sizes.
pub fn pipeline_bytes(data: &[u8], sharded: bool) {
    let db = if sharded {
        Db::sharded(4 << 20, 4)
    } else {
        Db::new(4 << 20)
    };
    let mut ctx = ConnCtx::new(1, "127.0.0.1:1".to_owned(), "127.0.0.1:6379".to_owned());
    let mut pending: Vec<u8> = Vec::with_capacity(data.len().min(8 * 1024));
    let mut out = Vec::new();
    let mut rng = Rng::new(0x9E37_79B9_7F4A_7C15 ^ data.len() as u64);
    let source = &data[..data.len().min(8 * 1024)];
    let mut src_off = 0usize;
    let mut rounds = 0;

    while (src_off < source.len() || !pending.is_empty()) && rounds < 256 {
        if src_off < source.len() && pending.len() < 4096 {
            let take = (rng.below(64) + 1).min(source.len() - src_off);
            pending.extend_from_slice(&source[src_off..src_off + take]);
            src_off += take;
        }
        out.clear();
        let write_limit = usize::from(data.first().copied().unwrap_or(0)) % 2048 + 1;
        let already_sent = usize::from(data.get(1).copied().unwrap_or(0)) % 256;
        let (consumed, ok) =
            process_buffer(&db, &mut ctx, &pending, &mut out, write_limit, already_sent);
        assert!(
            consumed <= pending.len(),
            "pipeline consumed past the buffer"
        );
        if !ok {
            // Protocol error: the connection would be closed after the error reply.
            break;
        }
        if consumed == 0 {
            if src_off >= source.len() {
                break; // incomplete trailing command
            }
            continue;
        }
        pending.drain(..consumed);
        rounds += 1;
    }

    check_invariants(&db);
}

/// Generate a sequence of commands from `data` and run them against a small database.
pub fn walk_commands(data: &[u8], sharded: bool) {
    let db = if sharded {
        Db::sharded(512 << 10, 4)
    } else {
        Db::new(512 << 10)
    };
    let policies = [
        EvictionPolicy::NoEviction,
        EvictionPolicy::AllKeysLru,
        EvictionPolicy::AllKeysRandom,
        EvictionPolicy::VolatileLru,
        EvictionPolicy::VolatileRandom,
        EvictionPolicy::VolatileTtl,
    ];
    let mut ctx = ConnCtx::new(1, "127.0.0.1:1".to_owned(), "127.0.0.1:6379".to_owned());
    let mut rng = Rng::new(0xA076_1D64_78BD_642F ^ data.len() as u64);
    let mut cursor = 0usize;

    for _ in 0..(data.len().min(48)) {
        let args = build_command(data, &mut cursor, &mut rng, &policies);
        let cmd = Command::from_parts(args.iter().map(Vec::as_slice).collect());
        let mut out = Vec::new();
        let mut w = Writer::new(&mut out, ctx.version);
        let hash = if cmd.len() >= 2 {
            db.hash(cmd.get(1).expect("len >= 2"))
        } else {
            0
        };
        dispatch(&db, &cmd, &mut w, &mut ctx, hash);
        check_invariants(&db);
        if ctx.closing {
            break;
        }
    }
}

fn take_arg(data: &[u8], cursor: &mut usize, max: usize) -> Vec<u8> {
    let len = (data.get(*cursor).copied().unwrap_or(0) as usize) % (max + 1);
    let start = *cursor + 1;
    let mut out = Vec::with_capacity(len);
    for i in 0..len {
        out.push(data.get(start + i).copied().unwrap_or(0));
    }
    *cursor = (start + len) % data.len().max(1);
    out
}

fn pick_key(data: &[u8], cursor: &mut usize) -> Vec<u8> {
    // Draw from a small key space so repeated commands collide on existing keys.
    let n = (data.get(*cursor).copied().unwrap_or(0) % 8) as usize;
    *cursor = (*cursor + 1) % data.len().max(1);
    format!("k{n}").into_bytes()
}

fn pick_int(data: &[u8], cursor: &mut usize) -> Vec<u8> {
    let raw = (data.get(*cursor).copied().unwrap_or(0) as i8) as i64;
    *cursor = (*cursor + 1) % data.len().max(1);
    raw.to_string().into_bytes()
}

/// Check structural invariants of the store after a batch of commands.
fn check_invariants(db: &Db) {
    let live = db.keys();
    assert!(
        live.len() <= db.len(),
        "live key count {} exceeds stored entries {}",
        live.len(),
        db.len()
    );
    assert!(
        db.expires_count() <= db.len() + 1,
        "expiry count {} exceeds stored entries {}",
        db.expires_count(),
        db.len()
    );
    // Every key reported by KEYS must be readable.
    for key in live.iter().take(64) {
        let _ = db.get(key);
    }
    let _ = db.memory_breakdown();
}

/// Run one deterministic iteration over `data`: parser, pipeline and command walk.
pub fn run(data: &[u8]) {
    parse_bytes(data);
    pipeline_bytes(data, data.first().copied().unwrap_or(0) & 1 == 1);
    walk_commands(data, data.first().copied().unwrap_or(0) & 2 == 2);
}

/// Run `iterations` deterministic random cases starting from `seed`.
pub fn run_many(seed: u64, iterations: u64, max_len: usize) -> u64 {
    let mut rng = Rng::new(seed ^ 0xD1B5_4A32_D192_ED03);
    let mut total = 0u64;
    for _ in 0..iterations {
        let len = rng.below(max_len + 1);
        let mut data = Vec::with_capacity(len);
        while data.len() < len {
            let v = rng.next();
            data.extend_from_slice(&v.to_le_bytes());
        }
        data.truncate(len);
        run(&data);
        total += len as u64;
    }
    total
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn deterministic_cases_do_not_panic() {
        run_many(1, 2000, 512);
    }

    #[test]
    fn parser_handles_protocol_prefixes() {
        let cases: &[&[u8]] = &[
            b"*3\r\n$3\r\nSET\r\n$1\r\na\r\n$1\r\nb\r\n",
            b"*0\r\n",
            b"*-1\r\n",
            b"*1\r\n$-1\r\n",
            b"*99999999999999999999\r\n",
            b"*2\r\n$3\r\nabc\r\n$999999999\r\n",
            b"PING\r\n",
            b"SET a \"hello world\"\r\n",
            b"*2\r\n$1\r\n",
            b"",
        ];
        for case in cases {
            parse_bytes(case);
            pipeline_bytes(case, false);
            pipeline_bytes(case, true);
        }
    }
}
