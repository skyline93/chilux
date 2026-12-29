//! Request parsing and dispatch shared by both event-loop backends.
//!
//! The readiness loop (`server`) and the completion-based io_uring loop (`uring_server`) feed
//! their bytes into the same state machine: parse a batch of commands, prefetch the slots,
//! dispatch in order, and append replies to the connection's write buffer. Nothing here
//! touches a socket; each backend advances its own buffers.

use chilux_proto::{Command, Writer, parse_command};

use crate::dispatch::{ConnCtx, Db, dispatch};

/// Number of prefetched commands per batch. 16 matches the default memtier pipeline depth;
/// 16 slots (256B) touch at most 16 cache lines on Apple Silicon, and beyond that they start
/// competing with the entries for bandwidth.
pub(crate) const PREFETCH_BATCH: usize = 16;

/// Protocol-error reply; the connection is closed after it is sent.
pub(crate) const PROTOCOL_TOO_BIG: &[u8] = b"-ERR Protocol error: too big request\r\n";

/// One command in a batch: the parse result (borrowing the read buffer) plus its precomputed
/// key hash.
struct BatchItem<'a> {
    cmd: Command<'a>,
    hash: u64,
    /// Whether the first argument should be prefetched as a key (commands with at least two
    /// arguments are all treated as keyed).
    hot: bool,
    /// Offset just past the command, used to leave the commands that follow a
    /// deferred reply in the read buffer.
    end: usize,
}

/// Parse and execute every complete command in `buf`, appending replies to `wbuf`.
///
/// Returns `(bytes consumed, ok)`: the caller drops the consumed prefix; `false` means a
/// protocol error was found, the error reply is already queued in `wbuf`, and the caller
/// should close the connection once it has been sent.
///
/// Work proceeds in batches (see [`PREFETCH_BATCH`]): parse the whole batch, issue a slot
/// prefetch for every key, pull the entry cache lines in too, and only then dispatch in order.
/// Parsing has no side effects, so parsing ahead is safe; the payoff is that key memory
/// latency overlaps across 16 commands instead of being awaited one by one, which hides
/// almost all of the random-access latency on cold keys.
pub fn process_buffer(
    db: &Db,
    ctx: &mut ConnCtx,
    buf: &[u8],
    wbuf: &mut Vec<u8>,
    write_limit: usize,
    already_sent: usize,
) -> (usize, bool) {
    let version = ctx.version;
    let slow_threshold_us = db.slowlog_threshold_us();
    let mut off = 0usize;
    let mut protocol_error = false;

    'outer: while off < buf.len() {
        let mut batch: [Option<BatchItem<'_>>; PREFETCH_BATCH] = Default::default();
        let mut n = 0;
        let mut parse_err = None;
        // The parse position runs ahead of the consumed position: a command
        // that defers its reply hands the commands after it back.
        let mut parse_off = off;

        // First pass: parse and issue slot prefetches only; no state is modified.
        while n < PREFETCH_BATCH {
            match parse_command(buf, parse_off) {
                Ok(Some((cmd, used))) => {
                    // GET takes a single read guard for its prefetch and lookup, so
                    // the batch prefetch passes skip it.
                    let single_lock_get = cmd.len() == 2 && cmd.name().eq_ignore_ascii_case(b"get");
                    let hot = cmd.len() >= 2 && !single_lock_get;
                    let hash = if hot {
                        db.prefetch(cmd.get(1).expect("len >= 2"))
                    } else if cmd.len() >= 2 {
                        db.hash(cmd.get(1).expect("len >= 2"))
                    } else {
                        0
                    };
                    parse_off += used;
                    batch[n] = Some(BatchItem {
                        cmd,
                        hash,
                        hot,
                        end: parse_off,
                    });
                    n += 1;
                }
                Ok(None) => break,
                Err(e) => {
                    parse_err = Some(e);
                    break;
                }
            }
        }
        // The whole batch is consumed, unless a command defers its reply.
        off = parse_off;

        if n == 0 && parse_err.is_none() {
            break; // partial command; wait for more bytes
        }

        // Second pass: the slots are mostly in L1 already, so pull in the entry cache lines too.
        for item in batch[..n].iter().flatten() {
            if item.hot {
                db.prefetch_entry(item.hash);
            }
        }

        // Third pass: dispatch in order so replies match the request order.
        //
        // The slow-log clock is read once before the batch and once after each
        // command: each interval then measures one command plus the loop's own
        // overhead (nanoseconds against a microsecond threshold), halving the
        // clock reads compared with timing both ends of every command. The
        // clock is a calibrated cycle counter, so the read stays cheap.
        let mut executed = 0u64;
        let mut last_tick = (slow_threshold_us >= 0).then(chilux_time::now_ns);
        for slot in &mut batch[..n] {
            let Some(item) = slot.take() else { break };
            let end = item.end;
            let mut w = Writer::new(&mut *wbuf, version);
            dispatch(db, &item.cmd, &mut w, ctx, item.hash);
            executed += 1;
            if let Some(prev) = last_tick.as_mut() {
                let now = chilux_time::now_ns();
                let elapsed_us = now.saturating_sub(*prev) / 1_000;
                *prev = now;
                if elapsed_us as i64 >= slow_threshold_us {
                    db.record_slow(elapsed_us, &item.cmd, ctx);
                }
            }
            // A reply that already reached the hard output limit: stop parsing
            // and let the backend flush, then close.
            // `w.len()` includes the prefix already handed to the socket;
            // only the pending bytes count against the output limit.
            let pending = w.len().saturating_sub(already_sent);
            let over = write_limit != 0 && pending >= write_limit;
            let errors = w.errors();
            db.add_error_replies(errors as u64);
            if over {
                ctx.closing = true;
            }
            if ctx.closing {
                break;
            }
            if ctx.blocked.is_some() {
                // The reply is deferred: the commands after it wait for it, so
                // they stay in the read buffer.
                off = end;
                break 'outer;
            }
        }
        db.add_commands(executed);

        // PSYNC hands the raw connection to the replication path; nothing else in this
        // buffer may be parsed as an ordinary command.
        if ctx.psync.is_some() {
            break 'outer;
        }

        if let Some(e) = parse_err {
            // Commands parsed before the error already have their replies queued in order;
            // the error reply follows them.
            let msg = format!("-ERR Protocol error: {e}\r\n");
            wbuf.extend_from_slice(msg.as_bytes());
            db.add_error_replies(1);
            protocol_error = true;
            break 'outer;
        }
        if ctx.closing {
            break 'outer;
        }
    }

    (off, !protocol_error)
}
