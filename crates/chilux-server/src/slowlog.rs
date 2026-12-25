//! Slow command log.
//!
//! Every command whose execution time reaches `slowlog-log-slower-than`
//! microseconds is recorded. Entries are kept newest-first in a bounded
//! queue; the oldest entry is dropped after `slowlog-max-len` records.
//!
//! Recording happens on the connection thread after the command finished.
//! The lock protecting the queue is only taken for slow commands. Timing costs
//! one clock reading per batch plus one per command (not two per command), so a
//! command below the threshold pays a single timestamp read.

use std::collections::VecDeque;
use std::sync::Mutex;
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use chilux_proto::Command;

use crate::dispatch::ConnCtx;

/// Maximum number of arguments stored for one entry.
const MAX_ARGS: usize = 32;

/// Arguments longer than this are truncated with a trailing `...`.
const ARG_LIMIT: usize = 128;

/// One recorded slow command.
#[derive(Debug, Clone)]
pub struct Entry {
    /// Monotonic entry id.
    pub id: u64,
    /// Unix timestamp in seconds.
    pub timestamp: u64,
    /// Execution time in microseconds.
    pub duration_us: u64,
    /// Command arguments, truncated to [`MAX_ARGS`] / [`ARG_LIMIT`].
    pub args: Vec<Vec<u8>>,
    /// Client peer address.
    pub peer: String,
    /// Client name set with `CLIENT SETNAME`.
    pub name: String,
}

#[derive(Debug)]
struct State {
    entries: VecDeque<Entry>,
    next_id: u64,
    max_len: usize,
}

/// Slow log shared by all connection threads.
#[derive(Debug)]
pub struct Slowlog {
    state: Mutex<State>,
    threshold_us: AtomicI64,
}

impl Slowlog {
    /// Create a log with the given threshold and capacity.
    pub fn new(threshold_us: i64, max_len: usize) -> Self {
        Self {
            state: Mutex::new(State {
                entries: VecDeque::new(),
                next_id: 0,
                max_len: max_len.max(1),
            }),
            threshold_us: AtomicI64::new(threshold_us),
        }
    }

    /// Current threshold in microseconds; `-1` disables recording.
    pub fn threshold_us(&self) -> i64 {
        self.threshold_us.load(Ordering::Relaxed)
    }

    /// Update the threshold.
    pub fn set_threshold_us(&self, value: i64) {
        self.threshold_us.store(value, Ordering::Relaxed);
    }

    /// Current capacity.
    pub fn max_len(&self) -> usize {
        self.state.lock().expect("slowlog lock poisoned").max_len
    }

    /// Update the capacity, dropping the oldest entries if it shrinks.
    pub fn set_max_len(&self, value: usize) {
        let value = value.max(1);
        let mut state = self.state.lock().expect("slowlog lock poisoned");
        state.max_len = value;
        while state.entries.len() > value {
            state.entries.pop_back();
        }
    }

    /// Number of stored entries.
    pub fn len(&self) -> usize {
        self.state
            .lock()
            .expect("slowlog lock poisoned")
            .entries
            .len()
    }

    /// Whether the log has no entries.
    pub fn is_empty(&self) -> bool {
        self.state
            .lock()
            .expect("slowlog lock poisoned")
            .entries
            .is_empty()
    }

    /// Record one command.
    pub fn record(&self, duration_us: u64, cmd: &Command<'_>, ctx: &ConnCtx) {
        let timestamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.as_secs());
        let args = (0..cmd.len())
            .take(MAX_ARGS)
            .map(|i| trim_arg(cmd.get(i).expect("index in range")))
            .collect();
        let mut state = self.state.lock().expect("slowlog lock poisoned");
        let id = state.next_id;
        state.next_id = state.next_id.wrapping_add(1);
        state.entries.push_front(Entry {
            id,
            timestamp,
            duration_us,
            args,
            peer: ctx.peer.clone(),
            name: String::from_utf8_lossy(&ctx.name).into_owned(),
        });
        while state.entries.len() > state.max_len {
            state.entries.pop_back();
        }
    }

    /// Up to `count` entries, newest first; [`usize::MAX`] means no limit.
    pub fn entries(&self, count: usize) -> Vec<Entry> {
        let state = self.state.lock().expect("slowlog lock poisoned");
        let n = count.min(state.entries.len());
        state.entries.iter().take(n).cloned().collect()
    }

    /// Drop all entries.
    pub fn reset(&self) {
        let mut state = self.state.lock().expect("slowlog lock poisoned");
        state.entries.clear();
    }
}

fn trim_arg(arg: &[u8]) -> Vec<u8> {
    if arg.len() <= ARG_LIMIT {
        return arg.to_vec();
    }
    let mut out = Vec::with_capacity(ARG_LIMIT + 3);
    out.extend_from_slice(&arg[..ARG_LIMIT]);
    out.extend_from_slice(b"...");
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ctx() -> ConnCtx {
        ConnCtx::new(1, "127.0.0.1:1".to_owned(), "127.0.0.1:6379".to_owned())
    }

    fn command(args: &[&[u8]]) -> Vec<u8> {
        let mut out = format!("*{}\r\n", args.len()).into_bytes();
        for arg in args {
            out.extend_from_slice(format!("${}\r\n", arg.len()).as_bytes());
            out.extend_from_slice(arg);
            out.extend_from_slice(b"\r\n");
        }
        out
    }

    #[test]
    fn keeps_newest_first_and_honours_capacity() {
        let log = Slowlog::new(0, 2);
        let c = ctx();
        for i in 0..3u8 {
            let buf = command(&[b"SET", b"k", &[b'0' + i]]);
            let (cmd, _) = chilux_proto::parse_command(&buf, 0).unwrap().unwrap();
            log.record(10, &cmd, &c);
        }
        let entries = log.entries(usize::MAX);
        assert_eq!(entries.len(), 2);
        assert_eq!(entries[0].args[2], b"2");
        assert_eq!(entries[1].args[2], b"1");
    }

    #[test]
    fn truncates_long_arguments() {
        let log = Slowlog::new(0, 8);
        let long = vec![b'x'; ARG_LIMIT + 10];
        let buf = command(&[b"SET", b"k", &long]);
        let (cmd, _) = chilux_proto::parse_command(&buf, 0).unwrap().unwrap();
        log.record(10, &cmd, &ctx());
        let entries = log.entries(usize::MAX);
        assert_eq!(entries[0].args[2].len(), ARG_LIMIT + 3);
        assert!(entries[0].args[2].ends_with(b"..."));
    }
}
