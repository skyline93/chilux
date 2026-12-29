//! Command dispatch and the in-memory data plane.
//!
//! `Db` is sharded shared storage: a key always lands in the same segment, and a
//! command only locks the segment it hits. The single-threaded path has just one
//! segment (uncontended lock); in shared mode all threads share one `Db`.
//!
//! Error text matches Redis byte for byte — client libraries and operational
//! scripts match on these strings.

use core::time::Duration;
use std::cell::Cell;
use std::sync::Arc;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU16, AtomicU64, AtomicUsize, Ordering};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use chilux_proto::{Command, RespVersion, Writer};
use chilux_store::{Entry, EvictionPolicy, MemoryBudget, OutOfMemory, ReadGuard, SegLock, Table};
use chilux_time::Wheel;
use crossbeam_channel::{Receiver, Sender};

use crate::persist::{
    Ack, LogEntry, LogHandle, LogMsg, Persistence, Record, expire_to_unix, expire_to_unix_at,
    wait_ack,
};
use crate::replication::{PsyncRequest, Replication};
use crate::slowlog::Slowlog;

mod admin;
mod client_cmds;
mod command_info;
mod commands;
mod config_cmds;
mod db;
mod info;
mod results;
mod types;
mod util;

use admin::*;
use client_cmds::*;
use command_info::*;
use commands::*;
use config_cmds::*;
use info::*;
pub use results::*;
pub use types::*;
use util::*;

/// Error reply when memory is over the limit under `noeviction`.
pub const OOM_REPLY: &[u8] = b"OOM command not allowed when used memory > 'maxmemory'.";

/// Maximum number of keys one write command tries to evict before returning OOM (same as Redis).
const MAX_EVICTIONS: usize = 64;

/// Number of candidates sampled per eviction round.
const EVICTION_SAMPLES: usize = 8;

/// Upper bound on keys evicted by one cross-segment admission attempt. Larger
/// than [`MAX_EVICTIONS`] because it may also have to free the slot array of the
/// target segment, not just the entry's bytes.
const MAX_GLOBAL_EVICTIONS: usize = 1024;

/// Active-expire budget per minute (per segment). Redis defaults to hz=10; here a round runs every 100 ms.
const ACTIVE_EXPIRE_BUDGET: usize = 200;

/// Minimum interval between active-expire scans (milliseconds).
const ACTIVE_EXPIRE_INTERVAL_MS: u64 = 100;

/// Slots copied per lock acquisition while a snapshot iterates a shard.
const SNAPSHOT_BATCH_SLOTS: usize = 64;

/// Commands that change the data set.
///
/// The classification is explicit rather than inferred from the name, because the
/// read-only replica gate and the journal-failure reply both depend on knowing
/// whether a command mutates state.
const WRITE_COMMANDS: &[&[u8]] = &[
    b"append",
    b"del",
    b"decr",
    b"decrby",
    b"expire",
    b"expireat",
    b"flushall",
    b"flushdb",
    b"getdel",
    b"getex",
    b"getset",
    b"incr",
    b"incrby",
    b"mset",
    b"persist",
    b"pexpire",
    b"pexpireat",
    b"psetex",
    b"rename",
    b"renamenx",
    b"set",
    b"setex",
    b"setnx",
    b"unlink",
];

/// Whether a command mutates the data set.
///
/// The comparison ignores the case, because the command name arrives as the
/// client sent it.
pub fn is_write_command(name: &[u8]) -> bool {
    WRITE_COMMANDS
        .iter()
        .any(|candidate| candidate.eq_ignore_ascii_case(name))
}

/// Reply used when the append-only file could not be written.
fn misconf_reply(message: &str) -> Vec<u8> {
    let mut out = Vec::with_capacity(64 + message.len());
    out.extend_from_slice(b"MISCONF Errors writing to the append only file: ");
    out.extend_from_slice(message.as_bytes());
    out
}

pub fn dispatch(db: &Db, cmd: &Command<'_>, w: &mut Writer<'_>, ctx: &mut ConnCtx, hash: u64) {
    dispatch_inner(db, cmd, w, ctx, hash, false);
}

/// Apply a command that did not come from a client.
///
/// The replication stream is applied through this path: it bypasses the
/// authentication gate and the read-only replica gate, but keeps the ordinary
/// command semantics, journaling and statistics.
pub fn dispatch_internal(
    db: &Db,
    cmd: &Command<'_>,
    w: &mut Writer<'_>,
    ctx: &mut ConnCtx,
    hash: u64,
) {
    dispatch_inner(db, cmd, w, ctx, hash, true);
}

fn dispatch_inner(
    db: &Db,
    cmd: &Command<'_>,
    w: &mut Writer<'_>,
    ctx: &mut ConnCtx,
    hash: u64,
    internal: bool,
) {
    let name = cmd.name();
    if name.is_empty() {
        return; // empty inline line
    }
    let is_write = is_write_command(name);

    if !internal {
        if let Some(generation) = db.auth_snapshot() {
            if !(ctx.authenticated && ctx.auth_generation == generation)
                && !(eq(name, b"auth")
                    || eq(name, b"hello")
                    || eq(name, b"quit")
                    || eq(name, b"reset"))
            {
                return w.error(b"NOAUTH Authentication required.");
            }
        }
        // A replica serves reads but rejects writes, so a client cannot make the
        // replica's data set diverge from the master's.
        if db.replica_read_only() && is_write {
            return w.error(b"READONLY You can't write against a read only replica.");
        }
        // A master that lost its replicas refuses writes, so a master that is
        // cut off from the topology cannot keep accepting writes that no
        // replica will ever receive.
        if is_write && !db.enough_good_replicas() {
            return w.error(b"NOREPLICAS Not enough good replicas to write.");
        }
    }

    // A write is tagged with the connection that caused it, so the client can
    // learn the offset its write reached in the replication stream.
    let _origin = is_write.then(|| crate::wait::set_current_origin(ctx.origin.clone()));

    let mark = w.len();
    let errors_before = w.errors();
    ctx.last_cmd.clear();
    ctx.last_cmd.extend_from_slice(name);
    run_command(db, cmd, w, ctx, hash, name);

    // A write that could not be journaled must not be reported as a success: the
    // client would believe the record is durable when it is not.
    if !internal && db.journal_failed() && is_write && w.errors() == errors_before {
        if let Some(message) = db.journal_error() {
            w.truncate(mark);
            let reply = misconf_reply(&message);
            w.error(&reply);
        }
    }
}

fn run_command(
    db: &Db,
    cmd: &Command<'_>,
    w: &mut Writer<'_>,
    ctx: &mut ConnCtx,
    hash: u64,
    name: &[u8],
) {
    match name.len() {
        3 => {
            if eq(name, b"get") {
                cmd_get(db, cmd, w, hash);
            } else if eq(name, b"set") {
                cmd_set(db, cmd, w, hash);
            } else if eq(name, b"del") {
                cmd_del(db, cmd, w);
            } else if eq(name, b"ttl") {
                cmd_ttl(db, cmd, w, false);
            } else {
                unknown_command(cmd, w);
            }
        }
        4 => {
            if eq(name, b"ping") {
                cmd_ping(cmd, w);
            } else if eq(name, b"echo") {
                cmd_echo(cmd, w);
            } else if eq(name, b"quit") {
                cmd_quit(cmd, w, ctx);
            } else if eq(name, b"type") {
                cmd_type(db, cmd, w);
            } else if eq(name, b"mget") {
                cmd_mget(db, cmd, w);
            } else if eq(name, b"mset") {
                cmd_mset(db, cmd, w);
            } else if eq(name, b"incr") {
                cmd_incr(db, cmd, w, 1);
            } else if eq(name, b"decr") {
                cmd_incr(db, cmd, w, -1);
            } else if eq(name, b"time") {
                cmd_time(cmd, w);
            } else if eq(name, b"auth") {
                cmd_auth(db, cmd, w, ctx);
            } else if eq(name, b"pttl") {
                cmd_ttl(db, cmd, w, true);
            } else if eq(name, b"keys") {
                cmd_keys(db, cmd, w);
            } else if eq(name, b"scan") {
                cmd_scan(db, cmd, w);
            } else if eq(name, b"info") {
                cmd_info(db, cmd, w);
            } else if eq(name, b"wait") {
                cmd_wait(db, cmd, w, ctx);
            } else if eq(name, b"save") {
                cmd_save(db, cmd, w);
            } else {
                unknown_command(cmd, w);
            }
        }
        5 => {
            if eq(name, b"setnx") {
                cmd_setnx(db, cmd, w, hash);
            } else if eq(name, b"getex") {
                cmd_getex(db, cmd, w);
            } else if eq(name, b"setex") {
                cmd_setex(db, cmd, w, true);
            } else if eq(name, b"hello") {
                cmd_hello(db, cmd, w, ctx);
            } else if eq(name, b"debug") {
                cmd_debug(db, cmd, w);
            } else if eq(name, b"reset") {
                cmd_reset(cmd, w, ctx);
            } else if eq(name, b"psync") {
                cmd_psync(db, cmd, w, ctx);
            } else {
                unknown_command(cmd, w);
            }
        }
        6 => {
            if eq(name, b"append") {
                cmd_append(db, cmd, w);
            } else if eq(name, b"strlen") {
                cmd_strlen(db, cmd, w, hash);
            } else if eq(name, b"exists") {
                cmd_exists(db, cmd, w);
            } else if eq(name, b"getset") {
                cmd_getset(db, cmd, w);
            } else if eq(name, b"getdel") {
                cmd_getdel(db, cmd, w);
            } else if eq(name, b"incrby") {
                cmd_incrby(db, cmd, w);
            } else if eq(name, b"decrby") {
                cmd_decrby(db, cmd, w);
            } else if eq(name, b"unlink") {
                cmd_del(db, cmd, w);
            } else if eq(name, b"psetex") {
                cmd_setex(db, cmd, w, false);
            } else if eq(name, b"select") {
                cmd_select(cmd, w);
            } else if eq(name, b"client") {
                cmd_client(db, cmd, w, ctx);
            } else if eq(name, b"config") {
                cmd_config(db, cmd, w, ctx);
            } else if eq(name, b"dbsize") {
                cmd_dbsize(db, cmd, w);
            } else if eq(name, b"expire") {
                cmd_expire(db, cmd, w, ExpireUnit::Seconds);
            } else if eq(name, b"rename") {
                cmd_rename(db, cmd, w, false);
            } else if eq(name, b"bgsave") {
                cmd_bgsave(db, cmd, w);
            } else {
                unknown_command(cmd, w);
            }
        }
        7 => {
            if eq(name, b"command") {
                cmd_command(cmd, w);
            } else if eq(name, b"flushdb") {
                cmd_flush(db, cmd, w, "flushdb");
            } else if eq(name, b"persist") {
                cmd_persist(db, cmd, w);
            } else if eq(name, b"pexpire") {
                cmd_expire(db, cmd, w, ExpireUnit::Millis);
            } else if eq(name, b"slowlog") {
                cmd_slowlog(db, cmd, w);
            } else if eq(name, b"slaveof") {
                cmd_replicaof(db, cmd, w);
            } else {
                unknown_command(cmd, w);
            }
        }
        8 => {
            if eq(name, b"flushall") {
                cmd_flush(db, cmd, w, "flushall");
            } else if eq(name, b"expireat") {
                cmd_expire(db, cmd, w, ExpireUnit::AtSeconds);
            } else if eq(name, b"renamenx") {
                cmd_rename(db, cmd, w, true);
            } else if eq(name, b"lastsave") {
                cmd_lastsave(db, cmd, w);
            } else if eq(name, b"replconf") {
                cmd_replconf(cmd, w, ctx);
            } else {
                unknown_command(cmd, w);
            }
        }
        9 => {
            if eq(name, b"pexpireat") {
                cmd_expire(db, cmd, w, ExpireUnit::AtMillis);
            } else if eq(name, b"randomkey") {
                cmd_randomkey(db, cmd, w);
            } else if eq(name, b"replicaof") {
                cmd_replicaof(db, cmd, w);
            } else {
                unknown_command(cmd, w);
            }
        }
        12 => {
            if eq(name, b"bgrewriteaof") {
                cmd_bgrewriteaof(db, cmd, w);
            } else {
                unknown_command(cmd, w);
            }
        }
        _ => unknown_command(cmd, w),
    }
}

// ── Command implementations ────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests;
