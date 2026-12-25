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
use crossbeam_channel::Receiver;

use crate::persist::{
    LogEntry, LogHandle, LogMsg, Persistence, Record, expire_to_unix, expire_to_unix_at, wait_ack,
};
use crate::replication::{PsyncRequest, Replication};
use crate::slowlog::Slowlog;

mod admin;
mod commands;
mod db;
mod info;
mod results;
mod types;
mod util;

use admin::*;
use commands::*;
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

pub fn dispatch(db: &Db, cmd: &Command<'_>, w: &mut Writer<'_>, ctx: &mut ConnCtx, hash: u64) {
    let name = cmd.name();
    if name.is_empty() {
        return; // empty inline line
    }

    if let Some(generation) = db.auth_snapshot() {
        if !(ctx.authenticated && ctx.auth_generation == generation)
            && !(eq(name, b"auth") || eq(name, b"hello") || eq(name, b"quit") || eq(name, b"reset"))
        {
            return w.error(b"NOAUTH Authentication required.");
        }
    }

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
                cmd_client(cmd, w, ctx);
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
                cmd_replconf(cmd, w);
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
        _ => unknown_command(cmd, w),
    }
}

// ── Command implementations ────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests;
