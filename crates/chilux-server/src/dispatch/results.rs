//! Command results and counter snapshots shared by the data plane.

use super::*;

/// Counter snapshot used by `INFO stats`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct DbStats {
    /// Keys removed by expiry.
    pub expired_keys: u64,
    /// Keys evicted due to maxmemory.
    pub evicted_keys: u64,
    /// GET hits.
    pub keyspace_hits: u64,
    /// GET misses.
    pub keyspace_misses: u64,
    /// Commands executed.
    pub total_commands: u64,
    /// Total connections.
    pub total_connections: u64,
    /// Connections refused because `maxclients` was reached.
    pub rejected_connections: u64,
    /// Current connections.
    pub connected_clients: u64,
    /// Bytes read from client sockets.
    pub net_input_bytes: u64,
    /// Bytes written to client sockets.
    pub net_output_bytes: u64,
    /// Read events.
    pub reads_processed: u64,
    /// Write events.
    pub writes_processed: u64,
}

/// Result of a TTL query.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TtlStatus {
    /// Key is missing or expired.
    Missing,
    /// Key exists without an expiry.
    NoExpire,
    /// Remaining milliseconds.
    Millis(u64),
}

/// Optional conditions for the EXPIRE family.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ExpireOpts {
    /// Set only when the key has no TTL.
    pub nx: bool,
    /// Set only when the key already has a TTL.
    pub xx: bool,
    /// Set only when the new expiry is later.
    pub gt: bool,
    /// Set only when the new expiry is earlier (no TTL counts as infinity).
    pub lt: bool,
}

impl ExpireOpts {
    pub(super) fn allows(self, current: u64, new_expire: u64) -> bool {
        if self.nx {
            return current == 0;
        }
        if self.xx && current == 0 {
            return false;
        }
        if self.gt {
            return current != 0 && new_expire > current;
        }
        if self.lt {
            return current == 0 || new_expire < current;
        }
        true
    }
}

/// Result of a conditional SET.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SetOutcome {
    /// Whether the value was written.
    pub stored: bool,
    /// Previous live value, filled only when the caller asked for it.
    pub old: Option<Vec<u8>>,
}

/// Result of RENAME.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RenameOutcome {
    /// Success (the destination may have been overwritten).
    Renamed,
    /// Source key is missing.
    NoSource,
    /// RENAMENX with an existing destination.
    DestinationExists,
    /// Out of memory.
    Oom,
}

/// Convert a SET/GETEX expiry argument to milliseconds on this process's
/// monotonic clock.
///
/// Returns `None` for an invalid argument (zero, negative, or overflow); the caller
/// should reply `invalid expire time`.
pub(super) fn resolve_expire(db: &Db, kind: Expire) -> Option<u64> {
    match kind {
        Expire::Seconds(s) if s > 0 => s.checked_mul(1000).and_then(|ms| db.expire_in_ms(ms)),
        Expire::Millis(ms) if ms > 0 => db.expire_in_ms(ms),
        Expire::AtSeconds(s) if s > 0 => s.checked_mul(1000).map(|ms| db.expire_at_unix_ms(ms)),
        Expire::AtMillis(ms) if ms > 0 => Some(db.expire_at_unix_ms(ms)),
        _ => None,
    }
}

/// Failure reasons for the increment commands.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IncrError {
    /// Existing value is not an integer.
    NotInteger,
    /// Increment overflows i64.
    Overflow,
    /// Memory budget exhausted.
    Oom,
}
