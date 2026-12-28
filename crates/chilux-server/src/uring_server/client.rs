//! One connection on the io_uring backend.

use super::*;

pub(super) struct Client {
    pub(super) stream: crate::stream::Stream,
    pub(super) fd: RawFd,
    pub(super) conn: Conn,
    pub(super) ctx: ConnCtx,
    /// The current batch of replies. Contents must not be rewritten while a send is in flight.
    pub(super) out: Vec<u8>,
    pub(super) send_off: usize,
    pub(super) send_inflight: bool,
    pub(super) recv_armed: bool,
    /// Stop reading new requests; close once `out` has been sent.
    pub(super) closing: bool,
    /// `shutdown(SHUT_RD)` has been called; waiting for the pending multishot recv to return 0 bytes.
    pub(super) rd_shutdown: bool,
    /// Output-only replication mailbox after `PSYNC`.
    pub(super) replica: Option<Arc<ReplicaSink>>,
    /// Replication record this connection is registered as, `0` when it is not a replica.
    pub(super) replica_id: u64,
    /// The registry entry of this connection.
    pub(super) entry: Option<Arc<crate::clients::ClientEntry>>,
}

impl Client {
    /// Bytes queued plus the part of an in-flight send the kernel has not
    /// accepted yet. `Conn::backlog` drops to zero when a send is submitted, so
    /// it alone would let a slow consumer hold about twice the limit.
    pub(super) fn pending_output(&self) -> usize {
        let in_flight = if self.send_inflight {
            self.out.len().saturating_sub(self.send_off)
        } else {
            0
        };
        self.conn.backlog().saturating_add(in_flight)
    }

    pub(super) fn over_high_water(&self, high: usize) -> bool {
        self.pending_output() >= high
    }

    pub(super) fn over_output_limit(&self, limit: usize) -> bool {
        limit != 0 && self.pending_output() >= limit
    }
}
