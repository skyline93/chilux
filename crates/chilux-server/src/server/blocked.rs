//! Clients that wait for a deferred reply.
//!
//! A command such as `WAIT` cannot be answered straight away. The client is
//! parked in the wait registry, and the worker that owns the connection writes
//! the reply once the condition is met. The connection stops reading in the
//! meantime, so a blocked client neither runs ahead nor grows the read buffer.

use super::*;
use chilux_proto::Writer;

impl Server {
    /// Write the replies of the clients whose condition is met.
    ///
    /// The reply of a deferred command belongs after the replies of the
    /// commands that ran before it, and before the commands that follow it, so
    /// the buffered commands are only run once the reply is written.
    pub(super) fn complete_blocked(&mut self) {
        if self.blocked.is_empty() {
            return;
        }
        // A write may have reached the stream, or a replica may have
        // acknowledged, since the client parked.
        self.db.evaluate_waits();
        let mut waiting = Vec::with_capacity(self.blocked.len());
        let mut ready = Vec::new();
        for token in std::mem::take(&mut self.blocked) {
            let Some(client) = self
                .clients
                .get_mut(token as usize)
                .and_then(Option::as_mut)
            else {
                continue;
            };
            let Some(entry) = client.ctx.blocked.clone() else {
                continue;
            };
            let Some(count) = entry.take_reply() else {
                waiting.push(token);
                continue;
            };
            client.ctx.blocked = None;
            let version = client.ctx.version;
            let mut reply = Vec::new();
            {
                let mut w = Writer::new(&mut reply, version);
                w.integer(count);
            }
            client.conn.write_buf().extend_from_slice(&reply);
            ready.push(token);
        }
        self.blocked = waiting;
        for token in ready {
            // The commands that were pipelined behind the deferred one run
            // now.
            if !self.process(token) {
                self.close(token);
                continue;
            }
            if !self.flush(token) {
                self.close(token);
            }
            self.update_interest(token);
        }
    }

    /// Answer the clients whose wait expired.
    ///
    /// A timeout is not an error: the reply carries the number of replicas that
    /// acknowledged in time.
    pub(super) fn expire_waits(&mut self) {
        self.db.expire_waits();
    }

    /// Remember a client that waits for a deferred reply.
    pub(super) fn note_blocked(&mut self, token: Token) {
        if !self.blocked.contains(&token) {
            self.blocked.push(token);
        }
    }

    /// Forget a client that stopped waiting.
    pub(super) fn forget_blocked(&mut self, token: Token) {
        self.blocked.retain(|waiting| *waiting != token);
    }

    /// How long the event loop may sleep.
    ///
    /// A client that waits for a reply has a deadline, so the loop wakes up in
    /// time to answer it.
    pub(super) fn wait_timeout(&self, timeout: Option<Duration>) -> Option<Duration> {
        let Some(deadline) = self.db.waits().next_deadline_ms() else {
            return timeout;
        };
        let now = crate::persist::wall_now_ms_u64();
        let remaining = Duration::from_millis(deadline.saturating_sub(now).max(1));
        Some(match timeout {
            Some(timeout) => timeout.min(remaining),
            None => remaining,
        })
    }
}
