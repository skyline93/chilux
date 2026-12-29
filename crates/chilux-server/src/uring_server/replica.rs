//! Replication links on the ring: the sink handoff and mailbox draining.

use super::*;

impl Server {
    /// Turn a connection that sent `PSYNC` into a replication sink.
    pub(super) fn start_replica(&mut self, idx: usize, req: PsyncRequest) {
        let sink = ReplicaSink::new(evloop::Waker::Uring(self.waker));
        let replication = self.db.replication().cloned();
        let Some(replication) = replication else {
            if let Some(client) = self.clients.get_mut(idx).and_then(Option::as_mut) {
                client
                    .conn
                    .write_buf()
                    .extend_from_slice(b"-ERR replication is not configured\r\n");
                self.db.add_error_replies(1);
            }
            return;
        };
        let (peer, listening_port) = self
            .clients
            .get(idx)
            .and_then(Option::as_ref)
            .map(|client| (client.ctx.peer.clone(), client.ctx.listening_port))
            .unwrap_or_default();
        match replication.serve_psync(req, Arc::clone(&sink), &peer, listening_port) {
            Ok(id) => {
                if let Some(client) = self.clients.get_mut(idx).and_then(Option::as_mut) {
                    client.replica = Some(sink);
                    client.replica_id = id;
                }
            }
            Err(err) => {
                if let Some(client) = self.clients.get_mut(idx).and_then(Option::as_mut) {
                    let msg = format!("-ERR {err}\r\n");
                    client.conn.write_buf().extend_from_slice(msg.as_bytes());
                }
            }
        }
    }

    /// Drain replication mailboxes into connection write buffers.
    pub(super) fn drain_replicas(&mut self) {
        for idx in 0..self.clients.len() {
            let drained = {
                let Some(client) = self.clients.get_mut(idx).and_then(Option::as_mut) else {
                    continue;
                };
                let Some(sink) = &client.replica else {
                    continue;
                };
                if client.conn.over_high_water() {
                    continue;
                }
                let moved = sink.drain_into(client.conn.write_buf(), DRAIN_CHUNK);
                (moved, sink.is_closed() && sink.is_empty())
            };
            if drained.0 > 0 {
                self.maybe_send(idx);
            }
            if drained.1 {
                if let Some(client) = self.clients.get_mut(idx).and_then(Option::as_mut) {
                    client.closing = true;
                }
                self.maybe_finish_close(idx);
            }
        }
    }
}
