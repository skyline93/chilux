//! Replication links: handing a connection to the replication sink and
//! draining the replica mailboxes.

use super::*;

impl Server {
    /// Turn a connection that sent `PSYNC` into a replication sink.
    pub(super) fn start_replica(&mut self, token: Token, req: PsyncRequest) {
        let sink = ReplicaSink::new(self.poll.waker());
        let Some(replication) = self.db.replication() else {
            if let Some(Some(client)) = self.clients.get_mut(token as usize) {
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
            .get(token as usize)
            .and_then(Option::as_ref)
            .map(|client| (client.ctx.peer.clone(), client.ctx.listening_port))
            .unwrap_or_default();
        match replication.serve_psync(req, Arc::clone(&sink), &peer, listening_port) {
            Ok(id) => {
                if let Some(Some(client)) = self.clients.get_mut(token as usize) {
                    client.replica = Some(sink);
                    client.replica_id = id;
                }
            }
            Err(err) => {
                if let Some(Some(client)) = self.clients.get_mut(token as usize) {
                    let msg = format!("-ERR {err}\r\n");
                    client.conn.write_buf().extend_from_slice(msg.as_bytes());
                }
            }
        }
    }

    /// Drain replication mailboxes into the connections' write buffers.
    pub(super) fn drain_replicas(&mut self) {
        let mut again = false;
        for token in 1..self.clients.len() {
            let token = token as Token;
            let drained = {
                let Some(Some(client)) = self.clients.get_mut(token as usize) else {
                    continue;
                };
                let Some(sink) = &client.replica else {
                    continue;
                };
                if client.conn.over_high_water() {
                    continue;
                }
                let moved = sink.drain_into(client.conn.write_buf(), DRAIN_CHUNK);
                if moved > 0 {
                    client.ctx.last_active = Instant::now();
                }
                (moved, sink.is_closed() && sink.is_empty(), !sink.is_empty())
            };
            if drained.0 > 0 {
                let _ = self.flush(token);
                self.update_interest(token);
            }
            if drained.1 {
                self.close(token);
            } else if drained.2 {
                again = true;
            }
        }
        if again {
            let _ = self.waker().wake();
        }
    }
}
