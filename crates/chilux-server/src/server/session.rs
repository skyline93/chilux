//! Reading, dispatching and writing on one connection.

use super::*;

impl Server {
    /// Drain the socket. Returning `false` means the connection should be closed.
    ///
    /// Read until `WouldBlock` rather than stopping at a "short read": one `kevent64`
    /// wakeup measures about 22µs on this machine, while one extra `recv` costs only 0.3µs.
    /// A pipelined batch of 16 commands is often split across several TCP segments, and
    /// stopping at a short read turns the whole batch into several wakeups, each carrying
    /// only three or four commands — with 6 threads in shared mode, measured polls/op is
    /// about 1/3.4 at 22µs each, with the CPU spent entirely on wakeups.
    pub(super) fn read_and_dispatch(&mut self, token: Token) -> bool {
        let Some(client) = self
            .clients
            .get_mut(token as usize)
            .and_then(Option::as_mut)
        else {
            return true;
        };

        client.ctx.last_active = Instant::now();
        let mut input = 0usize;
        loop {
            match client.conn.read_from(&mut client.stream) {
                Ok(0) => return false, // peer closed
                // Keep reading until the kernel queue is actually empty.
                Ok(n) => {
                    input += n;
                    continue;
                }
                Err(e) if e.kind() == ErrorKind::WouldBlock => break,
                Err(e) if e.kind() == ErrorKind::Interrupted => continue,
                Err(e) if e.kind() == ErrorKind::InvalidData => {
                    // The read buffer is full without a complete command.
                    client.conn.write_buf().extend_from_slice(PROTOCOL_TOO_BIG);
                    self.db.add_error_replies(1);
                    return false;
                }
                Err(_) => return false,
            }
        }

        if input > 0 {
            self.db.add_net_input(input);
        }
        self.process(token)
    }

    /// Parse and execute every complete command in the read buffer. Returning `false`
    /// means a protocol error and the connection should be closed.
    ///
    /// The real batching lives in [`crate::pipeline::process_buffer`]; this only borrows the
    /// connection's read and write buffers together and discards the consumed prefix.
    pub(super) fn process(&mut self, token: Token) -> bool {
        let (ok, psync, deferred) = {
            let Some(client) = self
                .clients
                .get_mut(token as usize)
                .and_then(Option::as_mut)
            else {
                return true;
            };

            // A client that waits for a deferred reply runs no further command:
            // the commands behind it would answer before the deferred one.
            if client.ctx.blocked.is_some() {
                return true;
            }

            // Borrow the read buffer (read-only) and write buffer (writable) together: replies go
            // straight into the connection's write buffer, avoiding an intermediate buffer and a
            // full copy (an expensive copy for large values).
            if client.replica.is_some() {
                // A replication link only receives `REPLCONF ACK`; everything else is
                // dropped. The input is capped so a replica cannot make the server
                // buffer without bound.
                let replication = self.db.replication().cloned();
                let id = client.replica_id;
                let consumed = {
                    let buf = client.conn.read_buf();
                    if buf.len() > REPLICA_INPUT_LIMIT {
                        buf.len()
                    } else {
                        replication
                            .map_or(0, |replication| replication.consume_replica_input(id, buf))
                    }
                };
                client.conn.consume(consumed);
                return true;
            }

            client.ctx.rbuf_len = client.conn.read_len();
            client.ctx.rbuf_cap = client.conn.read_capacity();
            client.ctx.wbuf_len = client.conn.output_len();
            client.ctx.wbuf_cap = client.conn.output_capacity();
            let already_sent = client
                .conn
                .output_len()
                .saturating_sub(client.conn.backlog());
            let (buf, wbuf) = client.conn.split();
            let (off, ok) = process_buffer(
                &self.db,
                &mut client.ctx,
                buf,
                wbuf,
                self.net.write_buf_max,
                already_sent,
            );
            client.conn.consume(off);
            client.ctx.wbuf_len = client.conn.output_len();
            client.ctx.wbuf_cap = client.conn.output_capacity();
            self.db.clients().update(
                client.ctx.id,
                &crate::clients::ClientUpdate {
                    name: Some(&client.ctx.name),
                    last_cmd: &client.ctx.last_cmd,
                    resp: match client.ctx.version {
                        RespVersion::V2 => 2,
                        RespVersion::V3 => 3,
                    },
                    input_len: client.ctx.rbuf_len,
                    output_len: client.ctx.wbuf_len,
                    now_ms: self.db.now_ms(),
                },
            );
            (
                ok,
                client.ctx.psync.take(),
                // A command that defers its reply parks the client until its
                // condition is met.
                client.ctx.blocked.is_some(),
            )
        };
        if let Some(req) = psync {
            self.start_replica(token, req);
        }
        if deferred {
            self.note_blocked(token);
        }
        ok
    }
}
