//! Receiving, dispatching and sending on one connection.

use super::*;

impl Server {
    pub(super) fn maybe_arm_recv(&mut self, idx: usize) {
        let Some(client) = self.clients.get(idx).and_then(Option::as_ref) else {
            return;
        };
        if client.recv_armed
            || client.closing
            || client.over_high_water(self.net.write_high_water)
            // A client that waits for a deferred reply does not read: the
            // commands behind it run once the reply is written.
            || client.ctx.blocked.is_some()
        {
            return;
        }
        let fd = client.fd;
        self.clients[idx].as_mut().unwrap().recv_armed = true;
        let entry = opcode::RecvMulti::new(types::Fd(fd), uring::BUF_GROUP)
            .build()
            .user_data(ud(OP_RECV, idx));
        self.ring.push(entry);
    }

    /// Handle one recv completion; returns whether a provided buffer was returned.
    pub(super) fn on_recv(&mut self, idx: usize, result: i32, flags: u32) -> bool {
        let mut process = false;
        let mut returned = false;
        let mut starved_now = false;
        let mut input = 0usize;
        {
            let Some(client) = self.clients.get_mut(idx).and_then(Option::as_mut) else {
                return false;
            };
            client.recv_armed = cqueue::more(flags);

            if result > 0 {
                let len = result as usize;
                input = len;
                match cqueue::buffer_select(flags) {
                    Some(bid) => {
                        let data = self.bufs.buffer(bid);
                        if len <= data.len() {
                            if client.conn.append_read(&data[..len]).is_err() {
                                // Half a command already fills the read buffer: close as a protocol error.
                                client.conn.write_buf().extend_from_slice(PROTOCOL_TOO_BIG);
                                self.db.add_error_replies(1);
                                client.closing = true;
                            } else {
                                process = true;
                            }
                        } else {
                            client.closing = true;
                        }
                        self.bufs.return_buffer(bid);
                        returned = true;
                    }
                    // A multishot recv completion always carries a buffer id; absence means bad state.
                    None => client.closing = true,
                }
            } else if result == 0 {
                // Peer closed / we already called shutdown(SHUT_RD).
                client.closing = true;
            } else {
                match -result {
                    // Provided buffers are all held by other connections: the kernel ended
                    // this multishot recv. `wait_batch` re-arms it after this batch returns
                    // buffers; re-arming now would just spin on `ENOBUFS`.
                    libc::ENOBUFS => {
                        starved_now = true;
                        if !self.starved.contains(&idx) {
                            self.starved.push(idx);
                        }
                        #[cfg(test)]
                        {
                            self.starved_events += 1;
                        }
                    }
                    _ => client.closing = true,
                }
            }
        }

        if input > 0 {
            self.db.add_net_input(input);
        }
        if process {
            self.process(idx);
        }
        if !starved_now {
            self.maybe_arm_recv(idx);
        }
        self.mark_close_after_drain(idx);
        self.maybe_send(idx);
        self.maybe_finish_close(idx);
        returned
    }

    /// Parse and execute complete commands in the read buffer; a protocol error switches to closing.
    pub(super) fn process(&mut self, idx: usize) {
        let (ok, psync, deferred) = {
            let Some(client) = self.clients.get_mut(idx).and_then(Option::as_mut) else {
                return;
            };
            if client.replica.is_some() {
                // A replication link only receives `REPLCONF ACK`; everything else
                // is dropped. The input is capped so a replica cannot make the
                // server buffer without bound.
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
                return;
            }
            // A client that waits for a deferred reply runs no further command:
            // the commands behind it would answer before the deferred one.
            if client.ctx.blocked.is_some() {
                return;
            }
            client.ctx.last_active = Instant::now();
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
            (
                ok && !client.over_output_limit(self.net.write_buf_max),
                client.ctx.psync.take(),
                // A command that defers its reply parks the client until its
                // condition is met.
                client.ctx.blocked.is_some(),
            )
        };
        if let Some(client) = self.clients.get_mut(idx).and_then(Option::as_mut) {
            self.db.clients().update(
                client.ctx.id,
                &crate::clients::ClientUpdate {
                    name: Some(&client.ctx.name),
                    last_cmd: &client.ctx.last_cmd,
                    resp: match client.ctx.version {
                        chilux_proto::RespVersion::V2 => 2,
                        chilux_proto::RespVersion::V3 => 3,
                    },
                    input_len: client.ctx.rbuf_len,
                    output_len: client.ctx.wbuf_len,
                    now_ms: self.db.now_ms(),
                },
            );
        }
        if !ok {
            if let Some(client) = self.clients.get_mut(idx).and_then(Option::as_mut) {
                client.closing = true;
            }
        }
        if let Some(req) = psync {
            self.start_replica(idx, req);
        }
        if deferred {
            self.note_blocked(idx);
        }
    }
    /// `QUIT` / protocol error: switch to `closing` once replies are sent.
    pub(super) fn mark_close_after_drain(&mut self, idx: usize) {
        let Some(client) = self.clients.get_mut(idx).and_then(Option::as_mut) else {
            return;
        };
        if client.ctx.closing && client.conn.backlog() == 0 && !client.send_inflight {
            client.closing = true;
        }
    }

    /// Submit one send if bytes are pending (the whole block goes to the kernel, no userspace loop).
    pub(super) fn maybe_send(&mut self, idx: usize) {
        let entry = {
            let Some(client) = self.clients.get_mut(idx).and_then(Option::as_mut) else {
                return;
            };
            if client.send_inflight || client.conn.backlog() == 0 {
                return;
            }
            let len = client.conn.take_pending(&mut client.out);
            if len == 0 {
                return;
            }
            client.send_inflight = true;
            client.send_off = 0;
            opcode::Send::new(types::Fd(client.fd), client.out.as_ptr(), len as u32)
                .flags(libc::MSG_NOSIGNAL)
                .build()
                .user_data(ud(OP_SEND, idx))
        };
        self.ring.push(entry);
    }

    pub(super) fn on_send(&mut self, idx: usize, result: i32) {
        let mut entry = None;
        let mut output = 0usize;
        {
            let Some(client) = self.clients.get_mut(idx).and_then(Option::as_mut) else {
                return;
            };
            if !client.send_inflight {
                return;
            }
            if result <= 0 {
                client.send_inflight = false;
                client.out.clear();
                client.send_off = 0;
                client.closing = true;
            } else {
                output = result as usize;
                client.ctx.last_active = Instant::now();
                client.send_off += result as usize;
                if client.send_off >= client.out.len() {
                    client.out.clear();
                    client.send_off = 0;
                    client.send_inflight = false;
                } else {
                    // Short write: submit again from the remaining offset. `out` is not rewritten before it is fully sent.
                    // SAFETY: send_off < out.len(), so the pointer lands in initialized bytes.
                    let ptr = unsafe { client.out.as_ptr().add(client.send_off) };
                    let len = (client.out.len() - client.send_off) as u32;
                    entry = Some(
                        opcode::Send::new(types::Fd(client.fd), ptr, len)
                            .flags(libc::MSG_NOSIGNAL)
                            .build()
                            .user_data(ud(OP_SEND, idx)),
                    );
                }
            }
        }
        if output > 0 {
            self.db.add_net_output(output);
            self.db.add_write_event();
        }
        if let Some(entry) = entry {
            self.ring.push(entry);
        }
        self.mark_close_after_drain(idx);
        self.maybe_send(idx);
        self.maybe_finish_close(idx);
        // Draining the output buffer may lift the backpressure that kept recv
        // unarmed.
        self.maybe_arm_recv(idx);
    }
}
