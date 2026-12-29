//! Closing connections, the idle sweep and the shutdown drain.

use super::*;

impl Server {
    /// Close state machine: reclaim the pending recv first, then release the slot.
    pub(super) fn maybe_finish_close(&mut self, idx: usize) {
        let Some(client) = self.clients.get(idx).and_then(Option::as_ref) else {
            return;
        };
        if !client.closing || client.send_inflight {
            return;
        }
        if client.recv_armed {
            if !client.rd_shutdown {
                let fd = client.fd;
                self.clients[idx].as_mut().unwrap().rd_shutdown = true;
                // `shutdown(SHUT_RD)` makes the multishot recv complete with 0 bytes and
                // end, the kernel-recommended way to terminate it (one fewer completion than
                // AsyncCancel).
                // SAFETY: fd belongs to this connection and is not closed yet.
                unsafe { libc::shutdown(fd, libc::SHUT_RD) };
            }
            return;
        }
        self.close(idx);
    }

    pub(super) fn close(&mut self, idx: usize) {
        if let Some(client) = self.clients[idx].take() {
            if let Some(sink) = &client.replica {
                sink.close();
            }
            // A client that waits for a deferred reply stops waiting when its
            // connection goes away.
            if client.ctx.blocked.is_some() {
                self.db.waits().remove(client.ctx.id);
                self.forget_blocked(idx);
            }
            self.db.clients().unregister(client.ctx.id);
            self.db.connection_closed();
            let _ = client.stream.shutdown(Shutdown::Both);
            self.free.push(idx);
            self.open_clients = self.open_clients.saturating_sub(1);
        }
    }

    /// Close the connections that `CLIENT KILL` marked.
    ///
    /// The reply that is still in flight is sent first, so the client sees the
    /// answer to the command it sent before the connection goes away.
    pub(super) fn close_killed(&mut self) {
        for idx in 0..self.clients.len() {
            let Some(client) = self.clients[idx].as_ref() else {
                continue;
            };
            let Some(entry) = &client.entry else {
                continue;
            };
            if !entry.kill.load(Ordering::Acquire) {
                continue;
            }
            if let Some(client) = self.clients[idx].as_mut() {
                client.closing = true;
            }
            self.maybe_send(idx);
            self.maybe_finish_close(idx);
        }
    }

    /// Close connections idle for longer than `--timeout`.
    pub(super) fn sweep_idle(&mut self) {
        let secs = self.db.timeout_secs();
        if secs == 0 {
            return;
        }
        let limit = Duration::from_secs(secs);
        let now = Instant::now();
        let stale: Vec<usize> = self
            .clients
            .iter()
            .enumerate()
            .filter_map(|(idx, client)| {
                client
                    .as_ref()
                    .filter(|c| c.replica.is_none())
                    .filter(|c| now.duration_since(c.ctx.last_active) >= limit)
                    .map(|_| idx)
            })
            .collect();
        for idx in stale {
            if let Some(client) = self.clients.get_mut(idx).and_then(Option::as_mut) {
                client.closing = true;
            }
            self.maybe_send(idx);
            self.maybe_finish_close(idx);
        }
    }

    /// Graceful shutdown: stop reading, give queued sends about two seconds to
    /// complete (plus at most one pending timer tick), then close every
    /// connection.
    pub(super) fn shutdown_drain(&mut self) -> io::Result<()> {
        let deadline = Instant::now() + Duration::from_secs(2);
        loop {
            for idx in 0..self.clients.len() {
                if let Some(client) = self.clients.get_mut(idx).and_then(Option::as_mut) {
                    client.closing = true;
                }
                self.maybe_send(idx);
                self.maybe_finish_close(idx);
            }
            let busy = self
                .clients
                .iter()
                .flatten()
                .any(|client| client.send_inflight || client.conn.backlog() > 0);
            if !busy || Instant::now() >= deadline {
                break;
            }
            // Never rewrite `timer_spec` while an existing timer is pending;
            // it is read by the kernel until its completion returns. An armed
            // timer (TTL or idle) is already short, so rely on it.
            if !self.timer_armed {
                self.timer_spec = types::Timespec::from(Duration::from_millis(100));
                let spec: *const types::Timespec = std::ptr::from_ref(&self.timer_spec);
                self.timer_armed = true;
                self.ring.push(
                    opcode::Timeout::new(spec)
                        .build()
                        .user_data(ud(OP_TIMER, 0)),
                );
            }
            self.ring.wait_one()?;
            self.wait_batch();
        }
        // A send that is still in flight may be read by the kernel after this
        // function returns. The process is exiting, so leak that buffer rather
        // than freeing memory the ring may still reference.
        for client in self.clients.iter_mut().flatten() {
            if client.send_inflight {
                // Keep the allocation itself: `into_boxed_slice` may shrink
                // and reallocate, freeing the buffer the pending SQE points at.
                let pending = std::mem::take(&mut client.out);
                std::mem::forget(pending);
            }
        }
        for idx in 0..self.clients.len() {
            self.close(idx);
        }
        Ok(())
    }
}
