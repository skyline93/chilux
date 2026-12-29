//! Connection lifetime: flushing, interest updates, closing, the idle sweep
//! and shutdown.

use super::*;

impl Server {
    /// Event-loop diagnostic counters: `(poll calls, total nanoseconds, empty returns, empty-return nanoseconds)`.
    pub fn poll_stats(&self) -> (u64, u64, u64, u64) {
        self.poll.stats()
    }

    /// Push the write buffer to the socket. Returning `false` means a connection error and it should be closed.
    pub(super) fn flush(&mut self, token: Token) -> bool {
        let Some(Some(client)) = self.clients.get_mut(token as usize) else {
            return true;
        };
        match client.conn.flush_to(&mut client.stream) {
            Ok(written) => {
                if written > 0 {
                    client.ctx.last_active = Instant::now();
                    self.db.add_net_output(written);
                    self.db.add_write_event();
                }
                true
            }
            Err(_) => false,
        }
    }

    /// Register `WRITABLE` while the write buffer has data left and withdraw it once drained, avoiding spurious wakeups.
    /// Reading is withdrawn while the write buffer is over its high-water mark, so a slow consumer applies pressure to
    /// its own connection instead of growing memory without bound.
    pub(super) fn update_interest(&mut self, token: Token) {
        let Some(Some(client)) = self.clients.get_mut(token as usize) else {
            return;
        };
        let want_write = client.conn.backlog() > 0;
        // A client that waits for a deferred reply does not read: the commands
        // behind it run once the reply is written.
        let want_read = !client.conn.over_high_water() && client.ctx.blocked.is_none();
        if want_write == client.want_write && want_read == client.want_read {
            return;
        }
        let fd = client.stream.as_raw_fd();
        self.poll.set_interest(fd, token, want_read, want_write);
        client.want_write = want_write;
        client.want_read = want_read;
    }

    /// Best-effort send of any remaining replies, then close the connection.
    pub(super) fn close(&mut self, token: Token) {
        if let Some(mut client) = self.clients.get_mut(token as usize).and_then(Option::take) {
            if let Some(sink) = &client.replica {
                sink.close();
            }
            // A client that waits for a deferred reply stops waiting when its
            // connection goes away.
            if client.ctx.blocked.is_some() {
                self.db.waits().remove(client.ctx.id);
                self.forget_blocked(token);
            }
            self.db.clients().unregister(client.ctx.id);
            self.db.connection_closed();
            let _ = client.conn.flush_to(&mut client.stream);
            let _ = client.stream.shutdown(Shutdown::Both);
            self.free.push(token);
            self.open_clients = self.open_clients.saturating_sub(1);
        }
    }

    /// Close the connections that `CLIENT KILL` marked.
    ///
    /// The reply that is still in flight is flushed first, so the client sees
    /// the answer to the command it sent before the connection goes away.
    pub(super) fn close_killed(&mut self) {
        let mut killed = Vec::new();
        for (token, client) in self.clients.iter().enumerate() {
            let Some(client) = client else { continue };
            let Some(entry) = &client.entry else {
                continue;
            };
            if entry.kill.load(Ordering::Acquire) {
                killed.push(token as Token);
            }
        }
        for token in killed {
            self.close(token);
        }
    }

    /// Disconnect clients that have been idle longer than `--timeout`.
    pub(super) fn idle_limit(&self) -> Option<Duration> {
        let secs = self.db.timeout_secs();
        (secs > 0).then(|| Duration::from_secs(secs))
    }

    pub(super) fn sweep_idle_if_due(&mut self) {
        if self.idle_limit().is_some() && self.last_sweep.elapsed() >= Duration::from_secs(1) {
            self.sweep_idle();
            self.last_sweep = Instant::now();
        }
    }

    pub(super) fn sweep_idle(&mut self) {
        let Some(limit) = self.idle_limit() else {
            return;
        };
        let now = Instant::now();
        let mut stale = Vec::new();
        for (index, client) in self.clients.iter().enumerate() {
            if let Some(client) = client {
                // Replication links are output-only; their activity is tracked
                // when output is drained, and an idle master connection must
                // not be closed by the client idle timeout.
                if client.replica.is_none() && now.duration_since(client.ctx.last_active) >= limit {
                    stale.push(index as Token);
                }
            }
        }
        for token in stale {
            self.close(token);
        }
    }

    /// Graceful shutdown: take connections already handed over, give in-flight
    /// replies up to two seconds to drain, then close everything.
    pub(super) fn shutdown_drain(&mut self) {
        self.drain_inbox();
        let deadline = Instant::now() + Duration::from_secs(2);
        loop {
            let mut pending = false;
            for token in 1..self.clients.len() {
                let token = token as Token;
                if self.clients[token as usize].is_none() {
                    continue;
                }
                if !self.flush(token) {
                    continue;
                }
                if self.clients[token as usize]
                    .as_ref()
                    .is_some_and(|client| client.conn.backlog() > 0)
                {
                    pending = true;
                }
            }
            if !pending || Instant::now() >= deadline {
                break;
            }
            std::thread::sleep(Duration::from_millis(1));
        }
        for token in 1..self.clients.len() {
            self.close(token as Token);
        }
    }
}
