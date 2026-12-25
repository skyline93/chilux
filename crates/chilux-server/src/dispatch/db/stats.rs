//! Db methods: connection accounting, statistics and rates.

use super::super::*;

impl Db {
    /// Record a new connection.
    ///
    /// Returns `false` when `maxclients` is already reached; the caller must
    /// drop the connection without counting it as open.
    pub fn try_connection_opened(&self) -> bool {
        self.total_connections.fetch_add(1, Ordering::Relaxed);
        let now = self.connected_clients.fetch_add(1, Ordering::Relaxed) + 1;
        if now > self.maxclients() {
            self.connected_clients.fetch_sub(1, Ordering::Relaxed);
            self.rejected_connections.fetch_add(1, Ordering::Relaxed);
            return false;
        }
        true
    }

    /// Record a new connection without an admission check.
    pub fn connection_opened(&self) {
        let _ = self.try_connection_opened();
    }

    /// Record a closed connection.
    pub fn connection_closed(&self) {
        self.connected_clients.fetch_sub(1, Ordering::Relaxed);
    }

    /// Record `n` executed commands.
    pub fn add_commands(&self, n: u64) {
        if n > 0 {
            self.total_commands.fetch_add(n, Ordering::Relaxed);
        }
    }

    /// Merge the thread-local hit/miss counters into the global ones.
    pub fn drain_local_stats(&self) {
        let local = take_local_stats();
        if local.hits > 0 {
            self.keyspace_hits.fetch_add(local.hits, Ordering::Relaxed);
        }
        if local.misses > 0 {
            self.keyspace_misses
                .fetch_add(local.misses, Ordering::Relaxed);
        }
    }

    /// Port reported in `INFO server`.
    pub fn set_port(&self, port: u16) {
        self.port.store(port, Ordering::Relaxed);
    }

    /// Configured port.
    pub fn port(&self) -> u16 {
        self.port.load(Ordering::Relaxed)
    }

    /// Configured worker thread count.
    pub fn set_threads(&self, threads: usize) {
        self.threads.store(threads, Ordering::Relaxed);
    }

    /// Configured worker thread count.
    pub fn threads(&self) -> usize {
        self.threads.load(Ordering::Relaxed)
    }

    /// Time since the process started.
    pub fn uptime(&self) -> Duration {
        self.epoch.elapsed()
    }

    /// Counter snapshot used by `INFO stats`.
    pub fn stats(&self) -> DbStats {
        DbStats {
            expired_keys: self.expired_keys.load(Ordering::Relaxed),
            evicted_keys: self.evicted_keys.load(Ordering::Relaxed),
            keyspace_hits: self.keyspace_hits.load(Ordering::Relaxed),
            keyspace_misses: self.keyspace_misses.load(Ordering::Relaxed),
            total_commands: self.total_commands.load(Ordering::Relaxed),
            total_connections: self.total_connections.load(Ordering::Relaxed),
            rejected_connections: self.rejected_connections.load(Ordering::Relaxed),
            connected_clients: self.connected_clients.load(Ordering::Relaxed) as u64,
            net_input_bytes: self.net_input_bytes.load(Ordering::Relaxed),
            net_output_bytes: self.net_output_bytes.load(Ordering::Relaxed),
            reads_processed: self.reads_processed.load(Ordering::Relaxed),
            writes_processed: self.writes_processed.load(Ordering::Relaxed),
        }
    }

    /// Count bytes read from client sockets.
    pub fn add_net_input(&self, bytes: usize) {
        self.net_input_bytes
            .fetch_add(bytes as u64, Ordering::Relaxed);
        self.reads_processed.fetch_add(1, Ordering::Relaxed);
    }

    /// Count bytes written to client sockets.
    pub fn add_net_output(&self, bytes: usize) {
        self.net_output_bytes
            .fetch_add(bytes as u64, Ordering::Relaxed);
    }

    /// Count one completed write event.
    pub fn add_write_event(&self) {
        self.writes_processed.fetch_add(1, Ordering::Relaxed);
    }

    /// Random identifier reported as `run_id`.
    pub fn run_id(&self) -> &str {
        &self.run_id
    }

    /// Configured backend, reported as `multiplexing_api`.
    pub fn set_backend_name(&self, name: &str) {
        let id = match name {
            "io_uring" => 3,
            "epoll" => 2,
            "kevent64" | "kqueue" => 1,
            _ => 0,
        };
        self.backend.store(id, Ordering::Relaxed);
    }

    /// Backend name for `INFO server`.
    pub fn backend_name(&self) -> &'static str {
        match self.backend.load(Ordering::Relaxed) {
            3 => "io_uring",
            2 => "epoll",
            1 => "kqueue",
            _ => "none",
        }
    }

    /// Slow log threshold in microseconds; `-1` disables recording.
    pub fn slowlog_threshold_us(&self) -> i64 {
        self.slowlog.threshold_us()
    }

    /// Update the slow log threshold.
    pub fn set_slowlog_threshold(&self, value: i64) {
        self.slowlog.set_threshold_us(value);
    }

    /// Slow log capacity.
    pub fn slowlog_max_len(&self) -> usize {
        self.slowlog.max_len()
    }

    /// Update the slow log capacity.
    pub fn set_slowlog_max_len(&self, value: usize) {
        self.slowlog.set_max_len(value);
    }

    /// Current number of slow log entries.
    pub fn slowlog_len(&self) -> usize {
        self.slowlog.len()
    }

    /// Copy the newest `count` slow log entries.
    pub fn slowlog_entries(&self, count: usize) -> Vec<crate::slowlog::Entry> {
        self.slowlog.entries(count)
    }

    /// Clear the slow log.
    pub fn slowlog_reset(&self) {
        self.slowlog.reset();
    }

    /// Record one command whose execution exceeded the slow log threshold.
    pub fn record_slow(&self, duration_us: u64, cmd: &Command<'_>, ctx: &ConnCtx) {
        self.slowlog.record(duration_us, cmd, ctx);
    }

    /// Commands per second, sampled at most once per 100 ms.
    ///
    /// The sample is shared by all threads that scrape INFO or metrics; a
    /// mutex serializes the read-update-write sequence (it is not on the command
    /// path), so two concurrent scrapes cannot tear the sample state.
    pub fn ops_per_sec(&self) -> u64 {
        let now = self.epoch.elapsed().as_millis() as u64;
        let mut sample = self.rates.lock().expect("rate sample poisoned");
        self.refresh_rates(&mut sample, now);
        sample.ops
    }

    /// Instantaneous network rates in KiB/s as `(input, output)`.
    pub fn net_kbps(&self) -> (f64, f64) {
        let now = self.epoch.elapsed().as_millis() as u64;
        let mut sample = self.rates.lock().expect("rate sample poisoned");
        self.refresh_rates(&mut sample, now);
        (sample.in_kbps, sample.out_kbps)
    }

    fn refresh_rates(&self, sample: &mut RateSample, now: u64) {
        if now <= sample.ms || now - sample.ms < 100 {
            return;
        }
        let elapsed = now - sample.ms;
        let commands = self.total_commands.load(Ordering::Relaxed);
        let net_input = self.net_input_bytes.load(Ordering::Relaxed);
        let net_output = self.net_output_bytes.load(Ordering::Relaxed);
        let delta_commands = commands.saturating_sub(sample.commands);
        let delta_input = net_input.saturating_sub(sample.net_input);
        let delta_output = net_output.saturating_sub(sample.net_output);
        sample.ops = delta_commands.saturating_mul(1000) / elapsed;
        sample.in_kbps = delta_input as f64 * 1000.0 / elapsed as f64 / 1024.0;
        sample.out_kbps = delta_output as f64 * 1000.0 / elapsed as f64 / 1024.0;
        sample.commands = commands;
        sample.net_input = net_input;
        sample.net_output = net_output;
        sample.ms = now;
    }

    /// `CONFIG RESETSTAT`: zero the cumulative counters (the current connection count is kept).
    pub fn reset_stats(&self) {
        for counter in [
            &self.expired_keys,
            &self.evicted_keys,
            &self.keyspace_hits,
            &self.keyspace_misses,
            &self.total_commands,
            &self.total_connections,
            &self.rejected_connections,
            &self.error_replies,
            &self.net_input_bytes,
            &self.net_output_bytes,
            &self.reads_processed,
            &self.writes_processed,
        ] {
            counter.store(0, Ordering::Relaxed);
        }
        reset_local_stats();
    }
}
