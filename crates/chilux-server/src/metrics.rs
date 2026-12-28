//! Prometheus metrics endpoint.
//!
//! Enabled with `--metrics-port`; listens on `--metrics-bind` (default
//! `127.0.0.1`) and serves a text exposition at `GET /metrics`. The endpoint
//! reads live counters from the shared [`Db`], so it works in both single
//! threaded and shared data-plane modes.
//!
//! The exposition keeps the conventional Prometheus naming: counters end in
//! `_total`, sizes carry a unit suffix, and every family has a `# HELP` and
//! `# TYPE` line.

use std::io::{Read, Write};
use std::net::{TcpListener, ToSocketAddrs};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use crate::dispatch::Db;
use crate::sys;

/// Apply runtime settings from the command line and start the Prometheus endpoint when a
/// port was given.
pub fn configure(
    db: &Arc<Db>,
    cfg: &crate::config::Config,
    backend_name: &str,
) -> std::io::Result<()> {
    db.set_backend_name(backend_name);
    db.set_slowlog_threshold(cfg.slowlog_threshold_us);
    db.set_slowlog_max_len(cfg.slowlog_max_len);
    if cfg.metrics_port != 0 {
        spawn(Arc::clone(db), &cfg.metrics_bind, cfg.metrics_port)?;
    }
    Ok(())
}

/// Start the metrics listener on `bind:port`.
///
/// The listener is moved to a dedicated thread; the caller keeps running the
/// data plane. A port of `0` disables the endpoint and must be checked by the
/// caller before calling this function.
pub fn spawn(db: Arc<Db>, bind: &str, port: u16) -> std::io::Result<()> {
    let addr = format!("{bind}:{port}")
        .to_socket_addrs()?
        .next()
        .ok_or_else(|| {
            std::io::Error::new(std::io::ErrorKind::InvalidInput, "no address to bind")
        })?;
    let listener = TcpListener::bind(addr).map_err(|err| {
        std::io::Error::new(err.kind(), format!("cannot listen on {addr}: {err}"))
    })?;
    std::thread::Builder::new()
        .name("chilux-metrics".into())
        .spawn(move || serve(listener, db))?;
    Ok(())
}

/// Maximum concurrent metric connections; extra scrapers get `503` instead of
/// queueing behind a slow one.
const MAX_CONNECTIONS: usize = 16;

fn serve(listener: TcpListener, db: Arc<Db>) {
    struct ActiveGuard(Arc<std::sync::atomic::AtomicUsize>);
    impl Drop for ActiveGuard {
        fn drop(&mut self) {
            self.0.fetch_sub(1, std::sync::atomic::Ordering::AcqRel);
        }
    }

    let active = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    for stream in listener.incoming() {
        let Ok(mut stream) = stream else {
            continue;
        };
        let current = active.fetch_add(1, std::sync::atomic::Ordering::AcqRel) + 1;
        if current > MAX_CONNECTIONS {
            // The guard is not created yet; undo the increment and answer
            // without blocking the accept loop.
            active.fetch_sub(1, std::sync::atomic::Ordering::AcqRel);
            let _ = stream.set_nonblocking(true);
            let _ = stream.write(
                b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
            );
            continue;
        }
        let db = Arc::clone(&db);
        let guard = ActiveGuard(Arc::clone(&active));
        // If the spawn fails, the closure (and its guard) is dropped and the
        // active counter is decremented automatically.
        let _ = std::thread::Builder::new()
            .name("chilux-metrics-conn".into())
            .spawn(move || {
                let _guard = guard;
                handle(&mut stream, &db);
            });
    }
}

/// Serve one connection; requests are handled independently, so a slow scraper
/// cannot delay the others.
fn handle(stream: &mut std::net::TcpStream, db: &Db) {
    let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
    let _ = stream.set_write_timeout(Some(Duration::from_secs(5)));
    let mut request = Vec::with_capacity(2048);
    let deadline = Instant::now() + Duration::from_secs(60);
    let mut served = 0usize;
    loop {
        if served >= 100 || Instant::now() >= deadline {
            return;
        }
        // Read until the header terminator. Bytes after it stay buffered for
        // the next request on a keep-alive connection.
        let end = loop {
            if let Some(end) = header_end(&request) {
                break end;
            }
            if request.len() > 8192 {
                return;
            }
            let mut chunk = [0u8; 1024];
            let n = match stream.read(&mut chunk) {
                Ok(0) => return,
                Ok(n) => n,
                Err(_) => return,
            };
            request.extend_from_slice(&chunk[..n]);
        };
        let one: Vec<u8> = request.drain(..end).collect();

        let first_line = one
            .split(|b| *b == b'\r' || *b == b'\n')
            .next()
            .unwrap_or(&[]);
        let mut parts = first_line.split(|b| *b == b' ').filter(|p| !p.is_empty());
        let method = parts.next().unwrap_or(&[]);
        let version = parts.nth(1).unwrap_or(&[]);
        let read_method =
            method.eq_ignore_ascii_case(b"GET") || method.eq_ignore_ascii_case(b"HEAD");
        let head = method.eq_ignore_ascii_case(b"HEAD");
        // A body (or an unsupported method) would leave unparsed bytes for the
        // next request; close instead of trying to skip it.
        let keep_alive = read_method
            && !contains_ci(&one, b"content-length:")
            && if contains_ci(&one, b"connection: close") {
                false
            } else if contains_ci(&one, b"connection: keep-alive") {
                true
            } else {
                version.eq_ignore_ascii_case(b"HTTP/1.1")
            };

        let (status, body) = route(&one, db);
        let mut response = format!(
            "HTTP/1.1 {status}\r\nContent-Type: text/plain; version=0.0.4; charset=utf-8\r\n\
             Content-Length: {}\r\nConnection: {}\r\n\r\n",
            body.len(),
            if keep_alive { "keep-alive" } else { "close" }
        )
        .into_bytes();
        if !head {
            response.extend_from_slice(body.as_bytes());
        }
        let _ = stream.write_all(&response);
        served += 1;
        if !keep_alive {
            return;
        }
    }
}

/// Index just past the `\r\n\r\n` that ends the request header.
fn header_end(buf: &[u8]) -> Option<usize> {
    buf.windows(4)
        .position(|window| window == b"\r\n\r\n")
        .map(|index| index + 4)
}

fn contains_ci(haystack: &[u8], needle: &[u8]) -> bool {
    haystack
        .windows(needle.len())
        .any(|window| window.eq_ignore_ascii_case(needle))
}

fn route(request: &[u8], db: &Db) -> (&'static str, String) {
    let mut parts = request.split(|b| *b == b' ').filter(|p| !p.is_empty());
    let method = parts.next().unwrap_or(&[]);
    let path = parts.next();
    if method.is_empty() || path.is_none() {
        return ("400 Bad Request", "bad request\n".to_owned());
    }
    let read = method.eq_ignore_ascii_case(b"GET") || method.eq_ignore_ascii_case(b"HEAD");
    if !read {
        return ("405 Method Not Allowed", "method not allowed\n".to_owned());
    }
    match path {
        Some(path) if path.starts_with(b"/metrics") => ("200 OK", body(db)),
        Some(b"/") => (
            "200 OK",
            "chilux metrics endpoint\nuse GET /metrics\n".to_owned(),
        ),
        Some(_) => ("404 Not Found", "not found\n".to_owned()),
        None => ("400 Bad Request", "bad request\n".to_owned()),
    }
}

fn body(db: &Db) -> String {
    let stats = db.stats();
    let used = db.memory_breakdown().total();
    let peak = db.memory_peak();
    let rss = sys::resident_memory();
    let limit = db.memory_limit();
    let (sys_cpu, user_cpu) = sys::cpu_times();
    let frag = if used == 0 {
        0.0
    } else {
        rss as f64 / used as f64
    };
    let mut out = String::with_capacity(2048);
    out.push_str("# HELP chilux_up Whether the process is running.\n");
    out.push_str("# TYPE chilux_up gauge\nchilux_up 1\n");
    out.push_str("# HELP chilux_build_info Build information.\n");
    out.push_str("# TYPE chilux_build_info gauge\n");
    out.push_str(&format!(
        "chilux_build_info{{version=\"{}\",allocator=\"{}\"}} 1\n",
        env!("CARGO_PKG_VERSION"),
        allocator_name(),
    ));
    gauge(
        &mut out,
        "chilux_uptime_seconds",
        "Process uptime.",
        db.uptime().as_secs(),
    );
    gauge(
        &mut out,
        "chilux_connected_clients",
        "Currently open client connections.",
        stats.connected_clients,
    );
    counter(
        &mut out,
        "chilux_total_connections_received_total",
        "Connections accepted since start.",
        stats.total_connections,
    );
    counter(
        &mut out,
        "chilux_total_commands_processed_total",
        "Commands executed since start.",
        stats.total_commands,
    );
    gauge(
        &mut out,
        "chilux_instantaneous_ops_per_sec",
        "Commands per second, sampled on scrape.",
        db.ops_per_sec(),
    );
    counter(
        &mut out,
        "chilux_keyspace_hits_total",
        "Successful key lookups.",
        stats.keyspace_hits,
    );
    counter(
        &mut out,
        "chilux_keyspace_misses_total",
        "Key lookups that found no live key.",
        stats.keyspace_misses,
    );
    counter(
        &mut out,
        "chilux_expired_keys_total",
        "Keys removed by expiration.",
        stats.expired_keys,
    );
    counter(
        &mut out,
        "chilux_evicted_keys_total",
        "Keys removed by maxmemory eviction.",
        stats.evicted_keys,
    );
    counter(
        &mut out,
        "chilux_net_input_bytes_total",
        "Bytes read from client sockets.",
        stats.net_input_bytes,
    );
    counter(
        &mut out,
        "chilux_net_output_bytes_total",
        "Bytes written to client sockets.",
        stats.net_output_bytes,
    );
    counter(
        &mut out,
        "chilux_reads_processed_total",
        "Read events served.",
        stats.reads_processed,
    );
    counter(
        &mut out,
        "chilux_writes_processed_total",
        "Write events served.",
        stats.writes_processed,
    );
    gauge(
        &mut out,
        "chilux_db_keys",
        "Live keys in the database.",
        db.len(),
    );
    gauge(
        &mut out,
        "chilux_db_keys_expiring",
        "Live keys with an expiration.",
        db.expires_count(),
    );
    gauge(
        &mut out,
        "chilux_used_memory_bytes",
        "Memory accounted to the data plane.",
        used,
    );
    gauge(
        &mut out,
        "chilux_used_memory_rss_bytes",
        "Resident set size of the process.",
        rss,
    );
    gauge(
        &mut out,
        "chilux_used_memory_peak_bytes",
        "Highest accounted memory since start.",
        peak,
    );
    gauge(
        &mut out,
        "chilux_maxmemory_bytes",
        "Configured memory limit (0 means unlimited).",
        limit,
    );
    out.push_str("# HELP chilux_mem_fragmentation_ratio RSS divided by accounted memory.\n");
    out.push_str("# TYPE chilux_mem_fragmentation_ratio gauge\n");
    out.push_str(&format!("chilux_mem_fragmentation_ratio {frag:.2}\n"));
    gauge(
        &mut out,
        "chilux_slowlog_length",
        "Commands currently in the slow log.",
        db.slowlog_len(),
    );

    // The replication families are always exposed, so a scrape sees the same
    // series whether or not replication is configured.
    let replication = db.replication();
    let replicas = replication.map(|replication| replication.replica_info());
    let replicas = replicas.as_deref().unwrap_or(&[]);
    let master_offset = replication.map_or(0, |replication| replication.offset());
    let slave_offset = replication.map_or(0, |replication| replication.slave_offset());
    let link_up = replication.is_some_and(|replication| replication.link_up());
    let max_lag = replicas
        .iter()
        .map(|replica| master_offset.saturating_sub(replica.ack_offset))
        .max()
        .unwrap_or(0);
    let last_ack = replicas
        .iter()
        .map(|replica| replica.last_ack_ms)
        .max()
        .unwrap_or(0);
    let last_ack_seconds = if last_ack == 0 {
        0
    } else {
        crate::persist::wall_now_ms_u64().saturating_sub(last_ack) / 1000
    };
    gauge(
        &mut out,
        "chilux_replication_connected_replicas",
        "Replicas attached to this master.",
        replicas.len(),
    );
    gauge(
        &mut out,
        "chilux_replication_link_up",
        "Whether the link to the master is up.",
        u8::from(link_up),
    );
    gauge(
        &mut out,
        "chilux_replication_master_offset_bytes",
        "Byte offset of the replication stream.",
        master_offset,
    );
    gauge(
        &mut out,
        "chilux_replication_slave_offset_bytes",
        "Byte offset applied from the master.",
        slave_offset,
    );
    gauge(
        &mut out,
        "chilux_replication_max_lag_bytes",
        "Largest byte distance between the master and a replica.",
        max_lag,
    );
    gauge(
        &mut out,
        "chilux_replication_last_ack_seconds",
        "Seconds since the last replica acknowledgement.",
        last_ack_seconds,
    );
    counter(
        &mut out,
        "chilux_replication_sync_full_total",
        "Full synchronisations started.",
        replication.map_or(0, |replication| {
            replication.stats.sync_full.load(Ordering::Relaxed)
        }),
    );
    counter(
        &mut out,
        "chilux_replication_sync_partial_ok_total",
        "Partial synchronisations that succeeded.",
        replication.map_or(0, |replication| {
            replication.stats.sync_partial_ok.load(Ordering::Relaxed)
        }),
    );
    counter(
        &mut out,
        "chilux_replication_sync_partial_err_total",
        "Partial synchronisations that could not be served.",
        replication.map_or(0, |replication| {
            replication.stats.sync_partial_err.load(Ordering::Relaxed)
        }),
    );
    counter(
        &mut out,
        "chilux_replication_apply_errors_total",
        "Streamed commands that could not be applied.",
        replication.map_or(0, |replication| {
            replication.stats.apply_errors.load(Ordering::Relaxed)
        }),
    );
    counter(
        &mut out,
        "chilux_replication_reconnects_total",
        "Connection attempts towards the master.",
        replication.map_or(0, |replication| {
            replication.stats.reconnects.load(Ordering::Relaxed)
        }),
    );

    // The persistence families are always exposed, so a scrape sees the same
    // series whether or not a journal is configured.
    let persistence = db.persistence();
    let aof_enabled = persistence.is_some_and(|p| p.status.aof_enabled.load(Ordering::Relaxed));
    let aof_ok = persistence.is_some_and(|p| p.status.aof_ok.load(Ordering::Relaxed));
    let aof_bytes = persistence.map_or(0, |p| p.status.aof_bytes.load(Ordering::Relaxed));
    let aof_errors = persistence.map_or(0, |p| p.status.aof_write_errors.load(Ordering::Relaxed));
    let last_save_unix = persistence.map_or(0, |p| p.status.last_save_unix.load(Ordering::Relaxed));
    let last_save_ms = persistence.map_or(0, |p| p.status.last_save_ms.load(Ordering::Relaxed));
    gauge(
        &mut out,
        "chilux_persistence_aof_enabled",
        "Whether the append-only journal is enabled.",
        u8::from(aof_enabled),
    );
    gauge(
        &mut out,
        "chilux_persistence_aof_current_size_bytes",
        "Bytes written to the append-only journal.",
        aof_bytes,
    );
    gauge(
        &mut out,
        "chilux_persistence_aof_last_write_ok",
        "Whether the last journal write succeeded.",
        u8::from(aof_ok),
    );
    gauge(
        &mut out,
        "chilux_persistence_last_save_timestamp_seconds",
        "Unix time of the last successful snapshot.",
        last_save_unix,
    );
    gauge(
        &mut out,
        "chilux_persistence_last_save_duration_seconds",
        "Duration of the last snapshot.",
        last_save_ms / 1000,
    );
    counter(
        &mut out,
        "chilux_persistence_aof_write_errors_total",
        "Journal writes that failed.",
        aof_errors,
    );
    out.push_str("# HELP chilux_mem_allocator_info Active global allocator.\n");
    out.push_str("# TYPE chilux_mem_allocator_info gauge\n");
    out.push_str(&format!(
        "chilux_mem_allocator_info{{allocator=\"{}\"}} 1\n",
        allocator_name()
    ));
    out.push_str("# HELP chilux_maxmemory_policy_info Configured eviction policy.\n");
    out.push_str("# TYPE chilux_maxmemory_policy_info gauge\n");
    out.push_str(&format!(
        "chilux_maxmemory_policy_info{{policy=\"{}\"}} 1\n",
        db.policy()
    ));
    out.push_str("# HELP chilux_process_cpu_seconds_total CPU time used by the process.\n");
    out.push_str("# TYPE chilux_process_cpu_seconds_total counter\n");
    out.push_str(&format!(
        "chilux_process_cpu_seconds_total{{mode=\"user\"}} {user_cpu:.6}\n"
    ));
    out.push_str(&format!(
        "chilux_process_cpu_seconds_total{{mode=\"system\"}} {sys_cpu:.6}\n"
    ));
    out
}

fn gauge(out: &mut String, name: &str, help: &str, value: impl std::fmt::Display) {
    out.push_str(&format!(
        "# HELP {name} {help}\n# TYPE {name} gauge\n{name} {value}\n"
    ));
}

fn counter(out: &mut String, name: &str, help: &str, value: impl std::fmt::Display) {
    out.push_str(&format!(
        "# HELP {name} {help}\n# TYPE {name} counter\n{name} {value}\n"
    ));
}

/// Name of the allocator selected at compile time.
pub fn allocator_name() -> &'static str {
    if cfg!(feature = "mimalloc-alloc") {
        "mimalloc"
    } else if cfg!(feature = "jemalloc-alloc") {
        "jemalloc"
    } else {
        "system"
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn routes_requests() {
        let db = Db::new(0);
        let (status, body) = route(b"GET /metrics HTTP/1.1\r\nHost: localhost\r\n\r\n", &db);
        assert_eq!(status, "200 OK");
        assert!(body.contains("chilux_up 1"));
        assert!(body.contains("chilux_build_info{version=\"0.1.0\""));
        assert!(body.contains("chilux_slowlog_length 0"));
        assert!(body.contains("chilux_replication_connected_replicas 0"));
        assert!(body.contains("chilux_persistence_aof_enabled 0"));
        assert!(body.contains("chilux_process_cpu_seconds_total{mode=\"user\"}"));

        let (status, _) = route(b"GET / HTTP/1.1\r\n\r\n", &db);
        assert_eq!(status, "200 OK");
        let (status, _) = route(b"GET /nope HTTP/1.1\r\n\r\n", &db);
        assert_eq!(status, "404 Not Found");
        let (status, _) = route(b"head /metrics HTTP/1.1\r\n\r\n", &db);
        assert_eq!(status, "200 OK");
        let (status, _) = route(b"POST /metrics HTTP/1.1\r\n\r\n", &db);
        assert_eq!(status, "405 Method Not Allowed");
        let (status, _) = route(b"garbage", &db);
        assert_eq!(status, "400 Bad Request");
    }

    #[test]
    fn body_reports_live_counters() {
        let db = Db::new(0);
        db.add_commands(7);
        db.add_net_input(11);
        db.add_net_output(13);
        db.add_write_event();
        let body = body(&db);
        assert!(
            body.contains("chilux_total_commands_processed_total 7"),
            "{body}"
        );
        assert!(body.contains("chilux_net_input_bytes_total 11"), "{body}");
        assert!(body.contains("chilux_net_output_bytes_total 13"), "{body}");
        assert!(body.contains("chilux_writes_processed_total 1"), "{body}");
    }
}
