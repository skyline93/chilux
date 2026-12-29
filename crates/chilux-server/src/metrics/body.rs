//! The Prometheus exposition body: one gauge or counter per metric family.
//!
//! Every family is rendered from the live state of the shared database, so the
//! text reflects the current counters and gauges without a separate store.

use std::sync::atomic::Ordering;

use crate::dispatch::Db;
use crate::sys;

pub(super) fn body(db: &Db) -> String {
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
    gauge(
        &mut out,
        "chilux_blocked_clients",
        "Clients that wait for a deferred reply.",
        db.waits().len(),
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
    // The state of the link to the master, as a one-hot gauge: exactly one of
    // the series carries the current state.
    out.push_str("# HELP chilux_replication_link_state State of the link to the master.\n");
    out.push_str("# TYPE chilux_replication_link_state gauge\n");
    let link_state = replication.map_or(crate::replication::LinkState::None, |replication| {
        replication.link_state()
    });
    for state in [
        crate::replication::LinkState::None,
        crate::replication::LinkState::Connecting,
        crate::replication::LinkState::ConnectingSync,
        crate::replication::LinkState::FullSync,
        crate::replication::LinkState::Online,
        crate::replication::LinkState::Error,
    ] {
        out.push_str(&format!(
            "chilux_replication_link_state{{state=\"{}\"}} {}\n",
            state.as_str(),
            u8::from(state == link_state)
        ));
    }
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
    // The lag of every attached replica. The byte lag is the distance between
    // the master's stream offset and the offset the replica acknowledged; the
    // time lag is the age of that acknowledgement.
    out.push_str("# HELP chilux_replication_replica_lag_bytes Byte distance between the master and a replica.\n");
    out.push_str("# TYPE chilux_replication_replica_lag_bytes gauge\n");
    out.push_str("# HELP chilux_replication_replica_lag_seconds Age of the last acknowledgement of a replica.\n");
    out.push_str("# TYPE chilux_replication_replica_lag_seconds gauge\n");
    out.push_str(
        "# HELP chilux_replication_replica_ack_offset_bytes Offset a replica acknowledged.\n",
    );
    out.push_str("# TYPE chilux_replication_replica_ack_offset_bytes gauge\n");
    let wall_now = crate::persist::wall_now_ms_u64();
    let max_lag_seconds = replicas
        .iter()
        .map(|replica| {
            if replica.last_ack_ms == 0 {
                0
            } else {
                wall_now.saturating_sub(replica.last_ack_ms) / 1000
            }
        })
        .max()
        .unwrap_or(0);
    gauge(
        &mut out,
        "chilux_replication_max_lag_seconds",
        "Age of the oldest acknowledgement among the attached replicas.",
        max_lag_seconds,
    );
    for replica in replicas {
        let label = escape_label(&replica.addr);
        let lag = master_offset.saturating_sub(replica.ack_offset);
        let lag_seconds = if replica.last_ack_ms == 0 {
            0
        } else {
            wall_now.saturating_sub(replica.last_ack_ms) / 1000
        };
        out.push_str(&format!(
            "chilux_replication_replica_lag_bytes{{addr=\"{label}\"}} {lag}\n"
        ));
        out.push_str(&format!(
            "chilux_replication_replica_lag_seconds{{addr=\"{label}\"}} {lag_seconds}\n"
        ));
        out.push_str(&format!(
            "chilux_replication_replica_ack_offset_bytes{{addr=\"{label}\"}} {}\n",
            replica.ack_offset
        ));
    }
    gauge(
        &mut out,
        "chilux_replication_good_replicas",
        "Replicas that acknowledged recently enough to count as good.",
        replication.map_or(0, |replication| {
            replication.good_replicas(db.min_replicas_max_lag())
        }),
    );
    gauge(
        &mut out,
        "chilux_replication_min_replicas_to_write",
        "Good replicas a master needs before it accepts a write.",
        db.min_replicas_to_write(),
    );
    gauge(
        &mut out,
        "chilux_replication_min_replicas_max_lag_seconds",
        "Age of the last acknowledgement that still counts as good.",
        db.min_replicas_max_lag(),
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

/// Escape a Prometheus label value.
fn escape_label(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    for c in value.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            _ => out.push(c),
        }
    }
    out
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
