//! `INFO` section rendering.

use super::*;

pub(super) fn cmd_info(db: &Db, cmd: &Command<'_>, w: &mut Writer<'_>) {
    let requested: Vec<&[u8]> = (1..cmd.len())
        .map(|i| cmd.get(i).expect("index in range"))
        .collect();
    let sections = info_sections(db);
    let mut out = String::with_capacity(2048);
    for (name, body) in &sections {
        let wanted = if requested.is_empty() {
            true
        } else {
            requested.iter().any(|r| {
                eq(r, name.as_bytes()) || eq(r, b"all") || eq(r, b"everything") || eq(r, b"default")
            })
        };
        if wanted {
            out.push_str("# ");
            out.push_str(name);
            out.push_str("\r\n");
            out.push_str(body);
            out.push_str("\r\n");
        }
    }
    w.bulk(out.as_bytes());
}

pub(super) fn info_sections(db: &Db) -> Vec<(&'static str, String)> {
    let stats = db.stats();
    let breakdown = db.memory_breakdown();
    let used = breakdown.total();
    let peak = db.memory_peak();
    let limit = db.memory_limit();
    let rss = crate::sys::resident_memory();
    let total_mem = crate::sys::total_memory();
    let (sys_cpu, user_cpu) = crate::sys::cpu_times();
    let uptime = db.uptime().as_secs();
    let keys = db.len();
    let expires = db.expires_count();
    let executable = std::env::current_exe()
        .map(|p| p.display().to_string())
        .unwrap_or_default();
    let now_usec = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_micros());
    let bench = crate::sys::human_bytes;
    let overhead = breakdown.slots.saturating_add(breakdown.wheel);
    let dataset = breakdown.entries;
    let dataset_perc = if used == 0 {
        0.0
    } else {
        dataset as f64 * 100.0 / used as f64
    };
    let (input_kbps, output_kbps) = db.net_kbps();
    let lru_clock = (db.now_ms() / 1000) & 0x00FF_FFFF;
    let peak_perc = if peak == 0 {
        100.0
    } else {
        used as f64 * 100.0 / peak as f64
    };
    let frag = if used == 0 {
        0.0
    } else {
        rss as f64 / used as f64
    };

    let server = format!(
        "redis_version:7.2.0\r\nchilux_version:{}\r\nredis_git_sha1:00000000\r\n\
         redis_git_dirty:0\r\nredis_build_id:0\r\nredis_mode:standalone\r\n\
         os:{} {}\r\narch_bits:{}\r\nmultiplexing_api:{}\r\n\
         atomicvar_api:atomic-builtin\r\nprocess_id:{}\r\nprocess_supervised:no\r\n\
         run_id:{}\r\ntcp_port:{}\r\nserver_time_usec:{}\r\nuptime_in_seconds:{}\r\n\
         uptime_in_days:{}\r\nhz:10\r\nconfigured_hz:10\r\nlru_clock:{}\r\n\
         executable:{}\r\nconfig_file:{}\r\nio_threads_active:{}\r\n",
        env!("CARGO_PKG_VERSION"),
        std::env::consts::OS,
        std::env::consts::ARCH,
        usize::BITS,
        db.backend_name(),
        std::process::id(),
        db.run_id(),
        db.port(),
        now_usec,
        uptime,
        uptime / 86_400,
        lru_clock,
        executable,
        db.config_file()
            .map(|path| path.display().to_string())
            .unwrap_or_default(),
        u8::from(db.threads() > 1),
    );

    let clients = format!(
        "connected_clients:{}\r\ncluster_connections:0\r\nmaxclients:{}\r\n\
         client_recent_max_input_buffer:0\r\nclient_recent_max_output_buffer:0\r\n\
         blocked_clients:{}\r\ntracking_clients:0\r\nclients_in_timeout_table:0\r\n",
        stats.connected_clients,
        db.maxclients(),
        db.waits().len(),
    );

    let memory = format!(
        "used_memory:{}\r\nused_memory_human:{}\r\nused_memory_rss:{}\r\n\
         used_memory_rss_human:{}\r\nused_memory_peak:{}\r\nused_memory_peak_human:{}\r\n\
         used_memory_peak_perc:{:.2}%\r\nused_memory_overhead:{}\r\n\
         used_memory_startup:0\r\nused_memory_dataset:{}\r\nused_memory_dataset_perc:{:.2}%\r\n\
         total_system_memory:{}\r\ntotal_system_memory_human:{}\r\n\
         maxmemory:{}\r\nmaxmemory_human:{}\r\nmaxmemory_policy:{}\r\n\
         mem_fragmentation_ratio:{:.2}\r\nmem_not_counted_for_evict:0\r\n\
         mem_replication_backlog:0\r\nmem_clients_slaves:0\r\nmem_clients_normal:0\r\n\
         mem_aof_buffer:0\r\nmem_allocator:{}\r\nactive_defrag_running:0\r\n\
         lazyfree_pending_objects:0\r\nlazyfreed_objects:0\r\n",
        used,
        bench(used),
        rss,
        bench(rss),
        peak,
        bench(peak),
        peak_perc,
        overhead,
        dataset,
        dataset_perc,
        total_mem,
        bench(total_mem),
        limit,
        bench(limit),
        db.policy(),
        frag,
        crate::metrics::allocator_name(),
    );

    let persistence = if let Some(p) = db.persistence() {
        let status = &p.status;
        let ok = |v: bool| if v { "ok" } else { "err" };
        format!(
            "loading:0\r\nasync_loading:0\r\nrdb_changes_since_last_save:0\r\n\
             rdb_bgsave_in_progress:{}\r\nrdb_last_save_time:{}\r\n\
             rdb_last_bgsave_status:{}\r\nrdb_last_bgsave_time_sec:{}\r\n\
             rdb_current_bgsave_time_sec:-1\r\nrdb_saves:{}\r\n\
             aof_enabled:{}\r\naof_rewrite_in_progress:{}\r\naof_rewrite_scheduled:0\r\n\
             aof_last_rewrite_time_sec:{}\r\naof_current_rewrite_time_sec:-1\r\n\
             aof_last_bgrewrite_status:{}\r\naof_last_write_status:{}\r\n\
             aof_rewrites:{}\r\naof_fsync_policy:{}\r\naof_current_size:{}\r\n\
             aof_base_size:{}\r\naof_total_fsyncs:{}\r\naof_write_errors:{}\r\n\
             auto_aof_rewrite_percentage:{}\r\nauto_aof_rewrite_min_size:{}\r\n",
            u8::from(status.bgsave_in_progress.load(Ordering::Relaxed)),
            status.last_save_unix.load(Ordering::Relaxed),
            ok(status.last_save_ok.load(Ordering::Relaxed)),
            status.last_save_ms.load(Ordering::Relaxed) / 1000,
            status.saves.load(Ordering::Relaxed),
            u8::from(status.aof_enabled.load(Ordering::Relaxed)),
            u8::from(status.aof_rewrite_in_progress.load(Ordering::Relaxed)),
            status.last_aof_rewrite_ms.load(Ordering::Relaxed) / 1000,
            ok(status.aof_rewrite_ok.load(Ordering::Relaxed)),
            ok(status.aof_ok.load(Ordering::Relaxed)),
            status.aof_rewrites.load(Ordering::Relaxed),
            crate::persist::FsyncPolicy::from_u8(status.aof_policy.load(Ordering::Relaxed)),
            p.aof_current_size(),
            status.aof_base_size.load(Ordering::Relaxed),
            status.aof_fsyncs.load(Ordering::Relaxed),
            status.aof_write_errors.load(Ordering::Relaxed),
            p.auto_rewrite_percentage.load(Ordering::Relaxed),
            p.auto_rewrite_min_size.load(Ordering::Relaxed),
        )
    } else {
        "loading:0\r\nasync_loading:0\r\nrdb_changes_since_last_save:0\r\n\
         rdb_bgsave_in_progress:0\r\nrdb_last_save_time:0\r\nrdb_last_bgsave_status:ok\r\n\
         rdb_last_bgsave_time_sec:-1\r\nrdb_current_bgsave_time_sec:-1\r\nrdb_saves:0\r\n\
         aof_enabled:0\r\naof_rewrite_in_progress:0\r\naof_rewrite_scheduled:0\r\n\
         aof_last_rewrite_time_sec:-1\r\naof_current_rewrite_time_sec:-1\r\n\
         aof_last_bgrewrite_status:ok\r\naof_last_write_status:ok\r\naof_rewrites:0\r\n\
         aof_fsync_policy:everysec\r\naof_current_size:0\r\naof_base_size:0\r\n\
         aof_total_fsyncs:0\r\naof_write_errors:0\r\n\
         auto_aof_rewrite_percentage:100\r\nauto_aof_rewrite_min_size:67108864\r\n"
            .to_owned()
    };

    let (sync_full, sync_partial_ok, sync_partial_err) = db
        .replication()
        .map(|repl| {
            (
                repl.stats.sync_full.load(Ordering::Relaxed),
                repl.stats.sync_partial_ok.load(Ordering::Relaxed),
                repl.stats.sync_partial_err.load(Ordering::Relaxed),
            )
        })
        .unwrap_or((0, 0, 0));
    let stats_body = format!(
        "total_connections_received:{}\r\ntotal_commands_processed:{}\r\n\
         instantaneous_ops_per_sec:{}\r\ntotal_net_input_bytes:{}\r\ntotal_net_output_bytes:{}\r\n\
         instantaneous_input_kbps:{:.2}\r\ninstantaneous_output_kbps:{:.2}\r\n\
         rejected_connections:{}\r\nsync_full:{sync_full}\r\nsync_partial_ok:{sync_partial_ok}\r\n\
         sync_partial_err:{sync_partial_err}\r\n\
         expired_keys:{}\r\nexpired_stale_perc:0.00\r\nexpire_cycle_cpu_milliseconds:0\r\n\
         evicted_keys:{}\r\nevicted_clients:0\r\nkeyspace_hits:{}\r\nkeyspace_misses:{}\r\n\
         pubsub_channels:0\r\npubsub_patterns:0\r\nlatest_fork_usec:0\r\ntotal_forks:0\r\n\
         total_error_replies:{}\r\ntotal_reads_processed:{}\r\ntotal_writes_processed:{}\r\n\
         io_threaded_reads_processed:0\r\nio_threaded_writes_processed:0\r\n",
        stats.total_connections,
        stats.total_commands,
        db.ops_per_sec(),
        stats.net_input_bytes,
        stats.net_output_bytes,
        input_kbps,
        output_kbps,
        stats.rejected_connections,
        stats.expired_keys,
        stats.evicted_keys,
        stats.keyspace_hits,
        stats.keyspace_misses,
        db.error_replies(),
        stats.reads_processed,
        stats.writes_processed,
    );

    let replication = if let Some(repl) = db.replication() {
        let backlog_size = repl.backlog_size();
        let backlog_active = if repl.backlog_len() > 0 { 1 } else { 0 };
        let sync_in_progress =
            u8::from(repl.link_state() == crate::replication::LinkState::FullSync);
        let last_error = repl.last_error();
        let error_line = if last_error.is_empty() {
            String::new()
        } else {
            format!("last_error:{last_error}\r\n")
        };
        let wall_now = crate::persist::wall_now_ms_u64();
        if let Some((host, port)) = repl.master() {
            // A replica knows the master's stream only as far as it has applied
            // it, so the applied offset is the master's offset from this point
            // of view.
            let applied = repl.slave_offset();
            format!(
                "role:slave\r\nmaster_host:{host}\r\nmaster_port:{port}\r\n\
                 master_link_status:{}\r\nmaster_last_io_seconds_ago:{}\r\n\
                 master_sync_in_progress:{sync_in_progress}\r\n\
                 master_link_down_since_seconds:{}\r\nslave_read_only:{}\r\n\
                 slave_repl_offset:{applied}\r\nmaster_repl_offset:{applied}\r\n\
                 connected_slaves:0\r\n\
                 master_replid:{}\r\n\
{error_line}\
                 master_link_state:{}\r\n\
                 reconnect_attempts_total:{}\r\n\
                 sync_full_total:{}\r\nsync_partial_total:{}\r\n",
                if repl.link_up() { "up" } else { "down" },
                repl.last_io_seconds_ago(),
                repl.link_down_since_seconds(),
                u8::from(db.replica_read_only()),
                repl.master_replid(),
                repl.link_state().as_str(),
                repl.stats.reconnects.load(Ordering::Relaxed),
                repl.stats.sync_full.load(Ordering::Relaxed),
                repl.stats.sync_partial_ok.load(Ordering::Relaxed),
            )
        } else {
            let replicas = repl.replica_info();
            let mut replica_lines = String::new();
            for (index, replica) in replicas.iter().enumerate() {
                let lag = repl.offset().saturating_sub(replica.ack_offset);
                // The time lag is the age of the last acknowledgement; a replica
                // that never acknowledged has not reported yet.
                let lag_seconds = if replica.last_ack_ms == 0 {
                    0
                } else {
                    wall_now.saturating_sub(replica.last_ack_ms) / 1000
                };
                replica_lines.push_str(&format!(
                    "slave{}:ip={},port={},state={},offset={},lag={},lag_seconds={},last_ack_ms={}\r\n",
                    index,
                    replica.addr,
                    replica.port,
                    replica.state.as_str(),
                    replica.ack_offset,
                    lag,
                    lag_seconds,
                    replica.last_ack_ms,
                ));
            }
            format!(
                "role:master\r\nconnected_slaves:{}\r\nmaster_failover_state:no-failover\r\n\
                 master_replid:{}\r\nmaster_replid2:0000000000000000000000000000000000000000\r\n\
                 master_repl_offset:{}\r\nsecond_repl_offset:-1\r\nrepl_backlog_active:{backlog_active}\r\n\
                 repl_backlog_size:{backlog_size}\r\nrepl_backlog_first_byte_offset:{}\r\n\
                 repl_backlog_histlen:{}\r\n\
{error_line}\
                 sync_full:{}\r\nsync_partial_ok:{}\r\nsync_partial_err:{}\r\n\
                 replication_apply_errors:{}\r\nreconnect_attempts:{}\r\n\
                 min_replicas_to_write:{}\r\nmin_replicas_max_lag:{}\r\n\
{replica_lines}",
                repl.connected_replicas(),
                repl.replid(),
                repl.offset(),
                repl.backlog_start(),
                repl.backlog_len(),
                repl.stats.sync_full.load(Ordering::Relaxed),
                repl.stats.sync_partial_ok.load(Ordering::Relaxed),
                repl.stats.sync_partial_err.load(Ordering::Relaxed),
                repl.stats.apply_errors.load(Ordering::Relaxed),
                repl.stats.reconnects.load(Ordering::Relaxed),
                db.min_replicas_to_write(),
                db.min_replicas_max_lag(),
            )
        }
    } else {
        "role:master\r\nconnected_slaves:0\r\nmaster_failover_state:no-failover\r\n\
         master_replid:0000000000000000000000000000000000000000\r\n\
         master_replid2:0000000000000000000000000000000000000000\r\n\
         master_repl_offset:0\r\nsecond_repl_offset:-1\r\nrepl_backlog_active:0\r\n\
         repl_backlog_size:0\r\nrepl_backlog_first_byte_offset:0\r\n\
         repl_backlog_histlen:0\r\n\
         min_replicas_to_write:0\r\nmin_replicas_max_lag:10\r\n"
            .to_owned()
    };

    let cpu = format!(
        "used_cpu_sys:{sys_cpu:.6}\r\nused_cpu_user:{user_cpu:.6}\r\n\
         used_cpu_sys_children:0.000000\r\nused_cpu_user_children:0.000000\r\n"
    );

    let keyspace = if keys == 0 {
        String::new()
    } else {
        format!("db0:keys={keys},expires={expires},avg_ttl=0\r\n")
    };

    vec![
        ("Server", server),
        ("Clients", clients),
        ("Memory", memory),
        ("Persistence", persistence.to_owned()),
        ("Stats", stats_body),
        ("Replication", replication.to_owned()),
        ("CPU", cpu),
        ("Cluster", "cluster_enabled:0\r\n".to_owned()),
        ("Keyspace", keyspace),
    ]
}
