# Observability

chilux exposes runtime state through three interfaces: `INFO`, the slow log, and a
Prometheus endpoint.

## INFO

`INFO` returns a bulk string in Redis format. With no arguments all sections are returned;
passing section names (or `all`, `default`, `everything`) selects sections.

| Section | Highlights |
|---|---|
| `Server` | `redis_version:7.2.0` (compatibility identifier), `chilux_version`, `redis_mode`, `os`, `arch_bits`, `multiplexing_api` (event-loop backend), `process_id`, `run_id`, `tcp_port`, `uptime_in_seconds`, `io_threads_active` |
| `Clients` | `connected_clients`, `maxclients`, `blocked_clients` (the clients that wait for a deferred reply) |
| `Memory` | `used_memory`, `used_memory_rss`, `used_memory_peak`, `used_memory_peak_perc`, `used_memory_overhead` (slot and timing-wheel storage), `used_memory_dataset` (live entries), `total_system_memory`, `maxmemory`, `maxmemory_policy`, `mem_fragmentation_ratio`, `mem_allocator`. `used_memory_rss` is the current RSS on both Linux and macOS. |
| `Persistence` | `aof_enabled`, `aof_fsync_policy`, `aof_current_size`, `aof_base_size`, `aof_total_fsyncs`, `aof_last_write_status`, `aof_write_errors`, `aof_rewrite_in_progress`, `aof_rewrites`, `aof_last_rewrite_time_sec`, `aof_last_bgrewrite_status`, `auto_aof_rewrite_percentage`, `auto_aof_rewrite_min_size`, `rdb_last_save_time`, `rdb_last_bgsave_status`, `rdb_saves`, `rdb_bgsave_in_progress` |
| `Stats` | `total_connections_received`, `total_commands_processed`, `instantaneous_ops_per_sec`, `instantaneous_input_kbps`, `instantaneous_output_kbps`, `total_net_input_bytes`, `total_net_output_bytes`, `rejected_connections`, `expired_keys`, `evicted_keys`, `keyspace_hits`, `keyspace_misses`, `total_error_replies`, `total_reads_processed`, `total_writes_processed` |
| `Replication` | On a master: `role`, `connected_slaves`, `master_replid`, `master_repl_offset`, `repl_backlog_active`, `repl_backlog_size`, `repl_backlog_first_byte_offset`, `repl_backlog_histlen`, `sync_full`, `sync_partial_ok`, `sync_partial_err`, `replication_apply_errors`, `reconnect_attempts`, `last_error`, `min_replicas_to_write`, `min_replicas_max_lag`, and one `slaveN:ip=...,port=...,state=...,offset=...,lag=...,lag_seconds=...,last_ack_ms=...` line per attached replica. On a replica: `role`, `master_host`, `master_port`, `master_link_status`, `master_link_state`, `master_last_io_seconds_ago`, `master_link_down_since_seconds`, `master_sync_in_progress`, `slave_read_only`, `slave_repl_offset`, `master_repl_offset`, `master_replid` (the master's id), `last_error`, `reconnect_attempts_total`, `sync_full_total`, `sync_partial_total` |
| `CPU` | `used_cpu_sys`, `used_cpu_user` in seconds |
| `Cluster` | `cluster_enabled:0` |
| `Keyspace` | `db0:keys=<n>,expires=<n>,avg_ttl=0` (omitted when the database is empty) |

`CLIENT INFO` reports the connection's real descriptor, read-buffer length and capacity
(`qbuf`, `qbuf-free`, `rbs`), pending output length and capacity (`obl`, `omem`), `tot-mem`,
and the connection's `age`/`idle` seconds. `CLIENT LIST` returns one line per open
connection in the same field format; `CLIENT KILL` closes connections by identifier,
address, type or age. `COMMAND COUNT` reports the number of implemented commands.

`redis_version` is reported as a compatibility identifier so that tools such as
`redis_exporter` and client libraries that gate features on version parsing accept chilux.
The actual chilux version is available as `chilux_version` and in `--version`.

## Replication lag

The lag of a replica is reported in two units, and both are needed to tell a slow
replica from a broken one:

- **Byte lag** — `master_repl_offset - ack_offset`: the distance between the end of the
  master's stream and the offset the replica acknowledged. It grows while the master
  writes faster than the replica applies.
- **Time lag** — `now - last_ack_ms`: the age of the last acknowledgement. A replica
  that stops acknowledging keeps a byte lag that no longer moves, so the time lag is
  what detects it.

A replica that has attached but not acknowledged yet reports the time since it
attached; the acknowledgement age starts when the replica joins, and every
acknowledgement resets it.

The `slaveN:` line of `INFO replication` carries both (`lag` in bytes, `lag_seconds` in
seconds) plus the raw `last_ack_ms` timestamp. The Prometheus endpoint exposes the same
figures per replica, labelled with the replica's address.

The write gate uses the time lag: `min-replicas-to-write N` rejects writes with
`-NOREPLICAS Not enough good replicas to write.` while fewer than `N` replicas are
online and acknowledged within `min-replicas-max-lag` seconds.

## Slow log

Commands whose execution time is at least `slowlog-log-slower-than` microseconds are
recorded with:

- a monotonically increasing entry id,
- the Unix timestamp of execution,
- the duration in microseconds,
- the command name and arguments,
- the client address and name.

Configuration:

| Setting | CLI flag | Default |
|---|---|---|
| Threshold (µs) | `--slowlog-log-slower-than` | `10000` |
| Maximum entries | `--slowlog-max-len` | `128` |

Both settings can be changed at runtime with `CONFIG SET slowlog-log-slower-than <us>`
(a negative value disables the slow log) and `CONFIG SET slowlog-max-len <n>`.

Commands:

```
SLOWLOG GET [count]   # newest entries first; count 0 returns an empty array, negative returns all
SLOWLOG LEN           # current number of entries
SLOWLOG RESET         # clear the log
```

The timing hook is only active when the threshold is non-negative. When timing is enabled
it reads the clock once before a batch and once after each command, so each interval is
that command's execution time (plus nanoseconds of loop overhead) and the clock is read
N+1 times per batch of N commands instead of twice per command.

## Prometheus endpoint

Start the endpoint with `--metrics-port <port>` (and optionally `--metrics-bind <addr>`):

```bash
chilux --port 6379 --metrics-port 9100
curl -s http://127.0.0.1:9100/metrics
```

A path that starts with `/metrics` returns the metrics body (`200 OK`,
`text/plain; version=0.0.4; charset=utf-8`); `GET /` returns `200 OK` with a short hint
instead, and any other path returns `404`. A request with a method other than `GET` or
`HEAD` returns `405`, and a malformed request line returns `400`. `HEAD` is supported,
HTTP/1.1 connections default to keep-alive, and each scraper is served on its own worker
thread (up to 16 concurrently; beyond that the endpoint answers `503`). A slow scraper
therefore cannot delay the others.

### Exposed metrics

| Metric | Type | Description |
|---|---|---|
| `chilux_up` | gauge | Always `1` while the process is running |
| `chilux_build_info{version,allocator}` | gauge | Build information |
| `chilux_uptime_seconds` | gauge | Process uptime |
| `chilux_connected_clients` | gauge | Open client connections |
| `chilux_blocked_clients` | gauge | Clients that wait for a deferred reply (`WAIT`) |
| `chilux_total_connections_received_total` | counter | Accepted connections |
| `chilux_total_commands_processed_total` | counter | Commands executed |
| `chilux_instantaneous_ops_per_sec` | gauge | Recent command rate |
| `chilux_keyspace_hits_total` | counter | Key lookups that hit |
| `chilux_keyspace_misses_total` | counter | Key lookups that missed |
| `chilux_expired_keys_total` | counter | Keys removed by expiry |
| `chilux_evicted_keys_total` | counter | Keys removed by eviction |
| `chilux_net_input_bytes_total` | counter | Bytes read from clients |
| `chilux_net_output_bytes_total` | counter | Bytes written to clients |
| `chilux_reads_processed_total` | counter | Read command events |
| `chilux_writes_processed_total` | counter | Write command events |
| `chilux_db_keys` | gauge | Live keys |
| `chilux_db_keys_expiring` | gauge | Keys with an expiry |
| `chilux_used_memory_bytes` | gauge | Accounted memory |
| `chilux_used_memory_rss_bytes` | gauge | Resident set size |
| `chilux_used_memory_peak_bytes` | gauge | Peak accounted memory |
| `chilux_maxmemory_bytes` | gauge | Configured limit (`0` = unlimited) |
| `chilux_mem_fragmentation_ratio` | gauge | RSS / accounted memory |
| `chilux_mem_allocator_info{allocator}` | gauge | Active allocator |
| `chilux_maxmemory_policy_info{policy}` | gauge | Configured eviction policy |
| `chilux_process_cpu_seconds_total{mode}` | counter | User and system CPU time |
| `chilux_slowlog_length` | gauge | Slow-log entries |
| `chilux_replication_connected_replicas` | gauge | Replicas attached to this master |
| `chilux_replication_link_up` | gauge | Whether the link to the master is up |
| `chilux_replication_link_state{state}` | gauge | State of the link to the master (`none`, `connecting`, `connecting_sync`, `full_sync`, `online`, `error`); exactly one series is `1` |
| `chilux_replication_master_offset_bytes` | gauge | Byte offset of the replication stream |
| `chilux_replication_slave_offset_bytes` | gauge | Byte offset applied from the master |
| `chilux_replication_max_lag_bytes` | gauge | Largest byte distance between the master and a replica |
| `chilux_replication_max_lag_seconds` | gauge | Age of the oldest acknowledgement among the attached replicas |
| `chilux_replication_last_ack_seconds` | gauge | Seconds since the last replica acknowledgement |
| `chilux_replication_replica_lag_bytes{addr}` | gauge | Byte distance between the master and one replica |
| `chilux_replication_replica_lag_seconds{addr}` | gauge | Age of the last acknowledgement of one replica |
| `chilux_replication_replica_ack_offset_bytes{addr}` | gauge | Offset one replica acknowledged |
| `chilux_replication_good_replicas` | gauge | Replicas that acknowledged recently enough to count as good |
| `chilux_replication_min_replicas_to_write` | gauge | Good replicas a master needs before it accepts a write |
| `chilux_replication_min_replicas_max_lag_seconds` | gauge | Age of the last acknowledgement that still counts as good |
| `chilux_replication_sync_full_total` | counter | Full synchronisations started |
| `chilux_replication_sync_partial_ok_total` | counter | Partial synchronisations that succeeded |
| `chilux_replication_sync_partial_err_total` | counter | Partial synchronisations that could not be served |
| `chilux_replication_apply_errors_total` | counter | Streamed commands that could not be applied |
| `chilux_replication_reconnects_total` | counter | Connection attempts towards the master |
| `chilux_persistence_aof_enabled` | gauge | Whether the append-only journal is enabled |
| `chilux_persistence_aof_current_size_bytes` | gauge | Bytes written to the append-only journal |
| `chilux_persistence_aof_last_write_ok` | gauge | Whether the last journal write succeeded |
| `chilux_persistence_last_save_timestamp_seconds` | gauge | Unix time of the last successful snapshot |
| `chilux_persistence_last_save_duration_seconds` | gauge | Duration of the last snapshot |
| `chilux_persistence_aof_write_errors_total` | counter | Journal writes that failed |

### Scraping from redis_exporter

`redis_exporter` normally connects to a Redis instance over RESP and parses `INFO`, so it
can scrape chilux directly without the Prometheus endpoint:

```bash
redis_exporter --redis.addr=redis://127.0.0.1:6379
```

The fields emitted by `redis_exporter` for chilux come from the `INFO` sections listed
above. Fields that chilux reports as static zero values (replication, persistence, Pub/Sub)
will appear as zero in the exporter's output.

The native `/metrics` endpoint is exposed by chilux itself and is intended for deployments
that do not want to run a separate exporter.
