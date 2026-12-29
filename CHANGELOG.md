# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this
project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added

- A first-party Python SDK in `sdk/python`: a zero-dependency, asyncio-first client with a
  synchronous facade over the same command layer, a bounded connection pool, chunked
  pipelining, typed error mapping, the admin commands, `WAIT` and a scraper for the
  Prometheus endpoint. Every command of `docs/commands.md` has a method;
  `docs/python-sdk.md` documents the client and `cargo xtask sdk` runs its checks.

## [0.2.0] - 2026-12-29

### Added

- `WAIT numreplicas timeout`: wait until enough replicas have acknowledged the
  writes of the connection that runs it, and answer with the number of
  replicas that acknowledged. A timeout answers with the count that was
  reached rather than with an error, and a waiting client stops reading
  without holding up the other clients of its worker.
- Replication health visibility: the per-replica line of `INFO replication` reports the
  state, the acknowledged offset, the byte lag, the time lag and the age of the last
  acknowledgement, and the replica side reports the master's replication id, the offsets
  it applied, its reconnect and synchronisation counters and the last error.
- Replication metrics: the link state as a one-hot gauge, the byte and time lag and the
  acknowledged offset per replica, the number of good replicas and the configured write
  gate.
- A write gate: `--min-replicas-to-write` and `--min-replicas-max-lag` refuse a write
  with the Redis `NOREPLICAS` reply while too few replicas acknowledged recently. Both
  settings can be changed at runtime with `CONFIG SET`.
- The number of clients that wait for a deferred reply in `INFO clients`
  (`blocked_clients`) and in the Prometheus endpoint.

- Snapshots (`SAVE`, `BGSAVE`, `LASTSAVE`) in a versioned, CRC32C-checked shard format,
  written without `fork` and installed with an atomic rename.
- Append-only journal with `appendfsync always|everysec|no`, group commit, startup replay
  and truncation of a torn tail after a crash.
- Replication with full synchronisation, an incremental command stream, a retained backlog
  for partial resynchronisation, `REPLICAOF` and manual promotion.
- Persistence and replication fields in `INFO`, plus configuration flags for the data
  directory, snapshot, journal and master address.
- Crash-consistency and replication checks under `tests/persistence/`.
- Replication authentication: `--masterauth`, `--masterauth-file` and
  `CHILUX_MASTERAUTH`. The replica authenticates before the handshake, and the
  master's stream is applied through an internal path that keeps the command
  semantics but bypasses the client authentication gate.
- Read-only replicas: `--replica-read-only` (default yes) answers a mutating
  command with the Redis `READONLY` reply while the server follows a master.
  `CONFIG SET replica-read-only` changes it at runtime.
- Replication limits: `--repl-backlog-size` (16 MiB), `--repl-timeout`,
  `--max-replicas`, `--repl-max-fullsync` and `--repl-pending-limit` bound the
  resources one master spends on its replicas.
- Replication counters and link state in `INFO replication`: `sync_full`,
  `sync_partial_ok`, `sync_partial_err`, `replication_apply_errors`,
  `reconnect_attempts`, `master_link_state` and `master_last_error`.
- A persistence job in CI that runs the crash, replication, replication
  authentication and snapshot checks in a short mode.
- A configuration file (`--config`), read in the Redis layout and rewritten by
  `CONFIG REWRITE`.
- A Unix domain socket (`--unixsocket`, `--unixsocketperm`), usable on its own
  with `--port 0`.
- `CLIENT LIST` with the full Redis field set and `CLIENT KILL` by identifier,
  address, type or age, backed by one registry shared by every worker.
- `cargo xtask release-check`, run by pull-request CI and by the release
  workflow, which checks that the version and the changelog agree.
- `BGREWRITEAOF` rewrites the journal from the live data set, with the
  automatic thresholds `auto-aof-rewrite-percentage` and
  `auto-aof-rewrite-min-size`, and the rewrite state in `INFO persistence`.
- Snapshots are written in format version 2, with the replication id, epoch,
  stream offset and journal watermark in the header; version 1 files are still
  read.
- The slow log times commands with a calibrated cycle counter (TSC on x86_64,
  the virtual counter on aarch64, `Instant` fallback) and `GET` takes one
  segment read lock per command.
- A pinned upstream Redis TCL test subset runs in CI (`tests/tcl/run.sh`),
  documented in `docs/compatibility.md`.
- The v0.2 benchmark report (`docs/bench-reports/v0.2.md`) and the benchmark
  runner profile (`docs/bench-env.md`).

### Fixed

- A replica that resumed with `+CONTINUE` reported an empty master replication id.
- A partial resynchronisation queues its `+CONTINUE` header before any published
  byte: the header and the backlog range are queued under the lock that orders
  the stream, so a replica can no longer read a command before the header.
- A full synchronisation no longer wipes the replica's data set before the
  snapshot has been validated. The incoming sections are staged and only
  replace the live data set once every checksum has been verified, so a broken
  transfer leaves the old data set intact and the replica keeps serving reads
  while it synchronises.
- A promoted replica stops and joins its replication thread before the
  promotion returns, so no command from the old stream is applied afterwards,
  and it gets a fresh replication id.
- A command from the master's stream that cannot be applied now fails the link
  and forces a fresh synchronisation instead of advancing the offset past it.
- A write that could not be journalled returns `MISCONF Errors writing to the
  append only file: <reason>` instead of `OK`. Later writes stay rejected until
  the journal recovers; `INFO persistence` reports the failure and the error
  count.
- The replication backlog honours its configured size, and a replica that
  cannot keep up with it is disconnected instead of buffering without bound.
- `SET NX/XX`, `SETNX` and `KEEPTTL` are now atomic: the condition, TTL
  inheritance and insert happen under one segment write lock.
- `RENAME`/`RENAMENX` lock both segments in index order, so readers never observe
  both keys and a concurrent write to the source is not deleted.
- `maxmemory` is a single global budget instead of `limit / segments`; it counts
  slot arrays and timing-wheel storage, and cross-segment eviction makes room
  when the target segment is empty.
- The LRU clock is 32-bit seconds instead of an 8-bit counter that wrapped every
  256 seconds and degraded eviction toward random.
- `SCAN` uses a reverse-binary cursor, so keys present for the whole scan survive
  table growth.
- Added `maxclients`, idle `--timeout`, per-client output-buffer limits and
  high-water backpressure; connections remember their slots instead of leaking
  them.
- `--proto-max-bulk-len` sizes the read buffer, so legal values above 16 MiB no
  longer fail with "too big request".
- `CONFIG`/`INFO`/`CLIENT INFO` report effective values; unsupported `CONFIG SET`
  parameters return an error; `--requirepass`/`AUTH` are implemented.
- SIGINT/SIGTERM stop accepting, drain the inbox, flush in-flight replies and then
  close connections.
- The metrics endpoint serves scrapers concurrently and supports `HEAD` and
  keep-alive.
- Slowly varying rates and the memory peak are sampled without unsynchronized
  shared updates; macOS reports current RSS instead of peak RSS.
- TTL polling wakes at the next real deadline instead of every 50 ms per worker.
- Linux worker affinity reads the cgroup CPU set and no longer ignores failures.

- Timer-key memory is released on `EXPIRE`/`DEL`, slot-array
  allocation is reserved with the entry under one admission CAS, `MSET` applies
  the whole batch under one set of segment locks, SAVE/BGSAVE without a journal
  takes a consistent all-shard snapshot, `CONFIG SET` validates every pair before
  applying, `CONFIG GET requirepass` redacts the credential, the base image is
  pinned by digest, and the metrics endpoint bounds keep-alive connections and
  rejects bodies/methods that would desynchronise framing.
- `--requirepass-file` and `CHILUX_REQUIREPASS` are the preferred password sources;
  `--healthcheck` probes the listener and is used by the container health check.

- Authentication state is one locked snapshot (rotation
  cannot stamp an old password with a new generation), idle sweeps run on quiet
  servers, `SET XX` reclaims expired entries, `next_expire` uses a CAS, INCR
  validates before evicting, MSET reserves the whole batch before inserting,
  TTL metadata is part of admission, full-sync loading may exceed `maxmemory`,
  consistent snapshots stream one shard at a time, and the snapshot durability
  check follows whether an AOF is replayed. `DEBUG SLEEP` requires an explicit
  opt-in, protocol errors are counted, and the release workflow is serialized.
- `--enable-debug-command` gates blocking `DEBUG` subcommands.

### Changed

- Release images are built for `linux/amd64` and `linux/arm64`, gated on the CI
  check job, with checksums, keyless signatures, an SBOM and build provenance.
- The Docker build caches dependencies with cargo-chef, runs as non-root, and adds
  OCI labels and a health check.
- The nightly workflow adds Miri, sanitizers, longer fuzzing, the soak test,
  `cargo audit`, `cargo deny` and the benchmark check.

## [0.1.0] - 2026-12-22

Initial release.

### Added

- RESP2/RESP3 protocol parser and reply encoder.
- Single-threaded and shared-store multi-threaded server modes with per-thread event
  loops.
- Event-loop backends: `io_uring` and `epoll` on Linux, `kqueue` on macOS.
- String commands, counters, key management, TTL and expiration, `SCAN`, `DBSIZE`,
  `FLUSHDB`/`FLUSHALL`.
- Eviction policies with `maxmemory` enforced at runtime through `CONFIG SET`.
- Selectable allocator at build time: mimalloc (default) and jemalloc.
- Observability: `INFO` sections, `SLOWLOG` commands and configuration, Prometheus
  `/metrics` endpoint with `redis_exporter`-compatible fields.
- Benchmark harness (`bench/`) with a TSV scenario matrix, baseline comparison and
  reporting.
- Differential test tool `chilux-diff` and `chilux-mget` micro-benchmark.
- Packaging: statically linked Linux binary target, multi-stage `Dockerfile`, and a
  systemd unit file.
- Formal documentation covering configuration, commands, observability, deployment and
  benchmarking.
- Fuzzing targets and soak-test harness.
