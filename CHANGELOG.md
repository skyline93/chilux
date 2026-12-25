# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this
project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added

- Snapshots (`SAVE`, `BGSAVE`, `LASTSAVE`) in a versioned, CRC32C-checked shard format,
  written without `fork` and installed with an atomic rename.
- Append-only journal with `appendfsync always|everysec|no`, group commit, startup replay
  and truncation of a torn tail after a crash.
- Replication with full synchronisation, an incremental command stream, a retained backlog
  for partial resynchronisation, `REPLICAOF` and manual promotion.
- Persistence and replication fields in `INFO`, plus configuration flags for the data
  directory, snapshot, journal and master address.
- Crash-consistency and replication checks under `tests/persistence/`.

### Fixed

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
