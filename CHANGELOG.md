# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this
project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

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
