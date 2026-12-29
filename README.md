# chilux

English | [简体中文](README.zh-CN.md)

[![CI](https://github.com/skyline93/chilux/actions/workflows/ci.yml/badge.svg)](https://github.com/skyline93/chilux/actions/workflows/ci.yml)

chilux is a Redis-compatible in-memory key-value cache written in Rust, focused on
low tail latency, multi-core throughput and compact per-key memory usage.

## Project status

chilux covers the string data type, expiry, eviction, observability, packaging, staged
snapshots, an append-only journal with background rewrite, master-replica replication with
authentication and read-only replicas, confirmable writes with `WAIT` and a write gate, a
configuration file and a Unix domain socket. Transactions, Pub/Sub, Lua scripting, cluster
mode, non-string data types and automatic failover are not implemented yet.

## Requirements

- Linux (io_uring, with epoll fallback) or macOS (kqueue).
- Rust 1.85 or newer. `rust-toolchain.toml` pins the exact toolchain used by CI.

## Features

- **Redis protocol**: RESP2 and RESP3 wire formats, compatible with existing Redis clients.
- **Strings and expiry**: `GET`/`SET` with `EX`/`PX`/`NX`/`XX`/`GET`/`KEEPTTL`, counters,
  `MGET`/`MSET`, key management, `SCAN`, TTL and expiration, `maxmemory` eviction policies.
- **Shared-memory, multi-threaded design**: a single copy of the data lives in segmented,
  sharded tables; each connection is pinned to a worker thread with its own event loop.
- **Pluggable event loop backends**: selected with `--backend mio|io_uring`; `mio` uses
  `epoll` on Linux and `kqueue` on macOS.
- **Allocator selection**: mimalloc (default) or jemalloc at build time.
- **Observability**: Redis-style `INFO` sections, `SLOWLOG`, `CLIENT LIST`/`CLIENT KILL`,
  and a Prometheus `/metrics` endpoint.
- **Persistence**: shard-by-shard snapshots (`SAVE`, `BGSAVE`, format version 2) and an
  append-only journal with `appendfsync always|everysec|no`, crash recovery and
  `BGREWRITEAOF` with automatic rewrite thresholds.
- **Replication**: full and partial synchronisation, `REPLICAOF`, read-only replicas,
  master authentication with `masterauth`, `REPLCONF ACK` lag reporting, `WAIT` for
  confirmable writes, a `min-replicas-to-write` write gate, and manual promotion.
- **Configuration file and Unix socket**: `--config` / `CONFIG REWRITE` in the Redis
  layout, and `--unixsocket` for local-only deployments.
- **Static binary**: builds as a self-contained Linux binary with musl for containers and
  minimal hosts.

## Quick start

### Build from source

```bash
cargo build --release
./target/release/chilux --port 6379
```

Verify the server is running:

```bash
redis-cli -p 6379 PING
```

### Run with Docker

```bash
docker build -t chilux .
docker run --rm -p 6379:6379 -v chilux-data:/data chilux --dir /data --appendonly yes
```

### Benchmark

```bash
CHILUX_PORT=6379 bench/run.sh --target chilux --duration 5
```

See [docs/benchmarking.md](docs/benchmarking.md) for the full methodology and
reproducibility requirements.

## Configuration

chilux is configured through command-line flags. Both `--flag value` and `--flag=value` are
accepted. `--config PATH` reads the same settings from a file in the Redis layout
(`keyword value` per line); a flag given on the command line overrides the file.

| Flag | Default | Description |
|---|---|---|
| `--bind ADDR` | `127.0.0.1` | Listen address |
| `--port PORT` | `6379` | Listen port; `0` disables the TCP listener |
| `--unixsocket PATH` | none | Also listen on a Unix domain socket |
| `--unixsocketperm MODE` | `700` | Permission of the Unix socket, octal; `0` uses the umask |
| `--threads N` | available parallelism | Worker thread count; `1` uses a single lock-free loop |
| `--backend mio\|io_uring` | `io_uring` on Linux, `mio` elsewhere | Event-loop backend |
| `--maxmemory SIZE` | `0` (unlimited) | Global memory budget (entries, slot arrays and timing wheel), e.g. `256mb`, `2gb` |
| `--maxmemory-policy POLICY` | `noeviction` | Eviction policy |
| `--maxclients N` | `10000` | Maximum simultaneous clients |
| `--timeout SECONDS` | `0` (disabled) | Disconnect clients idle for this long |
| `--client-output-buffer-limit SIZE` | `64mb` | Hard per-client pending-output limit; `0` disables |
| `--proto-max-bulk-len SIZE` | `512mb` | Largest accepted bulk string (1mb–512mb) |
| `--requirepass PASSWORD` | none | Require `AUTH default PASSWORD` (prefer `--requirepass-file` or `CHILUX_REQUIREPASS`) |
| `--requirepass-file PATH` | none | Read the password from a file |
| `--masterauth PASSWORD` | none | Password used to authenticate against the master (prefer `--masterauth-file` or `CHILUX_MASTERAUTH`) |
| `--masterauth-file PATH` | none | Read the master password from a file |
| `--enable-debug-command` | off | Allow blocking `DEBUG` subcommands such as `DEBUG SLEEP` |
| `--slowlog-log-slower-than US` | `10000` | Slow-log threshold in microseconds; negative disables |
| `--slowlog-max-len N` | `128` | Maximum slow-log entries |
| `--metrics-bind ADDR` | `127.0.0.1` | Address for the Prometheus endpoint |
| `--metrics-port PORT` | `0` (disabled) | Port for the Prometheus endpoint |
| `--dir PATH` | `.` | Directory for snapshots and the journal |
| `--dbfilename NAME` | `dump.chlx` | Snapshot file name inside `--dir` |
| `--appendonly yes\|no` | `no` | Enable the append-only journal |
| `--appendfilename NAME` | `appendonly.aof` | Journal file name inside `--dir` |
| `--appendfsync POLICY` | `everysec` | `always`, `everysec` or `no` |
| `--replicaof HOST PORT` | none | Follow a master at startup |
| `--replica-read-only yes\|no` | `yes` | Reject writes while following a master |
| `--repl-backlog-size SIZE` | `16mb` | Bytes retained in the replication backlog |
| `--repl-timeout SECONDS` | `60` | Seconds without master traffic before the link is re-established |
| `--max-replicas N` | `64` | Maximum number of attached replicas |
| `--repl-max-fullsync N` | `4` | Maximum number of concurrent full synchronisations |
| `--repl-pending-limit SIZE` | the backlog size | Bytes buffered for a replica that is still synchronising |
| `--min-replicas-to-write N` | `0` (disabled) | Good replicas a master needs before it accepts a write |
| `--min-replicas-max-lag SECONDS` | `10` | Age of the last replica acknowledgement that still counts as good |
| `--config PATH` | none | Read the settings from a configuration file; command-line flags win |
| `--healthcheck` | off | Probe the local listener and exit; used as the container health check |

Run `chilux --help` for the complete list. See
[docs/configuration.md](docs/configuration.md) for details.

## Commands

chilux implements a focused subset of the Redis command set covering connection setup,
strings, counters, key management, TTL, scanning, server introspection, persistence and
replication. Transactions, Lua scripting, Pub/Sub, cluster mode and non-string data types
are not part of the current scope.

See [docs/commands.md](docs/commands.md) for the supported command reference.

## Python SDK

`sdk/python` holds a first-party Python client with no dependency beyond the standard
library. `AsyncClient` runs the commands and `Client` is the synchronous facade over the
same command layer, with a bounded connection pool, chunked pipelining and typed error
mapping. It needs Python 3.11 or newer and is installed from a checkout with
`pip install ./sdk/python`.

See [docs/python-sdk.md](docs/python-sdk.md) for details.

## Observability

- `INFO [section]` reports server, client, memory, stats, keyspace, command statistics and
  latency statistics.
- `SLOWLOG GET|LEN|RESET` exposes commands that exceeded the slow-log threshold.
- `--metrics-port` serves Prometheus metrics at `/metrics`, including field names used by
  `redis_exporter`.

See [docs/observability.md](docs/observability.md) for details.

## Documentation

- [Configuration](docs/configuration.md)
- [Command reference](docs/commands.md)
- [Python SDK](docs/python-sdk.md)
- [Observability](docs/observability.md)
- [Deployment](docs/deployment.md)
- [Benchmarking](docs/benchmarking.md)
- [Compatibility](docs/compatibility.md)
- [Benchmark environment](docs/bench-env.md)
- [Benchmark report](docs/bench-reports/v0.2.md)
- [Security policy](SECURITY.md)
- [Contributing](CONTRIBUTING.md)
- [Changelog](CHANGELOG.md)

## Development

```bash
cargo xtask ci        # fmt check, clippy with -D warnings, workspace tests
cargo xtask sdk       # build the server, then ruff, mypy and the Python SDK tests
```

CI runs the same entry point on Linux and macOS, plus the Python SDK checks, client smoke
tests in four languages, short fuzz runs and a container build. See
[.github/workflows/ci.yml](.github/workflows/ci.yml). Nightly runs add Miri,
AddressSanitizer/ThreadSanitizer, longer fuzzing, the mixed-load soak test,
`cargo audit`/`cargo deny` and the benchmark regression check; see
[.github/workflows/nightly.yml](.github/workflows/nightly.yml).

The workspace is organized as follows:

| Crate | Role |
|---|---|
| `chilux-proto` | RESP2/RESP3 incremental parser and reply encoder |
| `chilux-store` | Segmented sharded storage, entry layout, open-addressing table, eviction |
| `chilux-time` | Coarse clock and hierarchical timing wheel for expiration |
| `chilux-net` | Connection buffering and event-loop backends |
| `chilux-server` | The `chilux` server binary |
| `chilux-bench` | In-process micro-benchmark driver |
| `chilux-compat` | Differential test tool `chilux-diff` and `chilux-mget` benchmark |
| `xtask` | Format, lint, test and benchmark-check automation |

## License

Licensed under the [Apache License, Version 2.0](LICENSE).
