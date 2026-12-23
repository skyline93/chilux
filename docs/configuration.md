# Configuration

chilux is configured through command-line flags. Both `--flag value` and `--flag=value`
forms are accepted. Run `chilux --help` to print the flags for the installed version.

## Flags

### Network

| Flag | Default | Description |
|---|---|---|
| `--bind ADDR` | `127.0.0.1` | Address the RESP listener binds to. Use `0.0.0.0` to accept remote connections. |
| `--port PORT` | `6379` | TCP port for the RESP listener. |
| `--threads N` | `0` | Number of data-plane worker threads. `0` selects the available parallelism (performance cores on macOS); `1` runs a single lock-free event loop on the main thread. |
| `--backend mio\|io_uring` | `io_uring` on Linux, `mio` elsewhere | Event-loop backend. On Linux, `io_uring` falls back to `epoll` at startup if the kernel rejects the io_uring setup. `mio` selects `epoll` on Linux and `kqueue` on macOS. |

### Memory

| Flag | Default | Description |
|---|---|---|
| `--maxmemory SIZE` | `0` (unlimited) | Memory limit. Accepts a byte count or a `k`, `m`, `g` suffix (powers of 1024), case-insensitive; `kb`/`mb`/`gb` are also accepted. |
| `--maxmemory-policy NAME` | `noeviction` | Behavior when the limit is reached. See [Eviction policies](#eviction-policies). |

### Persistence and replication

| Flag | Default | Description |
|---|---|---|
| `--dir PATH` | `.` | Directory for the snapshot and the journal. It must exist. |
| `--dbfilename NAME` | `dump.chlx` | Snapshot file name inside `--dir`. |
| `--appendonly yes\|no` | `no` | Enable the append-only journal. When the journal exists it is authoritative; otherwise an existing snapshot is loaded and written back out as a fresh journal. |
| `--appendfilename NAME` | `appendonly.aof` | Journal file name inside `--dir`. |
| `--appendfsync always\|everysec\|no` | `everysec` | `always` waits for an fsync before replying, `everysec` fsyncs once per second, `no` leaves flushing to the operating system. |
| `--replicaof HOST PORT` | none | Follow a master at startup. `--replicaof no one` starts as a master. `--replicaof=HOST:PORT` is also accepted. |

### Observability

| Flag | Default | Description |
|---|---|---|
| `--slowlog-log-slower-than US` | `10000` | Commands taking at least this many microseconds are recorded in the slow log. A negative value disables recording. |
| `--slowlog-max-len N` | `128` | Maximum number of slow-log entries retained. |
| `--metrics-bind ADDR` | `127.0.0.1` | Address the Prometheus endpoint binds to. |
| `--metrics-port PORT` | `0` | Prometheus endpoint port. `0` disables the endpoint. |

### Informational

| Flag | Description |
|---|---|
| `-h`, `--help` | Print the help text and exit. |
| `-V`, `--version` | Print the version and exit. |

## Eviction policies

| Policy | Keys considered | Selection |
|---|---|---|
| `noeviction` | — | Writes that would exceed `maxmemory` fail with `OOM`. |
| `allkeys-lru` | All keys | Sampled least-recently-used |
| `allkeys-random` | All keys | Random sample |
| `volatile-lru` | Keys with a TTL | Sampled least-recently-used |
| `volatile-random` | Keys with a TTL | Random sample |
| `volatile-ttl` | Keys with a TTL | Earliest expiry |

`maxmemory` and `maxmemory-policy` can also be changed at runtime with `CONFIG SET`.

## Runtime environment variables

These variables are intended for tuning and diagnostics. Defaults are suitable for
production.

| Variable | Description |
|---|---|
| `CHILUX_SEGMENTS=N` | Number of storage segments in shared mode. Defaults to eight per worker thread. |
| `CHILUX_POLL_US=US` | Forces a timed poll with the given timeout (microseconds) instead of the default polling behavior. Used to quantify poll wake-up cost. |
| `CHILUX_SPIN_ROUNDS=N` | Number of extra zero-timeout poll rounds after a batch of events before sleeping. Default `0`. |
| `CHILUX_KQ_STATS=1` | Prints kqueue wake-up counters at shutdown on macOS. |

`CHILUX_DIFF_TRACE=1` enables command tracing for the `chilux-diff` compatibility tool.
