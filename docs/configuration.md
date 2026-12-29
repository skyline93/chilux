# Configuration

chilux is configured through command-line flags. Both `--flag value` and `--flag=value`
forms are accepted. Run `chilux --help` to print the flags for the installed version.

A configuration file can hold the same settings; see
[Configuration file](#configuration-file).

## Flags

### Network

| Flag | Default | Description |
|---|---|---|
| `--bind ADDR` | `127.0.0.1` | Address the RESP listener binds to. Use `0.0.0.0` to accept remote connections. |
| `--port PORT` | `6379` | TCP port for the RESP listener. `0` disables the TCP listener, which is what a Unix-only deployment uses. |
| `--threads N` | `0` | Number of data-plane worker threads. `0` selects the available parallelism (performance cores on macOS); `1` runs a single lock-free event loop on the main thread. |
| `--backend mio\|io_uring` | `io_uring` on Linux, `mio` elsewhere | Event-loop backend. On Linux, `io_uring` falls back to `epoll` at startup if the kernel rejects the io_uring setup. `mio` selects `epoll` on Linux and `kqueue` on macOS. |

### Memory

| Flag | Default | Description |
|---|---|---|
| `--maxmemory SIZE` | `0` (unlimited) | Memory limit. Accepts a byte count or a `k`, `m`, `g` suffix (powers of 1024), case-insensitive; `kb`/`mb`/`gb` are also accepted. |
| `--maxmemory-policy NAME` | `noeviction` | Behavior when the limit is reached. See [Eviction policies](#eviction-policies). |

`--maxmemory` is a **global** budget shared by every storage segment. It counts
entry allocations (header + key + value) and the slot arrays and timing-wheel
storage, so the reported `used_memory` and the enforced limit agree. If a write
lands in a segment that has nothing to evict, victims are taken from other
segments. The minimum working set is therefore a little above the overhead of
one initial slot array and timing wheel (tens of KiB).

### Unix domain socket

| Flag | Default | Description |
|---|---|---|
| `--unixsocket PATH` | none | Also listen on a Unix domain socket. The socket can be used at the same time as the TCP listener. |
| `--unixsocketperm MODE` | `700` | Permission of the socket, written in octal. `0` applies the umask of the process (`0777 & ~umask`), the way Redis does it. |

The socket file is removed when the server shuts down. A socket file that is
still there belongs to another server and makes the start fail, unless the
connection is refused: then the file is stale and is replaced.

`--healthcheck` probes the socket when the server listens on it only.

### Connections

| Flag | Default | Description |
|---|---|---|
| `--maxclients N` | `10000` | Maximum simultaneous client connections. Connections above the limit are closed immediately and counted in `rejected_connections`. |
| `--timeout SECONDS` | `0` | Disconnect a client that performs no I/O for this many seconds. `0` disables the timeout. |
| `--client-output-buffer-limit SIZE` | `64mb` | Hard limit on a client's **pending** replies. Past the high-water mark (256 KiB) the server stops reading that connection; at the hard limit it flushes and closes it. Values below the high-water mark are clamped to it; `0` disables the hard limit. |
| `--proto-max-bulk-len SIZE` | `512mb` | Largest accepted bulk string (1mb to 512mb). The read buffer is sized to hold one such bulk, so a legal large `SET` is not rejected at the previous 16 MiB ceiling. |

### Authentication

| Flag | Default | Description |
|---|---|---|
| `--requirepass PASSWORD` | none | Require `AUTH default PASSWORD` from new connections. Visible in the process list; prefer `--requirepass-file` or `CHILUX_REQUIREPASS`. Without a password, `AUTH` returns the Redis "no password is set" error. `CONFIG SET requirepass` changes it at runtime and invalidates sessions authenticated with the old password; an empty value disables authentication. `CONFIG GET requirepass` reports `******` while a password is set (the value is never echoed). |
| `--requirepass-file PATH` | none | Read the password from a file (trailing newlines are ignored). Takes precedence over `CHILUX_REQUIREPASS` and `--requirepass`. |
| `--masterauth PASSWORD` | none | Password used to authenticate against the master before the replication handshake. Visible in the process list; prefer `--masterauth-file` or `CHILUX_MASTERAUTH`. `CONFIG GET masterauth` reports `******` while a password is set (the value is never echoed). |
| `--masterauth-file PATH` | none | Read the master password from a file (trailing newlines are ignored). Takes precedence over `CHILUX_MASTERAUTH` and `--masterauth`. |

The password source precedence is `--requirepass-file`, then the
`CHILUX_REQUIREPASS` environment variable, then `--requirepass`. The master password
follows the same order with `--masterauth-file`, `CHILUX_MASTERAUTH` and `--masterauth`.

### Persistence and replication

| Flag | Default | Description |
|---|---|---|
| `--dir PATH` | `.` | Directory for the snapshot and the journal. It must exist. |
| `--dbfilename NAME` | `dump.chlx` | Snapshot file name inside `--dir`. |
| `--appendonly yes\|no` | `no` | Enable the append-only journal. When the journal exists it is authoritative; otherwise an existing snapshot is loaded and written back out as a fresh journal. |
| `--appendfilename NAME` | `appendonly.aof` | Journal file name inside `--dir`. |
| `--appendfsync always\|everysec\|no` | `everysec` | `always` waits for an fsync before replying, `everysec` fsyncs once per second, `no` leaves flushing to the operating system. |
| `--replicaof HOST PORT` | none | Follow a master at startup. `--replicaof no one` starts as a master. `--replicaof=HOST:PORT` is also accepted. |
| `--replica-read-only yes\|no` | `yes` | Reject writes while this server follows a master: a mutating command answers `READONLY You can't write against a read only replica.`. The gate is lifted by the promotion. `CONFIG SET replica-read-only` changes it at runtime. |
| `--repl-backlog-size SIZE` | `16mb` | Bytes retained in the replication backlog. A replica that asks to resume from an offset that has already been dropped is given a full synchronisation instead. |
| `--repl-timeout SECONDS` | `60` | Seconds without traffic from the master after which the replication link is considered dead and re-established. |
| `--max-replicas N` | `64` | Maximum number of replicas that may attach. A further `PSYNC` is refused with `-ERR too many replicas`. |
| `--repl-max-fullsync N` | `4` | Maximum number of full synchronisations running at the same time. A further one is refused rather than started. |
| `--repl-pending-limit SIZE` | the backlog size | Bytes buffered for a replica that has not finished its initial synchronisation. A replica that exceeds the limit is disconnected so it starts a fresh synchronisation. |
| `--min-replicas-to-write N` | `0` | Number of good replicas a master needs before it accepts a write. `0` disables the gate; with the gate on, a write is refused with `-NOREPLICAS Not enough good replicas to write.` while fewer than `N` replicas are online and acknowledged recently. `CONFIG SET min-replicas-to-write` changes it at runtime. |
| `--min-replicas-max-lag SECONDS` | `10` | How long ago a replica may have acknowledged and still count as good. A replica that stops acknowledging drops out of the good set after this many seconds. |

### Observability

| Flag | Default | Description |
|---|---|---|
| `--slowlog-log-slower-than US` | `10000` | Commands taking at least this many microseconds are recorded in the slow log. A negative value disables recording. |
| `--slowlog-max-len N` | `128` | Maximum number of slow-log entries retained. |
| `--metrics-bind ADDR` | `127.0.0.1` | Address the Prometheus endpoint binds to. |
| `--metrics-port PORT` | `0` | Prometheus endpoint port. `0` disables the endpoint. |

### Configuration file

`--config PATH` reads the settings from a file. The file uses the Redis layout: one
`keyword value` directive per line, `#` comments and blank lines. The keyword is a flag
name without the leading dashes, so `port 6379` is the same as `--port 6379`. A value
may be quoted with double quotes, which keeps spaces and allows a backslash escape.

```
# chilux configuration
port 6379
maxmemory 256mb
appendonly yes
replicaof 127.0.0.1 6380
requirepass "a secret with spaces"
```

The precedence is the built-in defaults, then the configuration file, then the command
line: a flag given on the command line always wins over the file.

`CONFIG REWRITE` writes the effective configuration back to the same file. The write is
atomic (a temporary file in the same directory, flushed to disk, then renamed), the mode
of the file is kept, and the comments of the original file are not preserved. The
`INFO server` section reports the path in `config_file`.

A file that holds a password must not be readable by anyone else: the server refuses to
start when such a file is group- or world-readable. Use `chmod 600`, or keep the password
in a `--requirepass-file` or `--masterauth-file` instead.

An unknown directive, a bad value or a syntax error stops the server at startup; the
message names the file and the line.

### Informational

| Flag | Description |
|---|---|
| `--config PATH` | none | Read the settings from a configuration file. A flag given on the command line overrides the file. |
| `--healthcheck` | Connect to the local port, send `PING` and exit non-zero unless a RESP reply arrives. Used as the container health check; `CHILUX_HEALTHCHECK_PORT`/`CHILUX_HEALTHCHECK_BIND` override the probe target. |
| `--enable-debug-command` | Allow blocking `DEBUG` subcommands such as `DEBUG SLEEP`. Off by default; `DEBUG SLEEP 0` is always accepted. |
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

`maxmemory`, `maxmemory-policy`, `maxclients`, `timeout`, `requirepass`, `slowlog-log-slower-than`, `slowlog-max-len`, `replica-read-only`, `min-replicas-to-write`, `min-replicas-max-lag`, `auto-aof-rewrite-percentage` and `auto-aof-rewrite-min-size` can be changed at runtime with `CONFIG SET`. Parameters that would require reopening files or buffers (`bind`, `proto-max-bulk-len`, `client-output-buffer-limit`, persistence paths) return an explicit error instead of being accepted without effect.

## Runtime environment variables

These variables are intended for tuning and diagnostics. Defaults are suitable for
production.

| Variable | Description |
|---|---|
| `CHILUX_SEGMENTS=N` | Number of storage segments in shared mode. Defaults to eight per worker thread. |
| `CHILUX_POLL_US=US` | Forces a timed poll with the given timeout (microseconds) instead of the default polling behavior. Used to quantify poll wake-up cost. |
| `CHILUX_SPIN_ROUNDS=N` | Number of extra zero-timeout poll rounds after a batch of events before sleeping. Default `0`. |
| `CHILUX_KQ_STATS=1` | Prints kqueue wake-up counters at shutdown on macOS. |
| `CHILUX_NO_AFFINITY=1` | Do not pin worker threads on Linux. By default each worker is pinned to one CPU from the set allowed by the kernel (cgroup/`taskset` aware). |
| `CHILUX_REQUIREPASS=PASSWORD` | Authentication password when `--requirepass`/`--requirepass-file` are not given. |
| `CHILUX_MASTERAUTH=PASSWORD` | Password used to authenticate against the master when `--masterauth`/`--masterauth-file` are not given. |
| `CHILUX_HEALTHCHECK_PORT=PORT` / `CHILUX_HEALTHCHECK_BIND=ADDR` | Target of the `--healthcheck` probe. |

`CHILUX_DIFF_TRACE=1` enables command tracing for the `chilux-diff` compatibility tool.
