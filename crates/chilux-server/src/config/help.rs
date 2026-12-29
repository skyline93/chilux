//! The `--help` text.

/// Command-line help text.
pub fn help_text() -> String {
    format!(
        "\
chilux {} - a performance-first key-value cache

Usage: chilux [OPTIONS]

OPTIONS:
  --bind <ADDR>                   Listen address, default 127.0.0.1
  --port <PORT>                   Listen port, default 6379
  --threads <N>                   Data-plane threads; 0 = automatic (P-core count on macOS), 1 = single-threaded, default 0
  --backend <mio|io_uring>        io_uring by default on Linux (falls back automatically), mio elsewhere
  --maxmemory <SIZE>              Memory limit with k/m/g suffixes; 0 = unlimited, default 0
  --maxclients <N>                Maximum simultaneous clients, default 10000
  --timeout <SECONDS>             Disconnect idle clients after this many seconds; 0 = disabled
  --client-output-buffer-limit <SIZE>
                                  Hard limit on pending replies per client; 0 = unlimited
  --proto-max-bulk-len <SIZE>     Largest accepted bulk string (1mb..512mb), default 512mb
  --requirepass <PASSWORD>        Require AUTH from new connections
  --requirepass-file <PATH>       Read the password from a file (preferred over --requirepass)
  --masterauth <PASSWORD>         Password used to authenticate against the master
  --masterauth-file <PATH>        Read the master password from a file (preferred over --masterauth)
  --maxmemory-policy <NAME>       noeviction|allkeys-lru|allkeys-random|volatile-lru|volatile-ttl|volatile-random
  --slowlog-log-slower-than <US>  Log commands slower than this many microseconds; negative disables, default 10000
  --slowlog-max-len <N>           Maximum number of slow-log entries, default 128
  --metrics-bind <ADDR>           Prometheus endpoint address, default 127.0.0.1
  --metrics-port <PORT>           Prometheus endpoint port; 0 = disabled, default 0
  --dir <PATH>                    Directory for the snapshot and journal, default .
  --dbfilename <NAME>             Snapshot file name, default dump.chlx
  --appendonly <yes|no>           Enable the append-only journal, default no
  --appendfilename <NAME>         Journal file name, default appendonly.aof
  --appendfsync <POLICY>          always|everysec|no, default everysec
  --replicaof <HOST> <PORT>       Follow a master at startup
  --replica-read-only <yes|no>    Reject writes on a replica, default yes
  --repl-backlog-size <SIZE>      Replication backlog capacity, default 16mb
  --repl-timeout <SECONDS>        Drop a replica that has not acknowledged for this long, default 60
  --max-replicas <N>              Maximum number of attached replicas, default 64
  --repl-max-fullsync <N>         Maximum number of concurrent full synchronisations, default 4
  --repl-pending-limit <SIZE>     Bytes buffered for a replica that is still syncing, default the backlog size
  --min-replicas-to-write <N>      Good replicas a master needs before it accepts a write, default 0 (disabled)
  --min-replicas-max-lag <SECONDS> Age of the last replica acknowledgement that still counts as good, default 10
  --healthcheck                   Connect to the local port and send PING; used as a container health check
  --config <PATH>                 Read the configuration from a file; command-line flags win
  --unixsocket <PATH>             Also listen on a Unix domain socket
  --unixsocketperm <MODE>         Mode of the Unix socket, octal; 0 uses the umask, default 700
  --enable-debug-command          Allow blocking DEBUG subcommands such as DEBUG SLEEP
  -h, --help                      Print this help
  -V, --version                   Print the version
",
        env!("CARGO_PKG_VERSION")
    )
}
