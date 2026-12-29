use core::fmt;

use chilux_net::Backend;
use chilux_store::EvictionPolicy;

use crate::persist::FsyncPolicy;

/// Server configuration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Config {
    /// Listen address.
    pub bind: String,
    /// Listen port; the default matches Redis.
    pub port: u16,
    /// Data-plane thread count; `0` resolves to the available parallelism.
    pub threads: usize,
    /// Event-loop backend.
    pub backend: Backend,
    /// Memory limit in bytes; `0` means unlimited.
    pub maxmemory: usize,
    /// Maximum number of simultaneously connected clients.
    pub maxclients: usize,
    /// Disconnect a client idle for this many seconds; `0` disables the timeout.
    pub timeout_secs: u64,
    /// Hard limit on a client's pending output; `0` disables the limit.
    pub client_output_buffer_limit: usize,
    /// Largest accepted bulk string; the read buffer is sized for it.
    pub proto_max_bulk_len: usize,
    /// Password required from new connections; empty disables authentication.
    pub requirepass: String,
    /// Read the password from this file instead of the command line.
    pub requirepass_file: Option<String>,
    /// Password used to authenticate against the master; empty disables it.
    pub masterauth: String,
    /// Read the master password from this file instead of the command line.
    pub masterauth_file: Option<String>,
    /// Eviction policy.
    pub maxmemory_policy: EvictionPolicy,
    /// Log commands slower than this many microseconds; a negative value disables the slow log.
    pub slowlog_threshold_us: i64,
    /// Maximum number of entries kept in the slow log.
    pub slowlog_max_len: usize,
    /// Address the Prometheus endpoint binds to.
    pub metrics_bind: String,
    /// Prometheus endpoint port; `0` disables the endpoint.
    pub metrics_port: u16,
    /// Directory holding the snapshot and the journal.
    pub dir: String,
    /// Snapshot file name.
    pub dbfilename: String,
    /// Enable the append-only journal.
    pub appendonly: bool,
    /// Journal file name.
    pub appendfilename: String,
    /// Journal fsync policy.
    pub appendfsync: FsyncPolicy,
    /// Follow this master at startup.
    pub replicaof: Option<(String, u16)>,
    /// Reject writes on a replica (`replica-read-only`).
    pub replica_read_only: bool,
    /// Replication backlog capacity in bytes.
    pub repl_backlog_size: usize,
    /// Seconds without traffic from a replica before the link is considered dead.
    pub repl_timeout_secs: u64,
    /// Maximum number of replicas that may attach.
    pub max_replicas: usize,
    /// Maximum number of full synchronisations running at the same time.
    pub repl_max_fullsync: usize,
    /// Maximum number of bytes buffered for a replica that has not finished syncing.
    pub repl_pending_limit: usize,
    /// Number of good replicas a master needs before it accepts a write; `0`
    /// disables the gate.
    pub min_replicas_to_write: usize,
    /// How long ago a replica may have acknowledged and still count as good.
    pub min_replicas_max_lag: u64,
    /// Print help and exit.
    pub show_help: bool,
    /// Print the version and exit.
    pub show_version: bool,
    /// Probe the local listener and exit (container health check).
    pub healthcheck: bool,
    /// Allow `DEBUG SLEEP` and other blocking diagnostics.
    pub enable_debug_command: bool,
    /// Path of the configuration file the settings were read from.
    pub config_file: Option<String>,
    /// Path of the Unix domain socket; empty disables it.
    pub unixsocket: String,
    /// Mode of the Unix domain socket; `0` uses the process umask.
    pub unixsocketperm: u32,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            bind: "127.0.0.1".to_owned(),
            port: 6379,
            threads: 0,
            backend: default_backend(),
            maxmemory: 0,
            maxclients: 10_000,
            timeout_secs: 0,
            client_output_buffer_limit: 64 * 1024 * 1024,
            proto_max_bulk_len: 512 * 1024 * 1024,
            requirepass: String::new(),
            requirepass_file: None,
            masterauth: String::new(),
            masterauth_file: None,
            maxmemory_policy: EvictionPolicy::NoEviction,
            slowlog_threshold_us: 10_000,
            slowlog_max_len: 128,
            metrics_bind: "127.0.0.1".to_owned(),
            metrics_port: 0,
            dir: ".".to_owned(),
            dbfilename: "dump.chlx".to_owned(),
            appendonly: false,
            appendfilename: "appendonly.aof".to_owned(),
            appendfsync: FsyncPolicy::EverySec,
            replicaof: None,
            replica_read_only: true,
            repl_backlog_size: 16 * 1024 * 1024,
            repl_timeout_secs: 60,
            max_replicas: 64,
            repl_max_fullsync: 4,
            repl_pending_limit: 0,
            min_replicas_to_write: 0,
            min_replicas_max_lag: 10,
            show_help: false,
            show_version: false,
            healthcheck: false,
            enable_debug_command: false,
            config_file: None,
            unixsocket: String::new(),
            unixsocketperm: 0o700,
        }
    }
}

/// Default event-loop backend: io_uring on Linux (falling back to epoll at startup when the
/// probe fails) and the platform readiness backend everywhere else.
fn default_backend() -> Backend {
    #[cfg(target_os = "linux")]
    {
        Backend::IoUring
    }
    #[cfg(not(target_os = "linux"))]
    {
        Backend::Mio
    }
}

mod flags;
mod help;
mod parse;

pub use flags::parse_size;
pub use help::help_text;

/// Command-line configuration error.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConfigError {
    /// Unknown flag.
    UnknownFlag(String),
    /// A flag that requires a value was given without one.
    MissingValue(String),
    /// Invalid flag value.
    InvalidValue {
        /// Flag name.
        flag: String,
        /// Value supplied by the user.
        value: String,
        /// Expected format.
        reason: &'static str,
    },
    /// A problem in the configuration file.
    File {
        /// Path of the file.
        path: String,
        /// Line the problem was found on; `0` for the file as a whole.
        line: usize,
        /// What is wrong.
        reason: String,
    },
}

impl fmt::Display for ConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnknownFlag(flag) => write!(f, "unknown flag `{flag}`"),
            Self::MissingValue(flag) => write!(f, "flag `{flag}` needs a value"),
            Self::InvalidValue {
                flag,
                value,
                reason,
            } => write!(f, "invalid value `{value}` for `{flag}`: {reason}"),
            Self::File { path, line, reason } => {
                if *line == 0 {
                    write!(f, "{path}: {reason}")
                } else {
                    write!(f, "{path}:{line}: {reason}")
                }
            }
        }
    }
}

impl core::error::Error for ConfigError {}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(args: &[&str]) -> Result<Config, ConfigError> {
        Config::parse(args.iter().map(|s| (*s).to_owned()))
    }

    #[test]
    fn defaults_match_redis() {
        let cfg = Config::default();
        assert_eq!(cfg.port, 6379);
        assert_eq!(cfg.bind, "127.0.0.1");
        assert_eq!(cfg.threads, 0);
        assert_eq!(cfg.slowlog_threshold_us, 10_000);
        assert_eq!(cfg.slowlog_max_len, 128);
        assert_eq!(cfg.metrics_port, 0);
        assert_eq!(cfg.maxclients, 10_000);
        assert_eq!(cfg.timeout_secs, 0);
        assert_eq!(cfg.proto_max_bulk_len, 512 * 1024 * 1024);
        assert!(!cfg.enable_debug_command);
        assert!(cfg.requirepass.is_empty());
        assert!(cfg.resolved_threads() >= 1);
    }

    #[test]
    fn parses_space_and_equals_forms() {
        let a = parse(&["--port", "6380", "--maxmemory", "2g"]).unwrap();
        let b = parse(&["--port=6380", "--maxmemory=2g"]).unwrap();
        assert_eq!(a, b);
        assert_eq!(a.port, 6380);
        assert_eq!(a.maxmemory, 2 * 1024 * 1024 * 1024);
    }

    #[test]
    fn parses_backend_and_policy() {
        let cfg = parse(&["--backend", "io_uring", "--maxmemory-policy", "allkeys-lru"]).unwrap();
        assert_eq!(cfg.backend, Backend::IoUring);
        assert_eq!(cfg.maxmemory_policy, EvictionPolicy::AllKeysLru);
    }

    #[test]
    fn parses_observability_flags() {
        let cfg = parse(&[
            "--slowlog-log-slower-than",
            "-1",
            "--slowlog-max-len",
            "64",
            "--metrics-bind",
            "0.0.0.0",
            "--metrics-port",
            "9121",
        ])
        .unwrap();
        assert_eq!(cfg.slowlog_threshold_us, -1);
        assert_eq!(cfg.slowlog_max_len, 64);
        assert_eq!(cfg.metrics_bind, "0.0.0.0");
        assert_eq!(cfg.metrics_port, 9121);
    }

    #[test]
    fn help_and_version_short_circuit() {
        assert!(parse(&["--help"]).unwrap().show_help);
        assert!(parse(&["-V"]).unwrap().show_version);
    }

    #[test]
    fn unknown_flag_is_an_error() {
        assert_eq!(
            parse(&["--cluster"]),
            Err(ConfigError::UnknownFlag("--cluster".into()))
        );
    }

    #[test]
    fn missing_value_is_an_error() {
        assert_eq!(
            parse(&["--port"]),
            Err(ConfigError::MissingValue("--port".into()))
        );
    }

    #[test]
    fn bad_port_is_an_error() {
        assert!(matches!(
            parse(&["--port", "70000"]),
            Err(ConfigError::InvalidValue { .. })
        ));
    }

    #[test]
    fn size_suffixes() {
        assert_eq!(parse_size("--maxmemory", "1024").unwrap(), 1024);
        assert_eq!(parse_size("--maxmemory", "64k").unwrap(), 64 * 1024);
        assert_eq!(parse_size("--maxmemory", "1MB").unwrap(), 1024 * 1024);
        assert_eq!(
            parse_size("--maxmemory", "2g").unwrap(),
            2 * 1024 * 1024 * 1024
        );
        assert!(parse_size("--maxmemory", "g").is_err());
        assert!(parse_size("--maxmemory", "12x").is_err());
    }
    #[test]
    fn parses_persistence_and_replication_flags() {
        let cfg = parse(&[
            "--dir",
            "/var/lib/chilux",
            "--dbfilename",
            "cache.chlx",
            "--appendonly",
            "yes",
            "--appendfilename",
            "journal.aof",
            "--appendfsync",
            "always",
            "--replicaof",
            "127.0.0.1",
            "6390",
        ])
        .unwrap();
        assert_eq!(cfg.dir, "/var/lib/chilux");
        assert_eq!(cfg.dbfilename, "cache.chlx");
        assert!(cfg.appendonly);
        assert_eq!(cfg.appendfilename, "journal.aof");
        assert_eq!(cfg.appendfsync, FsyncPolicy::Always);
        assert_eq!(cfg.replicaof, Some(("127.0.0.1".to_owned(), 6390)));

        let inline = parse(&["--replicaof=master.local:7000"]).unwrap();
        assert_eq!(inline.replicaof, Some(("master.local".to_owned(), 7000)));

        let none = parse(&["--replicaof", "no", "one"]).unwrap();
        assert_eq!(none.replicaof, None);
    }

    #[test]
    fn the_configuration_file_is_the_base_and_the_command_line_wins() {
        let path = std::env::temp_dir().join(format!(
            "chilux-config-test-{}-{:?}",
            std::process::id(),
            std::thread::current().id()
        ));
        std::fs::write(&path, "port 6380\nmaxmemory 256mb\nthreads 2\n").expect("write");

        let from_file = parse(&["--config", path.to_str().expect("path")]).expect("parse");
        assert_eq!(from_file.port, 6380);
        assert_eq!(from_file.maxmemory, 256 * 1024 * 1024);
        assert_eq!(from_file.threads, 2);
        assert_eq!(from_file.config_file.as_deref(), path.to_str());

        // An explicit command-line flag overrides the file.
        let overridden =
            parse(&["--config", path.to_str().expect("path"), "--port", "6390"]).expect("parse");
        assert_eq!(overridden.port, 6390);
        assert_eq!(overridden.maxmemory, 256 * 1024 * 1024);

        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn rejects_invalid_persistence_values() {
        assert!(matches!(
            parse(&["--appendonly", "maybe"]),
            Err(ConfigError::InvalidValue { .. })
        ));
        assert!(matches!(
            parse(&["--appendfsync", "sometimes"]),
            Err(ConfigError::InvalidValue { .. })
        ));
        assert!(matches!(
            parse(&["--replicaof", "host"]),
            Err(ConfigError::MissingValue(_))
        ));
    }
}
