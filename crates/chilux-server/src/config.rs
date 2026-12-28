use core::fmt;
use std::str::FromStr;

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

impl Config {
    /// Parse the configuration.
    ///
    /// The settings come from three places, in this order: the built-in
    /// defaults, the configuration file named by `--config`, and the command
    /// line. An explicit command-line flag always wins over the file.
    pub fn parse<I>(args: I) -> Result<Self, ConfigError>
    where
        I: IntoIterator<Item = String>,
    {
        let args: Vec<String> = args.into_iter().collect();

        // The configuration file is the base for everything the command line
        // does not mention.
        let config_file = find_config_file(&args);
        let mut cfg = Config::default();
        if let Some(path) = &config_file {
            crate::config_file::load(std::path::Path::new(path), &mut cfg)?;
        }
        cfg.apply_args(&args)?;
        cfg.config_file = config_file;
        cfg.validate()?;
        Ok(cfg)
    }

    /// Apply the command-line arguments.
    ///
    /// Only the flags that actually appear are applied, so a value from the
    /// configuration file survives unless the command line overrides it.
    fn apply_args(&mut self, args: &[String]) -> Result<(), ConfigError> {
        let mut it = args.iter().cloned();
        while let Some(arg) = it.next() {
            let (flag, inline) = match arg.split_once('=') {
                Some((flag, value)) => (flag.to_owned(), Some(value.to_owned())),
                None => (arg, None),
            };

            match flag.as_str() {
                "--help" | "-h" => {
                    self.show_help = true;
                    continue;
                }
                "--version" | "-V" => {
                    self.show_version = true;
                    continue;
                }
                "--healthcheck" => {
                    self.healthcheck = true;
                    continue;
                }
                "--enable-debug-command" => {
                    self.enable_debug_command = true;
                    continue;
                }
                _ => {}
            }

            // Check whether the flag is known before consuming the next token, so that
            // `--cluster foo` reports UnknownFlag rather than MissingValue.
            if !is_value_flag(&flag) {
                return Err(ConfigError::UnknownFlag(flag));
            }

            let has_inline = inline.is_some();
            let value = match inline {
                Some(value) => value,
                None => it
                    .next()
                    .ok_or_else(|| ConfigError::MissingValue(flag.clone()))?,
            };
            // `replicaof` takes a second token unless the first one carries the port.
            let extra =
                if flag == "--replicaof" && (!has_inline || value.eq_ignore_ascii_case("no")) {
                    it.next()
                } else {
                    None
                };
            self.apply_flag(&flag, &value, has_inline, extra)?;
        }
        Ok(())
    }

    /// Apply one flag.
    ///
    /// The command line and the configuration file share this path, so both
    /// accept the same flags and the same values.
    pub(crate) fn apply_flag(
        &mut self,
        flag: &str,
        value: &str,
        has_inline: bool,
        extra: Option<String>,
    ) -> Result<(), ConfigError> {
        match flag {
            "--bind" => self.bind = value.to_owned(),
            "--port" => self.port = parse_u16(flag, value)?,
            "--threads" => self.threads = parse_usize(flag, value)?,
            "--backend" => {
                self.backend = Backend::parse(value).ok_or(ConfigError::InvalidValue {
                    flag: flag.to_owned(),
                    value: value.to_owned(),
                    reason: "expected `mio` or `io_uring`",
                })?;
            }
            "--maxmemory" => self.maxmemory = parse_size(flag, value)?,
            "--maxclients" => self.maxclients = parse_usize(flag, value)?,
            "--timeout" => self.timeout_secs = parse_u64(flag, value)?,
            "--client-output-buffer-limit" => {
                self.client_output_buffer_limit = parse_size(flag, value)?;
            }
            "--proto-max-bulk-len" => {
                let size = parse_size(flag, value)?;
                if !(1024 * 1024..=512 * 1024 * 1024).contains(&size) {
                    return Err(ConfigError::InvalidValue {
                        flag: flag.to_owned(),
                        value: value.to_owned(),
                        reason: "expected 1mb..512mb",
                    });
                }
                self.proto_max_bulk_len = size;
            }
            "--requirepass" => self.requirepass = value.to_owned(),
            "--requirepass-file" => self.requirepass_file = Some(value.to_owned()),
            "--masterauth" => self.masterauth = value.to_owned(),
            "--masterauth-file" => self.masterauth_file = Some(value.to_owned()),
            "--maxmemory-policy" => {
                self.maxmemory_policy =
                    EvictionPolicy::from_str(value).map_err(|_| ConfigError::InvalidValue {
                        flag: flag.to_owned(),
                        value: value.to_owned(),
                        reason: "expected a Redis maxmemory-policy name",
                    })?;
            }
            "--slowlog-log-slower-than" => {
                self.slowlog_threshold_us = parse_i64(flag, value)?;
            }
            "--slowlog-max-len" => self.slowlog_max_len = parse_usize(flag, value)?,
            "--metrics-bind" => self.metrics_bind = value.to_owned(),
            "--metrics-port" => self.metrics_port = parse_u16(flag, value)?,
            "--dir" => self.dir = value.to_owned(),
            "--dbfilename" => self.dbfilename = value.to_owned(),
            "--appendfilename" => self.appendfilename = value.to_owned(),
            "--appendonly" => {
                self.appendonly = parse_bool(flag, value)?;
            }
            "--appendfsync" => {
                self.appendfsync = FsyncPolicy::parse(value).ok_or(ConfigError::InvalidValue {
                    flag: flag.to_owned(),
                    value: value.to_owned(),
                    reason: "expected `always`, `everysec` or `no`",
                })?;
            }
            "--replicaof" => {
                self.replicaof = parse_replicaof(flag, value, has_inline, extra)?;
            }
            "--replica-read-only" => {
                self.replica_read_only = parse_bool(flag, value)?;
            }
            "--repl-backlog-size" => {
                self.repl_backlog_size = parse_size(flag, value)?;
            }
            "--repl-timeout" => {
                self.repl_timeout_secs = parse_u64(flag, value)?;
            }
            "--max-replicas" => {
                self.max_replicas = parse_usize(flag, value)?;
            }
            "--repl-max-fullsync" => {
                self.repl_max_fullsync = parse_usize(flag, value)?;
            }
            "--repl-pending-limit" => {
                self.repl_pending_limit = parse_size(flag, value)?;
            }
            "--config" => {
                // The file was already read before the command line was applied.
                self.config_file = Some(value.to_owned());
            }
            "--unixsocket" => self.unixsocket = value.to_owned(),
            "--unixsocketperm" => {
                self.unixsocketperm = parse_mode(flag, value)?;
            }
            other => return Err(ConfigError::UnknownFlag(other.to_owned())),
        }
        Ok(())
    }

    /// Reject a configuration that cannot work.
    fn validate(&self) -> Result<(), ConfigError> {
        if self.maxclients == 0 {
            return Err(ConfigError::InvalidValue {
                flag: "--maxclients".to_owned(),
                value: "0".to_owned(),
                reason: "expected a positive integer",
            });
        }
        if self.repl_backlog_size == 0 {
            return Err(ConfigError::InvalidValue {
                flag: "--repl-backlog-size".to_owned(),
                value: "0".to_owned(),
                reason: "expected a positive size",
            });
        }
        if self.max_replicas == 0 {
            return Err(ConfigError::InvalidValue {
                flag: "--max-replicas".to_owned(),
                value: "0".to_owned(),
                reason: "expected a positive integer",
            });
        }
        if self.repl_max_fullsync == 0 {
            return Err(ConfigError::InvalidValue {
                flag: "--repl-max-fullsync".to_owned(),
                value: "0".to_owned(),
                reason: "expected a positive integer",
            });
        }
        Ok(())
    }

    /// Network parameters derived from the limits.
    ///
    /// The read buffer must be able to hold one complete bulk string, otherwise a
    /// legal large `SET` would be rejected below the value reported by
    /// `CONFIG GET proto-max-bulk-len`.
    /// The output limit actually enforced, after clamping above the
    /// high-water mark. `CONFIG GET` reports this value, not the raw flag.
    pub fn effective_client_output_buffer_limit(&self) -> usize {
        if self.client_output_buffer_limit == 0 {
            0
        } else {
            self.client_output_buffer_limit
                .max(chilux_net::NetConfig::default().write_high_water)
        }
    }

    pub fn net_config(&self) -> chilux_net::NetConfig {
        let defaults = chilux_net::NetConfig::default();
        let write_buf_max = self.effective_client_output_buffer_limit();
        chilux_net::NetConfig {
            read_buf_max: self
                .proto_max_bulk_len
                .saturating_add(1024 * 1024)
                .max(32 * 1024),
            write_buf_max,
            ..defaults
        }
    }

    /// Resolve the authentication password.
    ///
    /// Precedence: `--requirepass-file`, then `CHILUX_REQUIREPASS`, then
    /// `--requirepass`. The flag is kept for compatibility, but it is visible in
    /// the process list; deployments should prefer the file or the environment.
    pub fn resolved_requirepass(&self) -> Result<Vec<u8>, ConfigError> {
        if let Some(path) = &self.requirepass_file {
            let mut data = std::fs::read(path).map_err(|_| ConfigError::InvalidValue {
                flag: "--requirepass-file".to_owned(),
                value: path.clone(),
                reason: "cannot read the password file",
            })?;
            while data.last().is_some_and(|b| *b == b'\n' || *b == b'\r') {
                data.pop();
            }
            if data.is_empty() {
                return Err(ConfigError::InvalidValue {
                    flag: "--requirepass-file".to_owned(),
                    value: path.clone(),
                    reason: "the password file is empty; use an empty --requirepass to disable authentication",
                });
            }
            return Ok(data);
        }
        if let Ok(value) = std::env::var("CHILUX_REQUIREPASS") {
            if !value.is_empty() {
                return Ok(value.into_bytes());
            }
        }
        Ok(self.requirepass.clone().into_bytes())
    }

    /// Resolve the password used to authenticate against the master.
    ///
    /// Precedence mirrors [`Self::resolved_requirepass`]: `--masterauth-file`, then
    /// `CHILUX_MASTERAUTH`, then `--masterauth`. The flag is visible in the process
    /// list, so deployments should prefer the file or the environment.
    pub fn resolved_masterauth(&self) -> Result<Option<Vec<u8>>, ConfigError> {
        if let Some(path) = &self.masterauth_file {
            let mut data = std::fs::read(path).map_err(|_| ConfigError::InvalidValue {
                flag: "--masterauth-file".to_owned(),
                value: path.clone(),
                reason: "cannot read the master password file",
            })?;
            while data.last().is_some_and(|b| *b == b'\n' || *b == b'\r') {
                data.pop();
            }
            if data.is_empty() {
                return Err(ConfigError::InvalidValue {
                    flag: "--masterauth-file".to_owned(),
                    value: path.clone(),
                    reason: "the master password file is empty; use an empty --masterauth to disable it",
                });
            }
            return Ok(Some(data));
        }
        if let Ok(value) = std::env::var("CHILUX_MASTERAUTH") {
            if !value.is_empty() {
                return Ok(Some(value.into_bytes()));
            }
        }
        if self.masterauth.is_empty() {
            return Ok(None);
        }
        Ok(Some(self.masterauth.clone().into_bytes()))
    }

    /// Bytes a replica may buffer while it has not finished its initial sync.
    ///
    /// `0` means "the backlog size": a replica that cannot keep up with the
    /// backlog cannot catch up from it either.
    pub fn effective_repl_pending_limit(&self) -> usize {
        if self.repl_pending_limit == 0 {
            self.repl_backlog_size
        } else {
            self.repl_pending_limit
        }
    }

    /// Effective data-plane thread count.
    ///
    /// `0` means automatic: the P-core count on macOS and the available parallelism elsewhere.
    pub fn resolved_threads(&self) -> usize {
        if self.threads == 0 {
            crate::sys::suggested_threads()
        } else {
            self.threads
        }
    }
}

/// Find the `--config` argument, in both the `--config value` and the
/// `--config=value` form.
fn find_config_file(args: &[String]) -> Option<String> {
    let mut it = args.iter();
    while let Some(arg) = it.next() {
        if arg == "--config" {
            return it.next().cloned();
        }
        if let Some(value) = inline_value(arg, "--config") {
            return Some(value);
        }
    }
    None
}

/// The value of a `--flag=value` argument, if the argument is that flag.
fn inline_value(arg: &str, flag: &str) -> Option<String> {
    let (name, value) = arg.split_once('=')?;
    if name == flag {
        Some(value.to_owned())
    } else {
        None
    }
}

/// Flags that take a value.
///
/// Must stay in sync with the value-matching arms above; add new flags in both places.
fn is_value_flag(flag: &str) -> bool {
    matches!(
        flag,
        "--bind"
            | "--port"
            | "--threads"
            | "--backend"
            | "--maxmemory"
            | "--maxclients"
            | "--timeout"
            | "--client-output-buffer-limit"
            | "--proto-max-bulk-len"
            | "--requirepass"
            | "--requirepass-file"
            | "--masterauth"
            | "--masterauth-file"
            | "--maxmemory-policy"
            | "--slowlog-log-slower-than"
            | "--slowlog-max-len"
            | "--metrics-bind"
            | "--metrics-port"
            | "--dir"
            | "--dbfilename"
            | "--appendonly"
            | "--appendfilename"
            | "--appendfsync"
            | "--replicaof"
            | "--replica-read-only"
            | "--repl-backlog-size"
            | "--repl-timeout"
            | "--max-replicas"
            | "--repl-max-fullsync"
            | "--repl-pending-limit"
            | "--config"
            | "--unixsocket"
            | "--unixsocketperm"
    )
}

/// Parse an octal file mode such as `700`.
fn parse_mode(flag: &str, value: &str) -> Result<u32, ConfigError> {
    let trimmed = value.trim();
    let mode = u32::from_str_radix(trimmed, 8).map_err(|_| ConfigError::InvalidValue {
        flag: flag.to_owned(),
        value: trimmed.to_owned(),
        reason: "expected an octal file mode",
    })?;
    if mode > 0o777 {
        return Err(ConfigError::InvalidValue {
            flag: flag.to_owned(),
            value: trimmed.to_owned(),
            reason: "expected a mode between 000 and 777",
        });
    }
    Ok(mode)
}

/// Parse sizes such as `1024`, `64k`, `1mb` and `2g`.
pub fn parse_size(flag: &str, s: &str) -> Result<usize, ConfigError> {
    let s = s.trim();
    let split = s.find(|c: char| !c.is_ascii_digit()).unwrap_or(s.len());
    let (digits, suffix) = s.split_at(split);

    if digits.is_empty() {
        return Err(ConfigError::InvalidValue {
            flag: flag.to_owned(),
            value: s.to_owned(),
            reason: "expected a number with optional k/m/g suffix",
        });
    }

    let mult: usize = match suffix.to_ascii_lowercase().as_str() {
        "" | "b" => 1,
        "k" | "kb" => 1024,
        "m" | "mb" => 1024 * 1024,
        "g" | "gb" => 1024 * 1024 * 1024,
        _ => {
            return Err(ConfigError::InvalidValue {
                flag: flag.to_owned(),
                value: s.to_owned(),
                reason: "unknown size suffix",
            });
        }
    };

    let n: usize = digits.parse().map_err(|_| ConfigError::InvalidValue {
        flag: flag.to_owned(),
        value: s.to_owned(),
        reason: "not a number",
    })?;

    n.checked_mul(mult).ok_or(ConfigError::InvalidValue {
        flag: flag.to_owned(),
        value: s.to_owned(),
        reason: "size overflows usize",
    })
}

fn parse_u16(flag: &str, value: &str) -> Result<u16, ConfigError> {
    value.parse().map_err(|_| ConfigError::InvalidValue {
        flag: flag.to_owned(),
        value: value.to_owned(),
        reason: "expected a port number (0-65535)",
    })
}

fn parse_u64(flag: &str, value: &str) -> Result<u64, ConfigError> {
    value.parse().map_err(|_| ConfigError::InvalidValue {
        flag: flag.to_owned(),
        value: value.to_owned(),
        reason: "expected a non-negative integer",
    })
}

fn parse_usize(flag: &str, value: &str) -> Result<usize, ConfigError> {
    value.parse().map_err(|_| ConfigError::InvalidValue {
        flag: flag.to_owned(),
        value: value.to_owned(),
        reason: "expected a non-negative integer",
    })
}

fn parse_bool(flag: &str, value: &str) -> Result<bool, ConfigError> {
    match value.to_ascii_lowercase().as_str() {
        "yes" | "true" | "1" | "on" => Ok(true),
        "no" | "false" | "0" | "off" => Ok(false),
        _ => Err(ConfigError::InvalidValue {
            flag: flag.to_owned(),
            value: value.to_owned(),
            reason: "expected `yes` or `no`",
        }),
    }
}

fn parse_replicaof(
    flag: &str,
    value: &str,
    has_inline: bool,
    extra: Option<String>,
) -> Result<Option<(String, u16)>, ConfigError> {
    if value.eq_ignore_ascii_case("no") {
        let second = extra.ok_or_else(|| ConfigError::MissingValue(flag.to_owned()))?;
        if second.eq_ignore_ascii_case("one") {
            return Ok(None);
        }
        return Err(ConfigError::InvalidValue {
            flag: flag.to_owned(),
            value: format!("{value} {second}"),
            reason: "expected `no one`",
        });
    }

    let (host, port) = if let Some((host, port)) = value.rsplit_once(':') {
        (host.to_owned(), port.to_owned())
    } else if has_inline {
        return Err(ConfigError::InvalidValue {
            flag: flag.to_owned(),
            value: value.to_owned(),
            reason: "expected `host:port`",
        });
    } else {
        let port = extra.ok_or_else(|| ConfigError::MissingValue(flag.to_owned()))?;
        (value.to_owned(), port)
    };
    if host.is_empty() {
        return Err(ConfigError::InvalidValue {
            flag: flag.to_owned(),
            value: value.to_owned(),
            reason: "empty host",
        });
    }
    let port = parse_u16(flag, &port)?;
    if port == 0 {
        return Err(ConfigError::InvalidValue {
            flag: flag.to_owned(),
            value: port.to_string(),
            reason: "port must be 1-65535",
        });
    }
    Ok(Some((host, port)))
}

fn parse_i64(flag: &str, value: &str) -> Result<i64, ConfigError> {
    value.parse().map_err(|_| ConfigError::InvalidValue {
        flag: flag.to_owned(),
        value: value.to_owned(),
        reason: "expected an integer",
    })
}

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
