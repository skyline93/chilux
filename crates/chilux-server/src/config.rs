use core::fmt;
use std::str::FromStr;

use chilux_net::Backend;
use chilux_store::EvictionPolicy;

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
    /// Print help and exit.
    pub show_help: bool,
    /// Print the version and exit.
    pub show_version: bool,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            bind: "127.0.0.1".to_owned(),
            port: 6379,
            threads: 0,
            backend: default_backend(),
            maxmemory: 0,
            maxmemory_policy: EvictionPolicy::NoEviction,
            slowlog_threshold_us: 10_000,
            slowlog_max_len: 128,
            metrics_bind: "127.0.0.1".to_owned(),
            metrics_port: 0,
            show_help: false,
            show_version: false,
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
    /// Parse command-line arguments. Both `--flag value` and `--flag=value` are accepted.
    pub fn parse<I>(args: I) -> Result<Self, ConfigError>
    where
        I: IntoIterator<Item = String>,
    {
        let mut cfg = Self::default();
        let mut it = args.into_iter();

        while let Some(arg) = it.next() {
            let (flag, inline) = match arg.split_once('=') {
                Some((flag, value)) => (flag.to_owned(), Some(value.to_owned())),
                None => (arg, None),
            };

            match flag.as_str() {
                "--help" | "-h" => {
                    cfg.show_help = true;
                    continue;
                }
                "--version" | "-V" => {
                    cfg.show_version = true;
                    continue;
                }
                _ => {}
            }

            // Check whether the flag is known before consuming the next token, so that
            // `--cluster foo` reports UnknownFlag rather than MissingValue.
            if !is_value_flag(&flag) {
                return Err(ConfigError::UnknownFlag(flag));
            }

            let value = match inline {
                Some(value) => value,
                None => it
                    .next()
                    .ok_or_else(|| ConfigError::MissingValue(flag.clone()))?,
            };

            match flag.as_str() {
                "--bind" => cfg.bind = value,
                "--port" => cfg.port = parse_u16(&flag, &value)?,
                "--threads" => cfg.threads = parse_usize(&flag, &value)?,
                "--backend" => {
                    cfg.backend = Backend::parse(&value).ok_or(ConfigError::InvalidValue {
                        flag,
                        value,
                        reason: "expected `mio` or `io_uring`",
                    })?;
                }
                "--maxmemory" => cfg.maxmemory = parse_size(&value)?,
                "--maxmemory-policy" => {
                    cfg.maxmemory_policy = EvictionPolicy::from_str(&value).map_err(|_| {
                        ConfigError::InvalidValue {
                            flag,
                            value,
                            reason: "expected a Redis maxmemory-policy name",
                        }
                    })?;
                }
                "--slowlog-log-slower-than" => {
                    cfg.slowlog_threshold_us = parse_i64(&flag, &value)?;
                }
                "--slowlog-max-len" => cfg.slowlog_max_len = parse_usize(&flag, &value)?,
                "--metrics-bind" => cfg.metrics_bind = value,
                "--metrics-port" => cfg.metrics_port = parse_u16(&flag, &value)?,
                other => return Err(ConfigError::UnknownFlag(other.to_owned())),
            }
        }

        Ok(cfg)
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
            | "--maxmemory-policy"
            | "--slowlog-log-slower-than"
            | "--slowlog-max-len"
            | "--metrics-bind"
            | "--metrics-port"
    )
}

/// Parse sizes such as `1024`, `64k`, `1mb` and `2g`.
pub fn parse_size(s: &str) -> Result<usize, ConfigError> {
    let s = s.trim();
    let split = s.find(|c: char| !c.is_ascii_digit()).unwrap_or(s.len());
    let (digits, suffix) = s.split_at(split);

    if digits.is_empty() {
        return Err(ConfigError::InvalidValue {
            flag: "--maxmemory".to_owned(),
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
                flag: "--maxmemory".to_owned(),
                value: s.to_owned(),
                reason: "unknown size suffix",
            });
        }
    };

    let n: usize = digits.parse().map_err(|_| ConfigError::InvalidValue {
        flag: "--maxmemory".to_owned(),
        value: s.to_owned(),
        reason: "not a number",
    })?;

    n.checked_mul(mult).ok_or(ConfigError::InvalidValue {
        flag: "--maxmemory".to_owned(),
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

fn parse_usize(flag: &str, value: &str) -> Result<usize, ConfigError> {
    value.parse().map_err(|_| ConfigError::InvalidValue {
        flag: flag.to_owned(),
        value: value.to_owned(),
        reason: "expected a non-negative integer",
    })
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
  --maxmemory-policy <NAME>       noeviction|allkeys-lru|allkeys-random|volatile-lru|volatile-ttl|volatile-random
  --slowlog-log-slower-than <US>  Log commands slower than this many microseconds; negative disables, default 10000
  --slowlog-max-len <N>           Maximum number of slow-log entries, default 128
  --metrics-bind <ADDR>           Prometheus endpoint address, default 127.0.0.1
  --metrics-port <PORT>           Prometheus endpoint port; 0 = disabled, default 0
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
        assert_eq!(parse_size("1024").unwrap(), 1024);
        assert_eq!(parse_size("64k").unwrap(), 64 * 1024);
        assert_eq!(parse_size("1MB").unwrap(), 1024 * 1024);
        assert_eq!(parse_size("2g").unwrap(), 2 * 1024 * 1024 * 1024);
        assert!(parse_size("g").is_err());
        assert!(parse_size("12x").is_err());
    }
}
