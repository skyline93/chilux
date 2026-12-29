//! Parsing the configuration from the command line and the defaults.

use std::str::FromStr;

use chilux_net::Backend;
use chilux_store::EvictionPolicy;

use super::Config;
use super::ConfigError;
use super::flags::*;
use crate::persist::FsyncPolicy;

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
            "--min-replicas-to-write" => {
                self.min_replicas_to_write = parse_usize(flag, value)?;
            }
            "--min-replicas-max-lag" => {
                self.min_replicas_max_lag = parse_u64(flag, value)?;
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
