//! The individual flag parsers and the list of flags that take a value.

use super::ConfigError;

/// Find the `--config` argument, in both the `--config value` and the
/// `--config=value` form.
pub(super) fn find_config_file(args: &[String]) -> Option<String> {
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
pub(super) fn inline_value(arg: &str, flag: &str) -> Option<String> {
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
pub(super) fn is_value_flag(flag: &str) -> bool {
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
            | "--min-replicas-to-write"
            | "--min-replicas-max-lag"
            | "--config"
            | "--unixsocket"
            | "--unixsocketperm"
    )
}

/// Parse an octal file mode such as `700`.
pub(super) fn parse_mode(flag: &str, value: &str) -> Result<u32, ConfigError> {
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

pub(super) fn parse_u16(flag: &str, value: &str) -> Result<u16, ConfigError> {
    value.parse().map_err(|_| ConfigError::InvalidValue {
        flag: flag.to_owned(),
        value: value.to_owned(),
        reason: "expected a port number (0-65535)",
    })
}

pub(super) fn parse_u64(flag: &str, value: &str) -> Result<u64, ConfigError> {
    value.parse().map_err(|_| ConfigError::InvalidValue {
        flag: flag.to_owned(),
        value: value.to_owned(),
        reason: "expected a non-negative integer",
    })
}

pub(super) fn parse_usize(flag: &str, value: &str) -> Result<usize, ConfigError> {
    value.parse().map_err(|_| ConfigError::InvalidValue {
        flag: flag.to_owned(),
        value: value.to_owned(),
        reason: "expected a non-negative integer",
    })
}

pub(super) fn parse_bool(flag: &str, value: &str) -> Result<bool, ConfigError> {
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

pub(super) fn parse_replicaof(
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

pub(super) fn parse_i64(flag: &str, value: &str) -> Result<i64, ConfigError> {
    value.parse().map_err(|_| ConfigError::InvalidValue {
        flag: flag.to_owned(),
        value: value.to_owned(),
        reason: "expected an integer",
    })
}
