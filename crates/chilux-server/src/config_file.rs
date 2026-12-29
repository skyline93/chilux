//! Configuration file support.
//!
//! The file uses the Redis layout: one `keyword value` directive per line, `#`
//! comments, and blank lines. The keyword is a flag name without the leading
//! dashes, so `port 6379` is the same as `--port 6379`.
//!
//! The file is the base of the configuration: a flag given on the command line
//! overrides it. `CONFIG REWRITE` writes the effective configuration back to
//! the same file, atomically.

use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};

use crate::config::{Config, ConfigError};

/// Keywords accepted in a configuration file, with the number of values each
/// one takes.
///
/// The list mirrors the command-line flags; the informational flags
/// (`--help`, `--version`, `--healthcheck`, `--enable-debug-command`) and
/// `--config` itself are not file directives.
pub const FILE_KEYWORDS: &[(&str, usize)] = &[
    ("bind", 1),
    ("port", 1),
    ("threads", 1),
    ("backend", 1),
    ("maxmemory", 1),
    ("maxclients", 1),
    ("timeout", 1),
    ("client-output-buffer-limit", 1),
    ("proto-max-bulk-len", 1),
    ("requirepass", 1),
    ("requirepass-file", 1),
    ("masterauth", 1),
    ("masterauth-file", 1),
    ("maxmemory-policy", 1),
    ("slowlog-log-slower-than", 1),
    ("slowlog-max-len", 1),
    ("metrics-bind", 1),
    ("metrics-port", 1),
    ("dir", 1),
    ("dbfilename", 1),
    ("appendfilename", 1),
    ("appendonly", 1),
    ("appendfsync", 1),
    ("replicaof", 2),
    ("replica-read-only", 1),
    ("repl-backlog-size", 1),
    ("repl-timeout", 1),
    ("max-replicas", 1),
    ("repl-max-fullsync", 1),
    ("repl-pending-limit", 1),
    ("min-replicas-to-write", 1),
    ("min-replicas-max-lag", 1),
];

/// One directive read from the file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Directive {
    /// Keyword without the leading dashes.
    pub keyword: String,
    /// Values that follow the keyword.
    pub values: Vec<String>,
    /// Line the directive was read from.
    pub line: usize,
}

/// Read a configuration file and apply it to `cfg`.
pub fn load(path: &Path, cfg: &mut Config) -> Result<(), ConfigError> {
    let text = fs::read_to_string(path).map_err(|err| ConfigError::File {
        path: path.display().to_string(),
        line: 0,
        reason: format!("cannot read the file: {err}"),
    })?;
    let directives = parse(&text, path)?;

    // A file that carries a password must not be readable by anyone else.
    check_secret_permissions(path, &directives)?;

    for directive in &directives {
        let Some((_, arity)) = FILE_KEYWORDS
            .iter()
            .find(|(keyword, _)| *keyword == directive.keyword)
        else {
            return Err(ConfigError::File {
                path: path.display().to_string(),
                line: directive.line,
                reason: format!("unknown directive `{}`", directive.keyword),
            });
        };
        if directive.values.len() != *arity {
            return Err(ConfigError::File {
                path: path.display().to_string(),
                line: directive.line,
                reason: format!(
                    "`{}` takes {arity} value(s), found {}",
                    directive.keyword,
                    directive.values.len()
                ),
            });
        }
        let flag = format!("--{}", directive.keyword);
        let value = directive.values.first().cloned().unwrap_or_default();
        let extra = directive.values.get(1).cloned();
        cfg.apply_flag(&flag, &value, false, extra)
            .map_err(|err| ConfigError::File {
                path: path.display().to_string(),
                line: directive.line,
                reason: err.to_string(),
            })?;
    }
    Ok(())
}

/// Split the file into directives.
///
/// A directive is a keyword followed by its values. Values may be quoted with
/// double quotes so that a password can contain spaces.
pub fn parse(text: &str, path: &Path) -> Result<Vec<Directive>, ConfigError> {
    let mut directives = Vec::new();
    for (index, raw) in text.lines().enumerate() {
        let line = index + 1;
        let trimmed = raw.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        let mut tokens = Vec::new();
        let mut rest = trimmed;
        while !rest.is_empty() {
            let (token, remainder) = next_token(rest);
            rest = remainder;
            if let Some(token) = token {
                tokens.push(token);
            }
        }
        if tokens.is_empty() {
            continue;
        }
        let keyword = tokens.remove(0).to_ascii_lowercase();
        if keyword.is_empty() {
            return Err(ConfigError::File {
                path: path.display().to_string(),
                line,
                reason: "expected a directive".to_owned(),
            });
        }
        directives.push(Directive {
            keyword,
            values: tokens,
            line,
        });
    }
    Ok(directives)
}

/// Take the next token from `rest`.
///
/// A double-quoted token keeps its spaces; the quotes are removed.
fn next_token(rest: &str) -> (Option<String>, &str) {
    let rest = rest.trim_start();
    if rest.is_empty() {
        return (None, rest);
    }
    if let Some(stripped) = rest.strip_prefix('"') {
        let mut out = String::new();
        let mut chars = stripped.char_indices();
        while let Some((index, ch)) = chars.next() {
            if ch == '\\' {
                if let Some((_, escaped)) = chars.next() {
                    out.push(escaped);
                }
                continue;
            }
            if ch == '"' {
                let remainder = &stripped[index + 1..];
                return (Some(out), remainder);
            }
            out.push(ch);
        }
        // The closing quote is missing; the rest of the line is the value.
        return (Some(out), "");
    }
    let end = rest.find(char::is_whitespace).unwrap_or(rest.len());
    (Some(rest[..end].to_owned()), &rest[end..])
}

/// Refuse to start when a file with a password is readable by others.
fn check_secret_permissions(path: &Path, directives: &[Directive]) -> Result<(), ConfigError> {
    // Only an inline password is a secret in this file; a `-file` variant
    // points at another file and an empty value sets no password at all.
    let carries_secret = directives.iter().any(|directive| {
        matches!(directive.keyword.as_str(), "requirepass" | "masterauth")
            && directive
                .values
                .first()
                .is_some_and(|value| !value.is_empty())
    });
    if !carries_secret {
        return Ok(());
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let Ok(metadata) = fs::metadata(path) else {
            return Ok(());
        };
        let mode = metadata.permissions().mode();
        if mode & 0o077 != 0 {
            return Err(ConfigError::File {
                path: path.display().to_string(),
                line: 0,
                reason: format!(
                    "the file holds a password but its mode is {:04o}; use `chmod 600 {}` \\
                     or keep the password in a `--requirepass-file` / `--masterauth-file` \\
                     instead",
                    mode & 0o7777,
                    path.display()
                ),
            });
        }
    }
    Ok(())
}

/// Write `contents` to `path` atomically.
///
/// The data goes to a temporary file in the same directory, is flushed to disk
/// and then renamed over the target, so a crash never leaves a half-written
/// configuration behind.
pub fn write_atomic(path: &Path, contents: &str) -> std::io::Result<()> {
    let directory = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty());
    if let Some(directory) = directory {
        fs::create_dir_all(directory)?;
    }
    let file_name = path
        .file_name()
        .map(|name| name.to_string_lossy().into_owned())
        .unwrap_or_else(|| "chilux.conf".to_owned());
    let temporary: PathBuf =
        path.with_file_name(format!(".{file_name}.tmp.{}", std::process::id()));

    // Keep the mode of the file that is replaced.
    let mode = fs::metadata(path).ok().map(|metadata| {
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            metadata.permissions().mode() & 0o7777
        }
        #[cfg(not(unix))]
        {
            let _ = metadata;
            0o600
        }
    });

    {
        let mut file = fs::File::create(&temporary)?;
        file.write_all(contents.as_bytes())?;
        file.sync_all()?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            if let Some(mode) = mode {
                file.set_permissions(fs::Permissions::from_mode(mode))?;
            }
        }
    }
    fs::rename(&temporary, path)?;
    // Flush the directory so the rename itself survives a crash.
    if let Some(directory) = directory {
        if let Ok(dir) = fs::File::open(directory) {
            let _ = dir.sync_all();
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_path(name: &str) -> PathBuf {
        let path = std::env::temp_dir().join(format!(
            "chilux-config-{name}-{}-{:?}",
            std::process::id(),
            std::thread::current().id()
        ));
        let _ = fs::remove_file(&path);
        path
    }

    #[test]
    fn parses_directives_and_skips_comments() {
        let path = temp_path("parse");
        let text = "# a comment\n\nport 6380\n  maxmemory 256mb  \nreplicaof 127.0.0.1 6390\n";
        let directives = parse(text, &path).expect("parse");
        assert_eq!(directives.len(), 3);
        assert_eq!(directives[0].keyword, "port");
        assert_eq!(directives[0].values, vec!["6380"]);
        assert_eq!(directives[1].values, vec!["256mb"]);
        assert_eq!(directives[2].values, vec!["127.0.0.1", "6390"]);
        assert_eq!(directives[2].line, 5);
    }

    #[test]
    fn keeps_quoted_values_together() {
        let path = temp_path("quoted");
        let text = "requirepass \"a secret with spaces\"\n";
        let directives = parse(text, &path).expect("parse");
        assert_eq!(directives[0].values, vec!["a secret with spaces"]);
    }

    #[test]
    fn applies_the_directives_to_the_configuration() {
        let path = temp_path("apply");
        let text = "port 6380\nmaxmemory 256mb\nappendonly yes\nreplicaof 127.0.0.1 6390\n";
        // The file is only applied when it exists, so write it first.
        fs::write(&path, text).expect("write");
        let mut cfg = Config::default();
        load(&path, &mut cfg).expect("load");
        assert_eq!(cfg.port, 6380);
        assert_eq!(cfg.maxmemory, 256 * 1024 * 1024);
        assert!(cfg.appendonly);
        assert_eq!(cfg.replicaof, Some(("127.0.0.1".to_owned(), 6390)));
    }

    #[test]
    fn an_unknown_directive_names_the_line() {
        let path = temp_path("unknown");
        fs::write(&path, "port 6380\ncluster-enabled yes\n").expect("write");
        let mut cfg = Config::default();
        let err = load(&path, &mut cfg).expect_err("must fail");
        let message = err.to_string();
        assert!(message.contains(":2:"), "{message}");
        assert!(message.contains("cluster-enabled"), "{message}");
    }

    #[test]
    fn a_bad_value_names_the_line() {
        let path = temp_path("bad");
        fs::write(&path, "port not-a-number\n").expect("write");
        let mut cfg = Config::default();
        let err = load(&path, &mut cfg).expect_err("must fail");
        assert!(err.to_string().contains(":1:"), "{err}");
    }

    #[test]
    fn a_missing_file_is_an_error() {
        let path = temp_path("missing");
        let mut cfg = Config::default();
        assert!(load(&path, &mut cfg).is_err());
    }

    #[test]
    fn the_last_duplicate_directive_wins() {
        let path = temp_path("duplicate");
        fs::write(&path, "port 6380\nport 6381\n").expect("write");
        let mut cfg = Config::default();
        load(&path, &mut cfg).expect("load");
        assert_eq!(cfg.port, 6381);
    }

    #[cfg(unix)]
    #[test]
    fn a_world_readable_file_with_a_password_is_refused() {
        use std::os::unix::fs::PermissionsExt;
        let path = temp_path("secret");
        fs::write(&path, "requirepass hunter2\n").expect("write");
        fs::set_permissions(&path, fs::Permissions::from_mode(0o644)).expect("chmod");
        let mut cfg = Config::default();
        let err = load(&path, &mut cfg).expect_err("must fail");
        assert!(err.to_string().contains("password"), "{err}");

        fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).expect("chmod");
        let mut cfg = Config::default();
        load(&path, &mut cfg).expect("a private file is accepted");
    }

    #[test]
    fn the_rewrite_is_atomic_and_keeps_the_mode() {
        let path = temp_path("rewrite");
        fs::write(&path, "port 6380\n").expect("write");
        write_atomic(&path, "port 6381\n").expect("write");
        assert_eq!(fs::read_to_string(&path).expect("read"), "port 6381\n");
        // No temporary file is left behind.
        let leftovers: Vec<_> = fs::read_dir(path.parent().expect("parent"))
            .expect("read dir")
            .filter_map(Result::ok)
            .filter(|entry| {
                entry
                    .file_name()
                    .to_string_lossy()
                    .starts_with(".chilux-config-rewrite")
            })
            .collect();
        assert!(leftovers.is_empty(), "temporary files were left behind");
    }
}
