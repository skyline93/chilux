//! `CONFIG REWRITE` support: the effective configuration as a file.

use super::*;

/// Quote a value so that an empty one survives a round trip.
fn quoted(value: String) -> String {
    if value.is_empty() {
        "\"\"".to_owned()
    } else {
        value
    }
}

/// One `keyword value` line of a configuration file.
fn config_line(out: &mut String, keyword: &str, value: impl std::fmt::Display) {
    out.push_str(keyword);
    out.push(' ');
    out.push_str(&value.to_string());
    out.push('\n');
}

impl Db {
    /// Remember the configuration the server was started with.
    ///
    /// `CONFIG REWRITE` writes the effective configuration back to the file the
    /// server was started with, so the settings it does not track at runtime
    /// have to be kept.
    pub fn set_startup_config(&self, config: crate::config::Config) {
        *self
            .startup_config
            .lock()
            .expect("startup config lock poisoned") = Some(config);
    }

    /// The configuration the server was started with.
    pub fn startup_config(&self) -> Option<crate::config::Config> {
        self.startup_config
            .lock()
            .expect("startup config lock poisoned")
            .clone()
    }

    /// The effective configuration as a configuration file.
    ///
    /// The values the server can change at runtime are taken from the running
    /// configuration; the rest comes from the configuration the server was
    /// started with.
    pub fn config_dump(&self) -> String {
        let startup = self.startup_config().unwrap_or_default();
        let mut out = String::with_capacity(1024);
        out.push_str("# chilux configuration\n");
        out.push_str(
            "# Written by CONFIG REWRITE; the comments of the original file are not kept.\n",
        );
        config_line(&mut out, "bind", self.bind());
        config_line(&mut out, "port", self.port());
        config_line(&mut out, "threads", self.threads());
        config_line(&mut out, "backend", startup.backend.to_string());
        config_line(&mut out, "maxmemory", self.memory_limit());
        config_line(&mut out, "maxmemory-policy", self.policy().to_string());
        config_line(&mut out, "maxclients", self.maxclients());
        config_line(&mut out, "timeout", self.timeout_secs());
        config_line(
            &mut out,
            "client-output-buffer-limit",
            self.client_output_buffer_limit(),
        );
        config_line(&mut out, "proto-max-bulk-len", self.proto_max_bulk_len());
        // An empty value is written as an empty quoted string, so the file can be
        // read back.
        config_line(
            &mut out,
            "requirepass",
            quoted(self.requirepass_value().unwrap_or_default()),
        );
        config_line(
            &mut out,
            "masterauth",
            quoted(self.masterauth_value().unwrap_or_default()),
        );
        config_line(
            &mut out,
            "slowlog-log-slower-than",
            self.slowlog_threshold_us(),
        );
        config_line(&mut out, "slowlog-max-len", self.slowlog_max_len());
        config_line(&mut out, "metrics-bind", startup.metrics_bind.clone());
        config_line(&mut out, "metrics-port", startup.metrics_port);
        config_line(&mut out, "dir", startup.dir.clone());
        config_line(&mut out, "dbfilename", startup.dbfilename.clone());
        config_line(&mut out, "appendfilename", startup.appendfilename.clone());
        config_line(
            &mut out,
            "appendonly",
            if self
                .persistence()
                .is_some_and(|persistence| persistence.aof_enabled())
            {
                "yes"
            } else {
                "no"
            },
        );
        config_line(&mut out, "appendfsync", startup.appendfsync.to_string());
        match self
            .replication()
            .and_then(|replication| replication.master())
        {
            Some((host, port)) => config_line(&mut out, "replicaof", format!("{host} {port}")),
            None => out.push_str("# replicaof none\n"),
        }
        config_line(
            &mut out,
            "replica-read-only",
            if startup.replica_read_only {
                "yes"
            } else {
                "no"
            },
        );
        config_line(&mut out, "repl-backlog-size", startup.repl_backlog_size);
        config_line(&mut out, "repl-timeout", startup.repl_timeout_secs);
        config_line(&mut out, "max-replicas", startup.max_replicas);
        config_line(&mut out, "repl-max-fullsync", startup.repl_max_fullsync);
        config_line(
            &mut out,
            "repl-pending-limit",
            startup.effective_repl_pending_limit(),
        );
        config_line(
            &mut out,
            "min-replicas-to-write",
            self.min_replicas_to_write(),
        );
        config_line(
            &mut out,
            "min-replicas-max-lag",
            self.min_replicas_max_lag(),
        );
        out
    }

    /// The configured password, for `CONFIG REWRITE`.
    pub(crate) fn requirepass_value(&self) -> Option<String> {
        let state = self.auth.lock().expect("auth lock poisoned");
        state
            .password
            .as_ref()
            .map(|password| String::from_utf8_lossy(password).into_owned())
    }

    /// The configured master password, for `CONFIG REWRITE`.
    pub(crate) fn masterauth_value(&self) -> Option<String> {
        self.replication()?.masterauth_value()
    }

    /// Path of the configuration file, when the server was started with one.
    pub fn config_file(&self) -> Option<std::path::PathBuf> {
        self.startup_config()
            .and_then(|config| config.config_file)
            .map(std::path::PathBuf::from)
    }
}
