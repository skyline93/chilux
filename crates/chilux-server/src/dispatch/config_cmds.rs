//! The `CONFIG` command: runtime parameters and their effective values.

use super::*;

/// Parameter names that `CONFIG GET` can return (kept in sync with the `maxmemory` and `INFO` implementations).
const CONFIG_NAMES: &[&str] = &[
    "maxmemory",
    "maxmemory-policy",
    "maxmemory-samples",
    "maxclients",
    "client-output-buffer-limit",
    "save",
    "appendonly",
    "appendfsync",
    "appendfilename",
    "bind",
    "port",
    "databases",
    "timeout",
    "tcp-keepalive",
    "hz",
    "protected-mode",
    "daemonize",
    "logfile",
    "dir",
    "dbfilename",
    "requirepass",
    "proto-max-bulk-len",
    "io-threads",
    "list-max-listpack-size",
    "unixsocket",
    "slowlog-log-slower-than",
    "slowlog-max-len",
    "masterauth",
    "masterauth-file",
    "replica-read-only",
    "repl-backlog-size",
    "repl-timeout",
    "max-replicas",
    "repl-max-fullsync",
    "repl-pending-limit",
    "min-replicas-to-write",
    "min-replicas-max-lag",
    "threads",
    "backend",
    "config-file",
    "auto-aof-rewrite-percentage",
    "auto-aof-rewrite-min-size",
];

pub(super) fn cmd_config(db: &Db, cmd: &Command<'_>, w: &mut Writer<'_>, ctx: &mut ConnCtx) {
    if cmd.len() < 2 {
        return arity(w, "config");
    }
    let sub = cmd.get(1).expect("arity checked");
    if eq(sub, b"get") {
        if cmd.len() < 3 {
            return arity(w, "config|get");
        }
        let mut pairs: Vec<(String, String)> = Vec::new();
        for i in 2..cmd.len() {
            let pattern = cmd.get(i).expect("index in range");
            for name in CONFIG_NAMES {
                if glob_match(pattern, name.as_bytes()) && !pairs.iter().any(|(n, _)| n == name) {
                    if let Some(value) = config_value(db, name) {
                        pairs.push(((*name).to_owned(), value));
                    }
                }
            }
        }
        w.array(pairs.len() * 2);
        for (name, value) in pairs {
            w.bulk(name.as_bytes());
            w.bulk(value.as_bytes());
        }
        return;
    }
    if eq(sub, b"set") {
        if cmd.len() < 4 || (cmd.len() - 2) % 2 != 0 {
            return arity(w, "config|set");
        }

        enum Action {
            Memory(usize),
            Policy(EvictionPolicy),
            SlowlogThreshold(i64),
            SlowlogMax(usize),
            Maxclients(usize),
            Timeout(u64),
            Requirepass(Vec<u8>),
            ReplicaReadOnly(bool),
            AutoRewritePercentage(u64),
            AutoRewriteMinSize(usize),
            MinReplicasToWrite(usize),
            MinReplicasMaxLag(u64),
        }

        // Validate every pair first: a rejected command must not leave half of
        // its changes live (in particular not rotate requirepass and then fail).
        let mut actions = Vec::with_capacity((cmd.len() - 2) / 2);
        let mut i = 2;
        while i < cmd.len() {
            let name = cmd.get(i).expect("index in range");
            let value = cmd.get(i + 1).expect("bounds checked");
            if eq(name, b"maxmemory") {
                let Some(limit) = parse_memory(value) else {
                    return invalid_config(w, "maxmemory", value);
                };
                actions.push(Action::Memory(limit));
            } else if eq(name, b"maxmemory-policy") {
                let Ok(policy) = std::str::from_utf8(value)
                    .map_err(|_| ())
                    .and_then(|s| s.parse::<EvictionPolicy>().map_err(|_| ()))
                else {
                    return invalid_config(w, "maxmemory-policy", value);
                };
                actions.push(Action::Policy(policy));
            } else if eq(name, b"slowlog-log-slower-than") {
                let Some(value) = parse_int(value) else {
                    return not_an_integer(w);
                };
                actions.push(Action::SlowlogThreshold(value));
            } else if eq(name, b"slowlog-max-len") {
                let Some(value) = parse_int(value) else {
                    return not_an_integer(w);
                };
                if value < 0 {
                    return invalid_config(w, "slowlog-max-len", value.to_string().as_bytes());
                }
                actions.push(Action::SlowlogMax(value as usize));
            } else if eq(name, b"maxclients") {
                let Some(value) = parse_int(value) else {
                    return not_an_integer(w);
                };
                if value < 1 {
                    return invalid_config(w, "maxclients", value.to_string().as_bytes());
                }
                actions.push(Action::Maxclients(value as usize));
            } else if eq(name, b"timeout") {
                let Some(value) = parse_int(value) else {
                    return not_an_integer(w);
                };
                if value < 0 {
                    return invalid_config(w, "timeout", value.to_string().as_bytes());
                }
                actions.push(Action::Timeout(value as u64));
            } else if eq(name, b"requirepass") {
                actions.push(Action::Requirepass(value.to_vec()));
            } else if eq(name, b"replica-read-only") {
                let enabled = match std::str::from_utf8(value) {
                    Ok("yes") | Ok("true") | Ok("1") | Ok("on") => true,
                    Ok("no") | Ok("false") | Ok("0") | Ok("off") => false,
                    _ => return invalid_config(w, "replica-read-only", value),
                };
                actions.push(Action::ReplicaReadOnly(enabled));
            } else if eq(name, b"auto-aof-rewrite-percentage") {
                let Some(value) = parse_int(value) else {
                    return not_an_integer(w);
                };
                if value < 0 {
                    return invalid_config(
                        w,
                        "auto-aof-rewrite-percentage",
                        value.to_string().as_bytes(),
                    );
                }
                actions.push(Action::AutoRewritePercentage(value as u64));
            } else if eq(name, b"auto-aof-rewrite-min-size") {
                let Some(size) = parse_memory(value) else {
                    return invalid_config(w, "auto-aof-rewrite-min-size", value);
                };
                actions.push(Action::AutoRewriteMinSize(size));
            } else if eq(name, b"min-replicas-to-write") {
                let Some(value) = parse_int(value) else {
                    return not_an_integer(w);
                };
                if value < 0 {
                    return invalid_config(
                        w,
                        "min-replicas-to-write",
                        value.to_string().as_bytes(),
                    );
                }
                actions.push(Action::MinReplicasToWrite(value as usize));
            } else if eq(name, b"min-replicas-max-lag") {
                let Some(value) = parse_int(value) else {
                    return not_an_integer(w);
                };
                if value < 0 {
                    return invalid_config(w, "min-replicas-max-lag", value.to_string().as_bytes());
                }
                actions.push(Action::MinReplicasMaxLag(value as u64));
            } else if eq(name, b"appendonly")
                || eq(name, b"appendfsync")
                || eq(name, b"appendfilename")
                || eq(name, b"dir")
                || eq(name, b"dbfilename")
                || eq(name, b"save")
            {
                // These are read-only at runtime: the journal is opened once at startup,
                // and changing the file names or directory underneath it would split the
                // data set.
                return w.error(b"ERR this parameter is fixed at startup");
            } else if CONFIG_NAMES.iter().any(|n| eq(name, n.as_bytes())) {
                // Known but not runtime-settable: refuse instead of pretending the
                // write took effect.
                let msg = format!(
                    "ERR CONFIG SET '{}' requires a restart or is not supported by chilux",
                    String::from_utf8_lossy(name)
                );
                return w.error(msg.as_bytes());
            } else {
                let mut msg = Vec::with_capacity(80);
                msg.extend_from_slice(
                    b"ERR Unknown option or number of arguments for CONFIG SET - '",
                );
                msg.extend_from_slice(name);
                msg.extend_from_slice(b"'");
                return w.error(&msg);
            }
            i += 2;
        }

        for action in actions {
            match action {
                Action::Memory(limit) => db.set_memory_limit(limit),
                Action::Policy(policy) => db.set_policy(policy),
                Action::SlowlogThreshold(value) => db.set_slowlog_threshold(value),
                Action::SlowlogMax(value) => db.set_slowlog_max_len(value),
                Action::Maxclients(value) => db.set_maxclients(value),
                Action::Timeout(value) => db.set_timeout_secs(value),
                Action::Requirepass(password) => {
                    db.set_requirepass(&password);
                    // The client that just chose the password is trusted for
                    // this connection; the generation bump invalidates every
                    // session authenticated with the old password.
                    ctx.authenticated = true;
                    ctx.auth_generation = db.auth_snapshot().unwrap_or(0);
                }
                Action::ReplicaReadOnly(enabled) => db.set_replica_read_only(enabled),
                Action::AutoRewritePercentage(percentage) => {
                    if let Some(persistence) = db.persistence() {
                        persistence
                            .auto_rewrite_percentage
                            .store(percentage, Ordering::Relaxed);
                    }
                }
                Action::AutoRewriteMinSize(size) => {
                    if let Some(persistence) = db.persistence() {
                        persistence
                            .auto_rewrite_min_size
                            .store(size as u64, Ordering::Relaxed);
                    }
                }
                Action::MinReplicasToWrite(count) => db.set_min_replicas_to_write(count),
                Action::MinReplicasMaxLag(seconds) => db.set_min_replicas_max_lag(seconds),
            }
        }
        return w.ok();
    }
    if eq(sub, b"resetstat") {
        db.reset_stats();
        return w.ok();
    }
    if eq(sub, b"rewrite") {
        let Some(path) = db.config_file() else {
            return w.error(b"ERR The server is running without a config file");
        };
        let dump = db.config_dump();
        return match crate::config_file::write_atomic(&path, &dump) {
            Ok(()) => w.ok(),
            Err(err) => w.error(format!("ERR cannot write {}: {err}", path.display()).as_bytes()),
        };
    }
    let mut msg = Vec::with_capacity(64);
    msg.extend_from_slice(b"ERR Unknown subcommand or wrong number of arguments for '");
    msg.extend_from_slice(sub);
    msg.extend_from_slice(b"'. Try CONFIG HELP.");
    w.error(&msg);
}

pub(super) fn invalid_config(w: &mut Writer<'_>, name: &str, value: &[u8]) {
    let msg = format!(
        "ERR Invalid argument '{}' for CONFIG SET '{}'",
        String::from_utf8_lossy(value),
        name
    );
    w.error(msg.as_bytes());
}

pub(super) fn config_value(db: &Db, name: &str) -> Option<String> {
    let value = match name {
        "maxmemory" => db.memory_limit().to_string(),
        "maxmemory-policy" => db.policy().to_string(),
        "maxmemory-samples" => "8".to_owned(),
        "save" => String::new(),
        "appendonly" => match db.persistence() {
            Some(p) if p.aof_enabled() => "yes".to_owned(),
            _ => "no".to_owned(),
        },
        "appendfsync" => db.persistence().map_or_else(
            || "everysec".to_owned(),
            |p| {
                crate::persist::FsyncPolicy::from_u8(p.status.aof_policy.load(Ordering::Relaxed))
                    .to_string()
            },
        ),
        "appendfilename" => db.persistence().map_or_else(
            || "appendonly.aof".to_owned(),
            |p| p.cfg.appendfilename.clone(),
        ),
        "bind" => db.bind(),
        "port" => db.port().to_string(),
        "databases" => "1".to_owned(),
        "timeout" => db.timeout_secs().to_string(),
        "tcp-keepalive" => "300".to_owned(),
        "hz" => "10".to_owned(),
        "protected-mode" => "no".to_owned(),
        "daemonize" => "no".to_owned(),
        "logfile" => String::new(),
        "dir" => db
            .persistence()
            .map_or_else(|| ".".to_owned(), |p| p.cfg.dir.display().to_string()),
        "dbfilename" => db
            .persistence()
            .map_or_else(|| "dump.rdb".to_owned(), |p| p.cfg.dbfilename.clone()),
        // Never echo the credential into a reply that can reach logs, APM
        // traces or `CONFIG GET *`. A fixed marker distinguishes
        // "configured" from "disabled" without exposing the password.
        "requirepass" => {
            if db.requirepass_enabled() {
                "******".to_owned()
            } else {
                String::new()
            }
        }
        "proto-max-bulk-len" => db.proto_max_bulk_len().to_string(),
        "maxclients" => db.maxclients().to_string(),
        "client-output-buffer-limit" => db.client_output_buffer_limit().to_string(),
        "io-threads" => db.threads().to_string(),
        "list-max-listpack-size" => "128".to_owned(),
        "unixsocket" => String::new(),
        "slowlog-log-slower-than" => db.slowlog_threshold_us().to_string(),
        "slowlog-max-len" => db.slowlog_max_len().to_string(),
        // The master password is a credential: report only whether one is set.
        "masterauth" => {
            if db
                .replication()
                .is_some_and(|replication| replication.has_masterauth())
            {
                "******".to_owned()
            } else {
                String::new()
            }
        }
        "masterauth-file" => String::new(),
        "replica-read-only" => {
            if db.replica_read_only() {
                "yes".to_owned()
            } else {
                "no".to_owned()
            }
        }
        "repl-backlog-size" => db.replication().map_or_else(
            || "0".to_owned(),
            |replication| replication.backlog_size().to_string(),
        ),
        "repl-timeout" => db
            .replication()
            .map_or_else(|| "60".to_owned(), |_| "60".to_owned()),
        "max-replicas" => db.replication().map_or_else(
            || "64".to_owned(),
            |replication| replication.limits().max_replicas.to_string(),
        ),
        "repl-max-fullsync" => db.replication().map_or_else(
            || "4".to_owned(),
            |replication| replication.limits().max_fullsync.to_string(),
        ),
        "repl-pending-limit" => db.replication().map_or_else(
            || "0".to_owned(),
            |replication| replication.limits().pending_limit.to_string(),
        ),
        "min-replicas-to-write" => db.min_replicas_to_write().to_string(),
        "min-replicas-max-lag" => db.min_replicas_max_lag().to_string(),
        "threads" => db.threads().to_string(),
        "backend" => db.backend_name().to_owned(),
        "config-file" => db
            .config_file()
            .map(|path| path.display().to_string())
            .unwrap_or_default(),
        "auto-aof-rewrite-percentage" => db.persistence().map_or_else(
            || "100".to_owned(),
            |persistence| {
                persistence
                    .auto_rewrite_percentage
                    .load(Ordering::Relaxed)
                    .to_string()
            },
        ),
        "auto-aof-rewrite-min-size" => db.persistence().map_or_else(
            || (64 * 1024 * 1024).to_string(),
            |persistence| {
                persistence
                    .auto_rewrite_min_size
                    .load(Ordering::Relaxed)
                    .to_string()
            },
        ),
        _ => return None,
    };
    Some(value)
}
