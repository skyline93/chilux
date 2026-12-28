//! Administrative commands: authentication, connection metadata, server
//! configuration and the slow log.

use super::*;

pub(super) fn cmd_auth(db: &Db, cmd: &Command<'_>, w: &mut Writer<'_>, ctx: &mut ConnCtx) {
    if cmd.len() != 2 && cmd.len() != 3 {
        return arity(w, "auth");
    }
    if !db.requirepass_enabled() {
        return w.error(
            b"ERR Client sent AUTH, but no password is set. Did you mean AUTH <username> <password>?",
        );
    }
    if cmd.len() == 3 && !eq(cmd.get(1).expect("arity checked"), b"default") {
        return w.error(b"WRONGPASS invalid username-password pair or user is disabled.");
    }
    let password = cmd.get(cmd.len() - 1).expect("arity checked");
    if let Some(generation) = db.authenticate(password) {
        ctx.authenticated = true;
        ctx.auth_generation = generation;
        w.ok();
    } else {
        w.error(b"WRONGPASS invalid username-password pair or user is disabled.");
    }
}

pub(super) fn cmd_hello(db: &Db, cmd: &Command<'_>, w: &mut Writer<'_>, ctx: &mut ConnCtx) {
    if let Some(generation) = db.auth_snapshot() {
        if ctx.authenticated && ctx.auth_generation == generation {
            // Authenticated at the current credential generation.
        } else {
            // Only a HELLO that carries an AUTH *option* can authenticate the
            // connection; a value that happens to equal "auth" (for example a
            // SETNAME argument) does not count.
            let mut j = if cmd.len() > 1 && parse_int(cmd.get(1).expect("index in range")).is_some()
            {
                2
            } else {
                1
            };
            let mut has_auth = false;
            while j < cmd.len() {
                let option = cmd.get(j).expect("index in range");
                if eq(option, b"auth") {
                    has_auth = true;
                    break;
                }
                if eq(option, b"setname") {
                    j += 2;
                } else {
                    break;
                }
            }
            if !has_auth {
                return w.error(
                    b"NOAUTH HELLO must be called with the client already authenticated, \
                  otherwise the HELLO <proto> AUTH <user> <pass> option can be used to \
                  authenticate the client and select the RESP protocol version at the same time",
                );
            }
        }
    }
    let mut proto = ctx.version;
    let mut setname: Option<&[u8]> = None;
    let mut i = 1;

    if cmd.len() > 1 {
        let Some(v) = parse_int(cmd.get(1).expect("index in range")) else {
            return w.error(b"NOPROTO unsupported protocol version");
        };
        proto = match v {
            2 => RespVersion::V2,
            3 => RespVersion::V3,
            _ => return w.error(b"NOPROTO unsupported protocol version"),
        };
        i = 2;
    }

    while i < cmd.len() {
        let opt = cmd.get(i).expect("index in range");
        if eq(opt, b"auth") {
            if i + 2 >= cmd.len() {
                return syntax_error(w);
            }
            if !db.requirepass_enabled() {
                return w.error(
                    b"ERR Client sent AUTH, but no password is set. Did you mean AUTH <username> <password>?",
                );
            }
            let user = cmd.get(i + 1).expect("bounds checked");
            let password = cmd.get(i + 2).expect("bounds checked");
            if !eq(user, b"default") {
                return w.error(b"WRONGPASS invalid username-password pair or user is disabled.");
            }
            let Some(generation) = db.authenticate(password) else {
                return w.error(b"WRONGPASS invalid username-password pair or user is disabled.");
            };
            ctx.authenticated = true;
            ctx.auth_generation = generation;
            i += 3;
        } else if eq(opt, b"setname") {
            if i + 1 >= cmd.len() {
                return syntax_error(w);
            }
            let name = cmd.get(i + 1).expect("bounds checked");
            if !valid_client_name(name) {
                return w.error(
                    b"ERR Client names cannot contain spaces, newlines or special characters.",
                );
            }
            setname = Some(name);
            i += 2;
        } else {
            return syntax_error(w);
        }
    }

    ctx.version = proto;
    if let Some(n) = setname {
        ctx.name = n.to_vec();
    }
    w.set_version(proto);

    w.map(7);
    w.bulk(b"server");
    w.bulk(b"chilux");
    w.bulk(b"version");
    w.bulk(env!("CARGO_PKG_VERSION").as_bytes());
    w.bulk(b"proto");
    w.integer(match proto {
        RespVersion::V2 => 2,
        RespVersion::V3 => 3,
    });
    w.bulk(b"id");
    w.integer(ctx.id as i64);
    w.bulk(b"mode");
    w.bulk(b"standalone");
    w.bulk(b"role");
    w.bulk(b"master");
    w.bulk(b"modules");
    w.array(0);
}

/// Client names are printable ASCII without spaces, so they cannot forge
/// fields in `CLIENT INFO` or the slow log. An empty name clears it.
fn valid_client_name(name: &[u8]) -> bool {
    name.iter().all(|byte| (0x21..=0x7e).contains(byte))
}

pub(super) fn cmd_client(db: &Db, cmd: &Command<'_>, w: &mut Writer<'_>, ctx: &mut ConnCtx) {
    if cmd.len() < 2 {
        return arity(w, "client");
    }
    let sub = cmd.get(1).expect("arity checked");

    if eq(sub, b"id") {
        if cmd.len() != 2 {
            return arity(w, "client|id");
        }
        w.integer(ctx.id as i64);
    } else if eq(sub, b"setname") {
        if cmd.len() != 3 {
            return arity(w, "client|setname");
        }
        let name = cmd.get(2).expect("arity checked");
        if !valid_client_name(name) {
            return w
                .error(b"ERR Client names cannot contain spaces, newlines or special characters.");
        }
        ctx.name = name.to_vec();
        w.ok();
    } else if eq(sub, b"getname") {
        if cmd.len() != 2 {
            return arity(w, "client|getname");
        }
        w.bulk(&ctx.name);
    } else if eq(sub, b"setinfo") {
        if cmd.len() != 4 {
            return arity(w, "client|setinfo");
        }
        w.ok();
    } else if eq(sub, b"info") {
        if cmd.len() != 2 {
            return arity(w, "client|info");
        }
        let snapshot = db.clients().snapshot(db.now_ms());
        let line = match snapshot.iter().find(|entry| entry.id == ctx.id) {
            Some(entry) => client_line(entry),
            // A context that was never registered, as in unit tests, is still
            // described from its own fields.
            None => client_line(&crate::clients::ClientSnapshot {
                id: ctx.id,
                addr: ctx.peer.clone(),
                laddr: ctx.local.clone(),
                fd: ctx.fd,
                name: ctx.name.clone(),
                age: ctx.created.elapsed().as_secs(),
                idle: ctx.last_active.elapsed().as_secs(),
                last_cmd: ctx.last_cmd.clone(),
                resp: match ctx.version {
                    RespVersion::V2 => 2,
                    RespVersion::V3 => 3,
                },
                input_len: ctx.rbuf_len,
                output_len: ctx.wbuf_len,
            }),
        };
        w.bulk(line.as_bytes());
    } else if eq(sub, b"list") {
        if cmd.len() < 2 {
            return arity(w, "client|list");
        }
        let mut wanted: Option<Vec<u64>> = None;
        let mut normal_only = false;
        let mut index = 2;
        while index < cmd.len() {
            let option = cmd.get(index).expect("index in range");
            if eq(option, b"type") {
                let Some(kind) = cmd.get(index + 1) else {
                    return syntax_error(w);
                };
                if !eq(kind, b"normal") {
                    // Only ordinary connections exist, so every other kind matches
                    // nothing. The reply is still a bulk string, like any other
                    // CLIENT LIST reply.
                    return w.bulk(b"");
                }
                normal_only = true;
                index += 2;
            } else if eq(option, b"id") {
                let ids = wanted.get_or_insert_with(Vec::new);
                while index + 1 < cmd.len() {
                    let Some(raw) = cmd.get(index + 1) else {
                        break;
                    };
                    let Some(id) = parse_int(raw) else {
                        return not_an_integer(w);
                    };
                    ids.push(id.max(0) as u64);
                    index += 1;
                }
                index += 1;
            } else {
                return syntax_error(w);
            }
        }
        let snapshot = db.clients().snapshot(db.now_ms());
        let mut lines = Vec::new();
        for entry in &snapshot {
            if let Some(ids) = &wanted {
                if !ids.contains(&entry.id) {
                    continue;
                }
            }
            if normal_only {
                // Every registered connection is an ordinary one.
            }
            lines.push(client_line(entry));
        }
        let mut out = Vec::with_capacity(lines.len() * 128);
        out.extend_from_slice(format!("{}\r\n", lines.join("\r\n")).as_bytes());
        w.bulk(&out);
    } else if eq(sub, b"kill") {
        if cmd.len() < 3 {
            return arity(w, "client|kill");
        }
        let mut filter = crate::clients::KillFilter {
            skip_me: true,
            self_id: ctx.id,
            ..crate::clients::KillFilter::default()
        };
        let mut index = 2;
        let mut legacy = true;
        while index < cmd.len() {
            let option = cmd.get(index).expect("index in range");
            if eq(option, b"id") {
                let Some(raw) = cmd.get(index + 1) else {
                    return syntax_error(w);
                };
                let Some(id) = parse_int(raw) else {
                    return not_an_integer(w);
                };
                filter.id = Some(id.max(0) as u64);
                legacy = false;
                index += 2;
            } else if eq(option, b"addr") {
                let Some(raw) = cmd.get(index + 1) else {
                    return syntax_error(w);
                };
                filter.addr = Some(String::from_utf8_lossy(raw).into_owned());
                legacy = false;
                index += 2;
            } else if eq(option, b"laddr") {
                let Some(raw) = cmd.get(index + 1) else {
                    return syntax_error(w);
                };
                filter.laddr = Some(String::from_utf8_lossy(raw).into_owned());
                legacy = false;
                index += 2;
            } else if eq(option, b"type") {
                let Some(raw) = cmd.get(index + 1) else {
                    return syntax_error(w);
                };
                filter.kind = Some(String::from_utf8_lossy(raw).into_owned());
                legacy = false;
                index += 2;
            } else if eq(option, b"maxage") {
                let Some(raw) = cmd.get(index + 1) else {
                    return syntax_error(w);
                };
                let Some(age) = parse_int(raw) else {
                    return not_an_integer(w);
                };
                filter.max_age = Some(age.max(0) as u64);
                legacy = false;
                index += 2;
            } else if eq(option, b"skipme") {
                let Some(raw) = cmd.get(index + 1) else {
                    return syntax_error(w);
                };
                filter.skip_me = match std::str::from_utf8(raw) {
                    Ok("yes") | Ok("true") | Ok("1") | Ok("on") => true,
                    Ok("no") | Ok("false") | Ok("0") | Ok("off") => false,
                    _ => return syntax_error(w),
                };
                legacy = false;
                index += 2;
            } else {
                // The legacy form: `CLIENT KILL addr:port`.
                let value = String::from_utf8_lossy(option).into_owned();
                if value.contains(':') {
                    filter.addr = Some(value);
                    legacy = false;
                    index += 1;
                } else {
                    return syntax_error(w);
                }
            }
        }
        let killed = db.clients().kill(&filter, db.now_ms());
        if legacy {
            // The legacy form answers `OK`; it never matched anything by itself.
            return w.ok();
        }
        w.integer(killed as i64);
    } else {
        let mut msg = Vec::with_capacity(96);
        msg.extend_from_slice(b"ERR Unknown subcommand or wrong number of arguments for '");
        msg.extend_from_slice(sub);
        msg.extend_from_slice(b"'. Try CLIENT HELP.");
        w.error(&msg);
    }
}

/// Commands implemented by [`dispatch`]. Keep in sync with the match arms.
const COMMANDS: &[&str] = &[
    "get",
    "set",
    "del",
    "ttl",
    "ping",
    "echo",
    "quit",
    "type",
    "mget",
    "mset",
    "incr",
    "decr",
    "time",
    "auth",
    "pttl",
    "keys",
    "scan",
    "info",
    "setnx",
    "getex",
    "setex",
    "hello",
    "debug",
    "reset",
    "append",
    "strlen",
    "exists",
    "getset",
    "getdel",
    "incrby",
    "decrby",
    "unlink",
    "psetex",
    "select",
    "client",
    "config",
    "dbsize",
    "expire",
    "rename",
    "command",
    "flushdb",
    "persist",
    "pexpire",
    "slowlog",
    "flushall",
    "expireat",
    "renamenx",
    "pexpireat",
    "randomkey",
    "psync",
    "replconf",
    "replicaof",
    "save",
    "bgsave",
    "lastsave",
    "slaveof",
];

pub(super) fn cmd_command(cmd: &Command<'_>, w: &mut Writer<'_>) {
    match cmd.get(1) {
        None => w.array(0),
        Some(sub) if eq(sub, b"count") => w.integer(COMMANDS.len() as i64),
        Some(sub) if eq(sub, b"info") => cmd_command_info(cmd, w),
        Some(sub) if eq(sub, b"docs") => w.map(0),
        Some(_) => w.array(0),
    }
}

/// `(arity, first key, last key, step)` for the implemented commands.
///
/// Arity is `-N` for commands with at least N arguments. Keyless commands use
/// `(0, 0, 0)` so clients never mistake an option for a key.
fn command_spec(name: &str) -> Option<(i64, i64, i64, i64)> {
    let spec = match name {
        // Keyless.
        "ping" => (-1, 0, 0, 0),
        "echo" => (2, 0, 0, 0),
        "quit" => (1, 0, 0, 0),
        "time" => (1, 0, 0, 0),
        "auth" => (-2, 0, 0, 0),
        "hello" => (-1, 0, 0, 0),
        "select" => (2, 0, 0, 0),
        "flushdb" | "flushall" => (-1, 0, 0, 0),
        "command" | "config" | "client" | "slowlog" | "info" | "debug" => (-1, 0, 0, 0),
        "dbsize" | "save" | "bgsave" | "bgrewriteaof" | "lastsave" | "randomkey" | "reset" => {
            (1, 0, 0, 0)
        }
        "keys" | "scan" => (-1, 0, 0, 0),
        "psync" | "replicaof" | "slaveof" => (3, 0, 0, 0),
        "replconf" => (-1, 0, 0, 0),
        // One key.
        "get" | "getdel" | "strlen" | "incr" | "decr" | "ttl" | "pttl" | "persist" | "type" => {
            (2, 1, 1, 1)
        }
        "setnx" | "getset" | "append" | "incrby" | "decrby" | "rename" | "renamenx" => (3, 1, 1, 1),
        "setex" | "psetex" => (4, 1, 1, 1),
        "set" | "getex" | "expire" | "pexpire" | "expireat" | "pexpireat" => (-3, 1, 1, 1),
        // Multiple keys.
        "del" | "unlink" | "exists" | "mget" => (-2, 1, -1, 1),
        "mset" => (-3, 1, -1, 2),
        _ => return None,
    };
    Some(spec)
}

/// Minimal `COMMAND INFO`: name, arity and key positions for implemented
/// commands, `null` for unknown names. Clients use this for capability and key
/// discovery; full per-command metadata is not maintained.
fn cmd_command_info(cmd: &Command<'_>, w: &mut Writer<'_>) {
    let names: Vec<&[u8]> = (2..cmd.len())
        .map(|i| cmd.get(i).expect("index in range"))
        .collect();
    w.array(names.len());
    for name in names {
        let known = COMMANDS
            .iter()
            .find(|candidate| eq(name, candidate.as_bytes()));
        match known {
            Some(canonical) => {
                let Some((arity, first, last, step)) = command_spec(canonical) else {
                    w.null();
                    continue;
                };
                w.array(6);
                w.bulk(canonical.as_bytes());
                w.integer(arity);
                w.array(0); // flags
                w.integer(first);
                w.integer(last);
                w.integer(step);
            }
            None => w.null(),
        }
    }
}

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
    "threads",
    "backend",
    "config-file",
    "auto-aof-rewrite-percentage",
    "auto-aof-rewrite-min-size",
];

pub(super) fn cmd_slowlog(db: &Db, cmd: &Command<'_>, w: &mut Writer<'_>) {
    if cmd.len() < 2 {
        return arity(w, "slowlog");
    }
    let sub = cmd.get(1).expect("arity checked");
    if eq(sub, b"get") {
        if cmd.len() > 3 {
            return arity(w, "slowlog|get");
        }
        let count = match cmd.get(2) {
            None => 10,
            Some(raw) => match parse_int(raw) {
                Some(n) if n < 0 => usize::MAX,
                Some(n) => n as usize,
                None => return not_an_integer(w),
            },
        };
        let entries = db.slowlog_entries(count);
        w.array(entries.len());
        for entry in entries {
            w.array(6);
            w.integer(entry.id as i64);
            w.integer(entry.timestamp as i64);
            w.integer(entry.duration_us as i64);
            w.array(entry.args.len());
            for arg in &entry.args {
                w.bulk(arg);
            }
            w.bulk(entry.peer.as_bytes());
            w.bulk(entry.name.as_bytes());
        }
        return;
    }
    if eq(sub, b"len") {
        if cmd.len() != 2 {
            return arity(w, "slowlog|len");
        }
        return w.integer(db.slowlog_len() as i64);
    }
    if eq(sub, b"reset") {
        if cmd.len() != 2 {
            return arity(w, "slowlog|reset");
        }
        db.slowlog_reset();
        return w.ok();
    }
    if eq(sub, b"help") {
        let help: [&[u8]; 4] = [
            b"SLOWLOG GET [count] -- Return the slow log entries, newest first.",
            b"SLOWLOG LEN -- Return the number of entries.",
            b"SLOWLOG RESET -- Clear the slow log.",
            b"SLOWLOG HELP -- Show this help.",
        ];
        w.array(help.len());
        for line in help {
            w.simple(line);
        }
        return;
    }
    let mut msg = Vec::with_capacity(80);
    msg.extend_from_slice(b"ERR Unknown subcommand or wrong number of arguments for '");
    msg.extend_from_slice(sub);
    msg.extend_from_slice(b"'. Try SLOWLOG HELP.");
    w.error(&msg);
}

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

/// One line of `CLIENT LIST`, in the Redis field format.
fn client_line(entry: &crate::clients::ClientSnapshot) -> String {
    let command = if entry.last_cmd.is_empty() {
        "NULL".to_owned()
    } else {
        String::from_utf8_lossy(&entry.last_cmd).into_owned()
    };
    format!(
        "id={} addr={} laddr={} fd={} name={} age={} idle={} flags=N db=0 \
         sub=0 psub=0 ssub=0 multi=-1 qbuf={} qbuf-free=0 argv-mem=0 multi-mem=0 \
         rbs={} rbp=0 obl={} oll=0 omem={} tot-mem={} events=r cmd={} \
         user=default redir=-1 resp={} lib-name= lib-ver=",
        entry.id,
        entry.addr,
        entry.laddr,
        entry.fd,
        String::from_utf8_lossy(&entry.name),
        entry.age,
        entry.idle,
        entry.input_len,
        entry.input_len,
        entry.output_len,
        entry.output_len,
        entry.output_len,
        command,
        entry.resp,
    )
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
