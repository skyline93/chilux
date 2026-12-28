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
pub(super) fn valid_client_name(name: &[u8]) -> bool {
    name.iter().all(|byte| (0x21..=0x7e).contains(byte))
}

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
