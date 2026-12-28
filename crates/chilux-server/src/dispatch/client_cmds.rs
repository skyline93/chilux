//! The `CLIENT` command: connection metadata, listing and killing.

use super::*;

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
