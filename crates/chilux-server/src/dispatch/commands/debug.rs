//! Diagnostic commands.

use super::super::*;

pub(crate) fn cmd_debug(db: &Db, cmd: &Command<'_>, w: &mut Writer<'_>) {
    if cmd.len() < 2 {
        return arity(w, "debug");
    }
    let sub = cmd.get(1).expect("arity checked");

    if eq(sub, b"sleep") {
        if cmd.len() != 3 {
            return arity(w, "debug|sleep");
        }
        let Some(secs) = parse_float(cmd.get(2).expect("arity checked")) else {
            return w.error(b"ERR value is not a valid float");
        };
        if secs > 0.0 && secs.is_finite() {
            if !db.debug_command_enabled() {
                return w.error(b"ERR DEBUG SLEEP is disabled; start with --enable-debug-command");
            }
            std::thread::sleep(Duration::from_secs_f64(secs.min(3600.0)));
        }
        w.ok();
    } else if eq(sub, b"jmap") {
        w.ok();
    } else if eq(sub, b"set-active-expire") {
        if cmd.len() != 3 {
            return arity(w, "debug|set-active-expire");
        }
        let Some(v) = parse_int(cmd.get(2).expect("arity checked")) else {
            return w.error(b"ERR Invalid argument");
        };
        match v {
            0 => {
                db.set_active_expire(false);
                w.ok();
            }
            1 => {
                db.set_active_expire(true);
                w.ok();
            }
            _ => w.error(b"ERR Invalid argument"),
        }
    } else if eq(sub, b"object") {
        if cmd.len() != 3 {
            return arity(w, "debug|object");
        }
        let key = cmd.get(2).expect("arity checked");
        match db.get(key) {
            Some(v) => {
                let line = format!(
                    "Value at:0x0 refcount:1 encoding:raw serializedlength:{} \
                     lru:0 lru_seconds_idle:0",
                    v.len()
                );
                w.simple(line.as_bytes());
            }
            None => w.error(b"ERR no such key"),
        }
    } else {
        let mut msg = Vec::with_capacity(80);
        msg.extend_from_slice(
            b"ERR DEBUG subcommand must be one of: SLEEP, JMAP, \
                                SET-ACTIVE-EXPIRE, OBJECT",
        );
        w.error(&msg);
    }
}

pub(crate) fn cmd_reset(cmd: &Command<'_>, w: &mut Writer<'_>, ctx: &mut ConnCtx) {
    if cmd.len() != 1 {
        return arity(w, "reset");
    }
    ctx.version = RespVersion::V2;
    ctx.name.clear();
    ctx.closing = false;
    // Redis discards authentication on RESET.
    ctx.authenticated = false;
    ctx.auth_generation = 0;
    w.set_version(RespVersion::V2);
    w.simple(b"RESET");
}

pub(crate) fn cmd_time(cmd: &Command<'_>, w: &mut Writer<'_>) {
    if cmd.len() != 1 {
        return arity(w, "time");
    }
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or(Duration::ZERO);
    w.array(2);
    let mut buf = [0u8; 20];
    let secs = now.as_secs() as i64;
    w.bulk(fmt_i64(secs, &mut buf));
    let mut buf = [0u8; 20];
    w.bulk(fmt_i64(now.subsec_micros() as i64, &mut buf));
}

// ── Error replies ────────────────────────────────────────────────────────────
