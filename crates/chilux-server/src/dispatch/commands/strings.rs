//! String commands.

use super::super::*;

pub(crate) fn cmd_get(db: &Db, cmd: &Command<'_>, w: &mut Writer<'_>, hash: u64) {
    if cmd.len() != 2 {
        return arity(w, "get");
    }
    let key = cmd.get(1).expect("arity checked");
    match db.get_hashed(hash, key) {
        Some(v) => w.bulk(v.value()),
        None => w.null(),
    }
}

/// Expiry argument for SET.
#[derive(Debug, Clone, Copy)]
pub(crate) enum Expire {
    /// EX seconds
    Seconds(i64),
    /// PX milliseconds
    Millis(i64),
    /// EXAT Unix seconds
    AtSeconds(i64),
    /// PXAT Unix milliseconds
    AtMillis(i64),
}

pub(crate) fn cmd_set(db: &Db, cmd: &Command<'_>, w: &mut Writer<'_>, hash: u64) {
    if cmd.len() < 3 {
        return arity(w, "set");
    }
    let key = cmd.get(1).expect("arity checked");
    let value = cmd.get(2).expect("arity checked");

    let mut nx = false;
    let mut xx = false;
    let mut get = false;
    let mut keep_ttl = false;
    let mut expire: Option<Expire> = None;

    let mut i = 3;
    while i < cmd.len() {
        let opt = cmd.get(i).expect("index in range");
        if eq(opt, b"nx") {
            nx = true;
            i += 1;
        } else if eq(opt, b"xx") {
            xx = true;
            i += 1;
        } else if eq(opt, b"get") {
            get = true;
            i += 1;
        } else if eq(opt, b"keepttl") {
            keep_ttl = true;
            i += 1;
        } else if eq(opt, b"ex") || eq(opt, b"px") || eq(opt, b"exat") || eq(opt, b"pxat") {
            if expire.is_some() || i + 1 >= cmd.len() {
                return syntax_error(w);
            }
            let raw = cmd.get(i + 1).expect("bounds checked");
            let Some(n) = parse_int(raw) else {
                return not_an_integer(w);
            };
            expire = Some(if eq(opt, b"ex") {
                Expire::Seconds(n)
            } else if eq(opt, b"px") {
                Expire::Millis(n)
            } else if eq(opt, b"exat") {
                Expire::AtSeconds(n)
            } else {
                Expire::AtMillis(n)
            });
            i += 2;
        } else {
            return syntax_error(w);
        }
    }

    if (nx && xx) || (keep_ttl && expire.is_some()) {
        return syntax_error(w);
    }

    let expire_ms = match expire {
        None => None,
        Some(kind) => match resolve_expire(db, kind) {
            Some(ms) => Some(ms),
            None => return expire_error(w, "set"),
        },
    };

    // One atomic operation covers the NX/XX check, the KEEPTTL read, an expiry
    // already in the past, and the insert.
    match db.set_conditional_hashed(hash, key, value, expire_ms, keep_ttl, nx, xx, get) {
        Ok(outcome) => {
            if get {
                match outcome.old {
                    Some(value) => w.bulk(&value),
                    None => w.null(),
                }
            } else if outcome.stored {
                w.ok();
            } else {
                w.null();
            }
        }
        Err(_) => oom(w),
    }
}

pub(crate) fn cmd_setnx(db: &Db, cmd: &Command<'_>, w: &mut Writer<'_>, hash: u64) {
    if cmd.len() != 3 {
        return arity(w, "setnx");
    }
    let key = cmd.get(1).expect("arity checked");
    let value = cmd.get(2).expect("arity checked");
    match db.set_nx_hashed(hash, key, value) {
        Ok(true) => w.integer(1),
        Ok(false) => w.integer(0),
        Err(_) => oom(w),
    }
}

pub(crate) fn cmd_setex(db: &Db, cmd: &Command<'_>, w: &mut Writer<'_>, seconds: bool) {
    let name = if seconds { "setex" } else { "psetex" };
    if cmd.len() != 4 {
        return arity(w, name);
    }
    let key = cmd.get(1).expect("arity checked");
    let Some(ttl) = parse_int(cmd.get(2).expect("arity checked")) else {
        return not_an_integer(w);
    };
    let Some(expire_ms) = (if seconds {
        ttl.checked_mul(1000).and_then(|ms| db.expire_in_ms(ms))
    } else {
        db.expire_in_ms(ttl)
    }) else {
        return expire_error(w, name);
    };
    let value = cmd.get(3).expect("arity checked");
    match db.set(key, value, expire_ms) {
        Ok(_) => w.ok(),
        Err(_) => oom(w),
    }
}

pub(crate) fn cmd_getset(db: &Db, cmd: &Command<'_>, w: &mut Writer<'_>) {
    if cmd.len() != 3 {
        return arity(w, "getset");
    }
    let key = cmd.get(1).expect("arity checked");
    let value = cmd.get(2).expect("arity checked");
    match db.set(key, value, 0) {
        Ok(old) => match old {
            Some(entry) => w.bulk(entry.value()),
            None => w.null(),
        },
        Err(_) => oom(w),
    }
}

pub(crate) fn cmd_getdel(db: &Db, cmd: &Command<'_>, w: &mut Writer<'_>) {
    if cmd.len() != 2 {
        return arity(w, "getdel");
    }
    let key = cmd.get(1).expect("arity checked");
    match db.take(key) {
        Some(entry) => w.bulk(entry.value()),
        None => w.null(),
    }
}

pub(crate) fn cmd_getex(db: &Db, cmd: &Command<'_>, w: &mut Writer<'_>) {
    if cmd.len() < 2 {
        return arity(w, "getex");
    }
    let key = cmd.get(1).expect("arity checked");

    // `None` = leave the TTL unchanged; `Some(None)` = PERSIST; `Some(Some(ms))` = new expiry.
    let mut change: Option<Option<u64>> = None;
    let mut i = 2;
    while i < cmd.len() {
        let opt = cmd.get(i).expect("index in range");
        if eq(opt, b"persist") {
            if change.is_some() {
                return syntax_error(w);
            }
            change = Some(None);
            i += 1;
        } else if eq(opt, b"ex") || eq(opt, b"px") || eq(opt, b"exat") || eq(opt, b"pxat") {
            if change.is_some() || i + 1 >= cmd.len() {
                return syntax_error(w);
            }
            let Some(n) = parse_int(cmd.get(i + 1).expect("bounds checked")) else {
                return not_an_integer(w);
            };
            let kind = if eq(opt, b"ex") {
                Expire::Seconds(n)
            } else if eq(opt, b"px") {
                Expire::Millis(n)
            } else if eq(opt, b"exat") {
                Expire::AtSeconds(n)
            } else {
                Expire::AtMillis(n)
            };
            let Some(ms) = resolve_expire(db, kind) else {
                return expire_error(w, "getex");
            };
            change = Some(Some(ms));
            i += 2;
        } else {
            return syntax_error(w);
        }
    }

    let exists = match db.get(key) {
        Some(v) => {
            w.bulk(v.value());
            true
        }
        None => {
            w.null();
            false
        }
    };

    // A missing key does not change the TTL (same as Redis: reply nil, no side effects).
    if exists {
        match change {
            Some(Some(ms)) if ms <= db.now_ms() => {
                // The absolute time has passed: GETEX deletes after reading; it must not store now (0 = never expires).
                db.take(key);
            }
            Some(Some(ms)) => {
                db.set_expire_live(key, ms);
            }
            Some(None) => {
                db.set_expire_live(key, 0);
            }
            None => {}
        }
    }
}

pub(crate) fn cmd_append(db: &Db, cmd: &Command<'_>, w: &mut Writer<'_>) {
    if cmd.len() != 3 {
        return arity(w, "append");
    }
    let key = cmd.get(1).expect("arity checked");
    let suffix = cmd.get(2).expect("arity checked");
    match db.append(key, suffix) {
        Ok(len) => w.integer(len as i64),
        Err(_) => oom(w),
    }
}

pub(crate) fn cmd_strlen(db: &Db, cmd: &Command<'_>, w: &mut Writer<'_>, hash: u64) {
    if cmd.len() != 2 {
        return arity(w, "strlen");
    }
    let key = cmd.get(1).expect("arity checked");
    match db.get_hashed(hash, key) {
        Some(v) => w.integer(v.len() as i64),
        None => w.integer(0),
    }
}

pub(crate) fn cmd_del(db: &Db, cmd: &Command<'_>, w: &mut Writer<'_>) {
    if cmd.len() < 2 {
        return arity(
            w,
            if eq(cmd.name(), b"unlink") {
                "unlink"
            } else {
                "del"
            },
        );
    }
    let mut removed = 0i64;
    for i in 1..cmd.len() {
        if db.remove(cmd.get(i).expect("index in range")) {
            removed += 1;
        }
    }
    w.integer(removed);
}

pub(crate) fn cmd_exists(db: &Db, cmd: &Command<'_>, w: &mut Writer<'_>) {
    if cmd.len() < 2 {
        return arity(w, "exists");
    }
    let mut count = 0i64;
    for i in 1..cmd.len() {
        if db.exists(cmd.get(i).expect("index in range")) {
            count += 1;
        }
    }
    w.integer(count);
}

pub(crate) fn cmd_type(db: &Db, cmd: &Command<'_>, w: &mut Writer<'_>) {
    if cmd.len() != 2 {
        return arity(w, "type");
    }
    if db.exists(cmd.get(1).expect("arity checked")) {
        w.simple(b"string");
    } else {
        w.simple(b"none");
    }
}

pub(crate) fn cmd_mget(db: &Db, cmd: &Command<'_>, w: &mut Writer<'_>) {
    if cmd.len() < 2 {
        return arity(w, "mget");
    }
    w.array(cmd.len() - 1);
    for i in 1..cmd.len() {
        match db.get(cmd.get(i).expect("index in range")) {
            Some(v) => w.bulk(v.value()),
            None => w.null(),
        }
    }
}

pub(crate) fn cmd_mset(db: &Db, cmd: &Command<'_>, w: &mut Writer<'_>) {
    if cmd.len() < 3 || cmd.len() % 2 == 0 {
        return arity(w, "mset");
    }
    for pair in 1..cmd.len() / 2 + 1 {
        let key = cmd.get(pair * 2 - 1).expect("arity checked");
        let value = cmd.get(pair * 2).expect("arity checked");
        if db.set(key, value, 0).is_err() {
            return oom(w);
        }
    }
    w.ok();
}

pub(crate) fn cmd_incr(db: &Db, cmd: &Command<'_>, w: &mut Writer<'_>, delta: i64) {
    let name = if delta == 1 { "incr" } else { "decr" };
    if cmd.len() != 2 {
        return arity(w, name);
    }
    let key = cmd.get(1).expect("arity checked");
    incr_reply(db.incr_by(key, delta), w);
}

pub(crate) fn cmd_incrby(db: &Db, cmd: &Command<'_>, w: &mut Writer<'_>) {
    if cmd.len() != 3 {
        return arity(w, "incrby");
    }
    let key = cmd.get(1).expect("arity checked");
    let Some(delta) = parse_int(cmd.get(2).expect("arity checked")) else {
        return not_an_integer(w);
    };
    incr_reply(db.incr_by(key, delta), w);
}

pub(crate) fn cmd_decrby(db: &Db, cmd: &Command<'_>, w: &mut Writer<'_>) {
    if cmd.len() != 3 {
        return arity(w, "decrby");
    }
    let key = cmd.get(1).expect("arity checked");
    let Some(delta) = parse_int(cmd.get(2).expect("arity checked")) else {
        return not_an_integer(w);
    };
    let Some(neg) = delta.checked_neg() else {
        return w.error(b"ERR increment or decrement would overflow");
    };
    incr_reply(db.incr_by(key, neg), w);
}

pub(crate) fn incr_reply(result: Result<i64, IncrError>, w: &mut Writer<'_>) {
    match result {
        Ok(v) => w.integer(v),
        Err(IncrError::NotInteger) => not_an_integer(w),
        Err(IncrError::Overflow) => w.error(b"ERR increment or decrement would overflow"),
        Err(IncrError::Oom) => oom(w),
    }
}
