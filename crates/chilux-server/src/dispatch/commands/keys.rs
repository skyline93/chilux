//! Key, expiry and scan commands.

use super::super::*;

pub(crate) fn cmd_dbsize(db: &Db, cmd: &Command<'_>, w: &mut Writer<'_>) {
    if cmd.len() != 1 {
        return arity(w, "dbsize");
    }
    w.integer(db.len() as i64);
}

pub(crate) fn cmd_flush(db: &Db, cmd: &Command<'_>, w: &mut Writer<'_>, name: &str) {
    if cmd.len() > 2 {
        return arity(w, name);
    }
    if let Some(mode) = cmd.get(1) {
        // The flush is synchronous either way; accept the Redis modifiers but
        // reject everything else so a typo cannot destroy the keyspace.
        if !eq(mode, b"async") && !eq(mode, b"sync") {
            return syntax_error(w);
        }
    }
    db.flush();
    w.ok();
}

/// Time unit for the EXPIRE family.
#[derive(Debug, Clone, Copy)]
pub(crate) enum ExpireUnit {
    /// Relative seconds.
    Seconds,
    /// Relative milliseconds.
    Millis,
    /// Unix seconds.
    AtSeconds,
    /// Unix milliseconds.
    AtMillis,
}

impl ExpireUnit {
    fn name(self) -> &'static str {
        match self {
            Self::Seconds => "expire",
            Self::Millis => "pexpire",
            Self::AtSeconds => "expireat",
            Self::AtMillis => "pexpireat",
        }
    }
}

pub(crate) fn cmd_expire(db: &Db, cmd: &Command<'_>, w: &mut Writer<'_>, unit: ExpireUnit) {
    let name = unit.name();
    if cmd.len() < 3 {
        return arity(w, name);
    }
    let key = cmd.get(1).expect("arity checked");
    let Some(raw) = parse_int(cmd.get(2).expect("arity checked")) else {
        return not_an_integer(w);
    };

    let mut opts = ExpireOpts::default();
    let mut i = 3;
    while i < cmd.len() {
        let opt = cmd.get(i).expect("index in range");
        if eq(opt, b"nx") {
            opts.nx = true;
        } else if eq(opt, b"xx") {
            opts.xx = true;
        } else if eq(opt, b"gt") {
            opts.gt = true;
        } else if eq(opt, b"lt") {
            opts.lt = true;
        } else {
            return syntax_error(w);
        }
        i += 1;
    }
    if opts.nx && (opts.xx || opts.gt || opts.lt) {
        return w.error(b"ERR NX and XX, GT or LT options at the same time are not compatible");
    }
    if opts.gt && opts.lt {
        return w.error(b"ERR GT and LT options at the same time are not compatible");
    }

    let now = db.now_ms();
    let when = match unit {
        ExpireUnit::Millis => {
            if raw <= 0 {
                now
            } else {
                now.saturating_add(raw as u64)
            }
        }
        ExpireUnit::Seconds => {
            let Some(ms) = raw.checked_mul(1000) else {
                return expire_error(w, name);
            };
            if ms <= 0 {
                now
            } else {
                now.saturating_add(ms as u64)
            }
        }
        ExpireUnit::AtMillis => db.expire_at_unix_ms_raw(raw),
        ExpireUnit::AtSeconds => {
            let Some(ms) = raw.checked_mul(1000) else {
                return expire_error(w, name);
            };
            db.expire_at_unix_ms_raw(ms)
        }
    };

    w.integer(db.expire_conditionally(key, when, opts) as i64);
}

pub(crate) fn cmd_ttl(db: &Db, cmd: &Command<'_>, w: &mut Writer<'_>, millis: bool) {
    let name = if millis { "pttl" } else { "ttl" };
    if cmd.len() != 2 {
        return arity(w, name);
    }
    match db.ttl_status(cmd.get(1).expect("arity checked")) {
        TtlStatus::Missing => w.integer(-2),
        TtlStatus::NoExpire => w.integer(-1),
        TtlStatus::Millis(ms) => {
            let value = if millis {
                ms as i64
            } else {
                (ms.saturating_add(500) / 1000) as i64
            };
            w.integer(value)
        }
    }
}

pub(crate) fn cmd_persist(db: &Db, cmd: &Command<'_>, w: &mut Writer<'_>) {
    if cmd.len() != 2 {
        return arity(w, "persist");
    }
    w.integer(db.persist(cmd.get(1).expect("arity checked")) as i64);
}

pub(crate) fn cmd_rename(db: &Db, cmd: &Command<'_>, w: &mut Writer<'_>, nx: bool) {
    let name = if nx { "renamenx" } else { "rename" };
    if cmd.len() != 3 {
        return arity(w, name);
    }
    let src = cmd.get(1).expect("arity checked");
    let dst = cmd.get(2).expect("arity checked");
    match db.rename(src, dst, nx) {
        RenameOutcome::Renamed => {
            if nx {
                w.integer(1);
            } else {
                w.ok();
            }
        }
        RenameOutcome::DestinationExists => w.integer(0),
        RenameOutcome::NoSource => w.error(b"ERR no such key"),
        RenameOutcome::Oom => oom(w),
    }
}

pub(crate) fn cmd_randomkey(db: &Db, cmd: &Command<'_>, w: &mut Writer<'_>) {
    if cmd.len() != 1 {
        return arity(w, "randomkey");
    }
    match db.random_key() {
        Some(key) => w.bulk(&key),
        None => w.null(),
    }
}

pub(crate) fn cmd_keys(db: &Db, cmd: &Command<'_>, w: &mut Writer<'_>) {
    if cmd.len() != 2 {
        return arity(w, "keys");
    }
    let pattern = cmd.get(1).expect("arity checked");
    let keys = db.keys();
    let matched: Vec<&[u8]> = keys
        .iter()
        .map(Vec::as_slice)
        .filter(|k| glob_match(pattern, k))
        .collect();
    w.array(matched.len());
    for key in matched {
        w.bulk(key);
    }
}

pub(crate) fn cmd_scan(db: &Db, cmd: &Command<'_>, w: &mut Writer<'_>) {
    if cmd.len() < 2 {
        return arity(w, "scan");
    }
    let Some(cursor) = parse_u64(cmd.get(1).expect("arity checked")) else {
        return w.error(b"ERR invalid cursor");
    };

    let mut pattern: &[u8] = b"*";
    let mut count = 10usize;
    let mut type_filter: Option<&[u8]> = None;
    let mut i = 2;
    while i < cmd.len() {
        let opt = cmd.get(i).expect("index in range");
        if eq(opt, b"match") {
            if i + 1 >= cmd.len() {
                return syntax_error(w);
            }
            pattern = cmd.get(i + 1).expect("bounds checked");
            i += 2;
        } else if eq(opt, b"count") {
            if i + 1 >= cmd.len() {
                return syntax_error(w);
            }
            let Some(n) = parse_int(cmd.get(i + 1).expect("bounds checked")) else {
                return not_an_integer(w);
            };
            if n < 1 {
                return syntax_error(w);
            }
            count = n.min(1_000_000) as usize;
            i += 2;
        } else if eq(opt, b"type") {
            if i + 1 >= cmd.len() {
                return syntax_error(w);
            }
            type_filter = Some(cmd.get(i + 1).expect("bounds checked"));
            i += 2;
        } else {
            return syntax_error(w);
        }
    }

    let (next, keys) = db.scan(cursor, count);
    let matches_type = type_filter.is_none_or(|t| eq(t, b"string"));
    let mut out = Vec::with_capacity(keys.len());
    for key in keys {
        if matches_type && glob_match(pattern, &key) {
            out.push(key);
        }
    }

    let mut buf = [0u8; 20];
    w.array(2);
    w.bulk(fmt_u64(next, &mut buf));
    w.array(out.len());
    for key in &out {
        w.bulk(key);
    }
}
