//! Persistence and replication commands.

use super::super::*;

pub(crate) fn cmd_save(db: &Db, cmd: &Command<'_>, w: &mut Writer<'_>) {
    if cmd.len() != 1 {
        return arity(w, "save");
    }
    let Some(persistence) = db.persistence() else {
        return w.error(b"ERR persistence is not configured");
    };
    let started = std::time::Instant::now();
    match crate::persist::write_snapshot(db, &persistence.cfg) {
        Ok(_) => {
            record_save(
                &persistence.status,
                started.elapsed().as_millis() as u64,
                true,
            );
            w.ok();
        }
        Err(err) => {
            record_save(
                &persistence.status,
                started.elapsed().as_millis() as u64,
                false,
            );
            w.error(format!("ERR {err}").as_bytes());
        }
    }
}

pub(crate) fn cmd_bgsave(db: &Db, cmd: &Command<'_>, w: &mut Writer<'_>) {
    if cmd.len() != 1 {
        return arity(w, "bgsave");
    }
    let Some(persistence) = db.persistence() else {
        return w.error(b"ERR persistence is not configured");
    };
    if persistence
        .status
        .bgsave_in_progress
        .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
        .is_err()
    {
        return w.error(b"ERR Background save already in progress");
    }
    let Some(db) = persistence.db() else {
        persistence
            .status
            .bgsave_in_progress
            .store(false, Ordering::Release);
        return w.error(b"ERR persistence is not ready");
    };
    struct FlagGuard(Arc<crate::persist::PersistStatus>);
    impl Drop for FlagGuard {
        fn drop(&mut self) {
            self.0.bgsave_in_progress.store(false, Ordering::Release);
        }
    }

    let cfg = persistence.cfg.clone();
    let status = Arc::clone(&persistence.status);
    let flag = Arc::clone(&persistence.status);
    let spawned = std::thread::Builder::new()
        .name("chilux-bgsave".into())
        .spawn(move || {
            // Clears the in-progress flag on both normal return and unwind.
            let _guard = FlagGuard(Arc::clone(&status));
            let started = std::time::Instant::now();
            let ok = crate::persist::write_snapshot(&db, &cfg).is_ok();
            record_save(&status, started.elapsed().as_millis() as u64, ok);
        });
    if spawned.is_err() {
        flag.bgsave_in_progress.store(false, Ordering::Release);
        return w.error(b"ERR cannot start background save");
    }
    w.simple(b"Background saving started");
}

pub(crate) fn cmd_bgrewriteaof(db: &Db, cmd: &Command<'_>, w: &mut Writer<'_>) {
    if cmd.len() != 1 {
        return arity(w, "bgrewriteaof");
    }
    let Some(persistence) = db.persistence().cloned() else {
        return w.error(b"ERR persistence is not configured");
    };
    if !persistence.aof_enabled() {
        return w.error(b"ERR the append-only journal is not enabled");
    }
    if persistence
        .status
        .aof_rewrite_in_progress
        .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
        .is_err()
    {
        return w.error(b"ERR Background append only file rewriting already in progress");
    }
    // The rewrite runs in its own thread; the reply says it started. The
    // in-progress flag is claimed here, before the reply, so an immediate
    // INFO from the client already sees the rewrite as running.
    let worker = std::sync::Arc::clone(&persistence);
    let spawned = std::thread::Builder::new()
        .name("chilux-aof-rewrite".into())
        .spawn(move || {
            if let Err(err) = worker.run_claimed_rewrite() {
                eprintln!("chilux: append-only rewrite failed: {err}");
            }
        });
    match spawned {
        Ok(_) => w.simple(b"Background append only file rewriting started"),
        Err(_) => {
            persistence
                .status
                .aof_rewrite_in_progress
                .store(false, Ordering::Release);
            w.error(b"ERR cannot start the append-only rewrite")
        }
    }
}

pub(crate) fn record_save(status: &crate::persist::PersistStatus, duration_ms: u64, ok: bool) {
    status.last_save_ok.store(ok, Ordering::Relaxed);
    status.last_save_ms.store(duration_ms, Ordering::Relaxed);
    if ok {
        status.saves.fetch_add(1, Ordering::Relaxed);
        status.last_save_unix.store(
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map_or(0, |d| d.as_secs()),
            Ordering::Relaxed,
        );
    }
}

pub(crate) fn cmd_lastsave(db: &Db, cmd: &Command<'_>, w: &mut Writer<'_>) {
    if cmd.len() != 1 {
        return arity(w, "lastsave");
    }
    let last = db
        .persistence()
        .map_or(0, |p| p.status.last_save_unix.load(Ordering::Relaxed));
    w.integer(last as i64);
}

pub(crate) fn cmd_replicaof(db: &Db, cmd: &Command<'_>, w: &mut Writer<'_>) {
    if cmd.len() != 3 {
        return arity(w, "replicaof");
    }
    let Some(replication) = db.replication().cloned() else {
        return w.error(b"ERR replication is not configured");
    };
    let host = cmd.get(1).expect("arity checked");
    let port = cmd.get(2).expect("arity checked");
    if eq(host, b"no") && eq(port, b"one") {
        replication.replicaof_no_one();
        return w.ok();
    }
    let Some(port) = parse_int(port).and_then(|p| u16::try_from(p).ok()) else {
        return w.error(b"ERR Invalid master port");
    };
    let host = String::from_utf8_lossy(host).into_owned();
    match replication.replicaof(&host, port) {
        Ok(()) => w.ok(),
        Err(err) => w.error(format!("ERR {err}").as_bytes()),
    }
}

pub(crate) fn cmd_psync(db: &Db, cmd: &Command<'_>, w: &mut Writer<'_>, ctx: &mut ConnCtx) {
    if cmd.len() != 3 {
        return arity(w, "psync");
    }
    if db.replication().is_none() {
        return w.error(b"ERR replication is not configured");
    }
    let replid = String::from_utf8_lossy(cmd.get(1).expect("arity checked")).into_owned();
    let Some(offset) = parse_int(cmd.get(2).expect("arity checked")) else {
        return w.error(b"ERR value is not an integer or out of range");
    };
    ctx.psync = Some(PsyncRequest { replid, offset });
}

pub(crate) fn cmd_replconf(cmd: &Command<'_>, w: &mut Writer<'_>, ctx: &mut ConnCtx) {
    if cmd.len() < 3 {
        return arity(w, "replconf");
    }
    // Replicas send `REPLCONF listening-port` / `capa` before PSYNC and `ACK` on the
    // replication link afterwards. The announced port is reported in
    // `INFO replication`; the acknowledgement is handled by the link itself.
    if eq(cmd.get(1).expect("arity checked"), b"listening-port") {
        if let Some(port) =
            parse_int(cmd.get(2).expect("arity checked")).and_then(|port| u16::try_from(port).ok())
        {
            ctx.listening_port = port;
        }
    }
    w.ok();
}
