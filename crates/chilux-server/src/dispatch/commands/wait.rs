//! `WAIT`: block until enough replicas acknowledged the client's own write.
//!
//! The reply is deferred: the client is parked in the wait registry, and the
//! worker that owns the connection writes the reply once the condition is met
//! or the timeout expires. A timeout is never an error: the reply carries the
//! number of replicas that acknowledged in time.

use std::sync::Arc;

use super::super::*;

/// `WAIT numreplicas timeout`.
///
/// `timeout` is in milliseconds; `0` waits forever.
pub(crate) fn cmd_wait(db: &Db, cmd: &Command<'_>, w: &mut Writer<'_>, ctx: &mut ConnCtx) {
    if cmd.len() != 3 {
        return arity(w, "wait");
    }
    let Some(numreplicas) = parse_int(cmd.get(1).expect("arity checked")) else {
        return w.error(b"ERR value is not an integer or out of range");
    };
    let Some(timeout) = parse_int(cmd.get(2).expect("arity checked")) else {
        return w.error(b"ERR value is not an integer or out of range");
    };
    if numreplicas < 0 {
        return w.error(b"ERR value is not an integer or out of range");
    }
    if timeout < 0 {
        return w.error(b"ERR timeout is negative");
    }
    let numreplicas = numreplicas as usize;

    // A replica has no replicas of its own: cascading is out of scope, so the
    // number of downstream replicas is reported right away.
    if db
        .replication()
        .is_some_and(|replication| replication.is_replica())
    {
        let downstream = db
            .replication()
            .map_or(0, |replication| replication.connected_replicas());
        return w.integer(downstream as i64);
    }

    let Some(origin) = ctx.origin.clone() else {
        // Without a replication stream nothing can be acknowledged.
        return w.integer(0);
    };
    let replication = db.replication().cloned();

    // The offset the replicas must reach: the end of the client's last write.
    // It is known once the write reached the stream.
    let write_seq = origin.logged();
    let target = (origin.published() >= write_seq).then(|| origin.offset());
    if let Some(target) = target {
        let count = replication
            .as_ref()
            .map_or(0, |replication| replication.count_acks(target));
        if count >= numreplicas {
            // Ask the replicas to acknowledge, so a later wait is quick.
            if let Some(replication) = replication.as_ref() {
                replication.publish_getack();
            }
            return w.integer(count as i64);
        }
    }

    // The client waits for the reply; the worker that owns the connection
    // writes it once the condition is met.
    let Some(entry) = db.clients().get(ctx.id) else {
        return w.error(b"ERR the connection is not registered");
    };
    let deadline_ms = if timeout == 0 {
        0
    } else {
        crate::persist::wall_now_ms_u64() + timeout as u64
    };
    let entry = Arc::new(crate::wait::WaitEntry::new(
        numreplicas,
        write_seq,
        origin,
        deadline_ms,
        entry.waker,
    ));
    db.waits().register(ctx.id, Arc::clone(&entry));
    ctx.blocked = Some(entry);
    // Ask the replicas to acknowledge right away, so the wait does not have to
    // wait for the next tick.
    if let Some(replication) = replication.as_ref() {
        replication.publish_getack();
    }
}
