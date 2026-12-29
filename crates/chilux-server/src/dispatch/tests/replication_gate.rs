//! The write gate: a master that lost its replicas refuses writes.
//!
//! `min-replicas-to-write` asks for a number of replicas that acknowledged
//! recently. Without one the gate is off, and reads and administrative
//! commands are never gated.

use super::*;

#[test]
fn the_gate_is_off_by_default() {
    let db = Db::new(0);
    let mut ctx = new_ctx();
    assert_eq!(s(&cmd(&db, &mut ctx, "SET k v")), "+OK\r\n");
}

#[test]
fn writes_are_refused_when_no_replica_is_connected() {
    let db = Db::new(0);
    db.set_min_replicas_to_write(1);
    let mut ctx = new_ctx();
    assert_eq!(
        s(&cmd(&db, &mut ctx, "SET k v")),
        "-NOREPLICAS Not enough good replicas to write.\r\n"
    );
    // The refused write did not change the data set.
    assert_eq!(s(&cmd(&db, &mut ctx, "GET k")), "$-1\r\n");
}

#[test]
fn reads_are_never_gated() {
    let db = Db::new(0);
    db.set_min_replicas_to_write(2);
    let mut ctx = new_ctx();
    assert_eq!(s(&cmd(&db, &mut ctx, "GET missing")), "$-1\r\n");
    assert_eq!(s(&cmd(&db, &mut ctx, "DBSIZE")), ":0\r\n");
}

#[test]
fn the_gate_can_be_relaxed_at_runtime() {
    let db = Db::new(0);
    let mut ctx = new_ctx();
    db.set_min_replicas_to_write(1);
    assert!(s(&cmd(&db, &mut ctx, "SET k v")).starts_with("-NOREPLICAS"));
    db.set_min_replicas_to_write(0);
    assert_eq!(s(&cmd(&db, &mut ctx, "SET k v")), "+OK\r\n");
}
