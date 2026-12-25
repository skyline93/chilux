use super::*;

#[test]
fn expire_family_and_ttl() {
    let (mut db, mut ctx) = (Db::new(0), new_ctx());
    assert_eq!(s(&cmd(&mut db, &mut ctx, "SET k v")), "+OK\r\n");
    assert_eq!(s(&cmd(&mut db, &mut ctx, "TTL k")), ":-1\r\n");
    assert_eq!(s(&cmd(&mut db, &mut ctx, "PTTL k")), ":-1\r\n");
    assert_eq!(s(&cmd(&mut db, &mut ctx, "TTL missing")), ":-2\r\n");

    assert_eq!(s(&cmd(&mut db, &mut ctx, "EXPIRE k 100")), ":1\r\n");
    assert_eq!(s(&cmd(&mut db, &mut ctx, "TTL k")), ":100\r\n");
    assert!(matches!(db.ttl_status(b"k"), TtlStatus::Millis(ms) if ms > 99_000));

    assert_eq!(s(&cmd(&mut db, &mut ctx, "PEXPIRE k 5000")), ":1\r\n");
    assert!(matches!(db.ttl_status(b"k"), TtlStatus::Millis(ms) if ms <= 5000));

    assert_eq!(s(&cmd(&mut db, &mut ctx, "PERSIST k")), ":1\r\n");
    assert_eq!(s(&cmd(&mut db, &mut ctx, "TTL k")), ":-1\r\n");
    assert_eq!(s(&cmd(&mut db, &mut ctx, "PERSIST k")), ":0\r\n");

    assert_eq!(s(&cmd(&mut db, &mut ctx, "EXPIRE missing 10")), ":0\r\n");

    // A negative TTL deletes immediately.
    assert_eq!(s(&cmd(&mut db, &mut ctx, "EXPIRE k -1")), ":1\r\n");
    assert_eq!(s(&cmd(&mut db, &mut ctx, "EXISTS k")), ":0\r\n");

    // The same applies to an absolute time in the past.
    assert_eq!(
        s(&cmd(&mut db, &mut ctx, "SET gone v PX 100000")),
        "+OK\r\n"
    );
    assert_eq!(s(&cmd(&mut db, &mut ctx, "EXPIREAT gone 1")), ":1\r\n");
    assert_eq!(s(&cmd(&mut db, &mut ctx, "GET gone")), "$-1\r\n");

    // A future absolute time is converted via the system clock.
    assert_eq!(s(&cmd(&mut db, &mut ctx, "SET at v")), "+OK\r\n");
    let when = crate::dispatch::wall_now_ms() + 60_000;
    assert_eq!(
        s(&cmd(&mut db, &mut ctx, &format!("PEXPIREAT at {when}"))),
        ":1\r\n"
    );
    assert!(matches!(db.ttl_status(b"at"), TtlStatus::Millis(ms) if ms > 50_000 && ms <= 60_000));
}

#[test]
fn past_absolute_expiry_deletes_immediately() {
    let (mut db, mut ctx) = (Db::new(0), new_ctx());

    // SET PXAT in the past: the key expires on write, and later reads must not see the old value.
    assert_eq!(s(&cmd(&mut db, &mut ctx, "SET k old PXAT 1")), "+OK\r\n");
    assert_eq!(s(&cmd(&mut db, &mut ctx, "EXISTS k")), ":0\r\n");
    assert_eq!(s(&cmd(&mut db, &mut ctx, "GETSET k new")), "$-1\r\n");
    assert_eq!(s(&cmd(&mut db, &mut ctx, "GET k")), "$3\r\nnew\r\n");

    // When SET ... GET overwrites an expired entry that has not been reclaimed, the old value counts as missing.
    assert_eq!(s(&cmd(&mut db, &mut ctx, "SET x old PXAT 1")), "+OK\r\n");
    assert_eq!(s(&cmd(&mut db, &mut ctx, "SET x new GET")), "$-1\r\n");
    assert_eq!(s(&cmd(&mut db, &mut ctx, "GET x")), "$3\r\nnew\r\n");

    // GETEX EXAT in the past: return the value and delete immediately.
    assert_eq!(s(&cmd(&mut db, &mut ctx, "SET y v")), "+OK\r\n");
    assert_eq!(s(&cmd(&mut db, &mut ctx, "GETEX y EXAT 1")), "$1\r\nv\r\n");
    assert_eq!(s(&cmd(&mut db, &mut ctx, "EXISTS y")), ":0\r\n");
}

#[test]
fn expire_condition_options() {
    let (mut db, mut ctx) = (Db::new(0), new_ctx());
    assert_eq!(s(&cmd(&mut db, &mut ctx, "SET k v")), "+OK\r\n");

    assert_eq!(s(&cmd(&mut db, &mut ctx, "EXPIRE k 100 NX")), ":1\r\n");
    assert_eq!(s(&cmd(&mut db, &mut ctx, "EXPIRE k 200 NX")), ":0\r\n");
    assert_eq!(s(&cmd(&mut db, &mut ctx, "EXPIRE k 200 XX")), ":1\r\n");
    assert_eq!(s(&cmd(&mut db, &mut ctx, "EXPIRE k 100 GT")), ":0\r\n");
    assert_eq!(s(&cmd(&mut db, &mut ctx, "EXPIRE k 300 GT")), ":1\r\n");
    assert_eq!(s(&cmd(&mut db, &mut ctx, "EXPIRE k 200 LT")), ":1\r\n");
    assert_eq!(s(&cmd(&mut db, &mut ctx, "EXPIRE k 400 LT")), ":0\r\n");

    assert_eq!(
        s(&cmd(&mut db, &mut ctx, "EXPIRE k 10 NX XX")),
        "-ERR NX and XX, GT or LT options at the same time are not compatible\r\n"
    );
    assert_eq!(
        s(&cmd(&mut db, &mut ctx, "EXPIRE k 10 GT LT")),
        "-ERR GT and LT options at the same time are not compatible\r\n"
    );
    assert_eq!(
        s(&cmd(&mut db, &mut ctx, "EXPIRE k 10 NX BOGUS")),
        "-ERR syntax error\r\n"
    );
    assert_eq!(
        s(&cmd(&mut db, &mut ctx, "EXPIREAT k 9223372036854775807")),
        "-ERR invalid expire time in 'expireat' command\r\n"
    );
}

#[test]
fn overwrite_and_delete_drop_timers() {
    let db = Db::new(0);
    assert_eq!(db.expires_count(), 0);
    db.set(b"k", b"v", 10_000).expect("set");
    assert_eq!(db.expires_count(), 1);
    db.set(b"k", b"v2", 0).expect("overwrite");
    assert_eq!(db.expires_count(), 0);
    db.set(b"k", b"v3", 10_000).expect("set again");
    assert_eq!(db.expires_count(), 1);
    assert!(db.persist(b"k"));
    assert_eq!(db.expires_count(), 0);

    db.set(b"k", b"v4", 10_000).expect("set once more");
    assert!(db.remove(b"k"));
    assert_eq!(db.expires_count(), 0);

    db.set(b"a", b"v", 10_000).expect("set a");
    db.set(b"b", b"v", 10_000).expect("set b");
    db.flush();
    assert_eq!(db.expires_count(), 0);
    assert_eq!(db.len(), 0);
}

#[test]
fn active_expiry_removes_due_keys() {
    let db = Db::sharded(0, 4);
    for i in 0..100u32 {
        db.set(format!("k{i}").as_bytes(), b"v", 100).expect("set");
    }
    assert_eq!(db.expires_count(), 100);

    db.advance_ms(50);
    assert_eq!(db.scan_expired_now(), 0);
    assert_eq!(db.expires_count(), 100);

    db.advance_ms(100);
    assert_eq!(db.scan_expired_now(), 100);
    assert_eq!(db.expires_count(), 0);
    assert_eq!(db.len(), 0);
    assert_eq!(db.stats().expired_keys, 100);
}

#[test]
fn disabled_active_expiry_keeps_lazy_semantics() {
    let db = Db::new(0);
    db.set(b"k", b"v", 10).expect("set");
    db.set_active_expire(false);
    db.advance_ms(100);
    assert_eq!(db.scan_expired_now(), 0);
    assert_eq!(db.len(), 1);
    assert!(db.get(b"k").is_none()); // lazy expiry still applies
    assert!(!db.active_expire_enabled());

    db.set(b"k2", b"v", 10).expect("set");
    db.set_active_expire(true);
    db.advance_ms(100);
    assert_eq!(db.scan_expired_now(), 1);
    assert!(!db.exists(b"k2"));
}

#[test]
fn eviction_keeps_library_under_budget() {
    let db = Db::new(24_000);
    db.set_policy(EvictionPolicy::AllKeysLru);
    let value = "x".repeat(100);
    for i in 0..200u32 {
        db.set(format!("k{i}").as_bytes(), value.as_bytes(), 0)
            .expect("eviction should make room");
    }
    assert!(db.len() < 200);
    assert!(db.memory_breakdown().entries >= 32 * db.len());
    let stats = db.stats();
    assert!(stats.evicted_keys > 0);
    assert_eq!(stats.expired_keys, 0);
}

#[test]
fn volatile_policy_only_evicts_ttl_keys() {
    let db = Db::new(22_000);
    db.set_policy(EvictionPolicy::VolatileLru);
    let value = "y".repeat(100);
    for i in 0..3u32 {
        db.set(format!("p{i}").as_bytes(), value.as_bytes(), 0)
            .expect("permanent key");
    }
    for i in 0..20u32 {
        db.set(format!("v{i}").as_bytes(), value.as_bytes(), 1_000_000)
            .expect("volatile key");
    }
    for i in 0..3u32 {
        assert!(
            db.exists(format!("p{i}").as_bytes()),
            "permanent key was evicted"
        );
    }
    assert!(db.stats().evicted_keys > 0);
    assert!(db.expires_count() < 20);
}

#[test]
fn memory_breakdown_counts_entries_slots_and_wheel() {
    let db = Db::new(0);
    let empty = db.memory_breakdown();
    assert_eq!(empty.entries, 0);
    assert_eq!(empty.slots, 0);
    assert!(empty.wheel > 0); // the wheel's bucket array is allocated at construction
    db.set(b"k", b"v", 10_000).expect("set");
    let b = db.memory_breakdown();
    assert_eq!(b.entries, 32 + 1 + 1);
    assert!(b.slots >= 1024 * 16);
    assert!(b.wheel >= empty.wheel);
}

#[test]
fn scan_keys_randomkey_and_rename() {
    let (mut db, mut ctx) = (Db::new(0), new_ctx());
    for i in 0..50u32 {
        assert_eq!(
            s(&cmd(&mut db, &mut ctx, &format!("SET user:{i} v"))),
            "+OK\r\n"
        );
    }
    assert_eq!(s(&cmd(&mut db, &mut ctx, "SET other v")), "+OK\r\n");

    let reply = s(&cmd(&mut db, &mut ctx, "KEYS user:*"));
    assert!(reply.starts_with("*50\r\n"), "KEYS returned {reply}");
    let reply = s(&cmd(&mut db, &mut ctx, "KEYS *"));
    assert!(reply.starts_with("*51\r\n"));

    let reply = s(&cmd(&mut db, &mut ctx, "SCAN 0 COUNT 5000"));
    assert!(
        reply.starts_with("*2\r\n$1\r\n0\r\n*51\r\n"),
        "SCAN returned {reply:?}"
    );
    let reply = s(&cmd(&mut db, &mut ctx, "SCAN 0 MATCH user:1? COUNT 5000"));
    assert!(reply.starts_with("*2\r\n$1\r\n0\r\n*10\r\n"));

    // Cursor iteration: a small COUNT returns batches, which still add up to all 50 keys.
    let mut cursor = 0;
    let mut seen = 0;
    let mut rounds = 0;
    loop {
        let (next, batch) = db.scan(cursor, 10);
        seen += batch.len();
        rounds += 1;
        if next == 0 {
            break;
        }
        cursor = next;
        assert!(rounds < 1_000, "cursor did not converge");
    }
    assert_eq!(seen, 51);
    assert!(rounds > 1);

    assert_eq!(
        s(&cmd(&mut db, &mut ctx, "SCAN abc")),
        "-ERR invalid cursor\r\n"
    );
    assert_eq!(
        s(&cmd(&mut db, &mut ctx, "SCAN 0 COUNT 0")),
        "-ERR syntax error\r\n"
    );

    let random = s(&cmd(&mut db, &mut ctx, "RANDOMKEY"));
    assert!(random.starts_with('$'));

    assert_eq!(s(&cmd(&mut db, &mut ctx, "SET a v")), "+OK\r\n");
    assert_eq!(s(&cmd(&mut db, &mut ctx, "SET b w")), "+OK\r\n");
    assert_eq!(s(&cmd(&mut db, &mut ctx, "RENAME a b")), "+OK\r\n");
    assert_eq!(s(&cmd(&mut db, &mut ctx, "GET b")), "$1\r\nv\r\n");
    assert_eq!(s(&cmd(&mut db, &mut ctx, "EXISTS a")), ":0\r\n");
    assert_eq!(
        s(&cmd(&mut db, &mut ctx, "RENAMENX a b")),
        "-ERR no such key\r\n"
    );
    assert_eq!(s(&cmd(&mut db, &mut ctx, "SET c v")), "+OK\r\n");
    assert_eq!(s(&cmd(&mut db, &mut ctx, "RENAMENX c b")), ":0\r\n");
    assert_eq!(s(&cmd(&mut db, &mut ctx, "RENAMENX c c2")), ":1\r\n");

    // Renaming to itself: Redis's RENAME returns OK, and RENAMENX treats the destination as existing and returns 0.
    assert_eq!(s(&cmd(&mut db, &mut ctx, "RENAME c2 c2")), "+OK\r\n");
    assert_eq!(s(&cmd(&mut db, &mut ctx, "RENAMENX c2 c2")), ":0\r\n");

    // RENAME preserves the TTL.
    assert_eq!(s(&cmd(&mut db, &mut ctx, "SET t v EX 100")), "+OK\r\n");
    assert_eq!(s(&cmd(&mut db, &mut ctx, "RENAME t moved")), "+OK\r\n");
    assert_eq!(s(&cmd(&mut db, &mut ctx, "TTL moved")), ":100\r\n");
}

#[test]
fn expire_gt_lt_uses_the_current_clock() {
    let db = Db::new(0);
    db.set(b"k", b"v", 0).expect("set");

    // GT only applies to keys that already have a TTL; no TTL counts as
    // infinity only for LT.
    assert!(!db.expire_conditionally(
        b"k",
        100,
        ExpireOpts {
            gt: true,
            ..Default::default()
        }
    ));
    assert!(db.expire_conditionally(
        b"k",
        100,
        ExpireOpts {
            lt: true,
            ..Default::default()
        }
    ));
    assert_eq!(db.live_expire(b"k"), 100);

    assert!(!db.expire_conditionally(
        b"k",
        50,
        ExpireOpts {
            gt: true,
            ..Default::default()
        }
    ));
    assert!(db.expire_conditionally(
        b"k",
        150,
        ExpireOpts {
            gt: true,
            ..Default::default()
        }
    ));
    assert_eq!(db.live_expire(b"k"), 150);

    assert!(!db.expire_conditionally(
        b"k",
        200,
        ExpireOpts {
            lt: true,
            ..Default::default()
        }
    ));
    assert!(db.expire_conditionally(
        b"k",
        120,
        ExpireOpts {
            lt: true,
            ..Default::default()
        }
    ));
    assert_eq!(db.live_expire(b"k"), 120);

    // NX/XX interact with the same state.
    assert!(!db.expire_conditionally(
        b"k",
        300,
        ExpireOpts {
            nx: true,
            ..Default::default()
        }
    ));
    assert!(db.expire_conditionally(
        b"k",
        300,
        ExpireOpts {
            xx: true,
            ..Default::default()
        }
    ));
}

#[test]
fn rename_moves_value_and_ttl_across_segments() {
    let db = Db::sharded(0, 4);
    let seg = |key: &[u8]| (db.hash(key) as usize) % 4;

    let mut src = None;
    let mut dst = None;
    for i in 0..1000u32 {
        let a = format!("src:{i}");
        let b = format!("dst:{i}");
        if seg(a.as_bytes()) != seg(b.as_bytes()) {
            src = Some(a.into_bytes());
            dst = Some(b.into_bytes());
            break;
        }
    }
    let (src, dst) = (
        src.expect("cross-segment pair"),
        dst.expect("cross-segment pair"),
    );

    db.set(&src, b"value", 5_000).expect("set");
    assert_eq!(db.rename(&src, &dst, false), RenameOutcome::Renamed);
    assert!(db.get(&src).is_none());
    assert_eq!(db.get(&dst).expect("destination").value(), b"value");
    assert_eq!(db.live_expire(&dst), 5_000);

    // RENAMENX leaves both keys untouched when the destination exists.
    db.set(&src, b"other", 0).expect("set");
    assert_eq!(
        db.rename(&src, &dst, true),
        RenameOutcome::DestinationExists
    );
    assert_eq!(db.get(&src).expect("source kept").value(), b"other");
    assert_eq!(db.get(&dst).expect("destination kept").value(), b"value");
}

#[test]
fn ttl_churn_does_not_leak_accounted_memory() {
    let db = Db::new(0);
    db.set(b"k", b"v", 10_000).expect("set");
    // Let the wheel's free/pending vectors reach their steady capacity first.
    for _ in 0..16 {
        assert!(db.set_expire_live(b"k", 20_000));
        assert!(db.persist(b"k"));
    }
    let baseline = db.memory_breakdown().total();

    for _ in 0..1_000 {
        assert!(db.set_expire_live(b"k", 20_000));
        assert!(db.persist(b"k"));
    }
    assert_eq!(db.memory_breakdown().total(), baseline);

    for _ in 0..16 {
        db.set(b"k", b"v", 20_000).expect("set");
        assert!(db.remove(b"k"));
        db.set(b"k", b"v", 0).expect("set");
        assert!(db.set_expire_live(b"k", 20_000));
    }
    let baseline = db.memory_breakdown().total();
    for _ in 0..1_000 {
        db.set(b"k", b"v", 20_000).expect("set");
        assert!(db.remove(b"k"));
        db.set(b"k", b"v", 0).expect("set");
        assert!(db.set_expire_live(b"k", 20_000));
    }
    assert_eq!(db.memory_breakdown().total(), baseline);
}

#[test]
fn full_sync_loading_may_exceed_maxmemory() {
    let db = Db::new(21_000);
    let value = vec![b'x'; 4096];
    db.load_runtime_set(b"big", &value, 0);
    assert_eq!(db.get(b"big").expect("stored").value().len(), 4096);
    assert!(
        db.memory_breakdown().total() > 21_000,
        "full-sync records should load over the limit"
    );
}

#[test]
fn timer_overhead_is_part_of_admission() {
    let db = Db::new(21_000);
    db.set(b"k", &[b'x'; 100], 10_000).expect("first key fits");
    assert!(db.memory_breakdown().total() <= 21_000);
    assert!(db.set(b"j", &[b'x'; 100], 10_000).is_err());
    assert!(db.memory_breakdown().total() <= 21_000);
}
