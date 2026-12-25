use super::*;

#[test]
fn oom_is_reported_when_budget_is_exhausted() {
    // The budget only accounts for entry bytes (table bucket overhead is covered
    // separately by maxmemory accounting), so trigger it with a value longer than
    // 64 bytes.
    let (mut db, mut ctx) = (Db::new(64), new_ctx());
    let value = "x".repeat(100);
    let input = format!(
        "*3\r\n$3\r\nSET\r\n$1\r\nk\r\n${}\r\n{}\r\n",
        value.len(),
        value
    );
    assert_eq!(
        s(&run(&mut db, &mut ctx, input.as_bytes())),
        "-OOM command not allowed when used memory > 'maxmemory'.\r\n"
    );
    // After the over-limit write fails, the key does not exist
    assert_eq!(s(&cmd(&mut db, &mut ctx, "GET k")), "$-1\r\n");
}

// ── Concurrency correctness of the shared data plane ──────────────────────────────────────

/// Multiple threads increment the same counter concurrently: the total must be
/// exact; a single lost update means the lock is not working.
#[test]
fn shared_db_incr_is_atomic_across_threads() {
    use std::sync::Arc;
    use std::thread;

    let db = Arc::new(Db::sharded(0, 8));
    let threads: Vec<_> = (0..8)
        .map(|_| {
            let db = Arc::clone(&db);
            thread::spawn(move || {
                for _ in 0..5_000 {
                    db.incr_by(b"ctr", 1).expect("incr");
                }
            })
        })
        .collect();
    for t in threads {
        t.join().unwrap();
    }
    let v = db.get(b"ctr").expect("counter exists");
    assert_eq!(v.value(), b"40000");
}

/// One writer repeatedly overwrites the same key; readers must see a complete
/// version, never half a value.
#[test]
fn shared_db_readers_never_see_partial_values() {
    use std::sync::Arc;
    use std::thread;

    let db = Arc::new(Db::sharded(0, 7));
    let writer = {
        let db = Arc::clone(&db);
        thread::spawn(move || {
            for i in 0..20_000u32 {
                let value: &[u8] = if i % 2 == 0 { &[b'a'; 64] } else { &[b'b'; 64] };
                db.set(b"k", value, 0).expect("set");
            }
        })
    };
    let readers: Vec<_> = (0..3)
        .map(|_| {
            let db = Arc::clone(&db);
            thread::spawn(move || {
                for _ in 0..20_000 {
                    let Some(v) = db.get(b"k") else { continue };
                    let bytes = v.value().to_vec();
                    assert_eq!(bytes.len(), 64, "read half a value");
                    let all_a = bytes.iter().all(|&c| c == b'a');
                    let all_b = bytes.iter().all(|&c| c == b'b');
                    assert!(all_a || all_b, "value was torn");
                }
            })
        })
        .collect();
    writer.join().unwrap();
    for r in readers {
        r.join().unwrap();
    }
}

/// With keys spread across all segments, `len`/`exists`/`flush` still see the
/// whole database.
#[test]
fn shared_db_spans_all_segments() {
    let db = Db::sharded(0, 16);
    for i in 0..2_000u32 {
        db.set(format!("k{i}").as_bytes(), b"v", 0).expect("set");
    }
    assert_eq!(db.len(), 2_000);
    for i in 0..2_000u32 {
        assert!(db.exists(format!("k{i}").as_bytes()), "k{i} is missing");
    }
    db.flush();
    assert_eq!(db.len(), 0);
}

/// In a sharded database, expired keys are deleted in place when read; if never
/// read, they do not linger.
#[test]
fn shared_db_expires_keys_lazily() {
    let db = Db::sharded(0, 4);
    db.set(b"k", b"v", 10).expect("set");
    assert!(db.exists(b"k"));
    db.advance_ms(20);
    assert!(!db.exists(b"k"));
    assert!(db.get(b"k").is_none());
    assert_eq!(db.len(), 0);
}

// ── Expiry, eviction, memory ─────────────────────────────────────────────────

#[test]
fn set_nx_is_atomic_across_threads() {
    let db = std::sync::Arc::new(Db::sharded(0, 4));
    let wins = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let mut threads = Vec::new();
    for t in 0..8u32 {
        let db = std::sync::Arc::clone(&db);
        let wins = std::sync::Arc::clone(&wins);
        threads.push(std::thread::spawn(move || {
            for i in 0..500u32 {
                let value = format!("{t}-{i}");
                if db.set_nx(b"contended", value.as_bytes()).expect("setnx") {
                    wins.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                }
            }
        }));
    }
    for t in threads {
        t.join().expect("thread");
    }
    assert_eq!(wins.load(std::sync::atomic::Ordering::Relaxed), 1);
    assert!(!db.get(b"contended").expect("winner").value().is_empty());
}

#[test]
fn scan_finishes_after_table_growth() {
    let db = Db::new(0);
    for i in 0..400u32 {
        db.set(format!("before:{i}").as_bytes(), b"v", 0)
            .expect("set");
    }

    let mut seen = std::collections::HashSet::new();
    let (mut cursor, keys) = db.scan(0, 7);
    seen.extend(keys);
    // Force several rehashes in the middle of the scan.
    for i in 0..8_000u32 {
        db.set(format!("during:{i}").as_bytes(), b"v", 0)
            .expect("set");
    }
    loop {
        let (next, keys) = db.scan(cursor, 64);
        seen.extend(keys);
        if next == 0 {
            break;
        }
        cursor = next;
    }
    for i in 0..400u32 {
        assert!(
            seen.contains(&format!("before:{i}").into_bytes()),
            "key before:{i} was skipped by SCAN across a rehash"
        );
    }
}

#[test]
fn global_budget_evicts_from_other_segments_instead_of_oom() {
    let db = Db::sharded(90_000, 4);
    db.set_policy(EvictionPolicy::AllKeysLru);
    let seg = |key: &[u8]| (db.hash(key) as usize) % 4;

    // Find keys that land in segment 0 and segment 1.
    let mut keys0 = Vec::new();
    let mut key1 = None;
    for i in 0..10_000u32 {
        let key = format!("k{i}").into_bytes();
        match seg(&key) {
            0 if keys0.len() < 2_000 => keys0.push(key),
            1 if key1.is_none() => key1 = Some(key),
            _ => {}
        }
        if keys0.len() == 2_000 && key1.is_some() {
            break;
        }
    }
    let key1 = key1.expect("segment 1 key");
    let value = [b'x'; 100];

    for key in &keys0 {
        db.set(key, &value, 0).expect("fill segment 0");
    }
    // Segment 1 is empty. A local-only budget would have nothing to evict
    // there and return OOM; the global budget evicts from segment 0 instead.
    db.set(&key1, &value, 0)
        .expect("global eviction should make room in an empty segment");
    assert!(db.exists(&key1));
    assert!(db.memory_breakdown().total() <= 90_000 + 64 * 1024);
}

#[test]
fn maxclients_rejects_connections_above_the_limit() {
    let db = Db::new(0);
    db.set_maxclients(2);
    assert!(db.try_connection_opened());
    assert!(db.try_connection_opened());
    assert!(!db.try_connection_opened());
    assert_eq!(db.rejected_connections(), 1);
    db.connection_closed();
    assert!(db.try_connection_opened());
}
