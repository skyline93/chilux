use super::*;

fn entry(table: &Table, key: &[u8], value: &[u8], expire_ms: u64) -> Entry {
    Entry::new(table.hash(key), key, value, expire_ms)
}

#[test]
fn insert_get_remove_round_trip() {
    let mut t = Table::new(0);
    let h = t.hash(b"k");
    assert!(t.get(h, b"k").is_none());

    assert!(t.insert(entry(&t, b"k", b"v1", 0)).unwrap().is_none());
    assert_eq!(t.get(h, b"k").unwrap().value(), b"v1");
    assert_eq!(t.len(), 1);

    let old = t.insert(entry(&t, b"k", b"v2", 0)).unwrap().unwrap();
    assert_eq!(old.value(), b"v1");
    assert_eq!(t.get(h, b"k").unwrap().value(), b"v2");
    assert_eq!(t.len(), 1);

    let removed = t.remove(h, b"k").unwrap();
    assert_eq!(removed.value(), b"v2");
    assert!(t.get(h, b"k").is_none());
    assert!(t.is_empty());
}

#[test]
fn memory_accounting_tracks_overwrite_and_remove() {
    let mut t = Table::new(0);
    t.insert(entry(&t, b"key", b"value", 0)).unwrap();
    let after_first = t.memory_used();
    assert_eq!(after_first, crate::ENTRY_HEADER_LEN + 3 + 5);

    t.insert(entry(&t, b"key", b"longer value", 0)).unwrap();
    assert_eq!(t.memory_used(), crate::ENTRY_HEADER_LEN + 3 + 12);

    let removed = t.remove(t.hash(b"key"), b"key").unwrap();
    drop(removed);
    assert_eq!(t.memory_used(), 0);
}

#[test]
fn budget_rejects_inserts_that_do_not_fit() {
    let mut t = Table::new(64);
    let big = Entry::new(t.hash(b"k"), b"k", &[0u8; 100], 0);
    let back = t.insert(big).unwrap_err();
    assert_eq!(back.value().len(), 100);
    assert_eq!(t.memory_used(), 0);
    assert!(t.is_empty());
}

#[test]
fn overwrite_can_shrink_without_tripping_budget() {
    // The limit covers the slot array (16 KiB once the table grows) too.
    let mut t = Table::new(64 * 1024);
    t.insert(entry(&t, b"k", &[1; 20], 0)).unwrap();
    assert!(t.insert(entry(&t, b"k", b"x", 0)).is_ok());
    assert_eq!(t.memory_used(), crate::ENTRY_HEADER_LEN + 1 + 1);
}

#[test]
fn many_keys_and_clear() {
    let mut t = Table::new(0);
    for i in 0..10_000u32 {
        let key = i.to_be_bytes();
        t.insert(entry(&t, &key, b"v", 0)).unwrap();
    }
    assert_eq!(t.len(), 10_000);
    assert!(t.memory_used() > 0);
    t.clear();
    assert!(t.is_empty());
    assert_eq!(t.memory_used(), 0);
}

#[test]
fn set_expire_updates_existing_entry_only() {
    let mut t = Table::new(0);
    let h = t.hash(b"k");
    assert!(!t.set_expire(h, b"k", 10));
    t.insert(entry(&t, b"k", b"v", 0)).unwrap();
    assert!(t.set_expire(h, b"k", 10));
    assert_eq!(t.get(h, b"k").unwrap().expire_ms(), 10);
}

#[test]
fn iter_yields_every_entry() {
    let mut t = Table::new(0);
    for i in 0..100u32 {
        let key = i.to_be_bytes();
        t.insert(entry(&t, &key, b"v", 0)).unwrap();
    }
    let mut seen = 0;
    for e in t.iter() {
        assert_eq!(e.value(), b"v");
        seen += 1;
    }
    assert_eq!(seen, 100);
}

#[test]
fn remove_keeps_probe_chains_intact() {
    // Force collisions: give multiple keys the same hash and verify that
    // deletion-time relocation loses no key.
    let mut t = Table::new(0);
    let keys: Vec<[u8; 4]> = (0..200u32).map(|i| i.to_be_bytes()).collect();
    for k in &keys {
        t.insert(Entry::new(42, k, b"v", 0)).unwrap();
    }
    assert_eq!(t.len(), 200);
    for k in &keys {
        assert!(t.get(42, k).is_some(), "key {k:?} lost after insert");
    }
    for (i, k) in keys.iter().enumerate() {
        let removed = t.remove(42, k).expect("present");
        assert_eq!(removed.value(), b"v");
        assert_eq!(t.len(), 199 - i);
        for rest in &keys[i + 1..] {
            assert!(t.get(42, rest).is_some(), "key {rest:?} lost after remove");
        }
    }
    assert!(t.is_empty());
}

#[test]
fn grows_and_rehashes_all_keys() {
    let mut t = Table::new(0);
    let n = 5_000u32; // exceeds 5/8 of the initial 1024 slots, so growth is guaranteed
    for i in 0..n {
        let key = i.to_be_bytes();
        t.insert(entry(&t, &key, b"payload", 0)).unwrap();
    }
    assert_eq!(t.len(), n as usize);
    assert!(t.slots.len() > n as usize);
    for i in 0..n {
        let key = i.to_be_bytes();
        let h = t.hash(&key);
        assert_eq!(t.get(h, &key).expect("rehash lost key").value(), b"payload");
    }
}

#[test]
fn delete_then_reinsert_same_key() {
    let mut t = Table::new(0);
    let h = t.hash(b"k");
    t.insert(Entry::new(h, b"k", b"v1", 0)).unwrap();
    t.remove(h, b"k").unwrap();
    t.insert(Entry::new(h, b"k", b"v2", 0)).unwrap();
    assert_eq!(t.get(h, b"k").unwrap().value(), b"v2");
    assert_eq!(t.len(), 1);
}

#[test]
fn entry_timer_handle_is_stored_per_entry() {
    let mut t = Table::new(0);
    let h = t.hash(b"k");
    assert!(!t.set_entry_timer(h, b"k", Some(3)));
    t.insert(entry(&t, b"k", b"v", 0)).unwrap();
    assert!(t.set_entry_timer(h, b"k", Some(3)));
    assert_eq!(t.get(h, b"k").unwrap().timer(), Some(3));
    assert!(t.set_entry_timer(h, b"k", None));
    assert_eq!(t.get(h, b"k").unwrap().timer(), None);
}

#[test]
fn slot_bytes_accounts_for_capacity() {
    let mut t = Table::new(0);
    assert_eq!(t.slot_bytes(), 0);
    t.insert(entry(&t, b"k", b"v", 0)).unwrap();
    assert!(t.slot_bytes() >= t.slot_count() * core::mem::size_of::<Slot>());
    assert_eq!(
        t.slot_bytes(),
        t.slot_count() * core::mem::size_of::<Slot>()
    );
}

#[test]
fn eviction_disabled_removes_nothing() {
    let mut t = Table::new(0);
    t.insert(entry(&t, b"k", b"v", 0)).unwrap();
    assert!(t.evict(EvictionPolicy::NoEviction, 10, 8).is_none());
    assert_eq!(t.len(), 1);
}

#[test]
fn allkeys_lru_evicts_oldest_sample() {
    let mut t = Table::new(0);
    for i in 0..100u32 {
        let key = i.to_be_bytes();
        let mut e = entry(&t, &key, b"v", 0);
        e.set_lru(100);
        t.insert(e).unwrap();
    }
    let old_key = 77u32.to_be_bytes();
    let h = t.hash(&old_key);
    // Modify the header's lru field directly; the table only exposes mutable
    // entries through remove/reinsert.
    let mut e = t.remove(h, &old_key).unwrap();
    e.set_lru(1);
    t.insert(e).unwrap();
    assert_eq!(t.len(), 100);

    let evicted = t
        .evict(EvictionPolicy::AllKeysLru, 150, 100_000)
        .expect("evict");
    assert_eq!(evicted.key(), old_key);
    assert_eq!(t.len(), 99);
    assert_eq!(t.memory_used(), 99 * (crate::ENTRY_HEADER_LEN + 4 + 1));
}

#[test]
fn lru_clock_survives_past_256_seconds() {
    // The old 8-bit clock wrapped every 256 s and made an idle entry look
    // newer than a recently used one. With a 32-bit clock the difference is
    // real at t=300: lru 10 is 290 s old, lru 200 is 100 s old.
    let mut t = Table::new(0);
    let old_key = b"old".to_vec();
    let mut old = entry(&t, &old_key, b"v", 0);
    old.set_lru(10);
    t.insert(old).unwrap();
    let mut recent = entry(&t, b"recent", b"v", 0);
    recent.set_lru(200);
    t.insert(recent).unwrap();

    let evicted = t
        .evict(EvictionPolicy::AllKeysLru, 300, 100_000)
        .expect("evict");
    assert_eq!(evicted.key(), old_key.as_slice());
}

#[test]
fn volatile_policy_without_ttl_keys_does_not_scan() {
    // No TTLs: eviction must fail immediately instead of walking the table.
    let mut t = Table::new(0);
    for i in 0..100u32 {
        t.insert(entry(&t, &i.to_be_bytes(), b"v", 0)).unwrap();
    }
    assert!(t.evict(EvictionPolicy::VolatileLru, 0, 100_000).is_none());
    assert_eq!(t.len(), 100);
    assert_eq!(t.volatile_len(), 0);
}

#[test]
fn volatile_lru_only_touches_keys_with_ttl() {
    let mut t = Table::new(0);
    for i in 0..50u32 {
        let key = i.to_be_bytes();
        let expire = if i % 5 == 0 { 10_000 } else { 0 };
        let mut e = entry(&t, &key, b"v", expire);
        e.set_lru(10);
        t.insert(e).unwrap();
    }
    for _ in 0..10 {
        let evicted = t
            .evict(EvictionPolicy::VolatileLru, 20, 100_000)
            .expect("volatile entry");
        assert!(evicted.header().has_expire());
    }
    assert_eq!(t.len(), 40);
    // The remaining volatile keys are exhausted, so another eviction should
    // return None.
    assert!(t.evict(EvictionPolicy::VolatileLru, 20, 8).is_none());
}

#[test]
fn volatile_ttl_prefers_earliest_expiry() {
    let mut t = Table::new(0);
    for i in 0..20u32 {
        let key = i.to_be_bytes();
        t.insert(entry(&t, &key, b"v", 1_000 + u64::from(i)))
            .unwrap();
    }
    let evicted = t
        .evict(EvictionPolicy::VolatileTtl, 0, 100_000)
        .expect("evict");
    assert_eq!(evicted.expire_ms(), 1_000);
}

#[test]
fn allkeys_random_evicts_something() {
    let mut t = Table::new(0);
    for i in 0..10u32 {
        t.insert(entry(&t, &i.to_be_bytes(), b"v", 0)).unwrap();
    }
    assert!(t.evict(EvictionPolicy::AllKeysRandom, 0, 1).is_some());
    assert_eq!(t.len(), 9);
}

#[test]
fn set_limit_is_applied_to_future_inserts() {
    let mut t = Table::new(0);
    t.insert(entry(&t, b"a", &[0u8; 100], 0)).unwrap();
    t.set_limit(50);
    assert_eq!(t.memory_limit(), 50);
    let e = entry(&t, b"b", &[0u8; 100], 0);
    assert!(t.insert(e).is_err());
}
