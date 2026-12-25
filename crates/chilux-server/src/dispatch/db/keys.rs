//! Db methods: keys.

use super::super::*;

impl Db {
    /// Read a key, performing lazy expiry along the way. The returned value holds the read lock.
    pub fn get(&self, key: &[u8]) -> Option<ValueRef<'_>> {
        let hash = self.hash(key);
        self.get_hashed(hash, key)
    }

    pub fn get_hashed(&self, hash: u64, key: &[u8]) -> Option<ValueRef<'_>> {
        let now = self.now_ms();
        let now_secs = now / 1000;
        let seg = self.seg(hash);
        loop {
            let guard = seg.read();
            match guard.table.get(hash, key) {
                None => {
                    record_miss();
                    return None;
                }
                Some(e) if !e.is_expired(now) => {
                    e.touch_lru(now_secs as u32);
                    let ptr = e.value().as_ptr();
                    let len = e.value().len();
                    record_hit();
                    return Some(ValueRef {
                        _guard: guard,
                        ptr,
                        len,
                    });
                }
                Some(_) => {
                    drop(guard);
                    let mut seg = seg.write();
                    let still_expired = seg.table.get(hash, key).is_some_and(|e| e.is_expired(now));
                    if still_expired {
                        seg.take_entry(hash, key);
                        self.expired_keys.fetch_add(1, Ordering::Relaxed);
                        record_miss();
                        return None;
                    }
                    // Another connection replaced the value in the meantime; retry on the read path.
                }
            }
        }
    }

    /// Whether a key exists (expired keys count as missing and are removed).
    pub fn exists(&self, key: &[u8]) -> bool {
        let hash = self.hash(key);
        self.exists_hashed(hash, key)
    }

    fn exists_hashed(&self, hash: u64, key: &[u8]) -> bool {
        let now = self.now_ms();
        let now_secs = now / 1000;
        let seg = self.seg(hash);
        {
            let guard = seg.read();
            match guard.table.get(hash, key) {
                None => return false,
                Some(e) if !e.is_expired(now) => {
                    e.touch_lru(now_secs as u32);
                    return true;
                }
                Some(_) => {}
            }
        }
        let mut seg = seg.write();
        let still_expired = seg.table.get(hash, key).is_some_and(|e| e.is_expired(now));
        if still_expired {
            seg.take_entry(hash, key);
            self.expired_keys.fetch_add(1, Ordering::Relaxed);
            return false;
        }
        // Replaced with a new value in the meantime.
        seg.table.get(hash, key).is_some_and(|e| !e.is_expired(now))
    }

    /// Delete a key; returns whether it was actually removed (expired keys return false).
    pub fn remove(&self, key: &[u8]) -> bool {
        let hash = self.hash(key);
        let now = self.now_ms();
        let mut seg = self.seg(hash).write();
        let expired = match seg.table.get(hash, key) {
            Some(e) => e.is_expired(now),
            None => return false,
        };
        let Some(removed) = seg.take_entry(hash, key) else {
            return false;
        };
        let ack = if expired {
            None
        } else {
            seg.log(Record::Del { key: key.to_vec() })
        };
        drop(removed);
        drop(seg);
        wait_ack(ack);
        if expired {
            self.expired_keys.fetch_add(1, Ordering::Relaxed);
            false
        } else {
            true
        }
    }

    /// Take and remove a key (expired keys count as missing).
    pub fn take(&self, key: &[u8]) -> Option<Entry> {
        let hash = self.hash(key);
        let now = self.now_ms();
        let mut seg = self.seg(hash).write();
        let expired = {
            let e = seg.table.get(hash, key)?;
            e.is_expired(now)
        };
        let entry = seg.take_entry(hash, key);
        let ack = if expired || entry.is_none() {
            None
        } else {
            seg.log(Record::Del { key: key.to_vec() })
        };
        drop(seg);
        wait_ack(ack);
        if expired {
            self.expired_keys.fetch_add(1, Ordering::Relaxed);
            drop(entry);
            None
        } else {
            entry
        }
    }

    /// Write a key (overwriting clears the old TTL).
    pub fn set(
        &self,
        key: &[u8],
        value: &[u8],
        expire_ms: u64,
    ) -> Result<Option<Entry>, OutOfMemory> {
        let hash = self.hash(key);
        let now = self.now_ms();
        let now_secs = now / 1000;
        let policy = self.policy();
        let evict_acks = self.evict_globally(
            policy,
            now_secs,
            self.required_bytes(hash, key, value.len()),
        );
        let mut entry = Entry::new(hash, key, value, expire_ms);
        entry.set_lru(now_secs as u32);
        let expire_unix = expire_to_unix(now, expire_ms);
        let mut seg = self.seg(hash).write();
        let (old, evicted) = seg.insert_entry(entry, key, expire_ms, policy, now_secs)?;
        let ack = seg.log(Record::Set {
            key: key.to_vec(),
            value: value.to_vec(),
            expire_unix_ms: expire_unix,
        });
        drop(seg);
        wait_ack(ack);
        for evicted_ack in evict_acks {
            wait_ack(Some(evicted_ack));
        }
        if evicted > 0 {
            self.evicted_keys
                .fetch_add(evicted as u64, Ordering::Relaxed);
        }
        // The overwritten old entry may be expired but not yet reclaimed: for the
        // caller it counts as missing (GETSET/SET GET must reply nil, not the old value).
        Ok(old.filter(|e| !e.is_expired(now)))
    }

    /// `MSET`: apply the whole batch under one admission decision and one set
    /// of segment write locks.
    ///
    /// Duplicate keys are collapsed last-value-wins. All involved segments are
    /// locked in index order, the total cost is pre-checked after optional
    /// cross-segment eviction, and only then is anything written, so a budget
    /// failure cannot leave a prefix of the pairs applied.
    pub fn mset(&self, pairs: &[(&[u8], &[u8])]) -> Result<(), OutOfMemory> {
        // Last value wins for duplicate keys.
        let mut items: Vec<(&[u8], &[u8], u64)> = Vec::with_capacity(pairs.len());
        for (key, value) in pairs {
            let hash = self.hash(key);
            if let Some(existing) = items.iter_mut().find(|(old, _, _)| *old == *key) {
                existing.1 = value;
            } else {
                items.push((key, value, hash));
            }
        }

        let now = self.now_ms();
        let now_secs = now / 1000;
        let policy = self.policy();
        let n = self.segs.len();

        // Estimate the total cost. Slot growth is charged once per segment for
        // all of its new keys, not once per key.
        let mut total = 0usize;
        let mut new_per_segment = vec![0usize; n];
        let mut seg_indices: Vec<usize> = Vec::new();
        for (key, value, hash) in &items {
            let seg_idx = (*hash as usize) % n;
            if !seg_indices.contains(&seg_idx) {
                seg_indices.push(seg_idx);
            }
            let guard = self.segs[seg_idx].read();
            let existing = guard.table.get(*hash, key);
            if existing.is_none() {
                new_per_segment[seg_idx] += 1;
            }
            let new_size = chilux_store::ENTRY_HEADER_LEN + key.len() + value.len();
            let old_size = existing.map_or(0, |entry| entry.total_len());
            total = total.saturating_add(new_size).saturating_sub(old_size);
        }
        for (idx, count) in new_per_segment.iter().enumerate() {
            if *count > 0 {
                total = total
                    .saturating_add(self.segs[idx].read().table.slot_growth_for_inserts(*count));
            }
        }

        let evict_acks = self.evict_globally(policy, now_secs, total);
        for ack in evict_acks {
            wait_ack(Some(ack));
        }

        seg_indices.sort_unstable();
        let mut guards: Vec<_> = seg_indices
            .iter()
            .map(|&idx| self.segs[idx].write())
            .collect();

        if !self.budget.would_fit(total) {
            drop(guards);
            return Err(OutOfMemory);
        }

        let mut acks = Vec::new();
        let mut evicted = 0usize;
        for (key, value, hash) in items {
            let seg_idx = (hash as usize) % n;
            let pos = seg_indices
                .binary_search(&seg_idx)
                .expect("segment index collected above");
            let mut entry = Entry::new(hash, key, value, 0);
            entry.set_lru(now_secs as u32);
            let (_, evicted_here) = guards[pos].insert_entry(entry, key, 0, policy, now_secs)?;
            evicted += evicted_here;
            if let Some(ack) = guards[pos].log(Record::Set {
                key: key.to_vec(),
                value: value.to_vec(),
                expire_unix_ms: 0,
            }) {
                acks.push(ack);
            }
        }
        drop(guards);
        for ack in acks {
            wait_ack(Some(ack));
        }
        if evicted > 0 {
            self.evicted_keys
                .fetch_add(evicted as u64, Ordering::Relaxed);
        }
        Ok(())
    }

    /// Conditional SET performed under **one** segment write lock.
    ///
    /// `NX`/`XX`, `KEEPTTL`, the expiry, and the insert are one critical
    /// section, so two clients cannot both pass an `NX` check and a concurrent
    /// write cannot slip between reading the old TTL and writing the new value.
    ///
    /// `expire_arg` is the requested absolute expiry (`None` = none requested);
    /// `keep_ttl` inherits the TTL of the key being replaced. `want_old` copies
    /// the previous live value for `SET ... GET`; plain `SET` does not pay for it.
    #[allow(clippy::too_many_arguments)]
    pub fn set_conditional(
        &self,
        key: &[u8],
        value: &[u8],
        expire_arg: Option<u64>,
        keep_ttl: bool,
        nx: bool,
        xx: bool,
        want_old: bool,
    ) -> Result<SetOutcome, OutOfMemory> {
        self.set_conditional_hashed(
            self.hash(key),
            key,
            value,
            expire_arg,
            keep_ttl,
            nx,
            xx,
            want_old,
        )
    }

    /// [`Db::set_conditional`] with a precomputed hash (the pipeline already
    /// hashed the key for prefetching).
    #[allow(clippy::too_many_arguments)]
    pub fn set_conditional_hashed(
        &self,
        hash: u64,
        key: &[u8],
        value: &[u8],
        expire_arg: Option<u64>,
        keep_ttl: bool,
        nx: bool,
        xx: bool,
        want_old: bool,
    ) -> Result<SetOutcome, OutOfMemory> {
        let now = self.now_ms();
        let now_secs = now / 1000;
        let policy = self.policy();
        // A conditional write that will not store must not evict live keys.
        // This is a pre-check; the authoritative condition is re-evaluated
        // under the write lock below.
        if nx || xx {
            let guard = self.seg(hash).read();
            let live = guard
                .table
                .get(hash, key)
                .filter(|entry| !entry.is_expired(now));
            let exists = live.is_some();
            if (nx && exists) || (xx && !exists) {
                let old = if want_old {
                    live.map(|entry| entry.value().to_vec())
                } else {
                    None
                };
                return Ok(SetOutcome { stored: false, old });
            }
        }

        let evict_acks = self.evict_globally(
            policy,
            now_secs,
            self.required_bytes(hash, key, value.len()),
        );
        for evicted_ack in evict_acks {
            wait_ack(Some(evicted_ack));
        }
        let mut seg = self.seg(hash).write();

        let mut old_expire = 0u64;
        let mut exists = false;
        match seg.table.get(hash, key) {
            Some(e) if !e.is_expired(now) => {
                exists = true;
                old_expire = e.expire_ms();
            }
            Some(_) => {
                seg.take_entry(hash, key);
                self.expired_keys.fetch_add(1, Ordering::Relaxed);
            }
            None => {}
        }

        if (nx && exists) || (xx && !exists) {
            let old = want_old
                .then(|| {
                    seg.table
                        .get(hash, key)
                        .filter(|e| !e.is_expired(now))
                        .map(|e| e.value().to_vec())
                })
                .flatten();
            return Ok(SetOutcome { stored: false, old });
        }

        let expire_ms = if keep_ttl {
            old_expire
        } else {
            expire_arg.unwrap_or(0)
        };

        let old = if want_old {
            seg.table
                .get(hash, key)
                .filter(|e| !e.is_expired(now))
                .map(|e| e.value().to_vec())
        } else {
            None
        };

        // An absolute expiry already in the past means "write then expire",
        // i.e. the key ends up absent. Do it atomically instead of writing a
        // sentinel `0` (which means "never expires").
        if expire_arg.is_some_and(|ms| ms <= now) {
            let ack = if exists {
                seg.take_entry(hash, key);
                seg.log(Record::Del { key: key.to_vec() })
            } else {
                None
            };
            drop(seg);
            wait_ack(ack);
            return Ok(SetOutcome { stored: true, old });
        }

        let mut entry = Entry::new(hash, key, value, expire_ms);
        entry.set_lru(now_secs as u32);
        let (_, evicted) = seg.insert_entry(entry, key, expire_ms, policy, now_secs)?;
        let ack = seg.log(Record::Set {
            key: key.to_vec(),
            value: value.to_vec(),
            expire_unix_ms: expire_to_unix(now, expire_ms),
        });
        drop(seg);
        wait_ack(ack);
        if evicted > 0 {
            self.evicted_keys
                .fetch_add(evicted as u64, Ordering::Relaxed);
        }
        Ok(SetOutcome { stored: true, old })
    }

    /// `SETNX`: set only when the key is absent, atomically.
    pub fn set_nx(&self, key: &[u8], value: &[u8]) -> Result<bool, OutOfMemory> {
        self.set_nx_hashed(self.hash(key), key, value)
    }

    /// [`Db::set_nx`] with a precomputed hash.
    pub fn set_nx_hashed(&self, hash: u64, key: &[u8], value: &[u8]) -> Result<bool, OutOfMemory> {
        self.set_conditional_hashed(hash, key, value, None, false, true, false, false)
            .map(|outcome| outcome.stored)
    }
}
