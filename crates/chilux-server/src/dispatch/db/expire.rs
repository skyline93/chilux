//! Db methods: expire.

use super::super::*;

impl Db {
    /// Expiry of an existing key; returns 0 if missing or already expired.
    pub fn live_expire(&self, key: &[u8]) -> u64 {
        let hash = self.hash(key);
        let now = self.now_ms();
        let mut seg = self.seg(hash).write();
        let live = match seg.table.get(hash, key) {
            Some(e) if !e.is_expired(now) => Some(e.expire_ms()),
            Some(_) => None,
            None => return 0,
        };
        match live {
            Some(expire) => expire,
            None => {
                seg.take_entry(hash, key);
                self.expired_keys.fetch_add(1, Ordering::Relaxed);
                0
            }
        }
    }

    /// Change the expiry of an existing key (`0` = never expires). Returns `false` if the key is missing.
    pub fn set_expire_live(&self, key: &[u8], expire_ms: u64) -> bool {
        let hash = self.hash(key);
        let now = self.now_ms();
        let mut seg = self.seg(hash).write();
        let live = match seg.table.get(hash, key) {
            Some(e) if !e.is_expired(now) => true,
            Some(_) => false,
            None => return false,
        };
        if !live {
            seg.take_entry(hash, key);
            self.expired_keys.fetch_add(1, Ordering::Relaxed);
            return false;
        }
        let changed = seg.set_expire(hash, key, expire_ms);
        let ack = changed.then(|| {
            seg.log(Record::Expire {
                key: key.to_vec(),
                expire_unix_ms: expire_to_unix(now, expire_ms),
            })
        });
        drop(seg);
        wait_ack(ack.flatten());
        changed
    }

    /// Relative expiry: current time + `delta_ms`.
    pub fn expire_in_ms(&self, delta_ms: i64) -> Option<u64> {
        if delta_ms <= 0 {
            return None;
        }
        Some(self.now_ms().saturating_add(delta_ms as u64))
    }

    /// Absolute expiry: convert a Unix millisecond timestamp to this process's
    /// monotonic clock.
    ///
    /// A timestamp in the past returns 1 (guaranteeing `<= now_ms`, i.e. immediate
    /// expiry). Absolute-time commands are not hot paths, so this reads the system
    /// clock directly rather than using a coarse clock that may be stale after a long
    /// idle period.
    pub fn expire_at_unix_ms(&self, ts_ms: i64) -> u64 {
        self.expire_at_unix_ms_raw(ts_ms)
    }

    /// Compute an absolute expiry (negative/past times allowed), used by
    /// EXPIREAT/PEXPIREAT.
    ///
    /// A timestamp already in the past returns the current monotonic time so that
    /// `expire_conditionally` takes the "delete immediately" branch instead of
    /// leaving a key that expires 1 ms later.
    pub fn expire_at_unix_ms_raw(&self, ts_ms: i64) -> u64 {
        let now_mono = self.now_ms();
        let delta = ts_ms.saturating_sub(wall_now_ms());
        if delta <= 0 {
            now_mono
        } else {
            now_mono.saturating_add(delta as u64)
        }
    }

    /// APPEND: returns the length after appending.
    pub fn append(&self, key: &[u8], suffix: &[u8]) -> Result<usize, OutOfMemory> {
        let hash = self.hash(key);
        let now = self.now_ms();
        let now_secs = now / 1000;
        let policy = self.policy();
        let evict_acks = self.evict_globally(
            policy,
            now_secs,
            self.required_bytes(hash, key, suffix.len()),
        );
        for evicted_ack in evict_acks {
            wait_ack(Some(evicted_ack));
        }
        let mut seg = self.seg(hash).write();

        let (live, expire, old_len) = match seg.table.get(hash, key) {
            Some(e) if !e.is_expired(now) => (true, e.expire_ms(), e.value().len()),
            Some(_) => (false, 0, 0),
            None => (false, 0, 0),
        };

        let (entry, value_log) = if live {
            let old_val = seg.table.get(hash, key).expect("checked above").value();
            let mut value = Vec::with_capacity(old_val.len() + suffix.len());
            value.extend_from_slice(old_val);
            value.extend_from_slice(suffix);
            let mut entry = Entry::new_concat(hash, key, old_val, suffix, expire);
            entry.set_lru(now_secs as u32);
            (entry, value)
        } else {
            if seg.table.get(hash, key).is_some() {
                seg.take_entry(hash, key);
                self.expired_keys.fetch_add(1, Ordering::Relaxed);
            }
            let mut entry = Entry::new(hash, key, suffix, 0);
            entry.set_lru(now_secs as u32);
            (entry, suffix.to_vec())
        };

        let (_, evicted) = seg.insert_entry(entry, key, expire, policy, now_secs)?;
        let ack = seg.log(Record::Set {
            key: key.to_vec(),
            value: value_log,
            expire_unix_ms: expire_to_unix(now, expire),
        });
        drop(seg);
        wait_ack(ack);
        if evicted > 0 {
            self.evicted_keys
                .fetch_add(evicted as u64, Ordering::Relaxed);
        }
        Ok(old_len + suffix.len())
    }

    /// INCR/DECR family: preserves the TTL.
    pub fn incr_by(&self, key: &[u8], delta: i64) -> Result<i64, IncrError> {
        let hash = self.hash(key);
        let now = self.now_ms();
        let now_secs = now / 1000;
        let policy = self.policy();
        let mut seg = self.seg(hash).write();

        // Validate under the write lock: no concurrent writer can change the
        // value between the check and the insert, so an invalid INCR never
        // evicts unrelated keys.
        let (cur, expire) = match seg.table.get(hash, key) {
            Some(e) if !e.is_expired(now) => (
                parse_int(e.value()).ok_or(IncrError::NotInteger)?,
                e.expire_ms(),
            ),
            Some(_) => {
                seg.take_entry(hash, key);
                self.expired_keys.fetch_add(1, Ordering::Relaxed);
                (0, 0)
            }
            None => (0, 0),
        };
        let new = cur.checked_add(delta).ok_or(IncrError::Overflow)?;

        // The value is validated and cannot change; make room in other
        // segments. `try_write` skips this locked segment, so the key we just
        // validated cannot be evicted.
        let evict_acks = self.evict_globally(
            policy,
            now_secs,
            chilux_store::ENTRY_HEADER_LEN + key.len() + 20,
        );

        let mut buf = [0u8; 20];
        let s = fmt_i64(new, &mut buf);
        let mut entry = Entry::new(hash, key, s, expire);
        entry.set_lru(now_secs as u32);
        let (_, evicted) = match seg.insert_entry(entry, key, expire, policy, now_secs) {
            Ok(done) => done,
            Err(_) => {
                drop(seg);
                for ack in evict_acks {
                    wait_ack(Some(ack));
                }
                return Err(IncrError::Oom);
            }
        };
        let ack = seg.log(Record::Set {
            key: key.to_vec(),
            value: s.to_vec(),
            expire_unix_ms: expire_to_unix(now, expire),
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
        Ok(new)
    }

    /// Result of a TTL query.
    pub fn ttl_status(&self, key: &[u8]) -> TtlStatus {
        let hash = self.hash(key);
        let now = self.now_ms();
        let mut seg = self.seg(hash).write();
        let expire = match seg.table.get(hash, key) {
            None => return TtlStatus::Missing,
            Some(e) if e.is_expired(now) => {
                seg.take_entry(hash, key);
                self.expired_keys.fetch_add(1, Ordering::Relaxed);
                return TtlStatus::Missing;
            }
            Some(e) => e.expire_ms(),
        };
        if expire == 0 {
            TtlStatus::NoExpire
        } else {
            TtlStatus::Millis(expire.saturating_sub(now))
        }
    }

    /// `GETEX`: return the value and apply an expiry change under one write
    /// lock, so a concurrent writer cannot be deleted or have its TTL replaced.
    ///
    /// `change`: `None` leaves the TTL alone, `Some(None)` removes it, and
    /// `Some(Some(ms))` sets an absolute expiry. An expiry in the past deletes
    /// the key after its value has been copied.
    pub fn getex(&self, key: &[u8], change: Option<Option<u64>>) -> Option<Vec<u8>> {
        let hash = self.hash(key);
        let now = self.now_ms();
        let mut seg = self.seg(hash).write();
        let value = match seg.table.get(hash, key) {
            Some(entry) if !entry.is_expired(now) => entry.value().to_vec(),
            Some(_) => {
                seg.take_entry(hash, key);
                self.expired_keys.fetch_add(1, Ordering::Relaxed);
                return None;
            }
            None => return None,
        };

        let ack = match change {
            None => None,
            Some(None) => {
                if seg.set_expire(hash, key, 0) {
                    seg.log(Record::Expire {
                        key: key.to_vec(),
                        expire_unix_ms: 0,
                    })
                } else {
                    None
                }
            }
            Some(Some(ms)) if ms <= now => {
                seg.take_entry(hash, key);
                seg.log(Record::Del { key: key.to_vec() })
            }
            Some(Some(ms)) => {
                if seg.set_expire(hash, key, ms) {
                    seg.log(Record::Expire {
                        key: key.to_vec(),
                        expire_unix_ms: expire_to_unix(now, ms),
                    })
                } else {
                    None
                }
            }
        };
        drop(seg);
        wait_ack(ack);
        Some(value)
    }

    /// PERSIST: remove the expiry. Returns whether the key was modified.
    pub fn persist(&self, key: &[u8]) -> bool {
        let hash = self.hash(key);
        let now = self.now_ms();
        let mut seg = self.seg(hash).write();
        let expire = match seg.table.get(hash, key) {
            None => return false,
            Some(e) if e.is_expired(now) => {
                seg.take_entry(hash, key);
                self.expired_keys.fetch_add(1, Ordering::Relaxed);
                return false;
            }
            Some(e) => e.expire_ms(),
        };
        if expire == 0 {
            return false;
        }
        let changed = seg.set_expire(hash, key, 0);
        let ack = changed.then(|| {
            seg.log(Record::Expire {
                key: key.to_vec(),
                expire_unix_ms: 0,
            })
        });
        drop(seg);
        wait_ack(ack.flatten());
        changed
    }

    /// Common entry point for the EXPIRE family. `when_ms` is an absolute monotonic
    /// millisecond timestamp.
    ///
    /// Returns `true` when the expiry was set (or the key was deleted for a past
    /// time); returns `false` when the condition is not satisfied.
    pub fn expire_conditionally(&self, key: &[u8], when_ms: u64, opts: ExpireOpts) -> bool {
        let hash = self.hash(key);
        let now = self.now_ms();
        let mut seg = self.seg(hash).write();
        let current = match seg.table.get(hash, key) {
            None => return false,
            Some(e) if e.is_expired(now) => {
                seg.take_entry(hash, key);
                self.expired_keys.fetch_add(1, Ordering::Relaxed);
                return false;
            }
            Some(e) => e.expire_ms(),
        };
        if !opts.allows(current, when_ms) {
            return false;
        }
        if when_ms <= now {
            seg.take_entry(hash, key);
            let ack = seg.log(Record::Del { key: key.to_vec() });
            drop(seg);
            wait_ack(ack);
            return true;
        }
        let changed = seg.set_expire(hash, key, when_ms);
        let ack = changed.then(|| {
            seg.log(Record::Expire {
                key: key.to_vec(),
                expire_unix_ms: expire_to_unix(now, when_ms),
            })
        });
        drop(seg);
        wait_ack(ack.flatten());
        changed
    }
}
