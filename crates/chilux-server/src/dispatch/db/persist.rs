//! Db methods: persist.

use super::super::*;

impl Db {
    /// Stream every shard to `write` while holding all segment read locks.
    ///
    /// This is the durable point-in-time snapshot used when no journal is
    /// replayed on restart. Only one shard's records are materialised at a
    /// time, so the copy does not need a second copy of the whole data set;
    /// the locks are held across the write so the snapshot stays consistent.
    pub fn snapshot_consistent_into<F>(&self, mut write: F) -> std::io::Result<()>
    where
        F: FnMut(usize, u64, ShardRecords) -> std::io::Result<()>,
    {
        let now = self.now_ms();
        let wall_now = crate::persist::wall_now_ms_u64();
        let guards: Vec<_> = self.segs.iter().map(|seg| seg.read()).collect();
        for (shard, guard) in guards.iter().enumerate() {
            let mut records = Vec::with_capacity(guard.table.len());
            for entry in guard.table.iter() {
                if entry.is_expired(now) {
                    continue;
                }
                let expire = expire_to_unix_at(wall_now, now, entry.expire_ms());
                records.push((entry.key().to_vec(), entry.value().to_vec(), expire));
            }
            write(shard, guard.next_seq, records)?;
        }
        Ok(())
    }

    /// Copy one shard for a snapshot or a full synchronisation.
    ///
    /// `next_seq` is sampled before the scan: every mutation with a lower sequence is
    /// reflected in `records`, so a replication stream can resume from it. Mutations made
    /// during the scan have a sequence at or above `next_seq` and are streamed, which also
    /// corrects any value copied before an in-flight overwrite.
    pub fn snapshot_shard(&self, shard: usize) -> (u64, ShardRecords) {
        let Some(seg) = self.segs.get(shard) else {
            return (0, Vec::new());
        };
        let now = self.now_ms();
        let wall_now = crate::persist::wall_now_ms_u64();

        // Read a few slots per lock instead of holding the shard for the whole copy.
        // Scanning downward is safe against linear-probing with backward-shift deletion:
        // deleted entries move toward lower indices, which are scanned later; insertion
        // does not move existing entries. A table growth changes `slot_count`, which is
        // detected per batch and restarts the shard. A key inserted during the scan may or
        // may not be captured, but its mutation has a sequence at or above `next_seq` and
        // is streamed to replicas; snapshots are deliberately shard-fuzzy, not a global
        // point in time.
        for _ in 0..16 {
            let (slots, next_seq, len) = {
                let guard = seg.read();
                (guard.table.slot_count(), guard.next_seq, guard.table.len())
            };
            if slots == 0 {
                return (next_seq, Vec::new());
            }
            let mut records = Vec::with_capacity(len);
            let mut retry = false;
            let mut end = slots;
            while end > 0 {
                let start = end.saturating_sub(SNAPSHOT_BATCH_SLOTS);
                let guard = seg.read();
                if guard.table.slot_count() != slots {
                    retry = true;
                    break;
                }
                for slot in start..end {
                    let Some(entry) = guard.table.entry_at(slot) else {
                        continue;
                    };
                    if entry.is_expired(now) {
                        continue;
                    }
                    let expire = expire_to_unix_at(wall_now, now, entry.expire_ms());
                    records.push((entry.key().to_vec(), entry.value().to_vec(), expire));
                }
                end = start;
            }
            if !retry {
                return (next_seq, records);
            }
        }

        // The table kept growing; take one lock and finish with a stable snapshot.
        let guard = seg.read();
        let next_seq = guard.next_seq;
        let mut records = Vec::with_capacity(guard.table.len());
        for entry in guard.table.iter() {
            if entry.is_expired(now) {
                continue;
            }
            let expire = expire_to_unix_at(wall_now, now, entry.expire_ms());
            records.push((entry.key().to_vec(), entry.value().to_vec(), expire));
        }
        (next_seq, records)
    }

    /// Replay one absolute write, ignoring `maxmemory` (Redis also loads over the limit).
    fn replay_set(&self, key: &[u8], value: &[u8], expire_unix_ms: u64) {
        let now = self.now_ms();
        if expire_unix_ms != 0 && expire_unix_ms <= wall_now_ms() as u64 {
            // The record says "write, then expire immediately". The journal is
            // replayed in order, so a previous value for this key must go.
            let hash = self.hash(key);
            self.seg(hash).write().take_entry(hash, key);
            return;
        }
        let expire = if expire_unix_ms == 0 {
            0
        } else {
            self.expire_at_unix_ms(expire_unix_ms as i64)
        };
        let hash = self.hash(key);
        let mut entry = Entry::new(hash, key, value, expire);
        entry.set_lru((now / 1000) as u32);
        let mut seg = self.seg(hash).write();
        let old_limit = seg.table.memory_limit();
        seg.table.set_limit(0);
        let _ = seg.insert_entry(entry, key, expire, EvictionPolicy::NoEviction, now / 1000);
        seg.table.set_limit(old_limit);
    }

    /// Apply one journal effect during startup replay.
    pub(crate) fn replay_record(&self, record: &Record) {
        self.tick();
        match record {
            Record::Set {
                key,
                value,
                expire_unix_ms,
            } => self.replay_set(key, value, *expire_unix_ms),
            Record::Rename {
                src,
                dst,
                value,
                expire_unix_ms,
            } => {
                let src_hash = self.hash(src);
                self.seg(src_hash).write().take_entry(src_hash, src);
                self.replay_set(dst, value, *expire_unix_ms);
            }
            Record::Del { key } => {
                let hash = self.hash(key);
                let mut seg = self.seg(hash).write();
                seg.take_entry(hash, key);
            }
            Record::Expire {
                key,
                expire_unix_ms,
            } => {
                if *expire_unix_ms != 0 && *expire_unix_ms <= wall_now_ms() as u64 {
                    let hash = self.hash(key);
                    self.seg(hash).write().take_entry(hash, key);
                    return;
                }
                let expire = if *expire_unix_ms == 0 {
                    0
                } else {
                    self.expire_at_unix_ms(*expire_unix_ms as i64)
                };
                let hash = self.hash(key);
                self.seg(hash).write().set_expire_force(hash, key, expire);
            }
            Record::Flush => {
                for seg in &*self.segs {
                    seg.write().clear();
                }
            }
        }
    }

    /// Insert a record received from a master during a full synchronisation.
    ///
    /// Unlike [`Db::replay_record`], this path runs while the server is live, so it goes
    /// through the normal write path and is journaled if journaling is enabled.
    pub fn load_runtime_set(&self, key: &[u8], value: &[u8], expire_unix_ms: u64) {
        if expire_unix_ms != 0 && expire_unix_ms <= wall_now_ms() as u64 {
            self.remove(key);
            return;
        }
        let expire = if expire_unix_ms == 0 {
            0
        } else {
            self.expire_at_unix_ms(expire_unix_ms as i64)
        };
        let hash = self.hash(key);
        let now = self.now_ms();
        let mut entry = Entry::new(hash, key, value, expire);
        entry.set_lru((now / 1000) as u32);
        let mut seg = self.seg(hash).write();
        drop(seg.insert_force(entry, key, expire));
        let ack = seg.log(Record::Set {
            key: key.to_vec(),
            value: value.to_vec(),
            expire_unix_ms,
        });
        drop(seg);
        wait_ack(ack);
    }
}
