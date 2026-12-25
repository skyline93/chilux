//! Db methods: rename.

use super::super::*;

impl Db {
    /// RENAME / RENAMENX.
    ///
    /// The source and destination segments are locked together (in index order
    /// when they differ), so a concurrent write cannot be deleted by the final
    /// step and readers never observe a state where the destination exists but
    /// the source has not been removed yet.
    pub fn rename(&self, src: &[u8], dst: &[u8], nx: bool) -> RenameOutcome {
        let src_hash = self.hash(src);
        let dst_hash = self.hash(dst);
        let now = self.now_ms();
        let now_secs = now / 1000;
        let policy = self.policy();
        let n = self.segs.len();
        let si = (src_hash as usize) % n;
        let di = (dst_hash as usize) % n;

        if src == dst {
            // RENAME to itself returns OK; RENAMENX treats the destination as
            // existing and returns 0. Both are decided under the lock.
            let mut guard = self.segs[si].write();
            let seg = &mut *guard;
            return match seg.table.get(src_hash, src) {
                Some(e) if !e.is_expired(now) => {
                    if nx {
                        RenameOutcome::DestinationExists
                    } else {
                        RenameOutcome::Renamed
                    }
                }
                Some(_) => {
                    seg.take_entry(src_hash, src);
                    self.expired_keys.fetch_add(1, Ordering::Relaxed);
                    RenameOutcome::NoSource
                }
                None => RenameOutcome::NoSource,
            };
        }

        if si == di {
            let (outcome, acks) = {
                let mut guard = self.segs[si].write();
                self.rename_within(
                    &mut guard, src_hash, dst_hash, src, dst, nx, now, now_secs, policy,
                )
            };
            for ack in acks {
                wait_ack(Some(ack));
            }
            return outcome;
        }

        // Acquire the two locks in index order so two concurrent cross-segment
        // renames cannot deadlock.
        let (outcome, acks) = {
            let mut first = self.segs[si.min(di)].write();
            let mut second = self.segs[si.max(di)].write();
            let (src_seg, dst_seg) = if si < di {
                (&mut *first, &mut *second)
            } else {
                (&mut *second, &mut *first)
            };
            self.rename_locked(
                src_seg, dst_seg, src_hash, dst_hash, src, dst, nx, now, now_secs, policy,
            )
        };
        for ack in acks {
            wait_ack(Some(ack));
        }
        outcome
    }

    /// RENAME when both keys live in the same segment (one write lock).
    #[allow(clippy::too_many_arguments)]
    fn rename_within(
        &self,
        seg: &mut Segment,
        src_hash: u64,
        dst_hash: u64,
        src: &[u8],
        dst: &[u8],
        nx: bool,
        now: u64,
        now_secs: u64,
        policy: EvictionPolicy,
    ) -> (RenameOutcome, Vec<Receiver<()>>) {
        let (value, expire) = match seg.table.get(src_hash, src) {
            None => return (RenameOutcome::NoSource, Vec::new()),
            Some(e) if e.is_expired(now) => {
                seg.take_entry(src_hash, src);
                self.expired_keys.fetch_add(1, Ordering::Relaxed);
                return (RenameOutcome::NoSource, Vec::new());
            }
            Some(e) => (e.value().to_vec(), e.expire_ms()),
        };

        if seg
            .table
            .get(dst_hash, dst)
            .is_some_and(|e| e.is_expired(now))
        {
            seg.take_entry(dst_hash, dst);
            self.expired_keys.fetch_add(1, Ordering::Relaxed);
        }
        if nx && seg.table.get(dst_hash, dst).is_some() {
            return (RenameOutcome::DestinationExists, Vec::new());
        }

        // The destination may land in a segment with nothing left to evict;
        // make room from other segments while both locks are held (try_write
        // skips the locked ones, so the source cannot be evicted).
        let growth = if seg.table.get(dst_hash, dst).is_some() {
            0
        } else {
            seg.table.slot_growth_for_insert()
        };
        let mut acks = self.evict_globally(
            policy,
            now_secs,
            chilux_store::ENTRY_HEADER_LEN + dst.len() + value.len() + growth,
        );
        let mut entry = Entry::new(dst_hash, dst, &value, expire);
        entry.set_lru(now_secs as u32);
        let (_, evicted) = match seg.insert_entry(entry, dst, expire, policy, now_secs) {
            Ok(done) => done,
            Err(_) => return (RenameOutcome::Oom, Vec::new()),
        };
        let ack = seg.log(Record::Rename {
            src: src.to_vec(),
            dst: dst.to_vec(),
            value,
            expire_unix_ms: expire_to_unix(now, expire),
        });
        if evicted > 0 {
            self.evicted_keys
                .fetch_add(evicted as u64, Ordering::Relaxed);
        }
        seg.take_entry(src_hash, src);
        if let Some(ack) = ack {
            acks.push(ack);
        }
        (RenameOutcome::Renamed, acks)
    }

    #[allow(clippy::too_many_arguments)]
    fn rename_locked(
        &self,
        src_seg: &mut Segment,
        dst_seg: &mut Segment,
        src_hash: u64,
        dst_hash: u64,
        src: &[u8],
        dst: &[u8],
        nx: bool,
        now: u64,
        now_secs: u64,
        policy: EvictionPolicy,
    ) -> (RenameOutcome, Vec<Receiver<()>>) {
        // Source must exist and be live.
        let (value, expire) = match src_seg.table.get(src_hash, src) {
            None => return (RenameOutcome::NoSource, Vec::new()),
            Some(e) if e.is_expired(now) => {
                src_seg.take_entry(src_hash, src);
                self.expired_keys.fetch_add(1, Ordering::Relaxed);
                return (RenameOutcome::NoSource, Vec::new());
            }
            Some(e) => (e.value().to_vec(), e.expire_ms()),
        };

        // Destination: treat an expired value as absent, then apply RENAMENX.
        if dst_seg
            .table
            .get(dst_hash, dst)
            .is_some_and(|e| e.is_expired(now))
        {
            dst_seg.take_entry(dst_hash, dst);
            self.expired_keys.fetch_add(1, Ordering::Relaxed);
        }
        if nx && dst_seg.table.get(dst_hash, dst).is_some() {
            return (RenameOutcome::DestinationExists, Vec::new());
        }

        let growth = if dst_seg.table.get(dst_hash, dst).is_some() {
            0
        } else {
            dst_seg.table.slot_growth_for_insert()
        };
        let mut acks = self.evict_globally(
            policy,
            now_secs,
            chilux_store::ENTRY_HEADER_LEN + dst.len() + value.len() + growth,
        );
        let mut entry = Entry::new(dst_hash, dst, &value, expire);
        entry.set_lru(now_secs as u32);
        let (_, evicted) = match dst_seg.insert_entry(entry, dst, expire, policy, now_secs) {
            Ok(done) => done,
            Err(_) => return (RenameOutcome::Oom, Vec::new()),
        };
        if let Some(ack) = dst_seg.log(Record::Rename {
            src: src.to_vec(),
            dst: dst.to_vec(),
            value,
            expire_unix_ms: expire_to_unix(now, expire),
        }) {
            acks.push(ack);
        }
        if evicted > 0 {
            self.evicted_keys
                .fetch_add(evicted as u64, Ordering::Relaxed);
        }

        // The destination is in place before the source disappears. Journal
        // the source deletion on the source segment as well: a full sync
        // snapshots shards one by one, and without a record on this shard the
        // replica can keep both keys.
        if let Some(ack) = src_seg.log(Record::Del { key: src.to_vec() }) {
            acks.push(ack);
        }
        src_seg.take_entry(src_hash, src);
        (RenameOutcome::Renamed, acks)
    }

    /// Pick a random unexpired key.
    pub fn random_key(&self) -> Option<Vec<u8>> {
        let n = self.segs.len();
        if n == 0 {
            return None;
        }
        let r = self
            .rand
            .fetch_add(0x9E37_79B9_7F4A_7C15, Ordering::Relaxed);
        let now = self.now_ms();
        let start = (r as usize) % n;
        for k in 0..n {
            let seg = &self.segs[(start + k) % n];
            let guard = seg.read();
            let cap = guard.table.slot_count();
            if cap == 0 {
                continue;
            }
            let offset = (r.rotate_left(k as u32 + 1) as usize) % cap;
            for j in 0..cap {
                let i = (offset + j) & (cap - 1);
                if let Some(e) = guard.table.entry_at(i) {
                    if !e.is_expired(now) {
                        return Some(e.key().to_vec());
                    }
                }
            }
        }
        None
    }

    /// Scan up to `count` home slots starting at `cursor`, returning the next
    /// cursor and the keys.
    ///
    /// The cursor encodes `segment << 32 | reverse-binary position`, where the
    /// position is incremented in reverse-binary order over the segment's slot
    /// mask. That order survives a rehash: an entry's home slot changes from
    /// `h` to either `h` or `h + old_capacity`, and the second position is
    /// always visited after the first, so a key that exists for the whole scan
    /// is returned even if the table grows underneath it. (The previous
    /// plain-index cursor could move an unscanned key behind the cursor.)
    ///
    /// At each home slot the probe cluster is walked until the first empty
    /// slot and only entries whose home is that slot are emitted, so a key is
    /// normally returned once. Entries added or removed during the scan may
    /// still affect the exact set, as with Redis.
    pub fn scan(&self, cursor: u64, count: usize) -> (u64, Vec<Vec<u8>>) {
        let n = self.segs.len();
        if n == 0 {
            return (0, Vec::new());
        }
        let mut seg_idx = (cursor >> 32) as usize;
        let mut pos = (cursor & 0xffff_ffff) as usize;
        if seg_idx >= n {
            return (0, Vec::new());
        }
        let now = self.now_ms();
        let count = count.max(1);
        let mut out = Vec::new();
        let mut steps = 0;
        while steps < count && seg_idx < n {
            let guard = self.segs[seg_idx].read();
            let cap = guard.table.slot_count();
            if cap == 0 || pos >= cap {
                drop(guard);
                seg_idx += 1;
                pos = 0;
                continue;
            }
            let mask = cap - 1;
            let mut i = pos;
            let mut walked = 0;
            while walked < cap {
                match guard.table.entry_at(i) {
                    None => break,
                    Some(e) => {
                        if (e.header().hash as usize) & mask == pos && !e.is_expired(now) {
                            out.push(e.key().to_vec());
                        }
                    }
                }
                i = (i + 1) & mask;
                walked += 1;
            }
            drop(guard);
            pos = reverse_binary_increment(pos, mask);
            steps += 1;
            if pos == 0 {
                seg_idx += 1;
            }
        }
        let next = if seg_idx >= n {
            0
        } else {
            ((seg_idx as u64) << 32) | pos as u64
        };
        (next, out)
    }

    /// Scan everything and return all unexpired keys (used for RENAME's destination check and by KEYS).
    pub fn keys(&self) -> Vec<Vec<u8>> {
        let mut out = Vec::new();
        let mut cursor = 0;
        loop {
            let (next, batch) = self.scan(cursor, 1024);
            out.extend(batch);
            if next == 0 {
                break;
            }
            cursor = next;
        }
        out
    }
}
