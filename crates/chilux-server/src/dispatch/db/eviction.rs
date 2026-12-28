//! Global eviction: freeing bytes from any segment when the budget is tight.

use super::*;

impl Db {
    /// Evict up to [`MAX_EVICTIONS`] keys from any segment until `bytes` fit.
    ///
    /// The budget is global, so a write that lands in a nearly empty segment may
    /// still be over the limit because other segments hold the data. Evicting
    /// only from the target segment would return OOM even though victims exist
    /// elsewhere. It uses `try_write`, so it can never deadlock; callers that
    /// already hold segment write locks must drain the returned acknowledgement
    /// receivers after dropping them.
    pub(super) fn evict_globally(
        &self,
        policy: EvictionPolicy,
        now_secs: u64,
        bytes: usize,
    ) -> Vec<Receiver<Ack>> {
        if policy == EvictionPolicy::NoEviction
            || !self.budget.is_limited()
            || self.budget.deficit(bytes) == 0
        {
            return Vec::new();
        }
        if policy.is_volatile() && self.expires_count() == 0 {
            return Vec::new();
        }
        let n = self.segs.len();
        let start = (self
            .rand
            .fetch_add(0x9E37_79B9_7F4A_7C15, Ordering::Relaxed) as usize)
            % n;
        let mut evicted = 0usize;
        let mut acks = Vec::new();
        while evicted < MAX_GLOBAL_EVICTIONS && self.budget.deficit(bytes) > 0 {
            let mut progressed = false;
            for k in 0..n {
                let seg = &self.segs[(start + k) % n];
                if let Some(mut guard) = seg.try_write() {
                    if let Some(victim) = guard.table.evict(policy, now_secs, EVICTION_SAMPLES) {
                        let key = victim.key().to_vec();
                        guard.disarm(&victim);
                        drop(victim);
                        if let Some(ack) = guard.log(Record::Del { key }) {
                            acks.push(ack);
                        }
                        evicted += 1;
                        progressed = true;
                    }
                }
                if self.budget.deficit(bytes) == 0 {
                    break;
                }
            }
            if !progressed {
                break;
            }
        }
        if evicted > 0 {
            self.evicted_keys
                .fetch_add(evicted as u64, Ordering::Relaxed);
        }
        acks
    }

    /// Admission size for a write: the entry plus the slot growth the segment
    /// will need. Read under a short shared lock.
    pub(super) fn required_bytes(&self, hash: u64, key: &[u8], value_len: usize) -> usize {
        let guard = self.seg(hash).read();
        // Overwriting an existing key does not grow the slot array.
        let growth = if guard.table.get(hash, key).is_some() {
            0
        } else {
            guard.table.slot_growth_for_insert()
        };
        chilux_store::ENTRY_HEADER_LEN + key.len() + value_len + growth
    }
}
