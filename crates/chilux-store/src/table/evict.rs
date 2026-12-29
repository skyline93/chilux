//! Eviction: picking a victim for a policy and removing it.

use super::*;

impl Table {
    /// Evict one entry according to the policy. `samples` is the number sampled
    /// per round (Redis defaults to 5–8).
    ///
    /// The returned entry still carries its timing-wheel handle; the caller must
    /// cancel the timer before dropping it.
    pub fn evict(
        &mut self,
        policy: EvictionPolicy,
        now_secs: u64,
        samples: usize,
    ) -> Option<Entry> {
        if self.len == 0 || policy == EvictionPolicy::NoEviction || self.slots.is_empty() {
            return None;
        }
        // A volatile policy with no TTL keys anywhere has no candidate; return
        // immediately instead of scanning the whole table on every write.
        if policy.is_volatile() && self.volatile_len == 0 {
            return None;
        }
        let cap = self.slots.len();
        let samples = samples.max(1);

        if matches!(
            policy,
            EvictionPolicy::AllKeysRandom | EvictionPolicy::VolatileRandom
        ) {
            for _ in 0..(samples * 4).min(cap) {
                let i = (self.next_rand() as usize) & (cap - 1);
                let Some(entry) = self.slots[i].entry.as_ref() else {
                    continue;
                };
                if policy.is_volatile() && !entry.header().has_expire() {
                    continue;
                }
                return self.remove_at(i);
            }
            return if policy.is_volatile() {
                self.remove_first_matching(policy)
            } else {
                self.remove_first()
            };
        }

        let now32 = now_secs as u32;
        let mut best: Option<(usize, u64)> = None;
        for _ in 0..samples {
            let i = (self.next_rand() as usize) & (cap - 1);
            let Some(entry) = self.slots[i].entry.as_ref() else {
                continue;
            };
            let header = entry.header();
            let score = match policy {
                EvictionPolicy::AllKeysLru | EvictionPolicy::VolatileLru => {
                    if policy.is_volatile() && !header.has_expire() {
                        continue;
                    }
                    u64::from(now32.wrapping_sub(header.lru()))
                }
                EvictionPolicy::VolatileTtl => {
                    if !header.has_expire() {
                        continue;
                    }
                    // A smaller expire is evicted sooner, so flip it to
                    // "larger score is evicted sooner".
                    u64::MAX - header.expire_ms
                }
                EvictionPolicy::NoEviction
                | EvictionPolicy::AllKeysRandom
                | EvictionPolicy::VolatileRandom => unreachable!(),
            };
            if best.is_none_or(|(_, best_score)| score > best_score) {
                best = Some((i, score));
            }
        }
        if let Some((i, _)) = best {
            return self.remove_at(i);
        }
        // All samples missed (low load, or no sample meets the volatile
        // condition); fall back to scanning.
        self.remove_first_matching(policy)
    }

    fn next_rand(&mut self) -> u64 {
        let mut x = self.rand;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.rand = x;
        x
    }

    fn remove_first(&mut self) -> Option<Entry> {
        for i in 0..self.slots.len() {
            if self.slots[i].entry.is_some() {
                return self.remove_at(i);
            }
        }
        None
    }

    fn remove_first_matching(&mut self, policy: EvictionPolicy) -> Option<Entry> {
        for i in 0..self.slots.len() {
            let Some(entry) = self.slots[i].entry.as_ref() else {
                continue;
            };
            if policy.is_volatile() && !entry.header().has_expire() {
                continue;
            }
            return self.remove_at(i);
        }
        None
    }

    fn remove_at(&mut self, i: usize) -> Option<Entry> {
        let removed = self.slots[i].entry.take()?;
        self.budget.release(removed.total_len());
        if removed.header().has_expire() {
            self.volatile_len -= 1;
        }
        self.close_hole(i);
        self.len -= 1;
        Some(removed)
    }
}
