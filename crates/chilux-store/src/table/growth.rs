//! Slot growth, probing and hole closing.

use super::*;

impl Table {
    /// Linear probing: return the slot holding the key.
    ///
    /// The table grows at a 5/8 load factor, so an empty slot always exists and
    /// the loop terminates.
    #[inline]
    pub(super) fn probe(&self, hash: u64, key: &[u8]) -> Option<usize> {
        if self.slots.is_empty() {
            return None;
        }
        let mask = self.slots.len() - 1;
        let mut i = (hash as usize) & mask;
        loop {
            let slot = &self.slots[i];
            match &slot.entry {
                None => return None,
                Some(entry) if slot.hash == hash && entry.key() == key => return Some(i),
                Some(_) => i = (i + 1) & mask,
            }
        }
    }

    /// Grow: double the size, then rehash every entry into the new slot array.
    pub(super) fn grow_slots(&mut self) {
        let cap = self.slots.len();
        if cap == 0 {
            self.slots = vec_slots(INITIAL_CAPACITY);
            return;
        }
        // (len + 1) / cap > LOAD_NUM / LOAD_DEN
        if (self.len + 1) * LOAD_DEN <= cap * LOAD_NUM {
            return;
        }

        let new_cap = cap * 2;
        let mut fresh = vec_slots(new_cap);
        let mask = new_cap - 1;
        for mut slot in core::mem::take(&mut self.slots) {
            if let Some(entry) = slot.entry.take() {
                let mut i = (slot.hash as usize) & mask;
                while fresh[i].entry.is_some() {
                    i = (i + 1) & mask;
                }
                fresh[i] = Slot {
                    hash: slot.hash,
                    entry: Some(entry),
                };
            }
        }
        self.slots = fresh;
    }

    /// Backward shift after deletion: move later entries on the probe chain
    /// forward, leaving no tombstones.
    pub(super) fn close_hole(&mut self, mut hole: usize) {
        let mask = self.slots.len() - 1;
        let mut j = hole;
        loop {
            j = (j + 1) & mask;
            if self.slots[j].entry.is_none() {
                break;
            }
            let home = (self.slots[j].hash as usize) & mask;
            // Entry j can move forward only if the hole lies on the probe path
            // from home to j; otherwise moving it makes this key unlookupable
            // (a lookup hits the empty slot before reaching the new position).
            if dist(home, hole, mask) < dist(home, j, mask) {
                let hash = self.slots[j].hash;
                let entry = self.slots[j].entry.take();
                self.slots[hole] = Slot { hash, entry };
                hole = j;
            }
        }
    }
}

fn vec_slots(n: usize) -> Vec<Slot> {
    let mut v = Vec::with_capacity(n);
    v.resize_with(n, || Slot::EMPTY);
    v
}
