//! Clearing the whole data set (`FLUSHDB` / `FLUSHALL`).

use super::*;

impl Db {
    /// Clear everything (FLUSHDB/FLUSHALL).
    pub fn flush(&self) {
        let handle = self.segs.first().and_then(|seg| seg.read().log.clone());
        let Some(handle) = handle else {
            for seg in &*self.segs {
                seg.write().clear();
            }
            return;
        };

        // Take every lock: the flush marker must be ordered after every earlier effect and
        // before every later one.
        let mut guards: Vec<_> = self.segs.iter().map(|seg| seg.write()).collect();
        let (ack, rx) = if handle.durable {
            let (tx, rx) = crossbeam_channel::bounded(1);
            (Some(tx), Some(rx))
        } else {
            (None, None)
        };
        let sent = handle.tx.send(LogMsg::Flush { ack }).is_ok();
        for guard in guards.iter_mut() {
            guard.clear();
        }
        drop(guards);
        if sent {
            wait_ack(rx);
        }
    }
}
