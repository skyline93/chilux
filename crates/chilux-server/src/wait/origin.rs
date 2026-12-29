//! The write origin of a connection.
//!
//! A write is tagged with the connection that caused it. The ordering pump
//! assigns the offset the write reached in the replication stream when it
//! publishes the entry, and reports it back here. A client that waits for its
//! own write to be replicated therefore learns where its write ended.
//!
//! The pump publishes entries in the order it receives them, but it restores
//! the per-segment order, so two writes of the same connection can reach the
//! stream out of order. The origin therefore tracks the *watermark*: the
//! highest entry whose predecessors have all been published. Only then is the
//! offset of the client's last write known.

use std::collections::BTreeSet;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, Weak};

use super::WaitRegistry;

/// The writes of one connection and the offset they reached in the stream.
#[derive(Debug)]
pub struct WriteOrigin {
    /// Number of entries logged for this connection.
    logged: AtomicU64,
    /// The highest entry sequence whose predecessors have all been published.
    published: AtomicU64,
    /// The stream offset that belongs to the published watermark.
    offset: AtomicU64,
    /// Entries that were published but whose predecessors are not published yet.
    pending: Mutex<BTreeSet<u64>>,
    /// The registry of blocked clients, so a published write can wake the
    /// client that waits for it.
    registry: Weak<WaitRegistry>,
}

impl WriteOrigin {
    /// A new origin that reports to `registry`.
    pub fn new(registry: &Arc<WaitRegistry>) -> Self {
        Self {
            logged: AtomicU64::new(0),
            published: AtomicU64::new(0),
            offset: AtomicU64::new(0),
            pending: Mutex::new(BTreeSet::new()),
            registry: Arc::downgrade(registry),
        }
    }

    /// Reserve the sequence of the next logged entry.
    ///
    /// The sequence is per connection, so a client can tell its own writes
    /// apart from the writes of every other client.
    pub fn allocate(&self) -> u64 {
        self.logged.fetch_add(1, Ordering::AcqRel) + 1
    }

    /// The number of entries logged for this connection.
    pub fn logged(&self) -> u64 {
        self.logged.load(Ordering::Acquire)
    }

    /// The highest entry sequence whose predecessors have all been published.
    pub fn published(&self) -> u64 {
        self.published.load(Ordering::Acquire)
    }

    /// The stream offset that belongs to the published watermark.
    pub fn offset(&self) -> u64 {
        self.offset.load(Ordering::Acquire)
    }

    /// Record that an entry reached the stream at `offset`.
    ///
    /// The watermark advances only when every predecessor of an entry has been
    /// published, so the offset it carries is the end of the client's write
    /// that the watermark covers.
    pub fn publish(&self, seq: u64, offset: u64) {
        let previous = self.published.load(Ordering::Acquire);
        let advanced = {
            let mut pending = self.pending.lock().expect("origin pending poisoned");
            pending.insert(seq);
            let mut published = previous;
            let mut next = published + 1;
            while pending.remove(&next) {
                published = next;
                next += 1;
            }
            published
        };
        if advanced <= previous {
            return;
        }
        // Publish the offset before the watermark: a reader that sees the
        // watermark then also sees the offset that belongs to it.
        self.offset.store(offset, Ordering::Release);
        self.published.store(advanced, Ordering::Release);
        // A client may be waiting for exactly this write.
        if let Some(registry) = self.registry.upgrade() {
            registry.wake_waiting();
        }
    }
}

// The origin of the command that is being executed, if any.
//
// The write path reads the origin to tag the entries it logs. The tag is taken
// from the thread that runs the command, so the write path does not have to
// carry the connection through every call.
thread_local! {
    static CURRENT_ORIGIN: std::cell::RefCell<Option<Arc<WriteOrigin>>> =
        const { std::cell::RefCell::new(None) };
}

/// Set the origin of the command that runs next.
///
/// The previous origin is restored when the guard is dropped, so a nested
/// dispatch does not inherit it.
pub fn set_current_origin(origin: Option<Arc<WriteOrigin>>) -> OriginGuard {
    let previous = CURRENT_ORIGIN.with(|slot| slot.replace(origin));
    OriginGuard { previous }
}

/// Restores the previous write origin when it is dropped.
pub struct OriginGuard {
    previous: Option<Arc<WriteOrigin>>,
}

impl Drop for OriginGuard {
    fn drop(&mut self) {
        let previous = self.previous.take();
        CURRENT_ORIGIN.with(|slot| slot.replace(previous));
    }
}

/// The origin of the command that is being executed.
pub fn current_origin() -> Option<Arc<WriteOrigin>> {
    CURRENT_ORIGIN.with(|slot| slot.borrow().clone())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn origin() -> Arc<WriteOrigin> {
        Arc::new(WriteOrigin::new(&Arc::new(WaitRegistry::new())))
    }

    #[test]
    fn the_sequences_of_a_connection_are_consecutive() {
        let origin = origin();
        assert_eq!(origin.allocate(), 1);
        assert_eq!(origin.allocate(), 2);
        assert_eq!(origin.logged(), 2);
    }

    #[test]
    fn the_watermark_waits_for_the_predecessors() {
        let origin = origin();
        origin.allocate();
        origin.allocate();
        origin.allocate();

        // The entries reach the stream out of order. The offsets grow with the
        // publication order, so the last one to arrive ends the highest.
        origin.publish(2, 200);
        assert_eq!(origin.published(), 0);
        assert_eq!(origin.offset(), 0);

        origin.publish(3, 300);
        assert_eq!(origin.published(), 0);

        // The first entry fills the gap, so the watermark covers all three.
        origin.publish(1, 400);
        assert_eq!(origin.published(), 3);
        // The offset belongs to the entry that completed the advance, so it is
        // never below the offset of an entry the watermark covers.
        assert_eq!(origin.offset(), 400);
    }

    #[test]
    fn a_published_entry_that_follows_its_predecessor_advances_the_watermark() {
        let origin = origin();
        origin.allocate();
        origin.publish(1, 100);
        assert_eq!(origin.published(), 1);
        assert_eq!(origin.offset(), 100);
    }
}
