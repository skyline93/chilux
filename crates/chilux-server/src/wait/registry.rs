//! The registry of clients that wait for a deferred reply.
//!
//! A client that runs `WAIT` cannot be answered straight away: the reply is
//! only known once enough replicas have acknowledged the client's write. The
//! client is parked here, and the reply is written by the worker that owns the
//! connection once the condition is met.
//!
//! The registry is shared by every worker, so an acknowledgement that arrives
//! on one worker can complete a client that is parked on another.

use std::collections::HashMap;
use std::fmt;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use crate::evloop::Waker;

use super::origin::WriteOrigin;

/// One client waiting for a deferred reply.
pub struct WaitEntry {
    /// The number of replicas that must acknowledge the target offset.
    pub numreplicas: usize,
    /// The sequence of the client's last write.
    pub write_seq: u64,
    /// The origin that resolves the sequence into an offset.
    pub origin: Arc<WriteOrigin>,
    /// The deadline in Unix milliseconds; `0` means the client waits forever.
    pub deadline_ms: AtomicU64,
    /// The wake handle of the worker that owns the connection.
    waker: Waker,
    /// The offset the replicas must reach; `None` until the client's write
    /// reached the stream.
    target: Mutex<Option<u64>>,
    /// The reply, once the wait is over.
    reply: Mutex<Option<i64>>,
}

impl fmt::Debug for WaitEntry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WaitEntry")
            .field("numreplicas", &self.numreplicas)
            .field("write_seq", &self.write_seq)
            .field("target", &self.target())
            .finish()
    }
}

impl WaitEntry {
    /// A new entry for a client that waits for `numreplicas` acknowledgements.
    pub fn new(
        numreplicas: usize,
        write_seq: u64,
        origin: Arc<WriteOrigin>,
        deadline_ms: u64,
        waker: Waker,
    ) -> Self {
        Self {
            numreplicas,
            write_seq,
            origin,
            deadline_ms: AtomicU64::new(deadline_ms),
            waker,
            target: Mutex::new(None),
            reply: Mutex::new(None),
        }
    }

    /// The offset the replicas must reach, once it is known.
    pub fn target(&self) -> Option<u64> {
        *self.target.lock().expect("wait target poisoned")
    }

    /// The reply, once the wait is over.
    pub fn reply(&self) -> Option<i64> {
        *self.reply.lock().expect("wait reply poisoned")
    }

    /// Take the reply, so the worker writes it exactly once.
    pub fn take_reply(&self) -> Option<i64> {
        self.reply.lock().expect("wait reply poisoned").take()
    }

    /// Store the reply and wake the worker that owns the connection.
    pub fn complete(&self, count: i64) {
        *self.reply.lock().expect("wait reply poisoned") = Some(count);
        let _ = self.waker.wake();
    }
}

/// The registry of clients waiting for a deferred reply.
#[derive(Debug, Default)]
pub struct WaitRegistry {
    entries: Mutex<HashMap<u64, Arc<WaitEntry>>>,
    /// The number of waiting clients, so the write path can tell whether
    /// anybody waits without taking the lock.
    waiting: AtomicUsize,
}

impl WaitRegistry {
    /// A new, empty registry.
    pub fn new() -> Self {
        Self::default()
    }

    /// Park a client until its condition is met.
    pub fn register(&self, client_id: u64, entry: Arc<WaitEntry>) {
        self.entries
            .lock()
            .expect("wait registry poisoned")
            .insert(client_id, entry);
        self.waiting.fetch_add(1, Ordering::AcqRel);
    }

    /// Remove a client that stopped waiting.
    pub fn remove(&self, client_id: u64) {
        let removed = self
            .entries
            .lock()
            .expect("wait registry poisoned")
            .remove(&client_id);
        if removed.is_some() {
            self.waiting.fetch_sub(1, Ordering::AcqRel);
        }
    }

    /// The number of clients waiting.
    pub fn len(&self) -> usize {
        self.waiting.load(Ordering::Acquire)
    }

    /// Whether no client is waiting.
    pub fn is_empty(&self) -> bool {
        self.waiting.load(Ordering::Acquire) == 0
    }

    /// The earliest deadline among the waiting clients, in Unix milliseconds.
    ///
    /// A client without a deadline never expires, so it does not bound the
    /// wait of the event loop.
    pub fn next_deadline_ms(&self) -> Option<u64> {
        self.entries
            .lock()
            .expect("wait registry poisoned")
            .values()
            .filter_map(|entry| {
                let deadline = entry.deadline_ms.load(Ordering::Acquire);
                (deadline != 0).then_some(deadline)
            })
            .min()
    }

    /// Evaluate the waiting clients and complete the ones whose condition is
    /// met.
    ///
    /// `count_acks` counts the replicas that acknowledged an offset.
    pub fn evaluate(&self, count_acks: &dyn Fn(u64) -> usize) {
        for (client_id, entry) in self.entries() {
            let Some(target) = self.resolve_target(&entry) else {
                continue;
            };
            let count = count_acks(target);
            if count >= entry.numreplicas {
                self.complete(client_id, &entry, count as i64);
            }
        }
    }

    /// Complete the clients whose deadline passed.
    ///
    /// The reply carries the number of replicas that acknowledged in time, so
    /// a timeout is never an error.
    pub fn expire(&self, count_acks: &dyn Fn(u64) -> usize, now_ms: u64) {
        let expired: Vec<(u64, Arc<WaitEntry>)> = self
            .entries()
            .into_iter()
            .filter(|(_, entry)| {
                let deadline = entry.deadline_ms.load(Ordering::Acquire);
                deadline != 0 && now_ms >= deadline
            })
            .collect();
        for (client_id, entry) in expired {
            let count = self.resolve_target(&entry).map(count_acks).unwrap_or(0);
            self.complete(client_id, &entry, count as i64);
        }
    }

    /// Wake the workers of the waiting clients, so they check their condition.
    pub fn wake_waiting(&self) {
        for entry in self.entries().into_iter().map(|(_, entry)| entry) {
            let _ = entry.waker.wake();
        }
    }

    /// The waiting clients, as a snapshot.
    fn entries(&self) -> Vec<(u64, Arc<WaitEntry>)> {
        self.entries
            .lock()
            .expect("wait registry poisoned")
            .iter()
            .map(|(client_id, entry)| (*client_id, Arc::clone(entry)))
            .collect()
    }

    /// The offset the replicas must reach.
    ///
    /// The offset is known once the client's write reached the stream; until
    /// then the client waits.
    fn resolve_target(&self, entry: &WaitEntry) -> Option<u64> {
        let mut slot = entry.target.lock().expect("wait target poisoned");
        match *slot {
            Some(target) => Some(target),
            None => {
                if entry.origin.published() < entry.write_seq {
                    return None;
                }
                let target = entry.origin.offset();
                *slot = Some(target);
                Some(target)
            }
        }
    }

    /// Answer a client and unpark it.
    fn complete(&self, client_id: u64, entry: &Arc<WaitEntry>, count: i64) {
        let removed = self
            .entries
            .lock()
            .expect("wait registry poisoned")
            .remove(&client_id);
        if removed.is_some() {
            self.waiting.fetch_sub(1, Ordering::AcqRel);
        }
        entry.complete(count);
    }
}
