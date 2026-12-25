//! Segmented lock: a minimal spin read-write lock for shared storage.
//!
//! Why not `std::sync::RwLock`: on macOS its fast path is still a
//! `pthread_rwlock_rdlock` (about 20ns to lock, 20ns to unlock). The hot path
//! takes a lock on every command, and those tens of nanoseconds land directly
//! in the 250ns/op single-threaded budget — a 15% slowdown on one core to gain
//! multicore is not worth it.
//!
//! The critical section here is one hash-table probe or insert (tens to
//! hundreds of nanoseconds), which is shorter than a thread wakeup, so spinning
//! is the right choice. The lock word is a single `AtomicUsize`:
//!
//! ```text
//! 0                 = free
//! 1 ..= WRITER-1    = reader count
//! WRITER (top bit)  = writer exclusive
//! ```

use core::cell::UnsafeCell;
use core::ops::{Deref, DerefMut};
use core::sync::atomic::{AtomicUsize, Ordering};

/// Writer flag (top bit). The reader count never reaches this bit.
const WRITER: usize = 1 << (usize::BITS - 1);

/// A spin read-write lock guarding a `T`.
#[derive(Debug)]
pub struct SegLock<T> {
    state: AtomicUsize,
    value: UnsafeCell<T>,
}

// SAFETY: `state` guarantees that at any moment there is either one writer or
// any number of readers; shared access is safe as long as `T` can move between
// threads.
unsafe impl<T: Send> Send for SegLock<T> {}
unsafe impl<T: Send> Sync for SegLock<T> {}

impl<T> SegLock<T> {
    /// Create a new lock.
    pub const fn new(value: T) -> Self {
        Self {
            state: AtomicUsize::new(0),
            value: UnsafeCell::new(value),
        }
    }

    /// Acquire the read lock, spinning while a writer holds the lock.
    #[inline]
    pub fn read(&self) -> ReadGuard<'_, T> {
        loop {
            let state = self.state.load(Ordering::Relaxed);
            if state & WRITER == 0
                && self
                    .state
                    .compare_exchange_weak(state, state + 1, Ordering::Acquire, Ordering::Relaxed)
                    .is_ok()
            {
                return ReadGuard { lock: self };
            }
            // A writer is present: spin until it leaves, avoiding repeated CAS
            // bus contention while the writer holds the lock.
            while self.state.load(Ordering::Relaxed) & WRITER != 0 {
                core::hint::spin_loop();
            }
        }
    }

    /// Acquire the write lock.
    #[inline]
    pub fn write(&self) -> WriteGuard<'_, T> {
        loop {
            if self
                .state
                .compare_exchange_weak(0, WRITER, Ordering::Acquire, Ordering::Relaxed)
                .is_ok()
            {
                return WriteGuard { lock: self };
            }
            core::hint::spin_loop();
        }
    }

    /// Try to acquire the write lock without spinning.
    ///
    /// Cross-segment eviction uses this: it must never block while another
    /// segment lock is held, or two writers evicting from each other's segments
    /// could deadlock.
    #[inline]
    pub fn try_write(&self) -> Option<WriteGuard<'_, T>> {
        self.state
            .compare_exchange(0, WRITER, Ordering::Acquire, Ordering::Relaxed)
            .ok()
            .map(|_| WriteGuard { lock: self })
    }

    /// Read the inner value; for single-threaded paths and tests only (the
    /// caller must ensure there is no concurrency).
    ///
    /// # Safety
    ///
    /// No other thread may access the same lock during the call.
    #[inline]
    pub unsafe fn get_unchecked(&self) -> &T {
        // SAFETY: the caller guarantees exclusive access.
        unsafe { &*self.value.get() }
    }

    /// Mutably access the inner value; for single-threaded paths and tests only.
    ///
    /// # Safety
    ///
    /// No other thread may access the same lock during the call.
    #[allow(clippy::mut_from_ref)]
    #[inline]
    pub unsafe fn get_unchecked_mut(&self) -> &mut T {
        // SAFETY: the caller guarantees exclusive access.
        unsafe { &mut *self.value.get() }
    }
}

/// Read guard.
#[derive(Debug)]
pub struct ReadGuard<'a, T> {
    lock: &'a SegLock<T>,
}

impl<T> Deref for ReadGuard<'_, T> {
    type Target = T;

    #[inline]
    fn deref(&self) -> &T {
        // SAFETY: no writer can enter while the read lock is held.
        unsafe { &*self.lock.value.get() }
    }
}

impl<T> Drop for ReadGuard<'_, T> {
    #[inline]
    fn drop(&mut self) {
        self.lock.state.fetch_sub(1, Ordering::Release);
    }
}

/// Write guard.
#[derive(Debug)]
pub struct WriteGuard<'a, T> {
    lock: &'a SegLock<T>,
}

impl<T> Deref for WriteGuard<'_, T> {
    type Target = T;

    #[inline]
    fn deref(&self) -> &T {
        // SAFETY: there are no other readers or writers while the write lock is held.
        unsafe { &*self.lock.value.get() }
    }
}

impl<T> DerefMut for WriteGuard<'_, T> {
    #[inline]
    fn deref_mut(&mut self) -> &mut T {
        // SAFETY: there are no other readers or writers while the write lock is held.
        unsafe { &mut *self.lock.value.get() }
    }
}

impl<T> Drop for WriteGuard<'_, T> {
    #[inline]
    fn drop(&mut self) {
        self.lock.state.store(0, Ordering::Release);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    #[test]
    fn read_write_roundtrip() {
        let lock = SegLock::new(7u64);
        assert_eq!(*lock.read(), 7);
        *lock.write() = 9;
        assert_eq!(*lock.read(), 9);
    }

    #[test]
    fn many_readers_share() {
        let lock = Arc::new(SegLock::new(vec![1u64, 2, 3]));
        let threads: Vec<_> = (0..8)
            .map(|_| {
                let lock = Arc::clone(&lock);
                std::thread::spawn(move || {
                    for _ in 0..10_000 {
                        assert_eq!(lock.read().len(), 3);
                    }
                })
            })
            .collect();
        for t in threads {
            t.join().unwrap();
        }
    }

    #[test]
    fn writers_exclude_each_other() {
        let lock = Arc::new(SegLock::new(0u64));
        let threads: Vec<_> = (0..4)
            .map(|_| {
                let lock = Arc::clone(&lock);
                std::thread::spawn(move || {
                    for _ in 0..10_000 {
                        *lock.write() += 1;
                    }
                })
            })
            .collect();
        for t in threads {
            t.join().unwrap();
        }
        assert_eq!(*lock.read(), 40_000);
    }
}
