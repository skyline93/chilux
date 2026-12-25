//! Entry memory layout and allocation.
//!
//! An entry is **one allocation**: a single block laid out as
//! `[EntryHeader 32B][key][value]`. A lookup first compares the 64-bit hash in
//! the header, then memcmps the key on a hit; getting the value costs just one
//! more pointer offset.

use core::fmt;
use core::ptr::NonNull;
use std::alloc::{Layout, alloc, dealloc, handle_alloc_error};
use std::slice;
use std::sync::atomic::{AtomicU32, Ordering};

/// Fixed byte size of the entry header.
///
/// 32 bytes = half a cacheline; an entry with a `16B key + 32B value` is 80
/// bytes in total.
pub const ENTRY_HEADER_LEN: usize = 32;

/// Alignment used for entry allocations (the header has u64 fields).
const ENTRY_ALIGN: usize = 8;

/// Value of `EntryHeader::timer` when no timing-wheel timer is attached.
pub const NO_TIMER: u32 = u32::MAX;

/// Flag bits used by `EntryHeader::flags`.
pub mod flags {
    /// The entry has an expiry time, `expire_ms != 0`.
    pub const EXPIRES: u8 = 1 << 0;
    /// The value is stored inline after the entry (currently always true; it
    /// becomes false only if large-value out-of-line storage is introduced).
    pub const INLINE_VALUE: u8 = 1 << 1;
    /// Reference bit used by the CLOCK eviction algorithm.
    pub const REFERENCED: u8 = 1 << 2;
    /// The key lives in the same allocation as the entry (currently always true;
    /// reserved for a future shared-key optimization).
    pub const KEY_INLINE: u8 = 1 << 3;
}

/// Header at the front of each key's contiguous allocation.
///
/// Layout:
///
/// ```text
/// [EntryHeader 32B][key bytes][value bytes]
/// ```
///
/// The whole entry comes from **one allocation**, with key and value right
/// after the header, so reading the hash, expiry time, and lengths touches only
/// one cacheline.
#[repr(C)]
#[derive(Debug)]
pub struct EntryHeader {
    /// Key hash. Lookups compare this first and can skip the memcmp in almost
    /// all cases.
    pub hash: u64,
    /// Expiry time in milliseconds from the process monotonic clock; `0` means
    /// never expires.
    pub expire_ms: u64,
    /// Value length in bytes.
    pub val_len: u32,
    /// Key length in bytes.
    pub key_len: u16,
    /// Flag bits; see [`flags`].
    pub flags: u8,
    /// Explicit padding keeping `lru` 4-byte aligned within the 32-byte header.
    pub _pad: [u8; 1],
    /// Access recency used by sampled LRU, in seconds since process start.
    ///
    /// A 32-bit second counter wraps after 136 years, so an entry idle for a
    /// long time can no longer look newer than one used just now (the previous
    /// 8-bit counter wrapped every 256 seconds and degraded LRU toward random
    /// eviction).
    ///
    /// The read path updates it under a shared lock, so it must be atomic; it is
    /// read only before allocation and during eviction sampling.
    pub lru: AtomicU32,
    /// Timing-wheel node handle; [`NO_TIMER`] when no timer is attached.
    pub timer: u32,
}

// The layout is a public contract (entries are written directly into the
// allocation block as bytes); any change must update the docs and tests together.
const _: () = assert!(core::mem::size_of::<EntryHeader>() == ENTRY_HEADER_LEN);

impl EntryHeader {
    /// Construct a new header with no expiry and an inline value.
    pub const fn new(hash: u64, key_len: u16, val_len: u32) -> Self {
        Self {
            hash,
            expire_ms: 0,
            key_len,
            val_len,
            flags: flags::INLINE_VALUE | flags::KEY_INLINE,
            lru: AtomicU32::new(0),
            timer: NO_TIMER,
            _pad: [0; 1],
        }
    }

    /// Set the expiry time and keep the `EXPIRES` flag in sync.
    pub fn set_expire(&mut self, expire_ms: u64) {
        self.expire_ms = expire_ms;
        if expire_ms == 0 {
            self.flags &= !flags::EXPIRES;
        } else {
            self.flags |= flags::EXPIRES;
        }
    }

    /// Whether an expiry time is set.
    pub const fn has_expire(&self) -> bool {
        self.flags & flags::EXPIRES != 0
    }

    /// Total bytes occupied by the entry (header + key + value).
    pub const fn total_len(&self) -> usize {
        ENTRY_HEADER_LEN + self.key_len as usize + self.val_len as usize
    }

    /// Last-access time in seconds since process start, used by sampled LRU.
    pub fn lru(&self) -> u32 {
        self.lru.load(Ordering::Relaxed)
    }

    /// Update the access time. The read path holds a shared lock, so this is an
    /// atomic store.
    pub fn touch_lru(&self, now_secs: u32) {
        self.lru.store(now_secs, Ordering::Relaxed);
    }
}

/// An entry with exclusive ownership: one allocation holding the header, key,
/// and value.
///
/// No `Clone` and no shared reference count. The hash table or the caller is
/// the sole owner for its lifetime, so no atomics are needed.
pub struct Entry {
    ptr: NonNull<u8>,
}

// Used within a single-threaded shard; deliberately not `Sync`, to keep it from
// being misused in a multithreaded shared setting.
unsafe impl Send for Entry {}

impl Entry {
    /// Allocate a new entry.
    ///
    /// # Panics
    ///
    /// Panics if the key exceeds 64 KiB. The protocol layer guarantees the key
    /// limit for string keys; this is the final defense.
    pub fn new(hash: u64, key: &[u8], value: &[u8], expire_ms: u64) -> Self {
        Self::new_concat(hash, key, value, &[], expire_ms)
    }

    /// Allocate a new entry whose value is the concatenation of two slices (used
    /// by APPEND to avoid a second copy).
    ///
    /// # Panics
    ///
    /// Panics if the key exceeds 64 KiB or the value exceeds 4 GiB.
    pub fn new_concat(hash: u64, key: &[u8], head: &[u8], tail: &[u8], expire_ms: u64) -> Self {
        let key_len = u16::try_from(key.len()).expect("key longer than 64 KiB");
        let val_len = u32::try_from(head.len() + tail.len()).expect("value longer than 4 GiB");
        let mut header = EntryHeader::new(hash, key_len, val_len);
        header.set_expire(expire_ms);

        let total = header.total_len();
        let layout = Layout::from_size_align(total, ENTRY_ALIGN).expect("invalid entry layout");
        // SAFETY: the layout is non-zero, alloc returns a block aligned to
        // ENTRY_ALIGN, and it is large enough for header + key + value.
        unsafe {
            let raw = alloc(layout);
            let Some(ptr) = NonNull::new(raw) else {
                handle_alloc_error(layout);
            };
            let base = ptr.as_ptr();
            base.cast::<EntryHeader>().write(header);
            let body = base.add(ENTRY_HEADER_LEN);
            core::ptr::copy_nonoverlapping(key.as_ptr(), body, key.len());
            let value_at = body.add(key.len());
            core::ptr::copy_nonoverlapping(head.as_ptr(), value_at, head.len());
            core::ptr::copy_nonoverlapping(tail.as_ptr(), value_at.add(head.len()), tail.len());
            Self { ptr }
        }
    }

    /// Read-only header.
    pub fn header(&self) -> &EntryHeader {
        // SAFETY: ptr points to a valid allocation whose start is an EntryHeader.
        unsafe { &*self.ptr.as_ptr().cast::<EntryHeader>() }
    }

    /// Read-only key.
    pub fn key(&self) -> &[u8] {
        let len = self.header().key_len as usize;
        // SAFETY: the key immediately follows the header, its length comes from
        // the header, and it was written during allocation.
        unsafe { slice::from_raw_parts(self.ptr.as_ptr().add(ENTRY_HEADER_LEN), len) }
    }

    /// Read-only value.
    pub fn value(&self) -> &[u8] {
        let header = self.header();
        let at = ENTRY_HEADER_LEN + header.key_len as usize;
        let len = header.val_len as usize;
        // SAFETY: the value immediately follows the key, its length comes from
        // the header, and it was written during allocation.
        unsafe { slice::from_raw_parts(self.ptr.as_ptr().add(at), len) }
    }

    /// Number of bytes occupied by the whole entry.
    pub fn total_len(&self) -> usize {
        self.header().total_len()
    }

    /// Base address of the allocation (pointing at the header). Used only for
    /// prefetching and debugging; does not expose ownership.
    pub fn as_ptr(&self) -> NonNull<u8> {
        self.ptr
    }

    /// Whether the entry has expired at the caller-supplied millisecond time.
    pub fn is_expired(&self, now_ms: u64) -> bool {
        let h = self.header();
        h.has_expire() && h.expire_ms <= now_ms
    }

    /// Expiry time; `0` means never expires.
    pub fn expire_ms(&self) -> u64 {
        self.header().expire_ms
    }

    /// Change the expiry time (for GETEX / EXPIRE) and keep the `EXPIRES` flag in
    /// sync.
    pub fn set_expire_ms(&mut self, expire_ms: u64) {
        // SAFETY: ptr points to a valid allocation whose start is an EntryHeader,
        // and `&mut self` guarantees exclusive access.
        unsafe {
            (*self.ptr.as_ptr().cast::<EntryHeader>()).set_expire(expire_ms);
        }
    }

    /// Timing-wheel node handle; `None` when no timer is attached.
    pub fn timer(&self) -> Option<u32> {
        let timer = self.header().timer;
        (timer != NO_TIMER).then_some(timer)
    }

    /// Set the timing-wheel node handle.
    pub fn set_timer(&mut self, timer: Option<u32>) {
        // SAFETY: ptr points to a valid allocation whose start is an EntryHeader,
        // and `&mut self` guarantees exclusive access.
        unsafe {
            (*self.ptr.as_ptr().cast::<EntryHeader>()).timer = timer.unwrap_or(NO_TIMER);
        }
    }

    /// Set the LRU timestamp in seconds; called only while the entry is not yet
    /// shared.
    pub fn set_lru(&mut self, now_secs: u32) {
        self.header().lru.store(now_secs, Ordering::Relaxed);
    }

    /// Update the access time on the read path.
    pub fn touch_lru(&self, now_secs: u32) {
        self.header().touch_lru(now_secs);
    }
}

impl fmt::Debug for Entry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Entry")
            .field("hash", &self.header().hash)
            .field("key", &self.key())
            .field("value_len", &self.value().len())
            .field("expire_ms", &self.expire_ms())
            .finish()
    }
}

impl Drop for Entry {
    fn drop(&mut self) {
        let total = self.total_len();
        let layout = Layout::from_size_align(total, ENTRY_ALIGN).expect("invalid entry layout");
        // SAFETY: uses exactly the same layout as the allocation in this type's
        // constructor.
        unsafe { dealloc(self.ptr.as_ptr(), layout) };
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn header_is_32_bytes() {
        assert_eq!(core::mem::size_of::<EntryHeader>(), ENTRY_HEADER_LEN);
        assert_eq!(core::mem::align_of::<EntryHeader>(), 8);
    }

    #[test]
    fn header_stays_within_one_cacheline_pair() {
        // An entry with a 16B key + 32B value must fit in two 64B cachelines.
        let h = EntryHeader::new(0, 16, 32);
        assert_eq!(h.total_len(), 80);
        assert!(h.total_len() <= 128);
    }

    #[test]
    fn expire_flag_tracks_value() {
        let mut h = EntryHeader::new(1, 3, 4);
        assert!(!h.has_expire());
        h.set_expire(1700);
        assert!(h.has_expire());
        h.set_expire(0);
        assert!(!h.has_expire());
    }

    #[test]
    fn new_sets_inline_flags() {
        let h = EntryHeader::new(0, 0, 0);
        assert_ne!(h.flags & flags::INLINE_VALUE, 0);
        assert_ne!(h.flags & flags::KEY_INLINE, 0);
    }

    #[test]
    fn entry_round_trips_bytes() {
        let e = Entry::new(7, b"user:1001", b"hello", 0);
        assert_eq!(e.header().hash, 7);
        assert_eq!(e.key(), b"user:1001");
        assert_eq!(e.value(), b"hello");
        assert_eq!(e.expire_ms(), 0);
        assert_eq!(e.total_len(), ENTRY_HEADER_LEN + 9 + 5);
        assert!(!e.is_expired(u64::MAX));
    }

    #[test]
    fn entry_handles_empty_and_binary_values() {
        let e = Entry::new(0, b"", b"", 0);
        assert_eq!(e.key(), b"");
        assert_eq!(e.value(), b"");
        assert_eq!(e.total_len(), ENTRY_HEADER_LEN);

        let value = [0u8, b'\r', b'\n', 255];
        let e = Entry::new(0, b"k", &value, 0);
        assert_eq!(e.value(), &value);
    }

    #[test]
    fn concat_matches_manual_join() {
        let e = Entry::new_concat(0, b"k", b"abc", b"de", 99);
        assert_eq!(e.value(), b"abcde");
        assert!(e.is_expired(100));
        assert!(e.is_expired(99));
        assert!(!e.is_expired(98));
    }

    #[test]
    fn set_expire_ms_updates_header() {
        let mut e = Entry::new(0, b"k", b"v", 0);
        assert!(!e.is_expired(u64::MAX));
        e.set_expire_ms(10);
        assert_eq!(e.expire_ms(), 10);
        assert!(e.header().has_expire());
        assert!(e.is_expired(10));
        e.set_expire_ms(0);
        assert!(!e.header().has_expire());
        assert!(!e.is_expired(u64::MAX));
    }

    #[test]
    fn entry_is_8_byte_aligned() {
        let e = Entry::new(0, b"key", b"value", 0);
        let _h: &EntryHeader = e.header(); // misalignment would be UB here; the test is illustrative
        assert_eq!(e.key().as_ptr() as usize % ENTRY_ALIGN, 0);
    }

    #[test]
    fn timer_handle_round_trips() {
        let mut e = Entry::new(0, b"k", b"v", 0);
        assert_eq!(e.timer(), None);
        e.set_timer(Some(42));
        assert_eq!(e.timer(), Some(42));
        e.set_timer(None);
        assert_eq!(e.timer(), None);
    }

    #[test]
    fn lru_is_shared_readable_and_writable() {
        let mut e = Entry::new(0, b"k", b"v", 0);
        e.set_lru(7);
        assert_eq!(e.header().lru(), 7);
        let shared = &e;
        shared.touch_lru(9);
        assert_eq!(shared.header().lru(), 9);
    }
}
