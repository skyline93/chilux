//! Storage engine: entry memory layout, hash table, memory accounting, eviction
//! policy, and the segmented lock used by shared storage.
//!
//! Both threading models share the same underlying pieces:
//!
//! - **Sharded mode**: a table is accessed by a single OS thread, so the table
//!   itself needs no lock;
//! - **Shared mode**: threads are assigned by key hash to a power-of-two number
//!   of segments, each with its own spin read-write lock ([`lock::SegLock`]);
//!   reads run in parallel, writes are exclusive, and the data still exists only
//!   once.
//!
//! Concurrent correctness is guaranteed by `SegLock`; see the docs on [`lock`].

#![deny(unsafe_op_in_unsafe_fn)]
#![warn(missing_docs)]

/// Entry memory layout and flag bits.
pub mod entry;
/// Segmented spin read-write lock for shared storage.
pub mod lock;
/// Per-shard memory accounting.
pub mod memory;
/// Eviction policy.
pub mod policy;
/// Per-shard hash table.
pub mod table;

pub use entry::{ENTRY_HEADER_LEN, Entry, EntryHeader, flags};
pub use lock::{ReadGuard, SegLock};
pub use memory::MemoryBudget;
pub use policy::EvictionPolicy;
pub use table::{OutOfMemory, Table};

/// Prefetch a cacheline into L1.
///
/// Used only on batched hot paths: issue one PRFM for a random address that has
/// not been accessed yet but will be soon, so its latency overlaps with the
/// work for the rest of the batch. A prefetch does not fault in pages and does
/// not read any value, so it is safe to call on any address.
#[inline(always)]
pub fn prefetch_read(ptr: *const u8) {
    #[cfg(target_arch = "aarch64")]
    unsafe {
        // The `_prefetch` intrinsic is not yet stable (issue #117217), so emit a
        // raw PRFM. pldl1keep = prefetch into L1, with no memory side effects.
        core::arch::asm!(
            "prfm pldl1keep, [{ptr}]",
            ptr = in(reg) ptr,
            options(nostack, readonly, preserves_flags)
        );
    }
    #[cfg(target_arch = "x86_64")]
    unsafe {
        core::arch::x86_64::_mm_prefetch::<{ core::arch::x86_64::_MM_HINT_T0 }>(ptr.cast());
    }
    #[cfg(not(any(target_arch = "aarch64", target_arch = "x86_64")))]
    {
        let _ = ptr;
    }
}
