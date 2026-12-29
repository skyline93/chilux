//! Deferred replies: clients that wait for a condition.
//!
//! Most commands answer straight away. `WAIT` cannot: it answers once enough
//! replicas have acknowledged the client's own write, which may happen on
//! another worker, seconds later. Such a client is parked in the
//! [`WaitRegistry`], and the worker that owns the connection writes the reply
//! when the condition is met.
//!
//! The offset the client waits for is the offset its own write reached in the
//! replication stream. The stream offset is assigned when the ordering pump
//! publishes the entry, so the write origin ([`WriteOrigin`]) follows the
//! write from the write path to the stream and reports the offset back.

mod origin;
mod registry;

pub use origin::{OriginGuard, WriteOrigin, current_origin, set_current_origin};
pub use registry::{WaitEntry, WaitRegistry};
