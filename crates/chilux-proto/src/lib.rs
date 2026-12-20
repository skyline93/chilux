//! RESP2 / RESP3 wire protocol: incremental parsing and zero-allocation encoding.
//!
//! This crate **does no IO** and **holds no connection state**: the parse functions
//! extract one command from a caller-provided byte slice at a given offset, returning
//! `Ok(None)` when the data is incomplete; the connection layer calls them again with a
//! larger slice once more bytes have arrived. This avoids the extra copy that an
//! internal parser buffer would incur.

#![deny(unsafe_op_in_unsafe_fn)]
#![warn(missing_docs)]

/// Reply encoder.
pub mod encode;
/// Error type and user-visible error messages.
pub mod error;
/// Command parsing: type-byte dispatch, CRLF scanning, argument slicing.
pub mod parser;

pub use encode::Writer;
pub use error::ParseError;
pub use parser::{Command, MAX_ARGS, MAX_BULK_LEN, parse_command};

/// Wire protocol version. The client switches to RESP3 after sending `HELLO 3`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum RespVersion {
    /// RESP2, the default. Null is represented as `$-1` / `*-1`.
    #[default]
    V2,
    /// RESP3. Null uses `_`, maps use `%`, sets use `~`, booleans use `#`.
    V3,
}
