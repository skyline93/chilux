//! Network layer: event loop abstraction, socket parameters, buffering strategy.
//!
//! The default backend is `mio` (epoll on Linux, kqueue on macOS), with an
//! io_uring backend on Linux; both implement the same trait, and the runtime
//! falls back automatically when probing fails.
//!
//! This crate provides the [`conn::Conn`] buffers and listen helpers; the event
//! loop itself lives in `chilux-server`.

#![deny(unsafe_op_in_unsafe_fn)]
#![warn(missing_docs)]

use core::fmt;

/// Connection buffers and read/write state.
pub mod conn;

pub use conn::Conn;
/// The event loop reuses mio's types directly (server accesses them via `chilux_net::mio`).
pub use mio;

/// Event loop backend.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Backend {
    /// `mio`: portable epoll/kqueue; the default backend, available everywhere.
    #[default]
    Mio,
    /// `io_uring`: Linux 5.19+ only; amortizes syscalls better.
    IoUring,
}

impl Backend {
    /// Parse a name from the command line or config.
    pub fn parse(s: &str) -> Option<Self> {
        match s.to_ascii_lowercase().as_str() {
            "mio" | "epoll" => Some(Self::Mio),
            "io_uring" | "io-uring" | "uring" => Some(Self::IoUring),
            _ => None,
        }
    }

    /// Canonical name.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Mio => "mio",
            Self::IoUring => "io_uring",
        }
    }
}

impl fmt::Display for Backend {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Network and buffering parameters.
///
/// The defaults follow a simple budget: the read buffer should swallow one
/// pipelined batch of commands, and the write high-water mark should absorb bursts
/// without letting a slow client exhaust memory.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NetConfig {
    /// Initial per-connection read buffer, in bytes.
    pub read_buf: usize,
    /// Per-connection read buffer limit; exceeding it while the data is still
    /// incomplete means an oversized command or an attack. The server derives
    /// this from `--proto-max-bulk-len` (so a legal large bulk fits); the bare
    /// `NetConfig::default()` is 16 MiB.
    pub read_buf_max: usize,
    /// Initial per-connection write buffer, in bytes.
    pub write_buf: usize,
    /// Write buffer high-water mark; past it, reading from that connection is
    /// paused (backpressure).
    pub write_high_water: usize,
    /// Hard limit on pending output; past it the connection is closed after the
    /// buffer is flushed. `0` disables the limit.
    pub write_buf_max: usize,
    /// Whether to enable `TCP_NODELAY`. It must be on, otherwise Nagle delays
    /// small packets into the 40 ms range.
    pub tcp_nodelay: bool,
    /// `listen(2)` backlog.
    pub backlog: i32,
    /// How many microseconds epoll spins before blocking, balancing latency and
    /// idle CPU.
    pub spin_before_block_us: u64,
}

impl Default for NetConfig {
    fn default() -> Self {
        Self {
            // Start at 32 KiB: a p16 batch of 32 B values is only ~450 B, so
            // 4 KiB would do; but a p16 batch of 10 KiB values is ~160 KiB, and
            // starting at 4 KiB means repeated growth 4→8→16→…→256 KiB plus many
            // extra recv calls. A larger buffer costs only 32 KiB of virtual
            // memory per connection, far less than the syscalls and copies it
            // saves.
            read_buf: 32 * 1024,
            read_buf_max: 16 * 1024 * 1024,
            write_buf: 4 * 1024,
            write_high_water: 256 * 1024,
            write_buf_max: 64 * 1024 * 1024,
            tcp_nodelay: true,
            backlog: 511,
            spin_before_block_us: 100,
        }
    }
}

impl NetConfig {
    /// Basic consistency check, called at startup.
    pub fn validate(&self) -> Result<(), ConfigError> {
        if self.read_buf == 0 || self.read_buf > self.read_buf_max {
            return Err(ConfigError::Invalid(
                "read_buf must be > 0 and <= read_buf_max",
            ));
        }
        if self.write_buf == 0 || self.write_buf > self.write_high_water {
            return Err(ConfigError::Invalid(
                "write_buf must be > 0 and <= write_high_water",
            ));
        }
        if self.write_buf_max != 0 && self.write_buf_max < self.write_high_water {
            return Err(ConfigError::Invalid(
                "write_buf_max must be 0 or >= write_high_water",
            ));
        }
        if self.backlog <= 0 {
            return Err(ConfigError::Invalid("backlog must be > 0"));
        }
        Ok(())
    }
}

/// Configuration error.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConfigError {
    /// A parameter is inconsistent.
    Invalid(&'static str),
}

impl fmt::Display for ConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Invalid(msg) => f.write_str(msg),
        }
    }
}

impl core::error::Error for ConfigError {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn backend_parses_aliases() {
        assert_eq!(Backend::parse("mio"), Some(Backend::Mio));
        assert_eq!(Backend::parse("EPOLL"), Some(Backend::Mio));
        assert_eq!(Backend::parse("io_uring"), Some(Backend::IoUring));
        assert_eq!(Backend::parse("io-uring"), Some(Backend::IoUring));
        assert_eq!(Backend::parse("dpdk"), None);
    }

    #[test]
    fn default_config_is_valid() {
        assert_eq!(NetConfig::default().validate(), Ok(()));
    }

    #[test]
    fn invalid_buffers_are_rejected() {
        let bad = NetConfig {
            read_buf: 8 * 1024,
            read_buf_max: 4 * 1024,
            ..NetConfig::default()
        };
        assert!(bad.validate().is_err());
    }
}
