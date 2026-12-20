//! Event-loop backends.
//!
//! `Server` depends only on the [`EventLoop`] trait defined here:
//!
//! - macOS: kqueue (`kevent64`), see [`kq`];
//! - Linux: epoll, see [`epoll`];
//! - Linux with the `io-uring` feature: a completion-based io_uring backend that does not
//!   reuse [`EventLoop`] but is implemented separately by [`crate::uring_server`]
//!   (completion and readiness models have different semantics).
//!
//! The backend is chosen at runtime: if io_uring is requested but the kernel/seccomp/compile
//! feature does not support it, the reason is recorded and the server falls back to epoll
//! without interruption.

use std::io;
use std::os::unix::io::RawFd;
use std::time::Duration;

use chilux_net::Backend;

#[cfg(target_os = "linux")]
pub mod epoll;
#[cfg(target_os = "macos")]
pub mod kq;
#[cfg(all(target_os = "linux", feature = "io-uring"))]
pub mod uring;

/// One readiness event.
#[derive(Clone, Copy)]
pub struct Event {
    token: u32,
    readable: bool,
    writable: bool,
    wake: bool,
}

impl Event {
    pub(crate) fn new(token: u32, readable: bool, writable: bool) -> Self {
        Self {
            token,
            readable,
            writable,
            wake: false,
        }
    }

    pub(crate) fn wake() -> Self {
        Self {
            token: 0,
            readable: false,
            writable: false,
            wake: true,
        }
    }

    pub fn token(&self) -> u32 {
        self.token
    }

    pub fn is_readable(&self) -> bool {
        self.readable
    }

    pub fn is_writable(&self) -> bool {
        self.writable
    }

    pub fn is_wake(&self) -> bool {
        self.wake
    }
}

/// Unified interface for readiness event loops. After one `poll`, `events()` returns the fds
/// that became ready.
///
/// `Send`: each backend instance is bound to its own thread but must be constructed before
/// thread creation and then moved over.
pub trait EventLoop: Send {
    /// Register an fd or adjust its interest set. Safe to call repeatedly (idempotent).
    fn set_interest(&mut self, fd: RawFd, token: u32, readable: bool, writable: bool);
    /// Wait for events; `None` means sleep until an event.
    fn poll(&mut self, timeout: Option<Duration>) -> io::Result<()>;
    /// Results of the current `poll`, valid until the next `poll`.
    fn events(&self) -> &[Event];
    /// Cross-thread wake handle.
    fn waker(&self) -> Waker;
    /// Diagnostic counters: `(poll calls, total nanoseconds, empty returns, empty-return nanoseconds)`.
    fn stats(&self) -> (u64, u64, u64, u64);
}

/// Platform-specific wake handle. Can be copied, held, and called across threads.
#[derive(Clone, Copy)]
pub enum Waker {
    #[cfg(target_os = "macos")]
    Kq(kq::Waker),
    #[cfg(target_os = "linux")]
    Epoll(epoll::Waker),
    #[cfg(all(target_os = "linux", feature = "io-uring"))]
    Uring(uring::Waker),
}

impl Waker {
    pub fn wake(&self) -> io::Result<()> {
        match self {
            #[cfg(target_os = "macos")]
            Self::Kq(w) => w.wake(),
            #[cfg(target_os = "linux")]
            Self::Epoll(w) => w.wake(),
            #[cfg(all(target_os = "linux", feature = "io-uring"))]
            Self::Uring(w) => w.wake(),
        }
    }
}

/// Create a readiness event loop (mio backend).
pub fn new() -> io::Result<Box<dyn EventLoop>> {
    #[cfg(target_os = "macos")]
    {
        Ok(Box::new(kq::Poller::new()?))
    }
    #[cfg(target_os = "linux")]
    {
        Ok(Box::new(epoll::Poller::new()?))
    }
    #[cfg(not(any(target_os = "macos", target_os = "linux")))]
    {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "no event loop backend for this platform",
        ))
    }
}

/// Resolve the backend actually used. Returns `(actual backend, fallback reason)`; a `None`
/// reason means the requested backend is used.
///
/// Probing only checks whether a ring can be created; the real ring is created by
/// [`crate::uring_server`]. Creating it can theoretically fail after probing (e.g. fd limits);
/// startup then fails outright rather than silently falling back.
pub fn resolve(requested: Backend) -> (Backend, Option<String>) {
    match requested {
        Backend::Mio => (Backend::Mio, None),
        Backend::IoUring => match uring_probe() {
            Ok(()) => (Backend::IoUring, None),
            Err(reason) => (Backend::Mio, Some(reason)),
        },
    }
}

#[cfg(all(target_os = "linux", feature = "io-uring"))]
fn uring_probe() -> Result<(), String> {
    uring::probe().map_err(|err| err.to_string())
}

#[cfg(not(all(target_os = "linux", feature = "io-uring")))]
fn uring_probe() -> Result<(), String> {
    #[cfg(not(target_os = "linux"))]
    {
        Err("io_uring is Linux-only".to_owned())
    }
    #[cfg(target_os = "linux")]
    {
        Err("built without the `io-uring` feature".to_owned())
    }
}

/// Name of the readiness backend in use, for startup logs.
pub fn readiness_name() -> &'static str {
    #[cfg(target_os = "macos")]
    {
        "kevent64"
    }
    #[cfg(target_os = "linux")]
    {
        "epoll"
    }
    #[cfg(not(any(target_os = "macos", target_os = "linux")))]
    {
        "none"
    }
}

/// Name of the backend actually in effect, for startup logs.
pub fn backend_name(backend: Backend) -> &'static str {
    match backend {
        Backend::Mio => readiness_name(),
        Backend::IoUring => "io_uring",
    }
}
