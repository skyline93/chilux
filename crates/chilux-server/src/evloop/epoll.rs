//! epoll event loop (the Linux mio backend).
//!
//! Level-triggered, with the same semantics as the kqueue backend, so `Server`'s
//! read/write loop needs no per-platform branches. Waking uses `eventfd`: an
//! always-registered fd; `Waker` writes 8 bytes to wake the target thread out of
//! `epoll_wait`.

use std::io;
use std::os::unix::io::RawFd;
use std::time::Duration;

use super::{Event, EventLoop};

/// Maximum number of events returned by one `poll`.
const MAX_EVENTS: usize = 1024;

/// Marker for the eventfd in `epoll_event.data`. Connection tokens are only 32 bits,
/// so the top bit cannot collide with a real token.
const WAKE_MAGIC: u64 = 1 << 63;

pub struct Poller {
    ep: RawFd,
    wake_fd: RawFd,
    raw: Vec<libc::epoll_event>,
    events: Vec<Event>,
    stats: (u64, u64, u64, u64),
}

/// Cross-thread wake handle: writes 1 to the eventfd.
#[derive(Clone, Copy)]
pub struct Waker {
    fd: RawFd,
}

impl Poller {
    pub fn new() -> io::Result<Self> {
        // SAFETY: epoll_create1 only returns a new fd or -1.
        let ep = unsafe { libc::epoll_create1(libc::EPOLL_CLOEXEC) };
        if ep < 0 {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: eventfd only creates an fd and involves no pointers.
        let wake_fd = unsafe { libc::eventfd(0, libc::EFD_CLOEXEC | libc::EFD_NONBLOCK) };
        if wake_fd < 0 {
            let err = io::Error::last_os_error();
            // SAFETY: ep is the fd just created above and not yet handed out.
            unsafe { libc::close(ep) };
            return Err(err);
        }
        let mut ev = libc::epoll_event {
            events: libc::EPOLLIN as u32,
            u64: WAKE_MAGIC,
        };
        // SAFETY: wake_fd is valid and the event struct lives for the duration of the call.
        let rc = unsafe { libc::epoll_ctl(ep, libc::EPOLL_CTL_ADD, wake_fd, &mut ev) };
        if rc < 0 {
            let err = io::Error::last_os_error();
            // SAFETY: both fds were created by this function.
            unsafe {
                libc::close(wake_fd);
                libc::close(ep);
            }
            return Err(err);
        }
        // SAFETY: epoll_event is POD and all-zero is a valid initial value.
        let zeroed = unsafe { std::mem::zeroed::<libc::epoll_event>() };
        Ok(Self {
            ep,
            wake_fd,
            raw: vec![zeroed; MAX_EVENTS],
            events: Vec::with_capacity(MAX_EVENTS),
            stats: (0, 0, 0, 0),
        })
    }
}

impl EventLoop for Poller {
    fn set_interest(&mut self, fd: RawFd, token: u32, readable: bool, writable: bool) {
        let mut mask = libc::EPOLLRDHUP;
        if readable {
            mask |= libc::EPOLLIN;
        }
        if writable {
            mask |= libc::EPOLLOUT;
        }
        let mut ev = libc::epoll_event {
            events: mask as u32,
            u64: u64::from(token),
        };
        // Try MOD first: already-registered fds are the common case. ADD only on ENOENT.
        // SAFETY: the caller guarantees fd is valid and the struct lives for the call.
        let rc = unsafe { libc::epoll_ctl(self.ep, libc::EPOLL_CTL_MOD, fd, &mut ev) };
        if rc == 0 {
            return;
        }
        let err = io::Error::last_os_error();
        if err.raw_os_error() == Some(libc::ENOENT) {
            // SAFETY: as above.
            let rc = unsafe { libc::epoll_ctl(self.ep, libc::EPOLL_CTL_ADD, fd, &mut ev) };
            if rc < 0 {
                // A failed registration surfaces on the next read/write; no error can be returned here (interface matches kqueue).
                debug_assert!(
                    false,
                    "epoll_ctl(ADD) failed: {}",
                    io::Error::last_os_error()
                );
            }
        }
    }

    fn poll(&mut self, timeout: Option<Duration>) -> io::Result<()> {
        self.events.clear();
        let t0 = std::time::Instant::now();
        // epoll timeouts are millisecond-granular; round sub-millisecond values up so values other than `ZERO` do not sleep for 0.
        let ms = match timeout {
            None => -1,
            Some(d) if d.is_zero() => 0,
            Some(d) => {
                let ms = d.as_nanos().div_ceil(1_000_000).min(i32::MAX as u128);
                ms as i32
            }
        };
        loop {
            // SAFETY: raw is a POD buffer of the right length and ep is a valid fd.
            let n =
                unsafe { libc::epoll_wait(self.ep, self.raw.as_mut_ptr(), MAX_EVENTS as i32, ms) };
            if n >= 0 {
                let ns = t0.elapsed().as_nanos() as u64;
                self.stats.0 += 1;
                if n == 0 {
                    self.stats.2 += 1;
                    self.stats.3 += ns;
                }
                self.stats.1 += ns;
                self.decode(n as usize);
                return Ok(());
            }
            let err = io::Error::last_os_error();
            if err.kind() == io::ErrorKind::Interrupted {
                continue;
            }
            return Err(err);
        }
    }

    fn events(&self) -> &[Event] {
        &self.events
    }

    fn waker(&self) -> super::Waker {
        super::Waker::Epoll(Waker { fd: self.wake_fd })
    }

    fn stats(&self) -> (u64, u64, u64, u64) {
        self.stats
    }
}

impl Poller {
    fn decode(&mut self, n: usize) {
        for ev in &self.raw[..n] {
            if ev.u64 == WAKE_MAGIC {
                // eventfd is a counter; not reading it keeps level-triggering forever.
                let mut buf = [0u8; 8];
                // SAFETY: buf is a valid 8-byte writable buffer.
                unsafe {
                    libc::read(self.wake_fd, buf.as_mut_ptr().cast(), 8);
                }
                self.events.push(Event::wake());
                continue;
            }
            let flags = ev.events;
            let readable = flags
                & (libc::EPOLLIN | libc::EPOLLRDHUP | libc::EPOLLHUP | libc::EPOLLERR) as u32
                != 0;
            let writable = flags & libc::EPOLLOUT as u32 != 0;
            self.events
                .push(Event::new(ev.u64 as u32, readable, writable));
        }
    }
}

impl Drop for Poller {
    fn drop(&mut self) {
        // SAFETY: both fds are owned exclusively by Self.
        unsafe {
            libc::close(self.wake_fd);
            libc::close(self.ep);
        }
    }
}

impl Waker {
    pub fn wake(&self) -> io::Result<()> {
        let one = 1u64.to_ne_bytes();
        // SAFETY: one is a valid 8-byte read-only buffer.
        let n = unsafe { libc::write(self.fd, one.as_ptr().cast(), 8) };
        if n < 0 {
            let err = io::Error::last_os_error();
            // eventfd counter overflow (EAGAIN) can only mean u64::MAX wakeups; ignore it.
            if err.kind() == io::ErrorKind::WouldBlock {
                return Ok(());
            }
            return Err(err);
        }
        Ok(())
    }
}
