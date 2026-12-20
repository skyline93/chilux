//! Raw kqueue event loop (`kevent64`).
//!
//! Why not mio: on Darwin, the old `kevent(2)` used by mio has a pathological path —
//! when the queue has **no ready events**, one call costs 12µs (with events it is only
//! 0.19µs); `kevent64` costs 0.14–0.36µs in the same state. A saturated core's
//! `poll(0)` mostly sees no events, so the fixed 12µs cost directly kills multi-core
//! scaling. With `kevent64` the per-round cost dropped to roughly 1/30 of that, while
//! keeping all of kqueue's semantics (no `select`-style 1024 fd limit).
//!
//! Wakeups use `EVFILT_USER`: the sender calls `kevent64(target kq, NOTE_TRIGGER)` in its
//! own thread and a target core sleeping in `kevent64` is woken immediately; when busy,
//! the `Handle`'s AWAKE bit suppresses it, avoiding one syscall per message.

// The literal types of `EVFILT_*` / `EV_*` / `NOTE_*` differ by platform (the mapping of
// `c_short`/`c_ushort` differs between macOS and Linux); the explicit casts here are for
// portability, and clippy only checks a single target, so the lint is disabled module-wide.
#![allow(clippy::unnecessary_cast)]

use std::io;
use std::mem;
use std::os::unix::io::RawFd;
use std::ptr;
use std::time::Duration;

use super::{Event, EventLoop};

/// Ident of the wake event inside kqueue (EVFILT_USER is its own class, unrelated to fd numbers).
const WAKE_IDENT: u64 = 1;

/// Maximum number of events returned by one `poll`.
const MAX_EVENTS: usize = 1024;

/// A kqueue owned exclusively by one core.
pub struct Poller {
    kq: RawFd,
    /// Changes (registration/interest switches) submitted together with the scan on the next `poll`.
    changes: Vec<libc::kevent64_s>,
    /// Raw events written by the kernel, reused.
    raw: Vec<libc::kevent64_s>,
    events: Vec<Event>,
    /// Diagnostic counters: `(calls, total nanoseconds, empty scans, empty-scan nanoseconds)`.
    stats: (u64, u64, u64, u64),
}

/// Cross-thread wake handle: `kevent64(kq, NOTE_TRIGGER)` needs no cooperation from the target core.
#[derive(Clone, Copy)]
pub struct Waker {
    kq: RawFd,
}

impl Poller {
    pub fn new() -> io::Result<Self> {
        // SAFETY: kqueue() only returns a new fd or -1.
        let kq = unsafe { libc::kqueue() };
        if kq < 0 {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: kevent64_s is POD and all-zero is a valid initial value.
        let zeroed = unsafe { mem::zeroed::<libc::kevent64_s>() };
        Ok(Self {
            kq,
            changes: Vec::with_capacity(64),
            raw: vec![zeroed; MAX_EVENTS],
            events: Vec::with_capacity(MAX_EVENTS),
            stats: (0, 0, 0, 0),
        })
    }
}

impl EventLoop for Poller {
    /// Register a connection or adjust its interest set.
    ///
    /// `EV_ADD` is idempotent for an existing knote, so registration and interest changes
    /// share one path. Disabled directions use `EV_DISABLE` rather than not being
    /// registered: if the read side stayed enabled while paused, level-triggering would
    /// keep the core spinning for the whole pause.
    fn set_interest(&mut self, fd: RawFd, token: u32, readable: bool, writable: bool) {
        for (filter, on) in [
            (libc::EVFILT_READ, readable),
            (libc::EVFILT_WRITE, writable),
        ] {
            let mut ev = unsafe { mem::zeroed::<libc::kevent64_s>() };
            ev.ident = fd as u64;
            ev.filter = filter as i16;
            ev.flags = (libc::EV_ADD
                | if on {
                    libc::EV_ENABLE
                } else {
                    libc::EV_DISABLE
                }) as u16;
            ev.udata = u64::from(token);
            self.changes.push(ev);
        }
    }

    /// Wait for events. The returned events are available from `events()` until the next call.
    fn poll(&mut self, timeout: Option<Duration>) -> io::Result<()> {
        self.events.clear();
        let t0 = std::time::Instant::now();
        let ts = timeout.map(|d| libc::timespec {
            tv_sec: d.as_secs().min(libc::time_t::MAX as u64) as libc::time_t,
            tv_nsec: libc::c_long::from(d.subsec_nanos() as i32),
        });
        loop {
            // SAFETY: `changes`/`raw` are POD buffers of the correct length; the timeout
            // pointer is either null or points to `ts`, which lives for the call.
            let n = unsafe {
                libc::kevent64(
                    self.kq,
                    self.changes.as_ptr(),
                    self.changes.len() as i32,
                    self.raw.as_mut_ptr(),
                    MAX_EVENTS as i32,
                    0,
                    ts.as_ref()
                        .map_or(ptr::null(), |t| t as *const libc::timespec),
                )
            };
            if n >= 0 {
                self.changes.clear();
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
            // Per the man page, changes are already applied on EINTR; clear them and retry so they are not submitted twice.
            if err.kind() == io::ErrorKind::Interrupted {
                self.changes.clear();
                continue;
            }
            return Err(err);
        }
    }

    fn events(&self) -> &[Event] {
        &self.events
    }

    fn waker(&self) -> super::Waker {
        super::Waker::Kq(Waker { kq: self.kq })
    }

    fn stats(&self) -> (u64, u64, u64, u64) {
        self.stats
    }
}

impl Poller {
    fn decode(&mut self, n: usize) {
        for ev in &self.raw[..n] {
            let filter = ev.filter;
            let flags = ev.flags;
            // Errors in the change list (e.g. a connection closed before submission) are not business events.
            if flags & libc::EV_ERROR as u16 != 0 {
                continue;
            }
            if filter == libc::EVFILT_USER as i16 {
                self.events.push(Event::wake());
                continue;
            }
            let udata = ev.udata;
            let readable = filter == libc::EVFILT_READ as i16;
            self.events
                .push(Event::new(udata as u32, readable, !readable));
        }
    }
}

impl Waker {
    /// Trigger the target core's wake event. The call is wasted when the target is not
    /// sleeping — the caller (`Handle`) uses the AWAKE bit to avoid it.
    pub fn wake(&self) -> io::Result<()> {
        let mut ev = unsafe { mem::zeroed::<libc::kevent64_s>() };
        ev.ident = WAKE_IDENT;
        ev.filter = libc::EVFILT_USER as i16;
        ev.flags = (libc::EV_ADD | libc::EV_ONESHOT) as u16;
        ev.fflags = libc::NOTE_TRIGGER as u32;
        // SAFETY: changelist points to the stack element above and nevents is 0.
        let n = unsafe { libc::kevent64(self.kq, &ev, 1, ptr::null_mut(), 0, 0, ptr::null()) };
        if n < 0 {
            Err(io::Error::last_os_error())
        } else {
            Ok(())
        }
    }
}
