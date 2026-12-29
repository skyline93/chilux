//! Building blocks of the io_uring backend: startup probe, cross-thread wakeup, and the provided-buffer ring.
//!
//! This module does not implement an event loop — io_uring is a completion model, and the
//! data plane lives in [`crate::uring_server`]. It only holds the two pieces both sides
//! need:
//!
//! - [`probe`]: at startup, actually run multishot accept / multishot recv with provided
//!   buffers; on failure hand the reason to [`crate::evloop::resolve`] so the caller can
//!   fall back to epoll;
//! - [`BufRing`]: the provided-buffer ring shared between kernel and userspace, registered
//!   through `io_uring_register`.

use std::io;
use std::os::unix::io::RawFd;

use io_uring::{IoUring, Submitter, cqueue, opcode, squeue, types};

/// Provided-buffer group id. All connections share one set of buffers, returned immediately after data is received.
pub(crate) const BUF_GROUP: u16 = 0;

/// Cross-thread wake handle: a non-blocking eventfd.
///
/// Like kqueue's `EVFILT_USER`, the handle can be copied and held across threads; the fd's
/// lifetime is managed by the [`crate::uring_server::Server`] that owns it, and callers only
/// need to use it while the server is alive.
#[derive(Clone, Copy)]
pub struct Waker {
    fd: RawFd,
}

impl Waker {
    /// Create a non-blocking eventfd.
    pub(crate) fn new() -> io::Result<Self> {
        // SAFETY: eventfd takes only integer arguments and involves no pointers.
        let fd = unsafe { libc::eventfd(0, libc::EFD_NONBLOCK | libc::EFD_CLOEXEC) };
        if fd < 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(Self { fd })
    }

    /// fd registered for `POLLIN` in the event loop.
    pub(crate) fn raw_fd(&self) -> RawFd {
        self.fd
    }

    /// Increment the counter. Writing to an eventfd does not block (EAGAIN can only occur on counter overflow).
    pub fn wake(&self) -> io::Result<()> {
        let one: u64 = 1;
        // SAFETY: write 8 bytes to the eventfd; the fd is valid while this handle lives.
        let rc = unsafe {
            libc::write(
                self.fd,
                std::ptr::from_ref(&one).cast(),
                std::mem::size_of::<u64>(),
            )
        };
        if rc < 0 {
            let err = io::Error::last_os_error();
            if err.kind() == io::ErrorKind::WouldBlock {
                return Ok(());
            }
            return Err(err);
        }
        Ok(())
    }

    /// Read off the accumulated counter; called after the `POLLIN` completion.
    pub(crate) fn drain(&self) -> io::Result<()> {
        let mut value: u64 = 0;
        // SAFETY: read 8 bytes from the eventfd; an empty read returns EAGAIN, which the caller ignores.
        let rc = unsafe {
            libc::read(
                self.fd,
                std::ptr::from_mut(&mut value).cast(),
                std::mem::size_of::<u64>(),
            )
        };
        if rc < 0 {
            let err = io::Error::last_os_error();
            if err.kind() == io::ErrorKind::WouldBlock {
                return Ok(());
            }
            return Err(err);
        }
        Ok(())
    }
}

/// Provided-buffer ring shared between kernel and userspace (`IORING_REGISTER_PBUF_RING`).
///
/// Neither the ring itself nor the address of each buffer may move after registration, so:
/// - the ring is allocated with `mmap` (naturally page-aligned, as the kernel requires);
/// - the buffers are `Box<[u8]>`, giving stable addresses;
/// - moving the whole struct moves only pointers, leaving the kernel's view of the addresses
///   unchanged, hence the manual `Send` implementation.
pub(crate) struct BufRing {
    base: *mut types::BufRingEntry,
    bytes: usize,
    entries: u16,
    bufs: Vec<Box<[u8]>>,
    /// Tail pointer published to the kernel; a free-running counter, masked to get the ring index.
    tail: u16,
}

// SAFETY: mmap and Box addresses do not change when the struct moves; at most one thread accesses it through &mut at a time.
unsafe impl Send for BufRing {}

impl BufRing {
    /// Allocate `entries` buffers of `buf_len` bytes and publish them all to the kernel.
    pub(crate) fn new(entries: u16, buf_len: usize) -> io::Result<Self> {
        assert!(
            entries.is_power_of_two(),
            "buf ring size must be a power of two"
        );
        assert!(buf_len > 0);
        let bytes = usize::from(entries) * std::mem::size_of::<types::BufRingEntry>();
        // SAFETY: sysconf only reads a system constant.
        let page = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
        let page = if page > 0 { page as usize } else { 4096 };
        let bytes = bytes.div_ceil(page) * page;
        // SAFETY: anonymous mapping used exclusively; returns a page-aligned address.
        let ptr = unsafe {
            libc::mmap(
                std::ptr::null_mut(),
                bytes,
                libc::PROT_READ | libc::PROT_WRITE,
                libc::MAP_PRIVATE | libc::MAP_ANONYMOUS,
                -1,
                0,
            )
        };
        if ptr == libc::MAP_FAILED {
            return Err(io::Error::last_os_error());
        }

        let base = ptr.cast::<types::BufRingEntry>();
        let bufs: Vec<Box<[u8]>> = (0..entries)
            .map(|_| vec![0u8; buf_len].into_boxed_slice())
            .collect();
        let mut ring = Self {
            base,
            bytes,
            entries,
            bufs,
            tail: 0,
        };
        let base_ptr = ring.base;
        for i in 0..entries {
            let buf = &ring.bufs[usize::from(i)];
            // SAFETY: the ring memory is owned exclusively by this struct; i < entries.
            let entry = unsafe { &mut *base_ptr.add(usize::from(i)) };
            entry.set_addr(buf.as_ptr() as u64);
            entry.set_len(buf.len() as u32);
            entry.set_bid(i);
        }
        ring.tail = entries;
        // SAFETY: the first `entries` items are all initialized; base is the ring start.
        unsafe { types::BufRingEntry::publish_tail(ring.base, ring.tail) };
        Ok(ring)
    }

    /// Writable slice of one buffer. `bid` is the buffer id from the CQE.
    pub(crate) fn buffer(&mut self, bid: u16) -> &mut [u8] {
        &mut self.bufs[usize::from(bid)]
    }

    /// Return a used buffer to the kernel (publish immediately, without waiting for the next round).
    pub(crate) fn return_buffer(&mut self, bid: u16) {
        let slot = self.tail & (self.entries - 1);
        let buf = &self.bufs[usize::from(bid)];
        // SAFETY: slot < entries; buffer addresses are stable; publishing uses release ordering.
        let entry = unsafe { &mut *self.base.add(usize::from(slot)) };
        entry.set_addr(buf.as_ptr() as u64);
        entry.set_len(buf.len() as u32);
        entry.set_bid(bid);
        self.tail = self.tail.wrapping_add(1);
        // SAFETY: the preceding items are all initialized.
        unsafe { types::BufRingEntry::publish_tail(self.base, self.tail) };
    }

    /// Register with the ring. Failures are common on kernels < 5.19 or when a container disables this registration.
    pub(crate) fn register(&self, submitter: &Submitter<'_>) -> io::Result<()> {
        // SAFETY: the ring memory's address and length remain valid until unregister / ring destruction.
        unsafe {
            submitter.register_buf_ring_with_flags(self.base as u64, self.entries, BUF_GROUP, 0)
        }
    }

    /// Unregister. Call after registration and before `BufRing` is dropped.
    pub(crate) fn unregister(&self, submitter: &Submitter<'_>) {
        let _ = submitter.unregister_buf_ring(BUF_GROUP);
    }
}

impl Drop for BufRing {
    fn drop(&mut self) {
        // SAFETY: the mmap is owned exclusively by this struct and freed once.
        unsafe {
            libc::munmap(self.base.cast(), self.bytes);
        }
    }
}

/// Startup probe: confirm io_uring is available and that multishot accept / recv actually work.
///
/// Merely checking that `IORING_OP_*` exists is not enough: 5.15 has `IORING_OP_RECV`, but
/// `IORING_RECV_MULTISHOT` and the provided-buffer ring only arrived in 5.19/6.0. So this
/// really creates a ring, registers buffers, receives data once, and accepts one connection;
/// any failing step returns the reason string.
pub fn probe() -> Result<(), String> {
    let mut ring = IoUring::new(8).map_err(|err| match err.raw_os_error() {
        Some(libc::EPERM) => format!("io_uring_setup denied (seccomp?): {err}"),
        Some(libc::ENOSYS) => format!("io_uring_setup not available on this kernel: {err}"),
        _ => format!("io_uring_setup failed: {err}"),
    })?;

    let mut probe = io_uring::Probe::new();
    ring.submitter()
        .register_probe(&mut probe)
        .map_err(|err| format!("IORING_REGISTER_PROBE failed: {err}"))?;
    if !probe.is_supported(opcode::AcceptMulti::CODE) {
        return Err("kernel does not support multishot accept (needs 5.19+)".to_owned());
    }

    probe_recv_multi(&mut ring)?;
    probe_accept_multi(&mut ring)?;
    Ok(())
}

fn submit(ring: &mut IoUring, entry: &squeue::Entry) -> Result<(), String> {
    let mut sq = ring.submission();
    // SAFETY: the entry stays queued until the next submit; it is not queued on failure.
    unsafe { sq.push(entry) }.map_err(|_| "submission queue full during probe".to_owned())?;
    sq.sync();
    Ok(())
}

fn wait_one(ring: &mut IoUring) -> Result<(u64, i32, u32), String> {
    ring.submitter()
        .submit_and_wait(1)
        .map_err(|err| format!("io_uring_enter failed: {err}"))?;
    let cqe = ring
        .completion()
        .next()
        .ok_or_else(|| "io_uring_enter returned without a completion".to_owned())?;
    Ok((cqe.user_data(), cqe.result(), cqe.flags()))
}

/// Wait for the completion whose user_data matches (discarding other completions meanwhile).
/// Used during probing.
///
/// Cancelling a request produces two completions: the first to arrive may be the cancelled
/// request's own completion or the `AsyncCancel` completion, in no guaranteed order, so
/// filter by `user_data`.
fn wait_for(ring: &mut IoUring, user_data: u64) -> Result<(i32, u32), String> {
    for _ in 0..4 {
        let (ud, res, flags) = wait_one(ring)?;
        if ud == user_data {
            return Ok((res, flags));
        }
    }
    Err(format!(
        "completion for user_data {user_data:#x} did not arrive"
    ))
}

/// Really receive data once through a socketpair to verify multishot recv + provided buffers.
fn probe_recv_multi(ring: &mut IoUring) -> Result<(), String> {
    const RECV_UD: u64 = 1;
    const CANCEL_UD: u64 = 2;

    let mut bufs = BufRing::new(4, 4096)
        .map_err(|err| format!("provided-buffer ring allocation failed: {err}"))?;
    bufs.register(&ring.submitter()).map_err(|err| {
        format!(
            "IORING_REGISTER_PBUF_RING failed (needs 5.19+, kernel 6.0+ for multishot recv): {err}"
        )
    })?;

    let mut fds = [0 as RawFd; 2];
    // SAFETY: pass two fd slots; AF_UNIX stream socketpair.
    let rc = unsafe { libc::socketpair(libc::AF_UNIX, libc::SOCK_STREAM, 0, fds.as_mut_ptr()) };
    if rc < 0 {
        let err = io::Error::last_os_error();
        bufs.unregister(&ring.submitter());
        return Err(format!("socketpair failed during probe: {err}"));
    }
    let (a, b) = (fds[0], fds[1]);

    let entry = opcode::RecvMulti::new(types::Fd(a), BUF_GROUP)
        .build()
        .user_data(RECV_UD);
    let result = (|| -> Result<(), String> {
        submit(ring, &entry)?;
        let payload = [1u8, 2, 3, 4, 5];
        // SAFETY: write 5 bytes to the other end of the socketpair.
        let written = unsafe { libc::write(b, payload.as_ptr().cast(), payload.len()) };
        if written != payload.len() as isize {
            return Err(format!(
                "socketpair write during probe returned {written}: {}",
                io::Error::last_os_error()
            ));
        }
        let (ud, res, flags) = wait_one(ring)?;
        if ud != RECV_UD {
            return Err(format!("unexpected completion {ud:#x} during recv probe"));
        }
        if res != payload.len() as i32 {
            return Err(format!(
                "multishot recv returned {res} (expected {})",
                payload.len()
            ));
        }
        if !cqueue::more(flags) {
            return Err("multishot recv did not stay armed after the first completion".to_owned());
        }
        let bid = cqueue::buffer_select(flags)
            .ok_or_else(|| "multishot recv completion carried no buffer id".to_owned())?;
        if bufs.buffer(bid)[..payload.len()] != payload {
            return Err("multishot recv data did not match what was written".to_owned());
        }
        Ok(())
    })();

    // The multishot recv is still armed; cancel it first and only unregister the buffer ring and munmap after the cancellation completes.
    let cancel = opcode::AsyncCancel::new(RECV_UD)
        .build()
        .user_data(CANCEL_UD);
    let cancelled = submit(ring, &cancel)
        .and_then(|()| wait_for(ring, CANCEL_UD))
        .map(|(res, _)| res >= 0 || res == -libc::ENOENT)
        .unwrap_or(false);

    // SAFETY: close fds created by this function.
    unsafe {
        libc::close(a);
        libc::close(b);
    }
    if cancelled {
        bufs.unregister(&ring.submitter());
    } else {
        // Cancellation was not confirmed: the kernel may still hold the buffer addresses, so leak these few KiB rather than munmap.
        std::mem::forget(bufs);
    }
    result
}

/// Really accept one connection to verify multishot accept's flags.
///
/// The probe listens on an abstract-namespace Unix socket rather than a temporary TCP
/// listener: a TCP listener would take an ephemeral port from the same range callers use
/// to choose the server's port, and a client's readiness probe could reach the temporary
/// listener instead of the server (the probe closes accepted connections immediately).
fn probe_accept_multi(ring: &mut IoUring) -> Result<(), String> {
    use std::os::linux::net::SocketAddrExt;
    use std::os::unix::io::AsRawFd;
    use std::os::unix::net::{SocketAddr, UnixListener, UnixStream};

    const ACCEPT_UD: u64 = 3;
    const CANCEL_UD: u64 = 4;

    let name = format!("chilux-accept-probe-{}", std::process::id());
    let addr = SocketAddr::from_abstract_name(name.as_bytes())
        .map_err(|err| format!("probe address failed: {err}"))?;
    let listener = UnixListener::bind_addr(&addr)
        .map_err(|err| format!("probe listener bind failed: {err}"))?;
    listener
        .set_nonblocking(true)
        .map_err(|err| format!("probe listener set_nonblocking failed: {err}"))?;

    let entry = opcode::AcceptMulti::new(types::Fd(listener.as_raw_fd()))
        .build()
        .user_data(ACCEPT_UD);
    submit(ring, &entry)?;

    let client =
        UnixStream::connect_addr(&addr).map_err(|err| format!("probe connect failed: {err}"))?;
    // A leftover completion from cancelling the multishot recv may still be in the CQ; filter by user_data here.
    let (res, flags) = wait_for(ring, ACCEPT_UD)?;
    if res < 0 {
        return Err(format!(
            "multishot accept failed: {}",
            io::Error::from_raw_os_error(-res)
        ));
    }
    let keep_armed = cqueue::more(flags);
    // SAFETY: res is the new fd returned by the kernel and we are responsible for closing it.
    unsafe { libc::close(res) };
    drop(client);

    let cancel = opcode::AsyncCancel::new(ACCEPT_UD)
        .build()
        .user_data(CANCEL_UD);
    let _ = submit(ring, &cancel);
    let _ = wait_one(ring);

    if !keep_armed {
        return Err("multishot accept did not stay armed after the first connection".to_owned());
    }
    Ok(())
}
