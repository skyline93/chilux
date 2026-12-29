//! io_uring data plane: completion model, Linux with the `io-uring` feature.
//!
//! Unlike the readiness model in [`crate::server`], there are no "readable/writable" events here, only completions:
//!
//! ```text
//! accept(multishot) ──► new conn ──► recv(multishot + provided bufs) ──► parse/exec ──► send ──┐
//!        ▲                          ▲                                      │
//!        └────────── re-arm (more available) ◄──────────────────────────────┘
//! ```
//!
//! Key points:
//!
//! - **Provided buffer ring**: all connections share one set of pre-registered 8 KiB
//!   buffers. The kernel writes data directly into them and the completion carries a
//!   buffer id; after copying it into the connection's read buffer we return it
//!   **immediately** (publish the tail), so a buffer is held for only one processing pass.
//! - **Multishot recv**: a connection arms `RecvMulti` once, and every arrival produces a
//!   completion until an error, peer close, or buffer exhaustion (`ENOBUFS`). On
//!   `ENOBUFS` the kernel ends the request, but buffers returned in the same batch are
//!   enough to re-arm it — see [`Server::wait_batch`].
//! - **Close**: call `shutdown(SHUT_RD)` first so the pending multishot recv completes
//!   with 0 bytes; only release the slot after it returns and no send is in flight. This
//!   way no completion can land on a reused `user_data`.
//! - **Send**: the reply buffer is handed to the kernel directly (`take_pending` swaps it
//!   out, no copy); on a short write, resubmit from the remaining offset.
//!
//! In shared mode the acceptor also uses io_uring ([`Acceptor`]), and worker threads only
//! take accepted connections from their inbox — the same topology as the readiness backend.

use std::collections::VecDeque;
use std::io;
use std::net::{Shutdown, TcpListener, ToSocketAddrs};
use std::os::unix::io::{AsRawFd, FromRawFd, RawFd};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use crossbeam_channel::Receiver;
use io_uring::{IoUring, cqueue, opcode, squeue, types};
use mio::net::TcpStream;

use chilux_net::{Conn, NetConfig};

use crate::config::Config;
use crate::dispatch::{ConnCtx, Db};
use crate::evloop::{self, uring};
use crate::pipeline::{PROTOCOL_TOO_BIG, process_buffer};
use crate::replication::{DRAIN_CHUNK, PsyncRequest, REPLICA_INPUT_LIMIT, ReplicaSink};
use crate::server::NewConn;

/// Submission/completion queue entries. Enough to hold one pending recv for each of 1000 connections.
const RING_ENTRIES: u32 = 1024;
/// Number of provided buffers (must be a power of two). Each is 8 KiB: 512 blocks = 4 MiB per thread.
const BUF_COUNT: u16 = 512;
const BUF_SIZE: usize = 8 * 1024;
/// Active-expiry tick when TTLs exist, matching the readiness backend.
const TTL_TICK: Duration = Duration::from_millis(50);

const OP_ACCEPT: u64 = 1;
const OP_RECV: u64 = 2;
const OP_SEND: u64 = 3;
const OP_WAKE: u64 = 4;
const OP_TIMER: u64 = 5;

/// The high 8 bits of `user_data` hold the opcode; the low 32 bits hold the connection slot index.
fn ud(op: u64, idx: usize) -> u64 {
    (op << 56) | (idx as u64 & 0xffff_ffff)
}

/// Data-plane event loop. In single-threaded mode it accepts itself; in shared mode it takes connections from the inbox.
pub struct Server {
    ring: Ring,
    listeners: Vec<AcceptListener>,
    clients: Vec<Option<Client>>,
    free: Vec<usize>,
    db: Arc<Db>,
    net: NetConfig,
    inbox: Option<Receiver<NewConn>>,
    bufs: uring::BufRing,
    waker: uring::Waker,
    wake_armed: bool,
    /// A wakeup was received; the main loop checks the stop flag.
    woke: bool,
    /// Open connections, so the idle timer does not scan the slot vector.
    open_clients: usize,
    /// The slots of the clients that wait for a deferred reply.
    blocked: Vec<usize>,
    accept_armed: Vec<bool>,
    accept_disabled: Vec<bool>,
    timer_armed: bool,
    timer_spec: types::Timespec,
    /// Connections that could not re-arm recv because buffers were exhausted (`ENOBUFS`); retried after this batch returns buffers.
    starved: Vec<usize>,
    /// Test observation: how many times `ENOBUFS` was seen.
    #[cfg(test)]
    starved_events: u64,
    stats: LoopStats,
}

mod accept;
mod acceptor;
mod blocked;
mod client;
mod lifecycle;
mod replica;
mod ring;
mod session;
#[cfg(all(test, target_os = "linux", feature = "io-uring"))]
mod tests;

use client::Client;
use ring::{LoopStats, Ring};

pub use accept::AcceptListener;

pub use acceptor::Acceptor;

impl Server {
    /// Single-threaded mode: bind the port with a dedicated `Db`.
    pub fn bind(cfg: &Config, db: Arc<Db>) -> io::Result<Self> {
        let addr = format!("{}:{}", cfg.bind, cfg.port)
            .to_socket_addrs()?
            .next()
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "no address to bind"))?;
        let listener = TcpListener::bind(addr)?;
        listener.set_nonblocking(true)?;
        let listener = AcceptListener::Tcp(listener);

        let waker = uring::Waker::new()?;
        Self::create(Some(listener), db, cfg.net_config(), 0, None, waker)
    }

    /// Shared mode: the data plane is shared with the other threads and connections are delivered by the acceptor thread.
    pub fn shared(
        db: Arc<Db>,
        net: NetConfig,
        id_base: u64,
        inbox: Receiver<NewConn>,
        waker: uring::Waker,
    ) -> io::Result<Self> {
        Self::create(None, db, net, id_base, Some(inbox), waker)
    }

    pub(super) fn create(
        listener: Option<AcceptListener>,
        db: Arc<Db>,
        net: NetConfig,
        _id_base: u64,
        inbox: Option<Receiver<NewConn>>,
        waker: uring::Waker,
    ) -> io::Result<Self> {
        let listeners_len = usize::from(listener.is_some());
        let ring = Ring::new(RING_ENTRIES)?;
        let bufs = uring::BufRing::new(BUF_COUNT, BUF_SIZE)?;
        bufs.register(&ring.ring.submitter())?;
        Ok(Self {
            ring,
            listeners: listener.into_iter().collect(),
            clients: Vec::new(),
            free: Vec::new(),
            db,
            net,
            inbox,
            bufs,
            waker,
            wake_armed: false,
            woke: false,
            open_clients: 0,
            blocked: Vec::new(),
            accept_armed: vec![false; listeners_len],
            accept_disabled: vec![false; listeners_len],
            timer_armed: false,
            timer_spec: types::Timespec::from(TTL_TICK),
            starved: Vec::new(),
            #[cfg(test)]
            starved_events: 0,
            stats: LoopStats::default(),
        })
    }

    /// Cross-thread wake handle.
    pub fn waker(&self) -> evloop::Waker {
        evloop::Waker::Uring(self.waker)
    }

    /// Shared data plane. Used to attach runtime settings and the metrics endpoint before
    /// the loop starts.
    pub fn db(&self) -> &Arc<Db> {
        &self.db
    }

    /// Event-loop diagnostic counters: `(waits, total nanoseconds, empty batches, empty-batch nanoseconds)`.
    pub fn poll_stats(&self) -> (u64, u64, u64, u64) {
        self.stats.get()
    }

    /// Main loop. The signal thread sets `stop` and then signals an eventfd through [`Self::waker`].
    pub fn run(&mut self, stop: Option<&AtomicBool>) -> io::Result<()> {
        if !self.listeners.is_empty() {
            self.arm_accept();
        }
        self.arm_wake();

        loop {
            self.drain_inbox();
            self.drain_replicas();
            // Coarse clock, stats, and active expiry, on the same cadence as the readiness backend.
            self.db.tick();
            self.db.drain_local_stats();
            self.db.expire_tick();
            self.arm_timer();
            if !self.listeners.is_empty() {
                self.arm_accept();
            }
            // The wake poll must be re-armed after every completion; eventfd is level-triggered, so wakeups before re-arming are not lost.
            if !self.wake_armed {
                self.arm_wake();
            }

            let t0 = Instant::now();
            self.ring.wait_one()?;
            let ns = t0.elapsed().as_nanos() as u64;
            // The wait may have blocked for a while: refresh the clock before the
            // completions of this batch read it.
            self.db.tick();
            let batch = self.wait_batch();
            self.stats.record(ns, batch == 0);
            self.close_killed();
            // Answer the clients whose wait expired, then write the replies
            // that are ready.
            self.db.expire_waits();
            self.complete_blocked();

            if self.woke {
                self.woke = false;
                if stop.is_some_and(|s| s.load(Ordering::Acquire)) {
                    self.shutdown_drain()?;
                    return Ok(());
                }
            }
        }
    }

    /// Drain the completion queue and dispatch. Returns the number of events handled.
    pub(super) fn wait_batch(&mut self) -> usize {
        let mut count = 0;
        let mut returned = false;
        while let Some((user_data, result, flags)) = self.ring.next() {
            count += 1;
            let op = user_data >> 56;
            let idx = (user_data & 0xffff_ffff) as usize;
            match op {
                OP_ACCEPT => self.on_accept(result, flags, idx),
                OP_RECV => returned |= self.on_recv(idx, result, flags),
                OP_SEND => self.on_send(idx, result),
                OP_WAKE => self.on_wake(),
                OP_TIMER => {
                    self.timer_armed = false;
                    self.sweep_idle();
                }
                _ => {}
            }
        }

        // Buffers were returned in this batch, so multishot recvs previously pulled on `ENOBUFS` can be re-armed.
        if returned && !self.starved.is_empty() {
            for idx in std::mem::take(&mut self.starved) {
                self.maybe_arm_recv(idx);
            }
        }
        count
    }

    pub(super) fn arm_wake(&mut self) {
        let entry = opcode::PollAdd::new(types::Fd(self.waker.raw_fd()), libc::POLLIN as u32)
            .build()
            .user_data(ud(OP_WAKE, 0));
        self.wake_armed = true;
        self.ring.push(entry);
    }

    pub(super) fn on_wake(&mut self) {
        let _ = self.waker.drain();
        self.wake_armed = false;
        self.woke = true;
    }

    pub(super) fn arm_timer(&mut self) {
        if self.timer_armed {
            return;
        }
        // Wake at the real next expiry; when an idle timeout is configured, a
        // one-second tick is enough to sweep idle clients.
        let ttl = self.db.expire_poll_timeout();
        let idle = (self.db.timeout_secs() > 0 && self.clients.iter().any(Option::is_some))
            .then(|| Duration::from_secs(1));
        let delay = match (ttl, idle) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (Some(a), None) => Some(a),
            (None, Some(b)) => Some(b),
            (None, None) => None,
        };
        // A client that waits for a reply has a deadline: the loop wakes up in
        // time to answer it.
        let Some(delay) = self.wait_timeout(delay) else {
            return;
        };
        // The timer only reads this Timespec until its completion returns; `timer_spec` is not rewritten meanwhile.
        self.timer_spec = types::Timespec::from(delay);
        let spec: *const types::Timespec = std::ptr::from_ref(&self.timer_spec);
        let entry = opcode::Timeout::new(spec)
            .build()
            .user_data(ud(OP_TIMER, 0));
        self.timer_armed = true;
        self.ring.push(entry);
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        // Unregister the buffer ring before `bufs` drops and munmaps it, or the kernel may still hold a freed address.
        let _ = self
            .ring
            .ring
            .submitter()
            .unregister_buf_ring(uring::BUF_GROUP);
    }
}
