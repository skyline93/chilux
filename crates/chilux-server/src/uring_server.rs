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

#[derive(Default)]
struct LoopStats {
    calls: u64,
    ns: u64,
    empty: u64,
    empty_ns: u64,
}

impl LoopStats {
    fn record(&mut self, ns: u64, empty: bool) {
        self.calls += 1;
        self.ns += ns;
        if empty {
            self.empty += 1;
            self.empty_ns += ns;
        }
    }

    fn get(&self) -> (u64, u64, u64, u64) {
        (self.calls, self.ns, self.empty, self.empty_ns)
    }
}

/// Ring plus submission backlog. When the SQ is full (extreme concurrency), SQEs stay in `pending` and are pushed next round.
struct Ring {
    ring: IoUring,
    pending: VecDeque<squeue::Entry>,
}

impl Ring {
    fn new(entries: u32) -> io::Result<Self> {
        // COOP_TASKRUN (5.19+) keeps the kernel from interrupting this task while it runs in
        // userspace, saving an IPI. Kernels that reject the flag fall back to a plain ring;
        // multishot recv requires 6.0+ anyway.
        let ring = IoUring::builder()
            .setup_coop_taskrun()
            .build(entries)
            .or_else(|_| IoUring::new(entries))?;
        Ok(Self {
            ring,
            pending: VecDeque::new(),
        })
    }

    fn push(&mut self, entry: squeue::Entry) {
        self.pending.push_back(entry);
        self.flush();
    }

    fn flush(&mut self) {
        while let Some(entry) = self.pending.front() {
            let pushed = {
                let mut sq = self.ring.submission();
                // SAFETY: the entry stays in the submission queue until the next `sync` /
                // submit; the SQE is only copied into the shared ring and holds no reference.
                unsafe { sq.push(entry) }.is_ok()
            };
            if !pushed {
                // SQ full: submit what is already queued to make room, then continue.
                self.ring.submission().sync();
                if self.ring.submitter().submit().is_err() {
                    return;
                }
                continue;
            }
            self.ring.submission().sync();
            self.pending.pop_front();
        }
    }

    /// Wait for at least one completion. `EBUSY` (completion queue full) returns `Ok` so the caller can drain the CQ first.
    fn wait_one(&mut self) -> io::Result<()> {
        self.flush();
        loop {
            match self.ring.submitter().submit_and_wait(1) {
                Ok(_) => return Ok(()),
                Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
                Err(err) if err.raw_os_error() == Some(libc::EBUSY) => return Ok(()),
                Err(err) => return Err(err),
            }
        }
    }

    fn next(&mut self) -> Option<(u64, i32, u32)> {
        self.ring
            .completion()
            .next()
            .map(|c| (c.user_data(), c.result(), c.flags()))
    }
}

struct Client {
    stream: crate::stream::Stream,
    fd: RawFd,
    conn: Conn,
    ctx: ConnCtx,
    /// The current batch of replies. Contents must not be rewritten while a send is in flight.
    out: Vec<u8>,
    send_off: usize,
    send_inflight: bool,
    recv_armed: bool,
    /// Stop reading new requests; close once `out` has been sent.
    closing: bool,
    /// `shutdown(SHUT_RD)` has been called; waiting for the pending multishot recv to return 0 bytes.
    rd_shutdown: bool,
    /// Output-only replication mailbox after `PSYNC`.
    replica: Option<Arc<ReplicaSink>>,
    /// Replication record this connection is registered as, `0` when it is not a replica.
    replica_id: u64,
    /// The registry entry of this connection.
    entry: Option<Arc<crate::clients::ClientEntry>>,
}

impl Client {
    /// Bytes queued plus the part of an in-flight send the kernel has not
    /// accepted yet. `Conn::backlog` drops to zero when a send is submitted, so
    /// it alone would let a slow consumer hold about twice the limit.
    fn pending_output(&self) -> usize {
        let in_flight = if self.send_inflight {
            self.out.len().saturating_sub(self.send_off)
        } else {
            0
        };
        self.conn.backlog().saturating_add(in_flight)
    }

    fn over_high_water(&self, high: usize) -> bool {
        self.pending_output() >= high
    }

    fn over_output_limit(&self, limit: usize) -> bool {
        limit != 0 && self.pending_output() >= limit
    }
}

/// A listening socket the ring can accept on.
pub enum AcceptListener {
    /// A TCP listener.
    Tcp(std::net::TcpListener),
    /// A Unix domain socket listener, with the path it was bound to.
    Unix(std::os::unix::net::UnixListener, String),
}

impl AcceptListener {
    /// The file descriptor behind the listener.
    pub fn as_raw_fd(&self) -> RawFd {
        match self {
            Self::Tcp(listener) => listener.as_raw_fd(),
            Self::Unix(listener, _) => listener.as_raw_fd(),
        }
    }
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

    fn create(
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
    fn wait_batch(&mut self) -> usize {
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

    fn arm_wake(&mut self) {
        let entry = opcode::PollAdd::new(types::Fd(self.waker.raw_fd()), libc::POLLIN as u32)
            .build()
            .user_data(ud(OP_WAKE, 0));
        self.wake_armed = true;
        self.ring.push(entry);
    }

    fn on_wake(&mut self) {
        let _ = self.waker.drain();
        self.wake_armed = false;
        self.woke = true;
    }

    fn arm_timer(&mut self) {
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
        let Some(delay) = delay else {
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

    fn arm_accept(&mut self) {
        for index in 0..self.listeners.len() {
            if self.accept_armed[index] || self.accept_disabled[index] {
                continue;
            }
            let fd = self.listeners[index].as_raw_fd();
            let entry = opcode::AcceptMulti::new(types::Fd(fd))
                .build()
                .user_data(ud(OP_ACCEPT, index));
            self.accept_armed[index] = true;
            self.ring.push(entry);
        }
    }

    fn on_accept(&mut self, result: i32, flags: u32, index: usize) {
        self.accept_armed[index] = cqueue::more(flags);
        if result < 0 {
            let err = io::Error::from_raw_os_error(-result);
            match err.raw_os_error() {
                // A single connection failed: the multishot accept may still be armed or may have been ended by the kernel; re-arm next round.
                Some(libc::ECONNABORTED) | Some(libc::EINTR) | Some(libc::EAGAIN) => {}
                // Re-arming would only spin; stop accepting and leave a log line.
                Some(libc::EBADF) | Some(libc::EINVAL) | Some(libc::ENOTSOCK)
                | Some(libc::EMFILE) | Some(libc::ENFILE) => {
                    eprintln!("chilux: io_uring accept stopped: {err}");
                    self.accept_disabled[index] = true;
                }
                _ => eprintln!("chilux: io_uring accept: {err}"),
            }
            return;
        }
        if let Err(err) = self.attach_fd(result, index) {
            eprintln!("chilux: dropping accepted connection: {err}");
        }
    }

    /// Turn a new fd returned by the kernel into a connection.
    fn attach_fd(&mut self, fd: RawFd, index: usize) -> io::Result<()> {
        let unix = matches!(self.listeners.get(index), Some(AcceptListener::Unix(..)));
        if unix {
            // SAFETY: fd is the new fd returned by AcceptMulti; ownership transfers here.
            let stream = unsafe { std::os::unix::net::UnixStream::from_raw_fd(fd) };
            stream.set_nonblocking(true)?;
            // SAFETY: fd is valid; only close-on-exec is set.
            unsafe { libc::fcntl(fd, libc::F_SETFD, libc::FD_CLOEXEC) };
            let stream = crate::stream::Stream::Unix(mio::net::UnixStream::from_std(stream));
            let local = stream.local();
            return self.attach(stream, 0, "unix".to_owned(), local);
        }
        // SAFETY: fd is the new fd returned by AcceptMulti; ownership transfers here.
        let stream = unsafe { std::net::TcpStream::from_raw_fd(fd) };
        stream.set_nonblocking(true)?;
        // SAFETY: fd is valid; only close-on-exec is set.
        unsafe { libc::fcntl(fd, libc::F_SETFD, libc::FD_CLOEXEC) };
        if self.net.tcp_nodelay {
            let _ = stream.set_nodelay(true);
        }
        let peer = stream
            .peer_addr()
            .map(|a| a.to_string())
            .unwrap_or_default();
        let local = stream
            .local_addr()
            .map(|a| a.to_string())
            .unwrap_or_default();
        self.attach(
            crate::stream::Stream::Tcp(TcpStream::from_std(stream)),
            0,
            peer,
            local,
        )
    }

    fn drain_inbox(&mut self) {
        let Some(inbox) = self.inbox.take() else {
            return;
        };
        while let Ok(conn) = inbox.try_recv() {
            if let Err(err) = self.attach(conn.stream, conn.id, conn.peer, conn.local) {
                eprintln!("chilux: dropping accepted connection: {err}");
            }
        }
        self.inbox = Some(inbox);
    }

    /// The client identifier comes from the server-wide registry, so the
    /// acceptor's local numbering is not used here.
    fn attach(
        &mut self,
        stream: crate::stream::Stream,
        _id: u64,
        peer: String,
        local: String,
    ) -> io::Result<()> {
        if !self.db.try_connection_opened() {
            let _ = stream.shutdown(Shutdown::Both);
            return Ok(());
        }
        let idx = match self.free.pop() {
            Some(idx) => idx,
            None => {
                self.clients.push(None);
                self.clients.len() - 1
            }
        };
        let fd = stream.as_raw_fd();
        let entry = self.db.clients().register(
            peer.clone(),
            local.clone(),
            fd,
            evloop::Waker::Uring(self.waker),
            self.db.now_ms(),
        );
        let id = entry.id;
        let mut ctx = ConnCtx::new(id, peer, local);
        ctx.fd = fd;
        self.clients[idx] = Some(Client {
            stream,
            fd,
            conn: Conn::new(&self.net),
            ctx,
            out: Vec::new(),
            send_off: 0,
            send_inflight: false,
            recv_armed: false,
            closing: false,
            rd_shutdown: false,
            replica: None,
            replica_id: 0,
            entry: Some(entry),
        });
        self.open_clients += 1;
        self.maybe_arm_recv(idx);
        Ok(())
    }

    fn maybe_arm_recv(&mut self, idx: usize) {
        let Some(client) = self.clients.get(idx).and_then(Option::as_ref) else {
            return;
        };
        if client.recv_armed || client.closing || client.over_high_water(self.net.write_high_water)
        {
            return;
        }
        let fd = client.fd;
        self.clients[idx].as_mut().unwrap().recv_armed = true;
        let entry = opcode::RecvMulti::new(types::Fd(fd), uring::BUF_GROUP)
            .build()
            .user_data(ud(OP_RECV, idx));
        self.ring.push(entry);
    }

    /// Handle one recv completion; returns whether a provided buffer was returned.
    fn on_recv(&mut self, idx: usize, result: i32, flags: u32) -> bool {
        let mut process = false;
        let mut returned = false;
        let mut starved_now = false;
        let mut input = 0usize;
        {
            let Some(client) = self.clients.get_mut(idx).and_then(Option::as_mut) else {
                return false;
            };
            client.recv_armed = cqueue::more(flags);

            if result > 0 {
                let len = result as usize;
                input = len;
                match cqueue::buffer_select(flags) {
                    Some(bid) => {
                        let data = self.bufs.buffer(bid);
                        if len <= data.len() {
                            if client.conn.append_read(&data[..len]).is_err() {
                                // Half a command already fills the read buffer: close as a protocol error.
                                client.conn.write_buf().extend_from_slice(PROTOCOL_TOO_BIG);
                                self.db.add_error_replies(1);
                                client.closing = true;
                            } else {
                                process = true;
                            }
                        } else {
                            client.closing = true;
                        }
                        self.bufs.return_buffer(bid);
                        returned = true;
                    }
                    // A multishot recv completion always carries a buffer id; absence means bad state.
                    None => client.closing = true,
                }
            } else if result == 0 {
                // Peer closed / we already called shutdown(SHUT_RD).
                client.closing = true;
            } else {
                match -result {
                    // Provided buffers are all held by other connections: the kernel ended
                    // this multishot recv. `wait_batch` re-arms it after this batch returns
                    // buffers; re-arming now would just spin on `ENOBUFS`.
                    libc::ENOBUFS => {
                        starved_now = true;
                        if !self.starved.contains(&idx) {
                            self.starved.push(idx);
                        }
                        #[cfg(test)]
                        {
                            self.starved_events += 1;
                        }
                    }
                    _ => client.closing = true,
                }
            }
        }

        if input > 0 {
            self.db.add_net_input(input);
        }
        if process {
            self.process(idx);
        }
        if !starved_now {
            self.maybe_arm_recv(idx);
        }
        self.mark_close_after_drain(idx);
        self.maybe_send(idx);
        self.maybe_finish_close(idx);
        returned
    }

    /// Parse and execute complete commands in the read buffer; a protocol error switches to closing.
    fn process(&mut self, idx: usize) {
        let (ok, psync) = {
            let Some(client) = self.clients.get_mut(idx).and_then(Option::as_mut) else {
                return;
            };
            if client.replica.is_some() {
                // A replication link only receives `REPLCONF ACK`; everything else
                // is dropped. The input is capped so a replica cannot make the
                // server buffer without bound.
                let replication = self.db.replication().cloned();
                let id = client.replica_id;
                let consumed = {
                    let buf = client.conn.read_buf();
                    if buf.len() > REPLICA_INPUT_LIMIT {
                        buf.len()
                    } else {
                        replication
                            .map_or(0, |replication| replication.consume_replica_input(id, buf))
                    }
                };
                client.conn.consume(consumed);
                return;
            }
            client.ctx.last_active = Instant::now();
            client.ctx.rbuf_len = client.conn.read_len();
            client.ctx.rbuf_cap = client.conn.read_capacity();
            client.ctx.wbuf_len = client.conn.output_len();
            client.ctx.wbuf_cap = client.conn.output_capacity();
            let already_sent = client
                .conn
                .output_len()
                .saturating_sub(client.conn.backlog());
            let (buf, wbuf) = client.conn.split();
            let (off, ok) = process_buffer(
                &self.db,
                &mut client.ctx,
                buf,
                wbuf,
                self.net.write_buf_max,
                already_sent,
            );
            client.conn.consume(off);
            client.ctx.wbuf_len = client.conn.output_len();
            client.ctx.wbuf_cap = client.conn.output_capacity();
            (
                ok && !client.over_output_limit(self.net.write_buf_max),
                client.ctx.psync.take(),
            )
        };
        if let Some(client) = self.clients.get_mut(idx).and_then(Option::as_mut) {
            self.db.clients().update(
                client.ctx.id,
                &crate::clients::ClientUpdate {
                    name: Some(&client.ctx.name),
                    last_cmd: &client.ctx.last_cmd,
                    resp: match client.ctx.version {
                        chilux_proto::RespVersion::V2 => 2,
                        chilux_proto::RespVersion::V3 => 3,
                    },
                    input_len: client.ctx.rbuf_len,
                    output_len: client.ctx.wbuf_len,
                    now_ms: self.db.now_ms(),
                },
            );
        }
        if !ok {
            if let Some(client) = self.clients.get_mut(idx).and_then(Option::as_mut) {
                client.closing = true;
            }
        }
        if let Some(req) = psync {
            self.start_replica(idx, req);
        }
    }

    /// Turn a connection that sent `PSYNC` into a replication sink.
    fn start_replica(&mut self, idx: usize, req: PsyncRequest) {
        let sink = ReplicaSink::new(evloop::Waker::Uring(self.waker));
        let replication = self.db.replication().cloned();
        let Some(replication) = replication else {
            if let Some(client) = self.clients.get_mut(idx).and_then(Option::as_mut) {
                client
                    .conn
                    .write_buf()
                    .extend_from_slice(b"-ERR replication is not configured\r\n");
                self.db.add_error_replies(1);
            }
            return;
        };
        let (peer, listening_port) = self
            .clients
            .get(idx)
            .and_then(Option::as_ref)
            .map(|client| (client.ctx.peer.clone(), client.ctx.listening_port))
            .unwrap_or_default();
        match replication.serve_psync(req, Arc::clone(&sink), &peer, listening_port) {
            Ok(id) => {
                if let Some(client) = self.clients.get_mut(idx).and_then(Option::as_mut) {
                    client.replica = Some(sink);
                    client.replica_id = id;
                }
            }
            Err(err) => {
                if let Some(client) = self.clients.get_mut(idx).and_then(Option::as_mut) {
                    let msg = format!("-ERR {err}\r\n");
                    client.conn.write_buf().extend_from_slice(msg.as_bytes());
                }
            }
        }
    }

    /// Drain replication mailboxes into connection write buffers.
    fn drain_replicas(&mut self) {
        for idx in 0..self.clients.len() {
            let drained = {
                let Some(client) = self.clients.get_mut(idx).and_then(Option::as_mut) else {
                    continue;
                };
                let Some(sink) = &client.replica else {
                    continue;
                };
                if client.conn.over_high_water() {
                    continue;
                }
                let moved = sink.drain_into(client.conn.write_buf(), DRAIN_CHUNK);
                (moved, sink.is_closed() && sink.is_empty())
            };
            if drained.0 > 0 {
                self.maybe_send(idx);
            }
            if drained.1 {
                if let Some(client) = self.clients.get_mut(idx).and_then(Option::as_mut) {
                    client.closing = true;
                }
                self.maybe_finish_close(idx);
            }
        }
    }

    /// `QUIT` / protocol error: switch to `closing` once replies are sent.
    fn mark_close_after_drain(&mut self, idx: usize) {
        let Some(client) = self.clients.get_mut(idx).and_then(Option::as_mut) else {
            return;
        };
        if client.ctx.closing && client.conn.backlog() == 0 && !client.send_inflight {
            client.closing = true;
        }
    }

    /// Submit one send if bytes are pending (the whole block goes to the kernel, no userspace loop).
    fn maybe_send(&mut self, idx: usize) {
        let entry = {
            let Some(client) = self.clients.get_mut(idx).and_then(Option::as_mut) else {
                return;
            };
            if client.send_inflight || client.conn.backlog() == 0 {
                return;
            }
            let len = client.conn.take_pending(&mut client.out);
            if len == 0 {
                return;
            }
            client.send_inflight = true;
            client.send_off = 0;
            opcode::Send::new(types::Fd(client.fd), client.out.as_ptr(), len as u32)
                .flags(libc::MSG_NOSIGNAL)
                .build()
                .user_data(ud(OP_SEND, idx))
        };
        self.ring.push(entry);
    }

    fn on_send(&mut self, idx: usize, result: i32) {
        let mut entry = None;
        let mut output = 0usize;
        {
            let Some(client) = self.clients.get_mut(idx).and_then(Option::as_mut) else {
                return;
            };
            if !client.send_inflight {
                return;
            }
            if result <= 0 {
                client.send_inflight = false;
                client.out.clear();
                client.send_off = 0;
                client.closing = true;
            } else {
                output = result as usize;
                client.ctx.last_active = Instant::now();
                client.send_off += result as usize;
                if client.send_off >= client.out.len() {
                    client.out.clear();
                    client.send_off = 0;
                    client.send_inflight = false;
                } else {
                    // Short write: submit again from the remaining offset. `out` is not rewritten before it is fully sent.
                    // SAFETY: send_off < out.len(), so the pointer lands in initialized bytes.
                    let ptr = unsafe { client.out.as_ptr().add(client.send_off) };
                    let len = (client.out.len() - client.send_off) as u32;
                    entry = Some(
                        opcode::Send::new(types::Fd(client.fd), ptr, len)
                            .flags(libc::MSG_NOSIGNAL)
                            .build()
                            .user_data(ud(OP_SEND, idx)),
                    );
                }
            }
        }
        if output > 0 {
            self.db.add_net_output(output);
            self.db.add_write_event();
        }
        if let Some(entry) = entry {
            self.ring.push(entry);
        }
        self.mark_close_after_drain(idx);
        self.maybe_send(idx);
        self.maybe_finish_close(idx);
        // Draining the output buffer may lift the backpressure that kept recv
        // unarmed.
        self.maybe_arm_recv(idx);
    }

    /// Close state machine: reclaim the pending recv first, then release the slot.
    fn maybe_finish_close(&mut self, idx: usize) {
        let Some(client) = self.clients.get(idx).and_then(Option::as_ref) else {
            return;
        };
        if !client.closing || client.send_inflight {
            return;
        }
        if client.recv_armed {
            if !client.rd_shutdown {
                let fd = client.fd;
                self.clients[idx].as_mut().unwrap().rd_shutdown = true;
                // `shutdown(SHUT_RD)` makes the multishot recv complete with 0 bytes and
                // end, the kernel-recommended way to terminate it (one fewer completion than
                // AsyncCancel).
                // SAFETY: fd belongs to this connection and is not closed yet.
                unsafe { libc::shutdown(fd, libc::SHUT_RD) };
            }
            return;
        }
        self.close(idx);
    }

    fn close(&mut self, idx: usize) {
        if let Some(client) = self.clients[idx].take() {
            if let Some(sink) = &client.replica {
                sink.close();
            }
            self.db.clients().unregister(client.ctx.id);
            self.db.connection_closed();
            let _ = client.stream.shutdown(Shutdown::Both);
            self.free.push(idx);
            self.open_clients = self.open_clients.saturating_sub(1);
        }
    }

    /// Close the connections that `CLIENT KILL` marked.
    ///
    /// The reply that is still in flight is sent first, so the client sees the
    /// answer to the command it sent before the connection goes away.
    fn close_killed(&mut self) {
        for idx in 0..self.clients.len() {
            let Some(client) = self.clients[idx].as_ref() else {
                continue;
            };
            let Some(entry) = &client.entry else {
                continue;
            };
            if !entry.kill.load(Ordering::Acquire) {
                continue;
            }
            if let Some(client) = self.clients[idx].as_mut() {
                client.closing = true;
            }
            self.maybe_send(idx);
            self.maybe_finish_close(idx);
        }
    }

    /// Close connections idle for longer than `--timeout`.
    fn sweep_idle(&mut self) {
        let secs = self.db.timeout_secs();
        if secs == 0 {
            return;
        }
        let limit = Duration::from_secs(secs);
        let now = Instant::now();
        let stale: Vec<usize> = self
            .clients
            .iter()
            .enumerate()
            .filter_map(|(idx, client)| {
                client
                    .as_ref()
                    .filter(|c| c.replica.is_none())
                    .filter(|c| now.duration_since(c.ctx.last_active) >= limit)
                    .map(|_| idx)
            })
            .collect();
        for idx in stale {
            if let Some(client) = self.clients.get_mut(idx).and_then(Option::as_mut) {
                client.closing = true;
            }
            self.maybe_send(idx);
            self.maybe_finish_close(idx);
        }
    }

    /// Graceful shutdown: stop reading, give queued sends about two seconds to
    /// complete (plus at most one pending timer tick), then close every
    /// connection.
    fn shutdown_drain(&mut self) -> io::Result<()> {
        let deadline = Instant::now() + Duration::from_secs(2);
        loop {
            for idx in 0..self.clients.len() {
                if let Some(client) = self.clients.get_mut(idx).and_then(Option::as_mut) {
                    client.closing = true;
                }
                self.maybe_send(idx);
                self.maybe_finish_close(idx);
            }
            let busy = self
                .clients
                .iter()
                .flatten()
                .any(|client| client.send_inflight || client.conn.backlog() > 0);
            if !busy || Instant::now() >= deadline {
                break;
            }
            // Never rewrite `timer_spec` while an existing timer is pending;
            // it is read by the kernel until its completion returns. An armed
            // timer (TTL or idle) is already short, so rely on it.
            if !self.timer_armed {
                self.timer_spec = types::Timespec::from(Duration::from_millis(100));
                let spec: *const types::Timespec = std::ptr::from_ref(&self.timer_spec);
                self.timer_armed = true;
                self.ring.push(
                    opcode::Timeout::new(spec)
                        .build()
                        .user_data(ud(OP_TIMER, 0)),
                );
            }
            self.ring.wait_one()?;
            self.wait_batch();
        }
        // A send that is still in flight may be read by the kernel after this
        // function returns. The process is exiting, so leak that buffer rather
        // than freeing memory the ring may still reference.
        for client in self.clients.iter_mut().flatten() {
            if client.send_inflight {
                // Keep the allocation itself: `into_boxed_slice` may shrink
                // and reallocate, freeing the buffer the pending SQE points at.
                let pending = std::mem::take(&mut client.out);
                std::mem::forget(pending);
            }
        }
        for idx in 0..self.clients.len() {
            self.close(idx);
        }
        Ok(())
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

/// Acceptor for shared mode: the sole acceptor, round-robining connections to worker threads.
///
/// Same semantics as the readiness backend's acceptor, except accept and shutdown wakeups both go through io_uring.
pub struct Acceptor {
    ring: Ring,
    listeners: Vec<AcceptListener>,
    routes: Vec<(crossbeam_channel::Sender<NewConn>, evloop::Waker)>,
    net: NetConfig,
    waker: uring::Waker,
    accept_armed: Vec<bool>,
    accept_disabled: Vec<bool>,
    wake_armed: bool,
    next: usize,
    ids: Vec<u64>,
}

impl Acceptor {
    /// `listener` is bound by the calling thread; `waker` is used for shutdown: `Acceptor` waits on it itself.
    pub fn new(
        listeners: Vec<AcceptListener>,
        routes: Vec<(crossbeam_channel::Sender<NewConn>, evloop::Waker)>,
        net: NetConfig,
        waker: uring::Waker,
    ) -> io::Result<Self> {
        let ids = vec![1u64; routes.len()];
        let count = listeners.len();
        Ok(Self {
            ring: Ring::new(64)?,
            listeners,
            routes,
            net,
            waker,
            accept_armed: vec![false; count],
            accept_disabled: vec![false; count],
            wake_armed: false,
            next: 0,
            ids,
        })
    }

    pub fn run(&mut self) -> io::Result<()> {
        self.arm_accept();
        self.arm_wake();
        loop {
            self.ring.wait_one()?;
            while let Some((user_data, result, flags)) = self.ring.next() {
                match user_data >> 56 {
                    OP_ACCEPT => {
                        let index = (user_data & 0xffff_ffff) as usize;
                        self.on_accept(result, flags, index);
                    }
                    OP_WAKE => {
                        let _ = self.waker.drain();
                        self.wake_armed = false;
                        if crate::shared::shutdown_flag().load(Ordering::Acquire) {
                            return Ok(());
                        }
                    }
                    _ => {}
                }
            }
            if self.accept_armed.iter().any(|armed| !armed) {
                self.arm_accept();
            }
            if !self.wake_armed {
                self.arm_wake();
            }
        }
    }

    fn arm_accept(&mut self) {
        for index in 0..self.listeners.len() {
            if self.accept_armed[index] || self.accept_disabled[index] {
                continue;
            }
            let fd = self.listeners[index].as_raw_fd();
            let entry = opcode::AcceptMulti::new(types::Fd(fd))
                .build()
                .user_data(ud(OP_ACCEPT, index));
            self.accept_armed[index] = true;
            self.ring.push(entry);
        }
    }

    fn arm_wake(&mut self) {
        let entry = opcode::PollAdd::new(types::Fd(self.waker.raw_fd()), libc::POLLIN as u32)
            .build()
            .user_data(ud(OP_WAKE, 0));
        self.wake_armed = true;
        self.ring.push(entry);
    }

    fn on_accept(&mut self, result: i32, flags: u32, index: usize) {
        self.accept_armed[index] = cqueue::more(flags);
        if result < 0 {
            let err = io::Error::from_raw_os_error(-result);
            match err.raw_os_error() {
                Some(libc::ECONNABORTED) | Some(libc::EINTR) | Some(libc::EAGAIN) => {}
                Some(libc::EBADF) | Some(libc::EINVAL) | Some(libc::ENOTSOCK)
                | Some(libc::EMFILE) | Some(libc::ENFILE) => {
                    eprintln!("chilux: io_uring accept stopped: {err}");
                    self.accept_disabled[index] = true;
                }
                _ => eprintln!("chilux: io_uring accept: {err}"),
            }
            return;
        }

        let unix = matches!(self.listeners.get(index), Some(AcceptListener::Unix(..)));
        if unix {
            // SAFETY: fd is the new fd returned by AcceptMulti.
            let stream = unsafe { std::os::unix::net::UnixStream::from_raw_fd(result) };
            if stream.set_nonblocking(true).is_err() {
                return; // drop closes the fd
            }
            // SAFETY: fd is valid; only close-on-exec is set.
            unsafe { libc::fcntl(result, libc::F_SETFD, libc::FD_CLOEXEC) };
            let stream = crate::stream::Stream::Unix(mio::net::UnixStream::from_std(stream));
            let local = stream.local();
            let peer = match self.listeners.get(index) {
                Some(AcceptListener::Unix(_, path)) => path.clone(),
                _ => "unix".to_owned(),
            };
            let worker = self.next;
            let conn = NewConn {
                stream,
                id: ((worker as u64) << 32) | self.ids[worker],
                peer,
                local,
            };
            self.ids[worker] = self.ids[worker].wrapping_add(1);
            self.next = (self.next + 1) % self.routes.len();
            let (tx, waker) = &self.routes[worker];
            if tx.send(conn).is_ok() {
                let _ = waker.wake();
            }
            return;
        }
        // SAFETY: fd is the new fd returned by AcceptMulti.
        let stream = unsafe { std::net::TcpStream::from_raw_fd(result) };
        if stream.set_nonblocking(true).is_err() {
            return; // drop closes the fd
        }
        // SAFETY: fd is valid; only close-on-exec is set.
        unsafe { libc::fcntl(result, libc::F_SETFD, libc::FD_CLOEXEC) };
        if self.net.tcp_nodelay {
            let _ = stream.set_nodelay(true);
        }
        let peer = stream
            .peer_addr()
            .map(|a| a.to_string())
            .unwrap_or_default();
        let local = stream
            .local_addr()
            .map(|a| a.to_string())
            .unwrap_or_default();

        let worker = self.next;
        let conn = NewConn {
            stream: crate::stream::Stream::Tcp(TcpStream::from_std(stream)),
            id: ((worker as u64) << 32) | self.ids[worker],
            peer,
            local,
        };
        self.ids[worker] = self.ids[worker].wrapping_add(1);
        self.next = (self.next + 1) % self.routes.len();

        let (tx, waker) = &self.routes[worker];
        if tx.send(conn).is_ok() {
            let _ = waker.wake();
        }
    }
}

/// End-to-end tests: a real ring, a real bound port, and ordinary TCP clients.
///
/// Skipped when probing fails (container seccomp, kernel < 5.19, feature not enabled) —
/// these tests verify kernel behavior and should not fail on machines without io_uring.
#[cfg(all(test, target_os = "linux", feature = "io-uring"))]
mod tests {
    use std::io::{Read, Write};
    use std::net::{SocketAddr, TcpStream as StdStream};
    use std::thread::JoinHandle;

    use super::*;

    fn available() -> bool {
        match uring::probe() {
            Ok(()) => true,
            Err(reason) => {
                eprintln!("skipping io_uring test: {reason}");
                false
            }
        }
    }

    /// Single-threaded io_uring server plus a shutdown channel.
    struct Harness {
        addr: SocketAddr,
        stop: Arc<AtomicBool>,
        waker: evloop::Waker,
        handle: Option<JoinHandle<io::Result<()>>>,
        server_starved: Option<Arc<std::sync::atomic::AtomicU64>>,
    }

    impl Harness {
        fn start() -> Option<Self> {
            if !available() {
                return None;
            }
            let stop = Arc::new(AtomicBool::new(false));
            let flag = Arc::clone(&stop);
            let starved = Arc::new(std::sync::atomic::AtomicU64::new(0));
            let seen = Arc::clone(&starved);
            // `Server` is created, run, and dropped in its own thread: neither the ring nor the provided buffers move across threads.
            let (ready_tx, ready_rx) = std::sync::mpsc::channel();
            let handle = std::thread::spawn(move || {
                let cfg = Config {
                    port: 0,
                    threads: 1,
                    ..Config::default()
                };
                let db = Arc::new(Db::new(cfg.maxmemory));
                db.set_policy(cfg.maxmemory_policy);
                db.set_port(cfg.port);
                db.set_threads(1);
                let mut server = match Server::bind(&cfg, db) {
                    Ok(server) => server,
                    Err(err) => {
                        let _ = ready_tx.send(Err(err));
                        return Ok(());
                    }
                };
                let addr = match server.listener.as_ref().and_then(|l| l.local_addr().ok()) {
                    Some(addr) => addr,
                    None => {
                        let _ = ready_tx.send(Err(io::Error::other("no local address")));
                        return Ok(());
                    }
                };
                let _ = ready_tx.send(Ok((addr, server.waker())));
                let result = server.run(Some(&flag));
                seen.store(server.starved_events, Ordering::Relaxed);
                result
            });

            let (addr, waker) = match ready_rx.recv() {
                Ok(Ok(pair)) => pair,
                Ok(Err(err)) => {
                    eprintln!("skipping io_uring test: bind failed: {err}");
                    let _ = handle.join();
                    return None;
                }
                Err(_) => {
                    let _ = handle.join();
                    return None;
                }
            };
            Some(Self {
                addr,
                stop,
                waker,
                handle: Some(handle),
                server_starved: Some(starved),
            })
        }

        fn connect(&self) -> StdStream {
            let stream = StdStream::connect(self.addr).expect("connect to test server");
            stream
                .set_read_timeout(Some(Duration::from_secs(10)))
                .expect("set read timeout");
            stream
                .set_write_timeout(Some(Duration::from_secs(10)))
                .expect("set write timeout");
            stream.set_nodelay(true).expect("set nodelay");
            stream
        }

        /// Stop the event loop and wait for the thread to exit. `Drop` goes through here too, and tests can assert on the result directly.
        fn shutdown(&mut self) -> io::Result<()> {
            self.stop.store(true, Ordering::Release);
            let _ = self.waker.wake();
            match self.handle.take() {
                Some(handle) => match handle.join() {
                    Ok(result) => result,
                    Err(_) => Err(io::Error::other("io_uring server thread panicked")),
                },
                None => Ok(()),
            }
        }
    }

    impl Drop for Harness {
        fn drop(&mut self) {
            // Do not panic again in drop when the test body already panicked (that aborts).
            if let Err(err) = self.shutdown() {
                eprintln!("test server shutdown: {err}");
            }
        }
    }

    fn command(parts: &[&[u8]]) -> Vec<u8> {
        let mut out = format!("*{}\r\n", parts.len()).into_bytes();
        for part in parts {
            out.extend_from_slice(format!("${}\r\n", part.len()).as_bytes());
            out.extend_from_slice(part);
            out.extend_from_slice(b"\r\n");
        }
        out
    }

    fn read_exact(stream: &mut StdStream, n: usize) -> Vec<u8> {
        let mut buf = vec![0u8; n];
        stream.read_exact(&mut buf).expect("read reply");
        buf
    }

    #[test]
    fn set_get_quit_roundtrip() {
        let Some(h) = Harness::start() else { return };
        let mut client = h.connect();

        client.write_all(&command(&[b"SET", b"k", b"v"])).unwrap();
        assert_eq!(read_exact(&mut client, 5), b"+OK\r\n");

        client.write_all(&command(&[b"GET", b"k"])).unwrap();
        assert_eq!(read_exact(&mut client, 7), b"$1\r\nv\r\n");

        client.write_all(&command(&[b"QUIT"])).unwrap();
        assert_eq!(read_exact(&mut client, 5), b"+OK\r\n");

        // After QUIT the server should close the connection: a further read returns EOF rather than timing out.
        let mut rest = Vec::new();
        let n = client.read_to_end(&mut rest).expect("read to EOF");
        assert_eq!(n, 0, "unexpected bytes after QUIT: {rest:?}");
    }

    #[test]
    fn pipelined_commands_keep_order() {
        let Some(h) = Harness::start() else { return };
        let mut client = h.connect();

        // Put 500 SETs + 500 GETs in one write to verify multishot recv fragmenting and in-order replies.
        let mut batch = Vec::new();
        for i in 0..500u32 {
            let key = format!("pk{i}");
            batch.extend_from_slice(&command(&[b"SET", key.as_bytes(), b"v"]));
        }
        for i in 0..500u32 {
            let key = format!("pk{i}");
            batch.extend_from_slice(&command(&[b"GET", key.as_bytes()]));
        }
        client.write_all(&batch).unwrap();

        let replies = read_exact(&mut client, 500 * 5 + 500 * 7);
        assert!(replies[..500 * 5].chunks_exact(5).all(|c| c == b"+OK\r\n"));
        assert!(
            replies[500 * 5..]
                .chunks_exact(7)
                .all(|c| c == b"$1\r\nv\r\n")
        );
    }

    #[test]
    fn value_spanning_many_provided_buffers() {
        let Some(h) = Harness::start() else { return };
        let mut client = h.connect();

        // A 64 KiB value: one command spans eight 8 KiB provided buffers and several multishot recv completions.
        let value = vec![b'x'; 64 * 1024];
        client
            .write_all(&command(&[b"SET", b"big", &value]))
            .unwrap();
        assert_eq!(read_exact(&mut client, 5), b"+OK\r\n");

        client.write_all(&command(&[b"GET", b"big"])).unwrap();
        let mut expected = format!("${}\r\n", value.len()).into_bytes();
        expected.extend_from_slice(&value);
        expected.extend_from_slice(b"\r\n");
        assert_eq!(read_exact(&mut client, expected.len()), expected);
    }

    #[test]
    fn protocol_error_closes_connection() {
        let Some(h) = Harness::start() else { return };
        let mut client = h.connect();

        // Invalid multibulk length: `process_buffer` replies with a protocol error, then
        // the connection closes. (Note `!bogus` is not a protocol error — the parser supports
        // inline commands and treats it as an unknown command.)
        client.write_all(b"*x\r\n").unwrap();
        let mut rest = Vec::new();
        client.read_to_end(&mut rest).expect("read protocol error");
        assert!(
            rest.starts_with(b"-ERR Protocol error:"),
            "unexpected reply: {:?}",
            String::from_utf8_lossy(&rest)
        );
    }

    #[test]
    fn partial_command_then_disconnect_is_harmless() {
        let Some(h) = Harness::start() else { return };

        for _ in 0..64 {
            let mut client = h.connect();
            // Disconnect mid-command: must not leak the slot or affect later connections.
            client.write_all(b"*3\r\n$3\r\nSET\r\n$1\r\nk").unwrap();
            drop(client);
        }

        let mut client = h.connect();
        client.write_all(&command(&[b"PING"])).unwrap();
        assert_eq!(read_exact(&mut client, 7), b"+PONG\r\n");
    }

    #[test]
    fn concurrent_clients_share_the_ring() {
        let Some(h) = Harness::start() else { return };
        let addr = h.addr;

        let mut workers = Vec::new();
        for t in 0..32u32 {
            workers.push(std::thread::spawn(move || {
                let mut client = StdStream::connect(addr).expect("connect");
                client
                    .set_read_timeout(Some(Duration::from_secs(10)))
                    .unwrap();
                for i in 0..50u32 {
                    let key = format!("c{t}:{i}");
                    client
                        .write_all(&command(&[b"SET", key.as_bytes(), b"v"]))
                        .unwrap();
                    assert_eq!(read_exact(&mut client, 5), b"+OK\r\n");
                    client
                        .write_all(&command(&[b"GET", key.as_bytes()]))
                        .unwrap();
                    assert_eq!(read_exact(&mut client, 7), b"$1\r\nv\r\n");
                }
            }));
        }
        for worker in workers {
            worker.join().expect("client thread");
        }
    }

    #[test]
    fn buffer_exhaustion_does_not_lose_requests() {
        let Some(mut h) = Harness::start() else {
            return;
        };

        // Have 600 connections each queue 2000 PINGs simultaneously (about 28 KiB per
        // connection, 16 MiB total): far more than the 512 × 8 KiB provided buffers, so the
        // kernel returns `ENOBUFS` on some connections, verifying the starved → re-arm path
        // loses no requests.
        const CLIENTS: usize = 600;
        const PER_CLIENT: usize = 2000;
        let mut clients: Vec<StdStream> = Vec::with_capacity(CLIENTS);
        for _ in 0..CLIENTS {
            match StdStream::connect(h.addr) {
                Ok(stream) => {
                    stream
                        .set_read_timeout(Some(Duration::from_secs(20)))
                        .unwrap();
                    stream
                        .set_write_timeout(Some(Duration::from_secs(20)))
                        .unwrap();
                    clients.push(stream);
                }
                Err(err) => {
                    // Skip rather than fail on machines with a low fd limit.
                    eprintln!("skipping buffer exhaustion test: connect failed: {err}");
                    return;
                }
            }
        }

        // Only when all clients write at once do the softirqs contend for the buffer ring;
        // with sequential writes the server always returns buffers in time and `ENOBUFS`
        // does not occur.
        let ping = command(&[b"PING"]);
        let mut burst = Vec::with_capacity(ping.len() * PER_CLIENT);
        for _ in 0..PER_CLIENT {
            burst.extend_from_slice(&ping);
        }
        let burst = Arc::new(burst);
        let barrier = std::sync::Arc::new(std::sync::Barrier::new(clients.len() + 1));
        let mut workers = Vec::with_capacity(clients.len());
        for mut client in clients {
            let barrier = std::sync::Arc::clone(&barrier);
            let burst = std::sync::Arc::clone(&burst);
            workers.push(std::thread::spawn(move || {
                barrier.wait();
                client.write_all(&burst).expect("write burst");
                let replies = read_exact(&mut client, 7 * PER_CLIENT);
                assert!(
                    replies.chunks_exact(7).all(|c| c == b"+PONG\r\n"),
                    "lost or reordered PING replies"
                );
            }));
        }
        barrier.wait();
        for worker in workers {
            worker.join().expect("client thread");
        }

        // The count is written when the event loop exits, so stop the server before reading it.
        h.shutdown().expect("clean shutdown");
        let starved = h
            .server_starved
            .as_ref()
            .map(|s| s.load(Ordering::Relaxed))
            .unwrap_or(0);
        eprintln!("ENOBUFS completions observed: {starved}");
    }

    #[test]
    fn stop_flag_ends_the_loop() {
        let Some(mut h) = Harness::start() else {
            return;
        };
        h.shutdown().expect("clean shutdown");
    }
}
