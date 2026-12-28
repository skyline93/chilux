//! Single-threaded event loop (kevent64, level-triggered).
//!
//! One thread, one kqueue, one `Db`: in single-threaded mode no locking is needed at all.
//! Connection state machine:
//!
//! ```text
//! READABLE ──read until WouldBlock──► parse ──dispatch──► reply buffer
//!                                                          │
//!                                    flush ◄───────────────┘
//!                                      │  data remains
//!                                      ▼
//!                            register READABLE|WRITABLE ──drained──► keep only READABLE
//! ```
//!
//! One wakeup drains the socket completely (until `WouldBlock`): a `kevent64` wakeup
//! measures about 22µs on this machine, while one extra `recv` costs only 0.3µs. When a
//! pipelined batch is split across several TCP segments, sleeping one fewer time matters
//! far more than making one fewer syscall.

use std::io::{self, ErrorKind};
use std::net::{Shutdown, ToSocketAddrs};
use std::os::unix::io::AsRawFd;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use chilux_proto::RespVersion;
use crossbeam_channel::Receiver;

use mio::net::TcpListener;

use crate::config::Config;
use crate::dispatch::{ConnCtx, Db};
use crate::evloop::{self, EventLoop, Waker};
use crate::pipeline::{PROTOCOL_TOO_BIG, process_buffer};
use crate::replication::{DRAIN_CHUNK, PsyncRequest, REPLICA_INPUT_LIMIT, ReplicaSink};
use crate::stream::Stream;
use chilux_net::{Conn, NetConfig};

/// Connection token (connection index within this core). 0 is reserved for the listening socket.
type Token = u32;

/// Fixed token for the listening socket; connection tokens start at 1.
const LISTENER: Token = 0;
/// The token of the Unix domain socket listener.
const LISTENER_UNIX: Token = 1;

/// Idle wait policy for `kevent64`. Defaults to `None` (sleep until an event);
/// `CHILUX_POLL_US=<microseconds>` switches to a short timed sleep, used to quantify
/// the cost of "falling asleep and being woken again".
fn idle_timeout_from_env() -> Option<Duration> {
    match std::env::var("CHILUX_POLL_US").ok()?.parse::<u64>().ok()? {
        0 => None,
        us => Some(Duration::from_micros(us)),
    }
}

/// Number of extra zero-timeout poll rounds after a batch of events (`CHILUX_SPIN_ROUNDS`,
/// default 0).
///
/// When busy, the next batch of requests is often already in the kernel queue, so a
/// zero-timeout poll can save a sleep/wakeup; when idle, the first empty scan falls back to
/// blocking. An empty `kevent64` scan measures about 12µs on macOS, so this is off by
/// default; whether it pays off is left to benchmarks.
fn spin_rounds_from_env() -> u32 {
    std::env::var("CHILUX_SPIN_ROUNDS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(0)
}

/// Event-loop server. In single-threaded mode it owns the `Db`; in shared mode each of
/// several threads starts its own `Server`, sharing one `Arc<Db>` and one `NetConfig`.
pub struct Server {
    poll: Box<dyn EventLoop>,
    /// Listening socket. In single-threaded mode the server accepts itself; in shared
    /// mode only the acceptor thread has one, worker threads leave `listener` as `None`
    /// and receive connections from `inbox`.
    listener: Option<TcpListener>,
    /// The Unix domain socket listener, when one is configured.
    unix_listener: Option<mio::net::UnixListener>,
    /// The path of the Unix domain socket, reported as the peer address.
    unix_path: String,
    net: NetConfig,
    db: Arc<Db>,
    /// Indexed by token (`Token(0)` is the listening socket, connections start at 1).
    /// Tokens are monotonically increasing integers, so a `Vec` avoids hashing and probing
    /// on every event.
    clients: Vec<Option<Client>>,
    /// Free connection slots, recycled by `close`.
    free: Vec<Token>,
    /// Next never-used token.
    next_token: Token,
    /// Connections handed over by the acceptor in shared mode. Arrival is signalled by `EVFILT_USER`.
    inbox: Option<Receiver<NewConn>>,
    /// Reused event snapshot, avoiding a `Vec` allocation on every poll wakeup.
    ready: Vec<(Token, bool, bool)>,
    /// Timeout for `kevent64` when idle. `None` means sleep until an event (the default).
    idle_timeout: Option<Duration>,
    /// Number of extra zero-timeout poll rounds after processing a batch of events; 0 means block immediately (the default).
    spin_rounds: u32,
    /// When `sweep_idle` last ran, so it does not scan every client on every
    /// wakeup (including zero-timeout spin rounds).
    last_sweep: Instant,
    /// Open connections, so the idle tick does not scan the slot vector.
    open_clients: usize,
}

/// One accepted connection handed over by the acceptor thread.
pub struct NewConn {
    pub stream: Stream,
    pub id: u64,
    pub peer: String,
    pub local: String,
}

struct Client {
    stream: Stream,
    conn: Conn,
    ctx: ConnCtx,
    /// Whether `WRITABLE` is currently registered.
    want_write: bool,
    /// Whether `READABLE` is currently registered (withdrawn under output backpressure).
    want_read: bool,
    /// Output-only replication mailbox after `PSYNC`.
    replica: Option<Arc<ReplicaSink>>,
    /// Replication record this connection is registered as, `0` when it is not a replica.
    replica_id: u64,
    /// The registry entry of this connection.
    entry: Option<Arc<crate::clients::ClientEntry>>,
}

impl Server {
    /// Bind the address and register the listening socket. Used by the single-threaded
    /// server path (`--threads 1`); the shared-store path accepts connections in `shared`.
    pub fn bind(cfg: &Config, db: Arc<Db>) -> io::Result<Self> {
        let addr = format!("{}:{}", cfg.bind, cfg.port)
            .to_socket_addrs()?
            .next()
            .ok_or_else(|| io::Error::new(ErrorKind::InvalidInput, "no address to bind"))?;
        let listener = if cfg.port == 0 {
            None
        } else {
            Some(TcpListener::bind(addr)?)
        };
        let unix_listener = if cfg.unixsocket.is_empty() {
            None
        } else {
            Some(crate::stream::bind_unix(
                std::path::Path::new(&cfg.unixsocket),
                cfg.unixsocketperm,
            )?)
        };
        if listener.is_none() && unix_listener.is_none() {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                "no listener: --port 0 disables TCP, so --unixsocket is required",
            ));
        }
        let mut poll = evloop::new()?;
        if let Some(listener) = listener.as_ref() {
            poll.set_interest(AsRawFd::as_raw_fd(listener), LISTENER, true, false);
        }
        if let Some(unix_listener) = unix_listener.as_ref() {
            poll.set_interest(unix_listener.as_raw_fd(), LISTENER_UNIX, true, false);
        }

        let net = cfg.net_config();
        Ok(Self {
            poll,
            listener,
            unix_listener,
            unix_path: cfg.unixsocket.clone(),
            net,
            db,
            clients: Vec::new(),
            free: Vec::new(),
            next_token: 2,
            inbox: None,
            ready: Vec::with_capacity(1024),
            idle_timeout: idle_timeout_from_env(),
            spin_rounds: spin_rounds_from_env(),
            last_sweep: Instant::now(),
            open_clients: 0,
        })
    }

    /// Shared mode: start a server on a listener already bound by the calling thread,
    /// with the data plane shared across the other threads.
    ///
    /// `listener` must already be non-blocking; the client identifiers come from
    /// the server-wide registry, so the threads' identifiers never collide.
    pub fn shared(
        db: Arc<Db>,
        net: NetConfig,
        _id_base: u64,
        poll: Box<dyn EventLoop>,
        inbox: Receiver<NewConn>,
    ) -> Self {
        Self {
            poll,
            listener: None,
            unix_listener: None,
            unix_path: String::new(),
            net,
            db,
            clients: Vec::new(),
            free: Vec::new(),
            next_token: 2,
            inbox: Some(inbox),
            ready: Vec::with_capacity(1024),
            idle_timeout: idle_timeout_from_env(),
            spin_rounds: spin_rounds_from_env(),
            last_sweep: Instant::now(),
            open_clients: 0,
        }
    }

    /// Wake handle: another thread triggers an `EVFILT_USER` event and this thread's `poll`
    /// returns immediately. Single-threaded mode uses it to turn SIGINT/SIGTERM into a clean exit.
    pub fn waker(&self) -> Waker {
        self.poll.waker()
    }

    /// Shared data plane. Used to attach runtime settings and the metrics endpoint before
    /// the loop starts.
    pub fn db(&self) -> &Arc<Db> {
        &self.db
    }

    /// Main loop. Without TTLs it blocks on `kevent64` forever: leaving poll without a
    /// timeout means the kernel does not have to install a timer per call (a cost paid on
    /// every call on macOS). When the store has TTLs it switches to a 50ms timeout so active
    /// expiry keeps up. To exit, the main thread wakes the loop with a `kq::Waker` that
    /// triggers an `EVFILT_USER` event.
    ///
    /// Spinning while idle and probing with a non-blocking `recv` instead of waking were
    /// both tried: one `recv` costs about 0.7µs on this machine, and spinning six threads
    /// pushed CPU to 98% while throughput dropped from 2.49M to 2.21M. Wakeups are expensive
    /// (about 12µs) but probing is more so, hence blocking.
    pub fn run(&mut self, stop: Option<&AtomicBool>) -> io::Result<()> {
        // Remaining zero-timeout poll rounds. Non-zero only when `CHILUX_SPIN_ROUNDS > 0`.
        let mut spins_left = 0u32;
        loop {
            // Attach connections handed over by the acceptor first (usually zero).
            self.drain_inbox();
            // Move replication output into connection write buffers and flush it.
            self.drain_replicas();
            // Refresh the coarse clock once per round; the command hot path only reads the cached value.
            self.db.tick();
            self.db.drain_local_stats();
            self.db.expire_tick();

            let mut timeout = self.db.expire_poll_timeout();
            if self.idle_limit().is_some() && self.open_clients > 0 {
                // Sweep idle clients about once a second.
                let tick = Duration::from_secs(1);
                timeout = Some(timeout.map_or(tick, |t| t.min(tick)));
            }
            let timeout = timeout.or(if spins_left > 0 {
                Some(Duration::ZERO)
            } else {
                self.idle_timeout
            });
            self.poll.poll(timeout)?;
            // The poll may have blocked for a while: refresh the clock before the
            // commands of this batch read it, so their age and idle figures are
            // current.
            self.db.tick();

            self.ready.clear();
            let mut quit = false;
            for event in self.poll.events() {
                if event.is_wake() {
                    quit = stop.is_some_and(|s| s.load(Ordering::Acquire));
                    continue;
                }
                self.ready
                    .push((event.token(), event.is_readable(), event.is_writable()));
            }
            if quit {
                // Stop accepting, take any connections already handed over,
                // flush in-flight replies, then close.
                self.shutdown_drain();
                return Ok(());
            }

            if self.ready.is_empty() {
                // An empty scan still has to disconnect idle clients; the
                // sweep is rate-limited, so this is cheap.
                self.sweep_idle_if_due();
                self.close_killed();
                spins_left = 0;
                continue;
            }
            self.close_killed();

            for i in 0..self.ready.len() {
                let (token, readable, writable) = self.ready[i];
                match &self.listener {
                    Some(_) if token == LISTENER => self.accept_ready(),
                    Some(_) if token == LISTENER_UNIX => self.accept_ready_unix(),
                    _ => self.on_event(token, readable, writable),
                }
            }
            self.sweep_idle_if_due();
            // Just finished a batch; the next one is likely already in the kernel queue, so poll with zero timeout for a few more rounds.
            spins_left = self.spin_rounds;
        }
    }

    /// Take in connections handed over by the acceptor.
    fn drain_inbox(&mut self) {
        // Take the Receiver out so the loop can use `&mut self`; put it back afterwards.
        let Some(inbox) = self.inbox.take() else {
            return;
        };
        while let Ok(conn) = inbox.try_recv() {
            self.attach(conn.stream, conn.id, conn.peer, conn.local);
        }
        self.inbox = Some(inbox);
    }

    /// One connection event: write → read → dispatch → flush → adjust the interest set.
    fn on_event(&mut self, token: Token, readable: bool, writable: bool) {
        if self.clients.get(token as usize).is_none_or(Option::is_none) {
            return;
        }

        let blocked = self
            .clients
            .get(token as usize)
            .and_then(Option::as_ref)
            .is_some_and(|c| c.conn.over_high_water());

        if writable && !self.flush(token) {
            self.close(token);
            return;
        }

        // Pause reading while the client is not draining its replies.
        if readable && !blocked && !self.read_and_dispatch(token) {
            self.close(token);
            return;
        }

        if !self.flush(token) {
            self.close(token);
            return;
        }

        // Past the hard output limit even after flushing: the client is not
        // keeping up, so drop the connection instead of buffering without bound.
        if self
            .clients
            .get(token as usize)
            .and_then(Option::as_ref)
            .is_some_and(|c| c.conn.over_output_limit())
        {
            self.close(token);
            return;
        }

        self.update_interest(token);

        // QUIT: close after all replies are sent.
        if self
            .clients
            .get(token as usize)
            .and_then(Option::as_ref)
            .is_some_and(|c| c.ctx.closing && c.conn.backlog() == 0)
        {
            self.close(token);
        }
    }

    fn accept_ready(&mut self) {
        // As above: take the listener out so the accept loop can use `&mut self`, then put it back.
        let Some(listener) = self.listener.take() else {
            return;
        };
        loop {
            match listener.accept() {
                Ok((stream, peer)) => {
                    let local = stream
                        .local_addr()
                        .map(|a| a.to_string())
                        .unwrap_or_default();
                    if self.net.tcp_nodelay {
                        let _ = stream.set_nodelay(true);
                    }
                    let stream = crate::stream::Stream::Tcp(stream);
                    if !self.attach(stream, 0, peer.to_string(), local) {
                        continue;
                    }
                }
                Err(e) if e.kind() == ErrorKind::WouldBlock => break,
                Err(e) if e.kind() == ErrorKind::Interrupted => continue,
                Err(_) => break,
            }
        }
        self.listener = Some(listener);
    }

    /// Accept the connections waiting on the Unix domain socket.
    fn accept_ready_unix(&mut self) {
        let Some(listener) = self.unix_listener.take() else {
            return;
        };
        loop {
            match listener.accept() {
                Ok((stream, _)) => {
                    let stream = crate::stream::Stream::Unix(stream);
                    let local = stream.local();
                    let peer = self.unix_path.clone();
                    if !self.attach(stream, 0, peer, local) {
                        continue;
                    }
                }
                Err(e) if e.kind() == ErrorKind::WouldBlock => break,
                Err(e) if e.kind() == ErrorKind::Interrupted => continue,
                Err(_) => break,
            }
        }
        self.unix_listener = Some(listener);
    }

    /// Attach a connection to this thread's event loop.
    ///
    /// The client identifier comes from the server-wide registry, so the
    /// acceptor's local numbering is not used here.
    ///
    /// Returns `false` when the connection was rejected (`maxclients`) or no
    /// token is available; the stream is already shut down in that case.
    fn attach(&mut self, stream: Stream, _id: u64, peer: String, local: String) -> bool {
        if !self.db.try_connection_opened() {
            let _ = stream.shutdown(Shutdown::Both);
            return false;
        }
        let token = match self.free.pop() {
            Some(token) => token,
            None => {
                let token = self.next_token;
                let Some(next) = token.checked_add(1) else {
                    self.db.connection_closed();
                    let _ = stream.shutdown(Shutdown::Both);
                    return false;
                };
                self.next_token = next;
                token
            }
        };
        self.poll
            .set_interest(stream.as_raw_fd(), token, true, false);

        let entry = self.db.clients().register(
            peer.clone(),
            local.clone(),
            stream.as_raw_fd(),
            self.poll.waker(),
            self.db.now_ms(),
        );
        let id = entry.id;
        let mut ctx = ConnCtx::new(id, peer, local);
        ctx.fd = stream.as_raw_fd();
        if self.clients.len() <= token as usize {
            self.clients.resize_with(token as usize + 1, || None);
        }
        self.clients[token as usize] = Some(Client {
            stream,
            conn: Conn::new(&self.net),
            ctx,
            want_write: false,
            want_read: true,
            replica: None,
            replica_id: 0,
            entry: Some(entry),
        });
        self.open_clients += 1;
        true
    }

    /// Drain the socket. Returning `false` means the connection should be closed.
    ///
    /// Read until `WouldBlock` rather than stopping at a "short read": one `kevent64`
    /// wakeup measures about 22µs on this machine, while one extra `recv` costs only 0.3µs.
    /// A pipelined batch of 16 commands is often split across several TCP segments, and
    /// stopping at a short read turns the whole batch into several wakeups, each carrying
    /// only three or four commands — with 6 threads in shared mode, measured polls/op is
    /// about 1/3.4 at 22µs each, with the CPU spent entirely on wakeups.
    fn read_and_dispatch(&mut self, token: Token) -> bool {
        let Some(client) = self
            .clients
            .get_mut(token as usize)
            .and_then(Option::as_mut)
        else {
            return true;
        };

        client.ctx.last_active = Instant::now();
        let mut input = 0usize;
        loop {
            match client.conn.read_from(&mut client.stream) {
                Ok(0) => return false, // peer closed
                // Keep reading until the kernel queue is actually empty.
                Ok(n) => {
                    input += n;
                    continue;
                }
                Err(e) if e.kind() == ErrorKind::WouldBlock => break,
                Err(e) if e.kind() == ErrorKind::Interrupted => continue,
                Err(e) if e.kind() == ErrorKind::InvalidData => {
                    // The read buffer is full without a complete command.
                    client.conn.write_buf().extend_from_slice(PROTOCOL_TOO_BIG);
                    self.db.add_error_replies(1);
                    return false;
                }
                Err(_) => return false,
            }
        }

        if input > 0 {
            self.db.add_net_input(input);
        }
        self.process(token)
    }

    /// Parse and execute every complete command in the read buffer. Returning `false`
    /// means a protocol error and the connection should be closed.
    ///
    /// The real batching lives in [`crate::pipeline::process_buffer`]; this only borrows the
    /// connection's read and write buffers together and discards the consumed prefix.
    fn process(&mut self, token: Token) -> bool {
        let Some(client) = self
            .clients
            .get_mut(token as usize)
            .and_then(Option::as_mut)
        else {
            return true;
        };

        // Borrow the read buffer (read-only) and write buffer (writable) together: replies go
        // straight into the connection's write buffer, avoiding an intermediate buffer and a
        // full copy (an expensive copy for large values).
        if client.replica.is_some() {
            // A replication link only receives `REPLCONF ACK`; everything else is
            // dropped. The input is capped so a replica cannot make the server
            // buffer without bound.
            let replication = self.db.replication().cloned();
            let id = client.replica_id;
            let consumed = {
                let buf = client.conn.read_buf();
                if buf.len() > REPLICA_INPUT_LIMIT {
                    buf.len()
                } else {
                    replication.map_or(0, |replication| replication.consume_replica_input(id, buf))
                }
            };
            client.conn.consume(consumed);
            return true;
        }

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
        self.db.clients().update(
            client.ctx.id,
            &crate::clients::ClientUpdate {
                name: Some(&client.ctx.name),
                last_cmd: &client.ctx.last_cmd,
                resp: match client.ctx.version {
                    RespVersion::V2 => 2,
                    RespVersion::V3 => 3,
                },
                input_len: client.ctx.rbuf_len,
                output_len: client.ctx.wbuf_len,
                now_ms: self.db.now_ms(),
            },
        );
        let psync = client.ctx.psync.take();
        if let Some(req) = psync {
            self.start_replica(token, req);
        }
        ok
    }

    /// Turn a connection that sent `PSYNC` into a replication sink.
    fn start_replica(&mut self, token: Token, req: PsyncRequest) {
        let sink = ReplicaSink::new(self.poll.waker());
        let Some(replication) = self.db.replication() else {
            if let Some(Some(client)) = self.clients.get_mut(token as usize) {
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
            .get(token as usize)
            .and_then(Option::as_ref)
            .map(|client| (client.ctx.peer.clone(), client.ctx.listening_port))
            .unwrap_or_default();
        match replication.serve_psync(req, Arc::clone(&sink), &peer, listening_port) {
            Ok(id) => {
                if let Some(Some(client)) = self.clients.get_mut(token as usize) {
                    client.replica = Some(sink);
                    client.replica_id = id;
                }
            }
            Err(err) => {
                if let Some(Some(client)) = self.clients.get_mut(token as usize) {
                    let msg = format!("-ERR {err}\r\n");
                    client.conn.write_buf().extend_from_slice(msg.as_bytes());
                }
            }
        }
    }

    /// Drain replication mailboxes into the connections' write buffers.
    fn drain_replicas(&mut self) {
        let mut again = false;
        for token in 1..self.clients.len() {
            let token = token as Token;
            let drained = {
                let Some(Some(client)) = self.clients.get_mut(token as usize) else {
                    continue;
                };
                let Some(sink) = &client.replica else {
                    continue;
                };
                if client.conn.over_high_water() {
                    continue;
                }
                let moved = sink.drain_into(client.conn.write_buf(), DRAIN_CHUNK);
                if moved > 0 {
                    client.ctx.last_active = Instant::now();
                }
                (moved, sink.is_closed() && sink.is_empty(), !sink.is_empty())
            };
            if drained.0 > 0 {
                let _ = self.flush(token);
                self.update_interest(token);
            }
            if drained.1 {
                self.close(token);
            } else if drained.2 {
                again = true;
            }
        }
        if again {
            let _ = self.waker().wake();
        }
    }

    /// Event-loop diagnostic counters: `(poll calls, total nanoseconds, empty returns, empty-return nanoseconds)`.
    pub fn poll_stats(&self) -> (u64, u64, u64, u64) {
        self.poll.stats()
    }

    /// Push the write buffer to the socket. Returning `false` means a connection error and it should be closed.
    fn flush(&mut self, token: Token) -> bool {
        let Some(Some(client)) = self.clients.get_mut(token as usize) else {
            return true;
        };
        match client.conn.flush_to(&mut client.stream) {
            Ok(written) => {
                if written > 0 {
                    client.ctx.last_active = Instant::now();
                    self.db.add_net_output(written);
                    self.db.add_write_event();
                }
                true
            }
            Err(_) => false,
        }
    }

    /// Register `WRITABLE` while the write buffer has data left and withdraw it once drained, avoiding spurious wakeups.
    /// Reading is withdrawn while the write buffer is over its high-water mark, so a slow consumer applies pressure to
    /// its own connection instead of growing memory without bound.
    fn update_interest(&mut self, token: Token) {
        let Some(Some(client)) = self.clients.get_mut(token as usize) else {
            return;
        };
        let want_write = client.conn.backlog() > 0;
        let want_read = !client.conn.over_high_water();
        if want_write == client.want_write && want_read == client.want_read {
            return;
        }
        let fd = client.stream.as_raw_fd();
        self.poll.set_interest(fd, token, want_read, want_write);
        client.want_write = want_write;
        client.want_read = want_read;
    }

    /// Best-effort send of any remaining replies, then close the connection.
    fn close(&mut self, token: Token) {
        if let Some(mut client) = self.clients.get_mut(token as usize).and_then(Option::take) {
            if let Some(sink) = &client.replica {
                sink.close();
            }
            self.db.clients().unregister(client.ctx.id);
            self.db.connection_closed();
            let _ = client.conn.flush_to(&mut client.stream);
            let _ = client.stream.shutdown(Shutdown::Both);
            self.free.push(token);
            self.open_clients = self.open_clients.saturating_sub(1);
        }
    }

    /// Close the connections that `CLIENT KILL` marked.
    ///
    /// The reply that is still in flight is flushed first, so the client sees
    /// the answer to the command it sent before the connection goes away.
    fn close_killed(&mut self) {
        let mut killed = Vec::new();
        for (token, client) in self.clients.iter().enumerate() {
            let Some(client) = client else { continue };
            let Some(entry) = &client.entry else {
                continue;
            };
            if entry.kill.load(Ordering::Acquire) {
                killed.push(token as Token);
            }
        }
        for token in killed {
            self.close(token);
        }
    }

    /// Disconnect clients that have been idle longer than `--timeout`.
    fn idle_limit(&self) -> Option<Duration> {
        let secs = self.db.timeout_secs();
        (secs > 0).then(|| Duration::from_secs(secs))
    }

    fn sweep_idle_if_due(&mut self) {
        if self.idle_limit().is_some() && self.last_sweep.elapsed() >= Duration::from_secs(1) {
            self.sweep_idle();
            self.last_sweep = Instant::now();
        }
    }

    fn sweep_idle(&mut self) {
        let Some(limit) = self.idle_limit() else {
            return;
        };
        let now = Instant::now();
        let mut stale = Vec::new();
        for (index, client) in self.clients.iter().enumerate() {
            if let Some(client) = client {
                // Replication links are output-only; their activity is tracked
                // when output is drained, and an idle master connection must
                // not be closed by the client idle timeout.
                if client.replica.is_none() && now.duration_since(client.ctx.last_active) >= limit {
                    stale.push(index as Token);
                }
            }
        }
        for token in stale {
            self.close(token);
        }
    }

    /// Graceful shutdown: take connections already handed over, give in-flight
    /// replies up to two seconds to drain, then close everything.
    fn shutdown_drain(&mut self) {
        self.drain_inbox();
        let deadline = Instant::now() + Duration::from_secs(2);
        loop {
            let mut pending = false;
            for token in 1..self.clients.len() {
                let token = token as Token;
                if self.clients[token as usize].is_none() {
                    continue;
                }
                if !self.flush(token) {
                    continue;
                }
                if self.clients[token as usize]
                    .as_ref()
                    .is_some_and(|client| client.conn.backlog() > 0)
                {
                    pending = true;
                }
            }
            if !pending || Instant::now() >= deadline {
                break;
            }
            std::thread::sleep(Duration::from_millis(1));
        }
        for token in 1..self.clients.len() {
            self.close(token as Token);
        }
    }
}
