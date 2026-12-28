//! Shared data plane: an acceptor thread accepts connections and hands them to worker
//! threads round-robin, each worker runs its own event loop, and there is a single copy of
//! the data (`Arc<Db>`, segmented read-write locks keyed by the key hash).
//!
//! Unlike a thread-per-core design, a connection is accepted, read, parsed, executed and
//! written back entirely on one thread, with no cross-core messages while a command runs.
//! Consequently:
//!
//! - each thread can block in `kevent64` for as long as it is idle, with no polling tax;
//! - the per-operation CPU cost is back to the single-threaded level (an uncontended `Db`
//!   lock is just two atomic instructions);
//! - there is one copy of the data, `maxmemory` is a global budget, and `DBSIZE` / `FLUSHDB`
//!   see the whole keyspace.
//!
//! The only state shared between threads is the per-segment lock inside `Db`: GET takes a
//! read lock (parallel with other readers) and write commands take a write lock (serialized
//! within a segment). Conditional writes check and mutate under one write lock (`SET
//! NX/XX`, `SETNX`, `KEEPTTL`), and `RENAME` locks both segments in index order, so these
//! commands are atomic across connections.
//!
//! Connections are accepted by one dedicated thread: it accepts, pushes the connection into
//! the target worker's inbox, and raises an `EVFILT_USER` event to wake that worker out of
//! `kevent64`.
//!
//! Why not let every thread share the listening fd and accept on its own: on macOS
//! `SO_REUSEPORT` only permits duplicate binds but does not distribute connections among the
//! listeners, and sharing one fd means wakeups and takes cannot be balanced, so connections
//! end up concentrated on a few threads.
//!
//! Shutdown: the main thread waits for SIGINT/SIGTERM with `sigwait` (all threads block the
//! signals, so they land on the main thread only), sets a global flag and wakes every worker.
//! Each worker then stops accepting, drains the connection inbox, flushes in-flight replies
//! (bounded to two seconds) and closes the connections.

use std::io::{self, ErrorKind};
use std::net::{TcpListener, ToSocketAddrs};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use crossbeam_channel::{Receiver, Sender};

use chilux_net::{Backend, NetConfig};

use crate::config::Config;
use crate::dispatch::Db;
use crate::evloop::{self, EventLoop, Waker};
use crate::server::{NewConn, Server};
use crate::sys;

/// Set by the main thread after SIGINT / SIGTERM; workers exit when they observe it.
static SHUTDOWN: AtomicBool = AtomicBool::new(false);

/// Shutdown flag. The single-threaded mode uses the same path.
pub fn shutdown_flag() -> &'static AtomicBool {
    &SHUTDOWN
}

/// Request shutdown; the caller is responsible for waking the event loops afterwards.
pub fn request_shutdown() {
    SHUTDOWN.store(true, Ordering::Release);
}

/// Data plane of one worker thread. Both backends expose the same interface and differ only
/// in their event model.
enum Worker {
    Mio(Box<Server>),
    #[cfg(all(target_os = "linux", feature = "io-uring"))]
    Uring(Box<crate::uring_server::Server>),
}

impl Worker {
    fn new(
        backend: Backend,
        db: Arc<Db>,
        net: NetConfig,
        id_base: u64,
        inbox: Receiver<NewConn>,
    ) -> io::Result<Self> {
        match backend {
            Backend::Mio => {
                let poll = evloop::new()?;
                Ok(Self::Mio(Box::new(Server::shared(
                    db, net, id_base, poll, inbox,
                ))))
            }
            #[cfg(all(target_os = "linux", feature = "io-uring"))]
            Backend::IoUring => {
                let waker = evloop::uring::Waker::new()?;
                Ok(Self::Uring(Box::new(crate::uring_server::Server::shared(
                    db, net, id_base, inbox, waker,
                )?)))
            }
            #[cfg(not(all(target_os = "linux", feature = "io-uring")))]
            Backend::IoUring => Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "built without the `io-uring` feature",
            )),
        }
    }

    fn waker(&self) -> Waker {
        match self {
            Self::Mio(server) => server.waker(),
            #[cfg(all(target_os = "linux", feature = "io-uring"))]
            Self::Uring(server) => server.waker(),
        }
    }

    fn run(&mut self, stop: Option<&AtomicBool>) -> io::Result<()> {
        match self {
            Self::Mio(server) => server.run(stop),
            #[cfg(all(target_os = "linux", feature = "io-uring"))]
            Self::Uring(server) => server.run(stop),
        }
    }

    fn poll_stats(&self) -> (u64, u64, u64, u64) {
        match self {
            Self::Mio(server) => server.poll_stats(),
            #[cfg(all(target_os = "linux", feature = "io-uring"))]
            Self::Uring(server) => server.poll_stats(),
        }
    }
}

/// Start the shared-mode server and block until a shutdown signal arrives.
pub fn run(cfg: &Config, backend: Backend, db: Arc<Db>) -> io::Result<()> {
    let nthreads = cfg.resolved_threads().max(1);

    // Block before spawning any thread: workers inherit the mask, so signals only reach
    // `sigwait`.
    block_quit_signals();

    // The database was opened by `main` (and recovered) before the listener was bound.
    let nsegs = db.segment_count();
    crate::metrics::configure(&db, cfg, evloop::backend_name(backend))?;
    let net = cfg.net_config();

    let mut threads = Vec::with_capacity(nthreads + 1);
    let mut wakers = Vec::with_capacity(nthreads + 1);
    let mut routes = Vec::with_capacity(nthreads);
    for i in 0..nthreads {
        // Build the data plane (ring or poller) on the calling thread: the main thread needs
        // the waker for shutdown, and the acceptor uses it to wake the target for new
        // connections.
        let (tx, rx) = crossbeam_channel::unbounded();
        let db = Arc::clone(&db);
        // The high 32 bits of CLIENT ID hold the thread index, the low 32 bits the
        // per-thread connection number.
        let id_base = (i as u64) << 32;
        let worker = match Worker::new(backend, db, net, id_base, rx) {
            Ok(worker) => worker,
            Err(err) => return abort(threads, &wakers, err),
        };
        let waker = worker.waker();
        wakers.push(waker);
        routes.push((tx, waker));
        let spawned = std::thread::Builder::new()
            .name(format!("chilux-shared-{i}"))
            .spawn(move || -> io::Result<()> {
                sys::tune_current_thread(i as u16);
                let mut server = worker;
                let result = server.run(Some(&SHUTDOWN));
                if std::env::var_os("CHILUX_KQ_STATS").is_some() {
                    let (calls, ns, empty, empty_ns) = server.poll_stats();
                    eprintln!(
                        "chilux-shared-{i}: polls={calls} avg={:.0}ns empty={empty} avg_empty={:.0}ns",
                        ns as f64 / calls.max(1) as f64,
                        empty_ns as f64 / empty.max(1) as f64
                    );
                }
                result
            });
        match spawned {
            Ok(thread) => threads.push(thread),
            Err(err) => return abort(threads, &wakers, err),
        }
    }

    // Acceptor: the only entity that accepts, handing connections to workers round-robin. It
    // uses the same backend as the data plane, so in io_uring mode both accept and shutdown
    // wakeups go through the ring.
    let spawned = match backend {
        Backend::Mio => {
            let listeners = bind_mio_listeners(cfg)?;
            let accept_poll = evloop::new()?;
            wakers.push(accept_poll.waker());
            std::thread::Builder::new()
                .name("chilux-accept".into())
                .spawn(move || accept_loop(listeners, routes, net, accept_poll))
        }
        #[cfg(all(target_os = "linux", feature = "io-uring"))]
        Backend::IoUring => {
            let uring_listeners = bind_uring_listeners(cfg)?;
            let waker = evloop::uring::Waker::new()?;
            wakers.push(Waker::Uring(waker));
            let mut acceptor = crate::uring_server::Acceptor::new(
                uring_listeners,
                routes,
                net,
                waker,
            )?;
            std::thread::Builder::new()
                .name("chilux-accept".into())
                .spawn(move || acceptor.run())
        }
        #[cfg(not(all(target_os = "linux", feature = "io-uring")))]
        Backend::IoUring => unreachable!("io_uring backend was resolved without the feature"),
    };
    match spawned {
        Ok(thread) => threads.push(thread),
        Err(err) => return abort(threads, &wakers, err),
    }

    eprintln!(
        "chilux {} listening on {} - {}, {} threads (shared data, {} segments), maxmemory={} ({})",
        env!("CARGO_PKG_VERSION"),
        listen_address(cfg),
        evloop::backend_name(backend),
        nthreads,
        nsegs,
        cfg.maxmemory,
        cfg.maxmemory_policy
    );
    if cfg.metrics_port != 0 {
        eprintln!(
            "chilux: metrics on http://{}:{}/metrics",
            cfg.metrics_bind, cfg.metrics_port
        );
    }

    // The main thread only waits for the shutdown signal and then wakes every worker.
    wait_for_quit();
    request_shutdown();
    for waker in &wakers {
        let _ = waker.wake();
    }

    let mut result = Ok(());
    for thread in threads {
        match thread.join() {
            Ok(Ok(())) => {}
            Ok(Err(err)) => {
                eprintln!("chilux: worker exited with an error: {err}");
                if result.is_ok() {
                    result = Err(err);
                }
            }
            Err(_) => {
                if result.is_ok() {
                    result = Err(io::Error::other("worker thread panicked"));
                }
            }
        }
    }
    result
}

/// A thread could not be started: tell the running threads to exit and reap them, leaving no
/// half-started server behind.
fn abort(
    mut threads: Vec<std::thread::JoinHandle<io::Result<()>>>,
    wakers: &[Waker],
    err: io::Error,
) -> io::Result<()> {
    SHUTDOWN.store(true, Ordering::Release);
    for waker in wakers {
        let _ = waker.wake();
    }
    for thread in threads.drain(..) {
        let _ = thread.join();
    }
    Err(err)
}

/// Acceptor main loop: the only accepting entity.
///
/// Each accepted connection is handed to the next worker round-robin and followed by an
/// `EVFILT_USER` wakeup, so connections spread evenly and one wakeup can deliver several
/// ready connections to a worker.
fn accept_loop(
    listeners: Vec<crate::stream::Listener>,
    routes: Vec<(Sender<NewConn>, Waker)>,
    net: NetConfig,
    mut poll: Box<dyn EventLoop>,
) -> io::Result<()> {
    const LISTEN: u32 = 0;
    const LISTEN_UNIX: u32 = 1;
    for (index, listener) in listeners.iter().enumerate() {
        let token = if index == 0 { LISTEN } else { LISTEN_UNIX };
        poll.set_interest(listener.as_raw_fd(), token, true, false);
    }

    let n = routes.len();
    let mut next = 0usize;
    // Per-thread connection numbers; CLIENT ID = (thread index << 32) | connection number,
    // which makes connection distribution visible from `CLIENT ID`.
    let mut ids = vec![1u64; n];

    loop {
        poll.poll(None)?;

        let mut quit = false;
        let mut readable = false;
        for event in poll.events() {
            if event.is_wake() {
                quit = SHUTDOWN.load(Ordering::Acquire);
            } else if event.is_readable()
                && (event.token() == LISTEN || event.token() == LISTEN_UNIX)
            {
                readable = true;
            }
        }
        if quit {
            return Ok(());
        }
        if !readable {
            continue;
        }

        for listener in &listeners {
            loop {
                match listener.accept() {
                    Ok((stream, peer)) => {
                        if net.tcp_nodelay {
                            let _ = stream.set_nodelay(true);
                        }
                        let local = stream.local();
                        let conn = NewConn {
                            stream,
                            id: ((next as u64) << 32) | ids[next],
                            peer,
                            local,
                        };
                        ids[next] = ids[next].wrapping_add(1);
                        let (tx, waker) = &routes[next];
                        if tx.send(conn).is_ok() {
                            let _ = waker.wake();
                        }
                        next = (next + 1) % n;
                    }
                    Err(err) if err.kind() == ErrorKind::WouldBlock => break,
                    Err(err) if err.kind() == ErrorKind::Interrupted => continue,
                    // A single failed connection such as ECONNABORTED must not take the
                    // acceptor down.
                    Err(_) => break,
                }
            }
        }
    }
}

/// The addresses the server listens on, for the startup message.
fn listen_address(cfg: &Config) -> String {
    let mut parts = Vec::new();
    if cfg.port != 0 {
        parts.push(format!("{}:{}", cfg.bind, cfg.port));
    }
    if !cfg.unixsocket.is_empty() {
        parts.push(cfg.unixsocket.clone());
    }
    parts.join(", ")
}

/// Bind the listening sockets for the readiness backend.
///
/// `--port 0` disables the TCP listener, which is what a Unix-only deployment
/// uses.
fn bind_mio_listeners(cfg: &Config) -> io::Result<Vec<crate::stream::Listener>> {
    let mut listeners = Vec::new();
    if cfg.port != 0 {
        let addr = format!("{}:{}", cfg.bind, cfg.port)
            .to_socket_addrs()?
            .next()
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "no address to bind"))?;
        let listener = TcpListener::bind(addr)
            .map_err(|err| io::Error::new(err.kind(), format!("cannot listen on {addr}: {err}")))?;
        listener.set_nonblocking(true)?;
        listeners.push(crate::stream::Listener::Tcp(mio::net::TcpListener::from_std(
            listener,
        )));
    }
    if !cfg.unixsocket.is_empty() {
        let unix = crate::stream::bind_unix(std::path::Path::new(&cfg.unixsocket), cfg.unixsocketperm)?;
        listeners.push(crate::stream::Listener::Unix(unix, cfg.unixsocket.clone()));
    }
    if listeners.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "no listener: --port 0 disables TCP, so --unixsocket is required",
        ));
    }
    Ok(listeners)
}

/// Bind the listening sockets for the io_uring acceptor.
#[cfg(all(target_os = "linux", feature = "io-uring"))]
fn bind_uring_listeners(
    cfg: &Config,
) -> io::Result<Vec<crate::uring_server::AcceptListener>> {
    let mut listeners = Vec::new();
    if cfg.port != 0 {
        let addr = format!("{}:{}", cfg.bind, cfg.port)
            .to_socket_addrs()?
            .next()
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "no address to bind"))?;
        let listener = TcpListener::bind(addr)
            .map_err(|err| io::Error::new(err.kind(), format!("cannot listen on {addr}: {err}")))?;
        listener.set_nonblocking(true)?;
        listeners.push(crate::uring_server::AcceptListener::Tcp(listener));
    }
    if !cfg.unixsocket.is_empty() {
        let unix =
            crate::stream::bind_unix_std(std::path::Path::new(&cfg.unixsocket), cfg.unixsocketperm)?;
        listeners.push(crate::uring_server::AcceptListener::Unix(unix, cfg.unixsocket.clone()));
    }
    if listeners.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "no listener: --port 0 disables TCP, so --unixsocket is required",
        ));
    }
    Ok(listeners)
}

/// Segment count of the shared store: eight per thread by default, overridden by
/// `CHILUX_SEGMENTS`.
///
/// The count determines how many cross-core lock words exist. With one segment per thread,
/// any two threads collide with probability 1/n and every collision moves that cache line to
/// another core; more segments keep almost every operation on its own lock word and a
/// smaller table.
pub(crate) fn segment_count(nthreads: usize) -> usize {
    std::env::var("CHILUX_SEGMENTS")
        .ok()
        .and_then(|v| v.parse::<usize>().ok())
        .unwrap_or(nthreads.saturating_mul(8))
        .max(1)
}

/// Block SIGINT / SIGTERM in every thread, including ones created later.
pub fn block_quit_signals() {
    // SAFETY: sigset_t is POD and `pthread_sigmask` only reads it.
    unsafe {
        let mut set: libc::sigset_t = std::mem::zeroed();
        libc::sigemptyset(&mut set);
        libc::sigaddset(&mut set, libc::SIGINT);
        libc::sigaddset(&mut set, libc::SIGTERM);
        libc::pthread_sigmask(libc::SIG_BLOCK, &set, std::ptr::null_mut());
    }
}

/// Block until SIGINT or SIGTERM arrives.
pub fn wait_for_quit() {
    // SAFETY: set lives for the duration of the call and is only read by `sigwait`.
    unsafe {
        let mut set: libc::sigset_t = std::mem::zeroed();
        libc::sigemptyset(&mut set);
        libc::sigaddset(&mut set, libc::SIGINT);
        libc::sigaddset(&mut set, libc::SIGTERM);
        let mut sig: libc::c_int = 0;
        while libc::sigwait(&set, &mut sig) != 0 {}
    }
}
