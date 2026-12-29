//! The `chilux` server binary.
//!
//! By default the server starts a shared data plane sized to the P-core count: one listening
//! socket, an acceptor thread that hands connections to the worker threads round-robin, an
//! event loop per worker, commands executed on the accepting thread, and a single copy of the
//! data behind per-segment locks. `--threads 1` selects the single-threaded lock-free event
//! loop instead. `--help`, `--version` and argument validation are the stable contract used
//! by benchmark and deployment scripts.

use std::process::ExitCode;

use chilux_net::Backend;
use chilux_server::config::Config;
#[cfg(all(target_os = "linux", feature = "io-uring"))]
use chilux_server::uring_server;
use chilux_server::{config, dispatch, evloop, metrics, persist, replication, server, shared};

#[cfg(all(feature = "mimalloc-alloc", feature = "jemalloc-alloc"))]
compile_error!("choose at most one global allocator: mimalloc-alloc / jemalloc-alloc");

#[cfg(feature = "mimalloc-alloc")]
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

#[cfg(feature = "jemalloc-alloc")]
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

fn main() -> ExitCode {
    let cfg = match Config::parse(std::env::args().skip(1)) {
        Ok(cfg) => cfg,
        Err(err) => {
            eprintln!("chilux: {err}");
            eprintln!("try `chilux --help`");
            return ExitCode::from(2);
        }
    };

    if cfg.show_help {
        print!("{}", config::help_text());
        return ExitCode::SUCCESS;
    }

    if cfg.show_version {
        println!(
            "chilux {} ({}/{})",
            env!("CARGO_PKG_VERSION"),
            std::env::consts::OS,
            std::env::consts::ARCH
        );
        return ExitCode::SUCCESS;
    }

    if let Err(err) = cfg.net_config().validate() {
        eprintln!("chilux: invalid network configuration: {err}");
        return ExitCode::from(2);
    }

    if cfg.healthcheck {
        let port = std::env::var("CHILUX_HEALTHCHECK_PORT")
            .ok()
            .and_then(|value| value.parse().ok())
            .unwrap_or(cfg.port);
        let bind = std::env::var("CHILUX_HEALTHCHECK_BIND").unwrap_or_else(|_| cfg.bind.clone());
        // A server that listens on a Unix socket only is probed through that socket.
        let unix = std::env::var("CHILUX_HEALTHCHECK_UNIX").ok().or_else(|| {
            if port == 0 && !cfg.unixsocket.is_empty() {
                Some(cfg.unixsocket.clone())
            } else {
                None
            }
        });
        return if chilux_server::health::run_with_unix(&bind, port, unix.as_deref()) {
            ExitCode::SUCCESS
        } else {
            ExitCode::FAILURE
        };
    }

    // The backend is resolved at runtime. When io_uring is requested but the kernel, seccomp
    // filter or build features do not support it, the reason is reported and the readiness
    // backend is used so the server still starts.
    let (backend, fallback) = evloop::resolve(cfg.backend);
    if let Some(reason) = &fallback {
        eprintln!(
            "chilux: io_uring unavailable ({reason}); falling back to {}",
            evloop::readiness_name()
        );
    }

    // `--threads 1` is the single-event-loop mode without cross-core messages; anything else
    // uses the shared data plane. The database is opened (and recovered) before a socket is
    // bound, so a corrupt snapshot/journal is reported without accepting clients.
    let nthreads = cfg.resolved_threads().max(1);
    let db = match persist::open_database(&cfg, nthreads) {
        Ok(db) => db,
        Err(err) => {
            eprintln!("chilux: cannot open the database: {err}");
            return ExitCode::FAILURE;
        }
    };
    // Runtime limits and authentication are shared by both data-plane modes.
    db.set_maxclients(cfg.maxclients);
    db.set_timeout_secs(cfg.timeout_secs);
    db.set_client_output_buffer_limit(cfg.effective_client_output_buffer_limit());
    db.set_debug_command(cfg.enable_debug_command);
    db.set_bind(&cfg.bind);
    db.set_proto_max_bulk_len(cfg.proto_max_bulk_len);
    let requirepass = match cfg.resolved_requirepass() {
        Ok(password) => password,
        Err(err) => {
            eprintln!("chilux: {err}");
            return ExitCode::from(2);
        }
    };
    db.set_requirepass(&requirepass);
    db.set_startup_config(cfg.clone());
    db.set_replica_read_only(cfg.replica_read_only);
    db.set_min_replicas_to_write(cfg.min_replicas_to_write);
    db.set_min_replicas_max_lag(cfg.min_replicas_max_lag);
    warn_on_public_bind(&cfg.bind);

    let masterauth = match cfg.resolved_masterauth() {
        Ok(password) => password,
        Err(err) => {
            eprintln!("chilux: {err}");
            return ExitCode::from(2);
        }
    };
    if let Some(replication) = db.replication() {
        replication.set_masterauth(masterauth);
        replication.set_limits(replication::ReplicationLimits {
            backlog_size: cfg.repl_backlog_size,
            pending_limit: cfg.effective_repl_pending_limit(),
            max_replicas: cfg.max_replicas,
            max_fullsync: cfg.repl_max_fullsync,
            timeout_secs: cfg.repl_timeout_secs,
        });
    }

    if let Some((host, port)) = &cfg.replicaof {
        match db.replication().map(|repl| repl.replicaof(host, *port)) {
            Some(Ok(())) => eprintln!("chilux: following {host}:{port}"),
            Some(Err(err)) => {
                eprintln!("chilux: cannot follow {host}:{port}: {err}");
                return ExitCode::FAILURE;
            }
            None => {}
        }
    }

    let outcome = if nthreads <= 1 {
        run_single(&cfg, backend, db)
    } else {
        match shared::run(&cfg, backend, db) {
            Ok(()) => ExitCode::SUCCESS,
            Err(err) => {
                eprintln!("chilux: {err}");
                ExitCode::FAILURE
            }
        }
    };
    // The socket file would make the next start believe another server is still
    // running, so it is removed on a clean shutdown.
    if !cfg.unixsocket.is_empty() {
        chilux_server::stream::unlink_unix(std::path::Path::new(&cfg.unixsocket));
    }
    outcome
}

/// A non-loopback bind exposes the data plane to the network; make the choice
/// visible at startup even when the deployment file already documents it.
fn warn_on_public_bind(bind: &str) {
    let loopback =
        bind == "localhost" || bind.starts_with("127.") || bind == "::1" || bind == "[::1]";
    if !loopback {
        eprintln!(
            "chilux: warning: binding to {bind} accepts connections from other hosts; use a firewall or --bind 127.0.0.1 when that is not intended"
        );
    }
}

/// Single-threaded server. Both backends expose the same interface, differing only in their
/// completion versus readiness model.
enum Single {
    Mio(Box<server::Server>),
    #[cfg(all(target_os = "linux", feature = "io-uring"))]
    Uring(Box<uring_server::Server>),
}

impl Single {
    fn bind(
        cfg: &Config,
        backend: Backend,
        db: std::sync::Arc<dispatch::Db>,
    ) -> std::io::Result<Self> {
        match backend {
            Backend::Mio => Ok(Self::Mio(Box::new(server::Server::bind(cfg, db)?))),
            #[cfg(all(target_os = "linux", feature = "io-uring"))]
            Backend::IoUring => Ok(Self::Uring(Box::new(uring_server::Server::bind(cfg, db)?))),
            #[cfg(not(all(target_os = "linux", feature = "io-uring")))]
            Backend::IoUring => Err(std::io::Error::new(
                std::io::ErrorKind::Unsupported,
                "built without the `io-uring` feature",
            )),
        }
    }

    fn db(&self) -> &std::sync::Arc<dispatch::Db> {
        match self {
            Self::Mio(server) => server.db(),
            #[cfg(all(target_os = "linux", feature = "io-uring"))]
            Self::Uring(server) => server.db(),
        }
    }

    fn waker(&self) -> evloop::Waker {
        match self {
            Self::Mio(server) => server.waker(),
            #[cfg(all(target_os = "linux", feature = "io-uring"))]
            Self::Uring(server) => server.waker(),
        }
    }

    fn run(&mut self, stop: Option<&std::sync::atomic::AtomicBool>) -> std::io::Result<()> {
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

fn run_single(cfg: &Config, backend: Backend, db: std::sync::Arc<dispatch::Db>) -> ExitCode {
    let mut server = match Single::bind(cfg, backend, db) {
        Ok(s) => s,
        Err(err) => {
            eprintln!("chilux: cannot listen on {}:{}: {err}", cfg.bind, cfg.port);
            return ExitCode::FAILURE;
        }
    };

    if let Err(err) = metrics::configure(server.db(), cfg, evloop::backend_name(backend)) {
        eprintln!(
            "chilux: cannot start the metrics endpoint on {}:{}: {err}",
            cfg.metrics_bind, cfg.metrics_port
        );
        return ExitCode::FAILURE;
    }

    eprintln!(
        "chilux {} listening on {}:{} - {}, single thread, maxmemory={} ({})",
        env!("CARGO_PKG_VERSION"),
        cfg.bind,
        cfg.port,
        evloop::backend_name(backend),
        cfg.maxmemory,
        cfg.maxmemory_policy
    );
    if cfg.metrics_port != 0 {
        eprintln!(
            "chilux: metrics on http://{}:{}/metrics",
            cfg.metrics_bind, cfg.metrics_port
        );
    }

    // Signals are consumed by a dedicated `sigwait` thread that then wakes the event loop,
    // the same shutdown path as the shared mode.
    shared::block_quit_signals();
    let waker = server.waker();
    std::thread::spawn(move || {
        shared::wait_for_quit();
        shared::request_shutdown();
        let _ = waker.wake();
    });

    let result = server.run(Some(shared::shutdown_flag()));
    if std::env::var_os("CHILUX_KQ_STATS").is_some() {
        let (calls, ns, empty, empty_ns) = server.poll_stats();
        eprintln!(
            "chilux-main: polls={calls} avg={:.0}ns empty={empty} avg_empty={:.0}ns",
            ns as f64 / calls.max(1) as f64,
            empty_ns as f64 / empty.max(1) as f64
        );
    }
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("chilux: event loop stopped: {err}");
            ExitCode::FAILURE
        }
    }
}
