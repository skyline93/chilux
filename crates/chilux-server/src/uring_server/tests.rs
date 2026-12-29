//! End-to-end tests: a real ring, a real bound port, and ordinary TCP clients.
//! Skipped when probing fails.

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
            let addr = match server.listeners.iter().find_map(|listener| match listener {
                AcceptListener::Tcp(tcp) => tcp.local_addr().ok(),
                AcceptListener::Unix(..) => None,
            }) {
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
