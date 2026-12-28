//! `--healthcheck`: a liveness probe for shell-less container images.
//!
//! The image is `scratch`, so Docker cannot run `redis-cli` or a shell. This
//! mode opens the configured port, sends a RESP `PING` and treats any well-formed
//! RESP reply (including `-NOAUTH ...`) as healthy: it proves the event loop is
//! accepting and answering, unlike running `chilux --version`.

use std::io::{Read, Write};
use std::net::{TcpStream, ToSocketAddrs};
use std::time::Duration;

/// Probe `bind:port`; returns whether a RESP reply arrived.
///
/// Every address the name resolves to is tried with a short budget, so a
/// `localhost` that resolves to `::1` first does not report a container
/// unhealthy when the server listens on IPv4 only.
pub fn run(bind: &str, port: u16) -> bool {
    run_with_unix(bind, port, None)
}

/// Probe `bind:port`, or the Unix socket when one is configured.
///
/// A deployment that listens on a Unix socket only (`--port 0`) is probed
/// through that socket.
pub fn run_with_unix(bind: &str, port: u16, unix: Option<&str>) -> bool {
    if let Some(path) = unix {
        return probe_unix(std::path::Path::new(path));
    }
    run_tcp(bind, port)
}

/// Probe the Unix socket.
fn probe_unix(path: &std::path::Path) -> bool {
    let Ok(mut stream) = std::os::unix::net::UnixStream::connect(path) else {
        return false;
    };
    let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
    let _ = stream.set_write_timeout(Some(Duration::from_secs(2)));
    if stream.write_all(b"*1\r\n$4\r\nPING\r\n").is_err() {
        return false;
    }
    let mut reply = [0u8; 64];
    match stream.read(&mut reply) {
        Ok(n) if n > 0 => matches!(reply[0], b'+' | b'-' | b'$' | b'*' | b':' | b'_' | b'%'),
        _ => false,
    }
}

/// Probe the TCP listener.
fn run_tcp(bind: &str, port: u16) -> bool {
    let host = match bind {
        "0.0.0.0" | "*" => "127.0.0.1",
        "::" | "[::]" => "::1",
        other => other,
    };
    let host = if host.contains(':') && !host.starts_with('[') {
        format!("[{host}]")
    } else {
        host.to_owned()
    };
    let Ok(addrs) = format!("{host}:{port}").to_socket_addrs() else {
        return false;
    };
    let deadline = std::time::Instant::now() + Duration::from_secs(2);
    for addr in addrs {
        let remaining = deadline.saturating_duration_since(std::time::Instant::now());
        if remaining.is_zero() {
            break;
        }
        if probe(addr, remaining.min(Duration::from_secs(1))) {
            return true;
        }
    }
    false
}

fn probe(addr: std::net::SocketAddr, timeout: Duration) -> bool {
    let Ok(mut stream) = TcpStream::connect_timeout(&addr, timeout) else {
        return false;
    };
    let _ = stream.set_read_timeout(Some(timeout));
    let _ = stream.set_write_timeout(Some(timeout));
    if stream.write_all(b"*1\r\n$4\r\nPING\r\n").is_err() {
        return false;
    }
    let mut reply = [0u8; 64];
    match stream.read(&mut reply) {
        Ok(n) if n > 0 => matches!(reply[0], b'+' | b'-' | b'$' | b'*' | b':' | b'_' | b'%'),
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn probe_accepts_a_resp_reply() {
        let listener = std::net::TcpListener::bind(("127.0.0.1", 0)).expect("bind");
        let port = listener.local_addr().expect("addr").port();
        let server = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().expect("accept");
            let mut request = [0u8; 64];
            let _ = stream.read(&mut request);
            let _ = stream.write_all(b"+PONG\r\n");
        });
        assert!(run("127.0.0.1", port));
        server.join().expect("server");
    }

    #[test]
    fn probe_fails_when_nothing_listens() {
        // Bind then drop to obtain a port that is almost certainly closed.
        let listener = std::net::TcpListener::bind(("127.0.0.1", 0)).expect("bind");
        let port = listener.local_addr().expect("addr").port();
        drop(listener);
        assert!(!run("127.0.0.1", port));
    }
}
