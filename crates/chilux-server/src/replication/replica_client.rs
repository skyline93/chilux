//! The replica client: it follows a master, stages a full synchronisation and
//! applies the stream.

use std::io::{self, Read, Write};
use std::net::{TcpStream, ToSocketAddrs};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use chilux_proto::{RespVersion, Writer, parse_command};

use super::types::*;
use crate::dispatch::{ConnCtx, Db, dispatch_internal};
use crate::persist::{crc32c, decode_section_payload};

struct Conn {
    stream: TcpStream,
    buf: Vec<u8>,
    pos: usize,
}

impl Conn {
    fn new(stream: TcpStream) -> Self {
        Self {
            stream,
            buf: Vec::with_capacity(64 * 1024),
            pos: 0,
        }
    }

    /// Read more bytes; returns `Ok(0)` on EOF and `Err(WouldBlock)` on timeout.
    fn fill(&mut self) -> io::Result<usize> {
        if self.pos > 0 && self.pos == self.buf.len() {
            self.buf.clear();
            self.pos = 0;
        }
        let mut chunk = [0u8; 32 * 1024];
        loop {
            match self.stream.read(&mut chunk) {
                Ok(n) => {
                    self.buf.extend_from_slice(&chunk[..n]);
                    return Ok(n);
                }
                Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
                Err(err) => return Err(err),
            }
        }
    }

    fn available(&self) -> &[u8] {
        &self.buf[self.pos..]
    }

    fn consume(&mut self, n: usize) {
        self.pos += n;
        if self.pos == self.buf.len() {
            self.buf.clear();
            self.pos = 0;
        }
    }

    fn read_line(&mut self) -> io::Result<Option<String>> {
        loop {
            if let Some(idx) = self.available().windows(2).position(|w| w == b"\r\n") {
                let line = String::from_utf8_lossy(&self.available()[..idx]).into_owned();
                self.consume(idx + 2);
                return Ok(Some(line));
            }
            if self.fill()? == 0 {
                return Ok(None);
            }
        }
    }

    fn read_exact_vec(&mut self, len: usize) -> io::Result<Vec<u8>> {
        while self.available().len() < len {
            if self.fill()? == 0 {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "replication stream ended",
                ));
            }
        }
        let out = self.available()[..len].to_vec();
        self.consume(len);
        Ok(out)
    }
}

/// The replica's own view of the link it is following.
struct ReplicaLink {
    /// Replication id of the master, empty before the first handshake.
    replid: String,
    /// Offset applied so far.
    offset: i64,
    /// Delay before the next connection attempt.
    backoff: Duration,
}

/// Tell the master which offset this replica has applied.
fn send_ack(conn: &mut Conn, offset: i64) -> io::Result<()> {
    let applied = offset.max(0).to_string();
    conn.stream.write_all(&encode_command_bytes(&[
        b"REPLCONF",
        b"ACK",
        applied.as_bytes(),
    ]))
}

pub(super) fn replica_loop(
    db: Arc<Db>,
    hub: Arc<Replication>,
    host: String,
    port: u16,
    stop: Arc<AtomicBool>,
) {
    let mut link = ReplicaLink {
        replid: String::new(),
        offset: -1,
        backoff: RECONNECT_MIN_DELAY,
    };
    let mut rng = seed_rng();
    while !stop.load(Ordering::Acquire) {
        hub.stats.reconnects.fetch_add(1, Ordering::Relaxed);
        match connect_and_sync(&db, &hub, &host, port, &mut link, &stop) {
            Ok(()) => {
                // The link was closed because the server is shutting down or the
                // replica was promoted.
                hub.mark_link_down();
                hub.set_link_state(LinkState::None);
                break;
            }
            Err(err) => {
                hub.mark_link_down();
                hub.set_link_state(LinkState::Error);
                hub.set_last_error(&err.to_string());
                if !stop.load(Ordering::Acquire) {
                    eprintln!("chilux: replica link to {host}:{port} failed: {err}");
                }
            }
        }
        if stop.load(Ordering::Acquire) {
            break;
        }
        // Wait before the next attempt, with jitter so that several replicas that
        // lost the same master do not reconnect in lockstep.
        std::thread::sleep(jittered(link.backoff, &mut rng));
        link.backoff = (link.backoff * 2).min(RECONNECT_MAX_DELAY);
    }
    hub.mark_link_down();
}

/// A per-thread seed for the jitter.
fn seed_rng() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0x9E37_79B9_7F4A_7C15, |d| d.as_nanos() as u64)
        ^ (std::process::id() as u64).wrapping_mul(0xBF58_476D_1CE4_E5B9)
}

/// Spread a delay by +/- 20 %.
fn jittered(delay: Duration, rng: &mut u64) -> Duration {
    *rng ^= *rng << 13;
    *rng ^= *rng >> 7;
    *rng ^= *rng << 17;
    let span = 40u32;
    let offset = (*rng % u64::from(span)) as i64 - 20;
    let percent = 100 + offset;
    delay.mul_f32(percent as f32 / 100.0)
}

fn connect_and_sync(
    db: &Arc<Db>,
    hub: &Arc<Replication>,
    host: &str,
    port: u16,
    link: &mut ReplicaLink,
    stop: &Arc<AtomicBool>,
) -> io::Result<()> {
    let addr = format!("{host}:{port}")
        .to_socket_addrs()?
        .next()
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "no address"))?;
    let stream = TcpStream::connect_timeout(&addr, Duration::from_secs(5))?;
    stream.set_nodelay(true)?;
    stream.set_read_timeout(Some(REPLICA_POLL))?;
    stream.set_write_timeout(Some(Duration::from_secs(5)))?;
    let mut conn = Conn::new(stream);
    hub.set_link_state(LinkState::ConnectingSync);

    // Authenticate before the handshake: a master with `requirepass` rejects every
    // command that is not preceded by a successful AUTH.
    if let Some(password) = hub
        .masterauth
        .read()
        .expect("masterauth lock poisoned")
        .clone()
    {
        conn.stream
            .write_all(&encode_command_bytes(&[b"AUTH", b"default", &password]))?;
        let line = conn
            .read_line()?
            .ok_or_else(|| io::Error::new(io::ErrorKind::UnexpectedEof, "master closed"))?;
        if !line.starts_with("+OK") {
            // The reply never contains the password.
            return Err(io::Error::other(format!(
                "master rejected the replica credentials: {line}"
            )));
        }
    }

    // Tell the master which port this replica listens on, so it can be reported in
    // `INFO replication`.
    let listening_port = db.port().to_string();
    conn.stream.write_all(&encode_command_bytes(&[
        b"REPLCONF",
        b"listening-port",
        listening_port.as_bytes(),
    ]))?;
    let _ = conn.read_line()?;

    let request = if link.replid.is_empty() {
        "PSYNC ? -1\r\n".to_owned()
    } else {
        format!("PSYNC {} {}\r\n", link.replid, link.offset.max(0))
    };
    conn.stream.write_all(request.as_bytes())?;

    let line = conn
        .read_line()?
        .ok_or_else(|| io::Error::new(io::ErrorKind::UnexpectedEof, "master closed"))?;
    if let Some(rest) = line.strip_prefix("+FULLRESYNC ") {
        let mut parts = rest.split_whitespace();
        let id = parts.next().unwrap_or_default().to_owned();
        let start: i64 = parts.next().and_then(|s| s.parse().ok()).unwrap_or(0);
        hub.set_link_state(LinkState::FullSync);
        // The sections are staged first: the live data set is only replaced once the
        // whole snapshot has been received and validated.
        let mut staged: Vec<(Vec<u8>, Vec<u8>, u64)> = Vec::new();
        loop {
            let frame = conn.read_exact_vec(8)?;
            let len = u32::from_le_bytes(frame[..4].try_into().expect("4 bytes")) as usize;
            let want = u32::from_le_bytes(frame[4..].try_into().expect("4 bytes"));
            if len == 0 {
                break;
            }
            if len > crate::persist::MAX_SECTION_LEN {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "full-sync section is too large",
                ));
            }
            let payload = conn.read_exact_vec(len)?;
            if crc32c(&payload) != want {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "full-sync section CRC mismatch",
                ));
            }
            let Some(section) = decode_section_payload(&payload) else {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "malformed full-sync section",
                ));
            };
            staged.extend(section.records);
        }
        // Everything arrived and every checksum matched: swap the data set in.
        db.install_records(staged);
        link.replid = id.clone();
        link.offset = start;
        hub.set_master_replid(&id);
        hub.slave_offset
            .store(start.max(0) as u64, Ordering::Relaxed);
        hub.link_up.store(true, Ordering::Relaxed);
        hub.note_io();
        // The synchronisation this replica performed is counted here, so the
        // replica side of `INFO replication` reports its own history.
        hub.stats.sync_full.fetch_add(1, Ordering::Relaxed);
    } else if line.starts_with("+CONTINUE") {
        hub.link_up.store(true, Ordering::Relaxed);
        // The master did not repeat its replication id, but the replica still
        // knows which lineage it belongs to.
        hub.set_master_replid(&link.replid);
        hub.stats.sync_partial_ok.fetch_add(1, Ordering::Relaxed);
    } else {
        return Err(io::Error::other(format!("unexpected PSYNC reply: {line}")));
    }

    // The stream is polled in short intervals so that a promotion can stop the
    // thread quickly.
    conn.stream.set_read_timeout(Some(STREAM_POLL))?;
    hub.set_link_state(LinkState::Online);
    // The link works, so a later failure starts from the shortest delay again.
    link.backoff = RECONNECT_MIN_DELAY;
    hub.link_down_since_ms.store(0, Ordering::Release);
    let timeout = Duration::from_secs(hub.limits().timeout_secs);

    let mut ctx = ConnCtx::new(0, format!("{host}:{port}"), String::new());
    let mut last_ack = std::time::Instant::now();
    loop {
        if stop.load(Ordering::Acquire) {
            return Ok(());
        }
        // An idle link still acknowledges, so the master's lag figure stays fresh.
        if last_ack.elapsed() >= ACK_INTERVAL {
            send_ack(&mut conn, link.offset)?;
            last_ack = std::time::Instant::now();
        }
        // A master that stopped sending data has gone away.
        if !timeout.is_zero() && hub.last_io_seconds_ago() > timeout.as_secs() {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "the master stopped sending data",
            ));
        }
        // Apply every complete command already buffered.
        loop {
            if conn.available().is_empty() {
                break;
            }
            if stop.load(Ordering::Acquire) {
                return Ok(());
            }
            let parsed = {
                let available = conn.available();
                match parse_command(available, 0) {
                    Ok(Some((cmd, used))) => {
                        // `REPLCONF GETACK *` travels in the stream like any other
                        // command and asks for an immediate acknowledgement.
                        let getack = cmd.len() >= 3
                            && cmd.name().eq_ignore_ascii_case(b"replconf")
                            && cmd
                                .get(1)
                                .is_some_and(|arg| arg.eq_ignore_ascii_case(b"getack"));
                        let mut reply = Vec::new();
                        let mut w = Writer::new(&mut reply, RespVersion::V2);
                        let hash = if cmd.len() >= 2 {
                            db.hash(cmd.get(1).expect("len >= 2"))
                        } else {
                            0
                        };
                        // The master's stream is applied through the internal path: it
                        // bypasses the authentication and the read-only gate, but keeps
                        // the ordinary command semantics.
                        dispatch_internal(db, &cmd, &mut w, &mut ctx, hash);
                        if reply.first() == Some(&b'-') {
                            // The command could not be applied, so the data set and the
                            // stream offset no longer agree.
                            Err(io::Error::other(format!(
                                "replicated command failed: {}",
                                String::from_utf8_lossy(&reply[1..]).trim_end()
                            )))
                        } else {
                            Ok(Some((used, getack)))
                        }
                    }
                    Ok(None) => Ok(None),
                    Err(err) => Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!("replication stream parse error: {err}"),
                    )),
                }
            };
            match parsed {
                Ok(Some((used, getack))) => {
                    conn.consume(used);
                    link.offset += used as i64;
                    hub.slave_offset
                        .store(link.offset.max(0) as u64, Ordering::Relaxed);
                    hub.note_io();
                    if getack {
                        send_ack(&mut conn, link.offset)?;
                        last_ack = std::time::Instant::now();
                    }
                }
                Ok(None) => break,
                Err(err) => {
                    // A command that could not be applied means the data set and the
                    // stream offset no longer agree. The link is dropped so the next
                    // attempt starts a full synchronisation instead of skipping bytes.
                    hub.stats.apply_errors.fetch_add(1, Ordering::Relaxed);
                    link.replid = String::new();
                    link.offset = -1;
                    return Err(err);
                }
            }
        }
        match conn.fill() {
            Ok(0) => {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "master closed the connection",
                ));
            }
            Ok(_) => {}
            Err(err)
                if err.kind() == io::ErrorKind::WouldBlock
                    || err.kind() == io::ErrorKind::TimedOut =>
            {
                if stop.load(Ordering::Acquire) {
                    return Ok(());
                }
            }
            Err(err) => return Err(err),
        }
    }
}
