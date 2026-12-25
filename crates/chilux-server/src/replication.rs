//! Replication: full synchronisation, an incremental command stream and a `PSYNC`
//! subset.
//!
//! The master keeps a bounded backlog of the encoded command stream. A replica connects
//! to the ordinary port and sends `PSYNC`; the master replies with `+FULLRESYNC` plus a
//! chunked snapshot, or with `+CONTINUE` plus the requested backlog range. After the
//! handshake the connection is output-only: the event-loop worker drains a per-replica
//! mailbox into the socket.
//!
//! The full-sync payload is a sequence of frames
//! `[u32 length][u32 crc32c][section]`, terminated by a zero-length frame; each section is
//! the same shard section the snapshot file uses. A replica applies the sections and then
//! the command stream (`SET ... PXAT`, `DEL`, `PEXPIREAT`, `PERSIST`, `FLUSHALL`).

use std::collections::VecDeque;
use std::io::{self, Read, Write};
use std::net::{TcpStream, ToSocketAddrs};
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, OnceLock, Weak};
use std::time::Duration;

use chilux_proto::{RespVersion, Writer, parse_command};

use crate::dispatch::{ConnCtx, Db, dispatch};
use crate::evloop::Waker;
use crate::persist::{
    LogEntry, Record, SnapshotSection, crc32c, decode_section_payload, encode_section_payload,
};

/// Backlog capacity in bytes.
const BACKLOG_SIZE: usize = 1024 * 1024;
/// Per-replica mailbox cap. A replica that cannot drain this much is disconnected rather
/// than exhausting server memory.
const REPLICA_QUEUE_LIMIT: usize = 64 * 1024 * 1024;
/// Amount moved from a mailbox into the connection write buffer per loop turn.
pub const DRAIN_CHUNK: usize = 256 * 1024;
/// How long the replica client blocks on a read before checking the stop flag.
const REPLICA_POLL: Duration = Duration::from_secs(5);
/// Reconnect delay after a failed link.
const RECONNECT_DELAY: Duration = Duration::from_secs(1);

/// `PSYNC` request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PsyncRequest {
    /// Replication id sent by the replica (`?` on a first connection).
    pub replid: String,
    /// Byte offset sent by the replica (`-1` on a first connection).
    pub offset: i64,
}

/// Outgoing mailbox for one replica connection.
pub struct ReplicaSink {
    queue: Mutex<VecDeque<Vec<u8>>>,
    space: Condvar,
    queued: AtomicU64,
    closed: AtomicBool,
    waker: Waker,
}

impl ReplicaSink {
    /// Create a mailbox that wakes `waker` when bytes are queued.
    pub fn new(waker: Waker) -> Arc<Self> {
        Arc::new(Self {
            queue: Mutex::new(VecDeque::new()),
            space: Condvar::new(),
            queued: AtomicU64::new(0),
            closed: AtomicBool::new(false),
            waker,
        })
    }

    /// Queue bytes and wake the owning worker. Returns `false` when the replica has been
    /// closed or has fallen too far behind.
    pub fn push(&self, bytes: Vec<u8>) -> bool {
        if self.closed.load(Ordering::Acquire) {
            return false;
        }
        let len = bytes.len() as u64;
        if self.queued.fetch_add(len, Ordering::AcqRel) + len > REPLICA_QUEUE_LIMIT as u64 {
            self.close();
            return false;
        }
        self.queue
            .lock()
            .expect("replica queue poisoned")
            .push_back(bytes);
        let _ = self.waker.wake();
        true
    }

    /// Queue bytes for a full synchronisation, waiting while the mailbox is full.
    ///
    /// The snapshot producer can outrun the network; blocking keeps the mailbox bounded
    /// without disconnecting a replica that is merely receiving a large data set.
    pub fn push_blocking(&self, bytes: Vec<u8>) -> bool {
        let len = bytes.len() as u64;
        let mut queue = self.queue.lock().expect("replica queue poisoned");
        while self.queued.load(Ordering::Acquire) + len > REPLICA_QUEUE_LIMIT as u64
            && !self.closed.load(Ordering::Acquire)
        {
            queue = self.space.wait(queue).expect("replica condvar poisoned");
        }
        if self.closed.load(Ordering::Acquire) {
            return false;
        }
        self.queued.fetch_add(len, Ordering::AcqRel);
        queue.push_back(bytes);
        drop(queue);
        let _ = self.waker.wake();
        true
    }

    /// Move up to `max` bytes into `out`.
    pub fn drain_into(&self, out: &mut Vec<u8>, max: usize) -> usize {
        let mut queue = self.queue.lock().expect("replica queue poisoned");
        let mut moved = 0usize;
        while moved < max {
            let Some(front) = queue.front() else {
                break;
            };
            let take = front.len().min(max - moved);
            out.extend_from_slice(&front[..take]);
            moved += take;
            if take == front.len() {
                queue.pop_front();
            } else {
                queue[0] = front[take..].to_vec();
            }
        }
        self.queued.fetch_sub(moved as u64, Ordering::AcqRel);
        drop(queue);
        if moved > 0 {
            self.space.notify_all();
        }
        moved
    }

    /// Whether the mailbox has no pending bytes.
    pub fn is_empty(&self) -> bool {
        self.queued.load(Ordering::Acquire) == 0
    }

    /// Mark the replica closed; further pushes fail.
    pub fn close(&self) {
        self.closed.store(true, Ordering::Release);
        self.queue.lock().expect("replica queue poisoned").clear();
        self.queued.store(0, Ordering::Release);
        self.space.notify_all();
    }

    /// Whether the mailbox is closed.
    pub fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }
}

struct Backlog {
    start: u64,
    buf: VecDeque<u8>,
}

struct Replica {
    id: u64,
    sink: Arc<ReplicaSink>,
    synced: bool,
    watermarks: Vec<u64>,
    pending: Vec<(u32, u64, Vec<u8>)>,
}

struct MasterState {
    host: String,
    port: u16,
    stop: Arc<AtomicBool>,
}

/// Replication hub shared by the data plane and the journal pump.
pub struct Replication {
    replid: String,
    role: AtomicU8,
    offset: AtomicU64,
    backlog: Mutex<Backlog>,
    replicas: Mutex<Vec<Replica>>,
    next_replica_id: AtomicU64,
    master: Mutex<Option<MasterState>>,
    link_up: AtomicBool,
    slave_offset: AtomicU64,
    db: OnceLock<Weak<Db>>,
    self_ref: OnceLock<Weak<Replication>>,
}

impl Replication {
    /// Create a master with the given replication id.
    pub fn new(replid: String) -> Self {
        Self {
            replid,
            role: AtomicU8::new(0),
            offset: AtomicU64::new(0),
            backlog: Mutex::new(Backlog {
                start: 0,
                buf: VecDeque::new(),
            }),
            replicas: Mutex::new(Vec::new()),
            next_replica_id: AtomicU64::new(1),
            master: Mutex::new(None),
            link_up: AtomicBool::new(false),
            slave_offset: AtomicU64::new(0),
            db: OnceLock::new(),
            self_ref: OnceLock::new(),
        }
    }

    /// Store the database reference used by full syncs and the replica client.
    pub fn bind(&self, db: &Arc<Db>) {
        let _ = self.db.set(Arc::downgrade(db));
    }

    fn db(&self) -> Option<Arc<Db>> {
        self.db.get().and_then(Weak::upgrade)
    }

    /// Replication id.
    pub fn replid(&self) -> &str {
        &self.replid
    }

    /// `true` while this server follows a master.
    pub fn is_replica(&self) -> bool {
        self.role.load(Ordering::Relaxed) == 1
    }

    /// Master address when this server is a replica.
    pub fn master(&self) -> Option<(String, u16)> {
        self.master
            .lock()
            .expect("master state poisoned")
            .as_ref()
            .map(|m| (m.host.clone(), m.port))
    }

    /// Whether the link to the master is up.
    pub fn link_up(&self) -> bool {
        self.link_up.load(Ordering::Relaxed)
    }

    /// Offset applied from the master.
    pub fn slave_offset(&self) -> u64 {
        self.slave_offset.load(Ordering::Relaxed)
    }

    /// Master stream offset.
    pub fn offset(&self) -> u64 {
        self.offset.load(Ordering::Relaxed)
    }

    /// Number of connected replicas.
    pub fn connected_replicas(&self) -> usize {
        self.replicas.lock().expect("replicas poisoned").len()
    }

    /// Backlog length in bytes.
    pub fn backlog_len(&self) -> usize {
        self.backlog.lock().expect("backlog poisoned").buf.len()
    }

    /// First byte still in the backlog.
    pub fn backlog_start(&self) -> u64 {
        self.backlog.lock().expect("backlog poisoned").start
    }

    /// Publish one ordered effect to the backlog and to every replica.
    pub fn publish(&self, entry: &LogEntry) {
        let bytes = encode_command(&entry.record);
        let mut backlog = self.backlog.lock().expect("backlog poisoned");
        let mut replicas = self.replicas.lock().expect("replicas poisoned");

        let len = bytes.len();
        backlog.buf.extend(bytes.iter().copied());
        while backlog.buf.len() > BACKLOG_SIZE {
            backlog.buf.pop_front();
            backlog.start += 1;
        }
        self.offset.fetch_add(len as u64, Ordering::Relaxed);

        replicas.retain_mut(|replica| {
            if replica.sink.is_closed() {
                return false;
            }
            if replica.synced {
                replica.sink.push(bytes.clone());
                true
            } else {
                if matches!(entry.record, Record::Flush) {
                    // A flush in the middle of a snapshot would make the replica's
                    // watermark filtering ambiguous; force a fresh full sync.
                    replica.sink.close();
                    return false;
                }
                replica.pending.push((entry.seg, entry.seq, bytes.clone()));
                true
            }
        });
    }

    /// Handle a `PSYNC` request by registering `sink` and starting the handshake.
    pub fn serve_psync(&self, req: PsyncRequest, sink: Arc<ReplicaSink>) -> io::Result<()> {
        let Some(db) = self.db() else {
            return Err(io::Error::new(
                io::ErrorKind::NotConnected,
                "replication is not bound to a database",
            ));
        };
        // A replication stream only exists if mutations are journaled; enabling logging
        // blocks every write while it switches over, so the snapshot below and the stream
        // join up without a gap.
        db.enable_logging();
        let id = self.next_replica_id.fetch_add(1, Ordering::Relaxed);

        // Partial resynchronisation: the requested offset is still in the backlog.
        // Lock order is backlog then replicas, matching `publish`; holding the backlog
        // also freezes `offset`, so the byte range cannot move while it is copied.
        let backlog_guard = self.backlog.lock().expect("backlog poisoned");
        let end = self.offset.load(Ordering::Relaxed);
        let offset = req.offset.max(0) as u64;
        if req.replid == self.replid && offset >= backlog_guard.start && offset <= end {
            let mut replicas = self.replicas.lock().expect("replicas poisoned");
            let mut out = Vec::new();
            out.extend_from_slice(b"+CONTINUE\r\n");
            let skip = (offset - backlog_guard.start) as usize;
            out.extend(backlog_guard.buf.iter().skip(skip).copied());
            replicas.push(Replica {
                id,
                sink: Arc::clone(&sink),
                synced: true,
                watermarks: vec![0; db.segment_count()],
                pending: Vec::new(),
            });
            drop(replicas);
            drop(backlog_guard);
            if !sink.push(out) {
                return Err(io::Error::new(io::ErrorKind::BrokenPipe, "replica closed"));
            }
            return Ok(());
        }
        drop(backlog_guard);

        let start_offset = self.offset.load(Ordering::Relaxed);
        {
            let mut replicas = self.replicas.lock().expect("replicas poisoned");
            replicas.push(Replica {
                id,
                sink: Arc::clone(&sink),
                synced: false,
                watermarks: vec![0; db.segment_count()],
                pending: Vec::new(),
            });
        }

        let header = format!("+FULLRESYNC {} {}\r\n", self.replid, start_offset);
        if !sink.push(header.into_bytes()) {
            self.drop_replica(id);
            return Err(io::Error::new(io::ErrorKind::BrokenPipe, "replica closed"));
        }

        let db_ref = self.db().expect("checked above");
        let hub = self.weak_self();
        std::thread::Builder::new()
            .name("chilux-fullsync".into())
            .spawn(move || full_sync_worker(db_ref, hub, id, sink))
            .map(|_| ())
            .map_err(io::Error::other)
    }

    fn weak_self(&self) -> Arc<Replication> {
        // `Replication` is always created inside an `Arc` by `persist::start`; this
        // upgrade is supplied by the persistence layer through `bind_self`.
        self.self_ref
            .get()
            .and_then(Weak::upgrade)
            .expect("replication self reference is not bound")
    }

    /// Set the self reference (called by the persistence layer).
    pub fn bind_self(&self, self_ref: &Arc<Replication>) {
        let _ = self.self_ref.set(Arc::downgrade(self_ref));
    }

    fn drop_replica(&self, id: u64) {
        self.replicas
            .lock()
            .expect("replicas poisoned")
            .retain(|r| r.id != id);
    }

    /// Make this server a replica of `host:port`.
    pub fn replicaof(self: &Arc<Self>, host: &str, port: u16) -> io::Result<()> {
        let Some(db) = self.db() else {
            return Err(io::Error::new(
                io::ErrorKind::NotConnected,
                "replication is not bound to a database",
            ));
        };
        let stop = Arc::new(AtomicBool::new(false));
        {
            let mut master = self.master.lock().expect("master state poisoned");
            if let Some(old) = master.take() {
                old.stop.store(true, Ordering::Release);
            }
            *master = Some(MasterState {
                host: host.to_owned(),
                port,
                stop: Arc::clone(&stop),
            });
        }
        self.role.store(1, Ordering::Relaxed);
        self.link_up.store(false, Ordering::Relaxed);

        let hub = Arc::clone(self);
        let host = host.to_owned();
        std::thread::Builder::new()
            .name("chilux-replica".into())
            .spawn(move || replica_loop(db, hub, host, port, stop))?;
        Ok(())
    }

    /// Stop following a master.
    pub fn replicaof_no_one(&self) {
        let mut master = self.master.lock().expect("master state poisoned");
        if let Some(old) = master.take() {
            old.stop.store(true, Ordering::Release);
        }
        self.role.store(0, Ordering::Relaxed);
        self.link_up.store(false, Ordering::Relaxed);
    }
}

fn full_sync_worker(db: Arc<Db>, hub: Arc<Replication>, id: u64, sink: Arc<ReplicaSink>) {
    let mut watermarks = vec![0u64; db.segment_count()];
    for (shard, watermark) in watermarks.iter_mut().enumerate() {
        let (next_seq, records) = db.snapshot_shard(shard);
        *watermark = next_seq;
        let section = SnapshotSection {
            shard: shard as u32,
            next_seq,
            records,
        };
        let payload = encode_section_payload(&section);
        let mut frame = Vec::with_capacity(payload.len() + 8);
        frame.extend_from_slice(&(payload.len() as u32).to_le_bytes());
        frame.extend_from_slice(&crc32c(&payload).to_le_bytes());
        frame.extend_from_slice(&payload);
        if !sink.push_blocking(frame) {
            hub.drop_replica(id);
            return;
        }
    }
    if !sink.push_blocking(vec![0u8; 8]) {
        hub.drop_replica(id);
        return;
    }

    // The sections are on their way; now stream everything that happened during the
    // copy, keeping only records newer than each shard's snapshot boundary.
    let mut replicas = hub.replicas.lock().expect("replicas poisoned");
    let Some(replica) = replicas.iter_mut().find(|r| r.id == id) else {
        return;
    };
    for (seg, seq, bytes) in std::mem::take(&mut replica.pending) {
        if seg == u32::MAX {
            continue;
        }
        if (seg as usize) < watermarks.len() && seq < watermarks[seg as usize] {
            continue;
        }
        if !replica.sink.push(bytes) {
            replica.sink.close();
            break;
        }
    }
    replica.synced = true;
    replica.watermarks = watermarks;
    if replica.sink.is_closed() {
        replicas.retain(|r| r.id != id);
    }
}

fn encode_command(record: &Record) -> Vec<u8> {
    let mut out = Vec::with_capacity(32);
    {
        let mut w = Writer::new(&mut out, RespVersion::V2);
        match record {
            Record::Set {
                key,
                value,
                expire_unix_ms,
            } => {
                if *expire_unix_ms == 0 {
                    w.array(3);
                    w.bulk(b"SET");
                    w.bulk(key);
                    w.bulk(value);
                } else {
                    w.array(5);
                    w.bulk(b"SET");
                    w.bulk(key);
                    w.bulk(value);
                    w.bulk(b"PXAT");
                    w.bulk(expire_unix_ms.to_string().as_bytes());
                }
            }
            Record::Del { key } => {
                w.array(2);
                w.bulk(b"DEL");
                w.bulk(key);
            }
            Record::Expire {
                key,
                expire_unix_ms,
            } => {
                if *expire_unix_ms == 0 {
                    w.array(2);
                    w.bulk(b"PERSIST");
                    w.bulk(key);
                } else {
                    w.array(3);
                    w.bulk(b"PEXPIREAT");
                    w.bulk(key);
                    w.bulk(expire_unix_ms.to_string().as_bytes());
                }
            }
            Record::Rename {
                src,
                dst,
                value,
                expire_unix_ms,
            } => {
                // Absolute effect: write the destination value first, then drop the
                // source. Both commands are emitted together, and the replica's byte
                // offset makes a broken connection resume at the first unapplied command.
                if *expire_unix_ms == 0 {
                    w.array(3);
                    w.bulk(b"SET");
                    w.bulk(dst);
                    w.bulk(value);
                } else {
                    w.array(5);
                    w.bulk(b"SET");
                    w.bulk(dst);
                    w.bulk(value);
                    w.bulk(b"PXAT");
                    w.bulk(expire_unix_ms.to_string().as_bytes());
                }
                w.array(2);
                w.bulk(b"DEL");
                w.bulk(src);
            }
            Record::Flush => {
                w.array(1);
                w.bulk(b"FLUSHALL");
            }
        }
    }
    out
}

// ── Replica client ────────────────────────────────────────────────────────────────────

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

fn replica_loop(
    db: Arc<Db>,
    hub: Arc<Replication>,
    host: String,
    port: u16,
    stop: Arc<AtomicBool>,
) {
    let mut replid = String::new();
    let mut offset: i64 = -1;
    while !stop.load(Ordering::Acquire) {
        match connect_and_sync(&db, &hub, &host, port, &mut replid, &mut offset, &stop) {
            Ok(()) => {
                hub.link_up.store(false, Ordering::Relaxed);
            }
            Err(err) => {
                hub.link_up.store(false, Ordering::Relaxed);
                if !stop.load(Ordering::Acquire) {
                    eprintln!("chilux: replica link to {host}:{port} failed: {err}");
                }
            }
        }
        if stop.load(Ordering::Acquire) {
            break;
        }
        std::thread::sleep(RECONNECT_DELAY);
        // A failed link cannot resume from the old offset unless the master still has
        // it; the next attempt asks for a partial resync and falls back if refused.
    }
    hub.link_up.store(false, Ordering::Relaxed);
}

fn connect_and_sync(
    db: &Arc<Db>,
    hub: &Arc<Replication>,
    host: &str,
    port: u16,
    replid: &mut String,
    offset: &mut i64,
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

    let request = if replid.is_empty() {
        "PSYNC ? -1\r\n".to_owned()
    } else {
        format!("PSYNC {replid} {}\r\n", (*offset).max(0))
    };
    conn.stream.write_all(request.as_bytes())?;

    let line = conn
        .read_line()?
        .ok_or_else(|| io::Error::new(io::ErrorKind::UnexpectedEof, "master closed"))?;
    if let Some(rest) = line.strip_prefix("+FULLRESYNC ") {
        let mut parts = rest.split_whitespace();
        let id = parts.next().unwrap_or_default().to_owned();
        let start: i64 = parts.next().and_then(|s| s.parse().ok()).unwrap_or(0);
        // Replace the old contents, then apply sections as they arrive. Keeping the
        // whole snapshot in memory would double the replica's footprint; a connection
        // that breaks mid-snapshot is retried, and the retry flushes again.
        db.flush();
        loop {
            let frame = conn.read_exact_vec(8)?;
            let len = u32::from_le_bytes(frame[..4].try_into().expect("4 bytes")) as usize;
            let want = u32::from_le_bytes(frame[4..].try_into().expect("4 bytes"));
            if len == 0 {
                break;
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
            for (key, value, expire_unix_ms) in section.records {
                db.load_runtime_set(&key, &value, expire_unix_ms)
                    .map_err(|_| {
                        io::Error::other("replica cannot store a full-sync record (maxmemory)")
                    })?;
            }
        }
        *replid = id;
        *offset = start;
        hub.slave_offset
            .store(start.max(0) as u64, Ordering::Relaxed);
        hub.link_up.store(true, Ordering::Relaxed);
    } else if line.starts_with("+CONTINUE") {
        hub.link_up.store(true, Ordering::Relaxed);
    } else {
        return Err(io::Error::other(format!("unexpected PSYNC reply: {line}")));
    }

    let mut ctx = ConnCtx::new(0, format!("{host}:{port}"), String::new());
    loop {
        if stop.load(Ordering::Acquire) {
            return Ok(());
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
                        let mut reply = Vec::new();
                        let mut w = Writer::new(&mut reply, RespVersion::V2);
                        let hash = if cmd.len() >= 2 {
                            db.hash(cmd.get(1).expect("len >= 2"))
                        } else {
                            0
                        };
                        dispatch(db, &cmd, &mut w, &mut ctx, hash);
                        Ok(Some(used))
                    }
                    Ok(None) => Ok(None),
                    Err(err) => Err(err),
                }
            };
            match parsed {
                Ok(Some(used)) => {
                    conn.consume(used);
                    *offset += used as i64;
                    hub.slave_offset
                        .store((*offset).max(0) as u64, Ordering::Relaxed);
                }
                Ok(None) => break,
                Err(err) => {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!("replication stream parse error: {err}"),
                    ));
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
