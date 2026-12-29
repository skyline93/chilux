//! The registry of open client connections.
//!
//! The event loops own their connections, but the commands that talk about
//! clients (`CLIENT LIST`, `CLIENT KILL`) have to see every connection of the
//! server, whichever worker owns it. The registry is the shared place where
//! they meet: a connection registers itself when it is accepted and leaves
//! again when it is closed.
//!
//! The identifier is allocated here, so it is unique across the whole server
//! and grows monotonically.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use crate::evloop::Waker;

/// The fields of a connection that change while it is open.
#[derive(Debug, Default, Clone)]
pub struct ClientMeta {
    /// The name set by `CLIENT SETNAME`.
    pub name: Vec<u8>,
    /// The command the connection ran last.
    pub last_cmd: Vec<u8>,
    /// Milliseconds since the process started at the last command.
    pub last_active_ms: u64,
    /// The protocol version of the connection.
    pub resp: u8,
    /// Bytes waiting to be read.
    pub input_len: usize,
    /// Bytes waiting to be written.
    pub output_len: usize,
}

/// One open connection.
pub struct ClientEntry {
    /// The identifier, unique across the server.
    pub id: u64,
    /// The address of the peer.
    pub addr: String,
    /// The local address of the connection.
    pub laddr: String,
    /// The descriptor of the connection.
    pub fd: i32,
    /// Milliseconds since the process started at the moment the connection was accepted.
    pub created_ms: u64,
    /// The fields that change while the connection is open.
    pub meta: Mutex<ClientMeta>,
    /// Set by `CLIENT KILL`; the owning worker closes the connection.
    pub kill: AtomicBool,
    /// The wake handle of the worker that owns the connection.
    pub waker: Waker,
}

/// The fields that change while a connection is open, as one update.
pub struct ClientUpdate<'a> {
    /// The name set by `CLIENT SETNAME`.
    pub name: Option<&'a [u8]>,
    /// The command the connection ran last.
    pub last_cmd: &'a [u8],
    /// The protocol version of the connection.
    pub resp: u8,
    /// Bytes waiting to be read.
    pub input_len: usize,
    /// Bytes waiting to be written.
    pub output_len: usize,
    /// Milliseconds since the process started.
    pub now_ms: u64,
}

/// A snapshot of one connection, taken for `CLIENT LIST`.
#[derive(Debug, Clone)]
pub struct ClientSnapshot {
    /// The identifier.
    pub id: u64,
    /// The address of the peer.
    pub addr: String,
    /// The local address.
    pub laddr: String,
    /// The descriptor.
    pub fd: i32,
    /// The name set by `CLIENT SETNAME`.
    pub name: Vec<u8>,
    /// Seconds since the connection was accepted.
    pub age: u64,
    /// Seconds since the last command.
    pub idle: u64,
    /// The command the connection ran last.
    pub last_cmd: Vec<u8>,
    /// The protocol version.
    pub resp: u8,
    /// Bytes waiting to be read.
    pub input_len: usize,
    /// Bytes waiting to be written.
    pub output_len: usize,
}

/// The registry of open connections.
#[derive(Default)]
pub struct ClientRegistry {
    next_id: AtomicU64,
    entries: Mutex<HashMap<u64, Arc<ClientEntry>>>,
}

impl ClientRegistry {
    /// A new registry.
    pub fn new() -> Self {
        Self {
            next_id: AtomicU64::new(1),
            entries: Mutex::new(HashMap::new()),
        }
    }

    /// Register a connection and return its entry.
    ///
    /// The identifier is unique across the server and never reused.
    pub fn register(
        &self,
        addr: String,
        laddr: String,
        fd: i32,
        waker: Waker,
        created_ms: u64,
    ) -> Arc<ClientEntry> {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let entry = Arc::new(ClientEntry {
            id,
            addr,
            laddr,
            fd,
            created_ms,
            meta: Mutex::new(ClientMeta {
                last_active_ms: created_ms,
                resp: 2,
                ..ClientMeta::default()
            }),
            kill: AtomicBool::new(false),
            waker,
        });
        self.entries
            .lock()
            .expect("client registry poisoned")
            .insert(id, Arc::clone(&entry));
        entry
    }

    /// Remove a connection from the registry.
    pub fn unregister(&self, id: u64) {
        self.entries
            .lock()
            .expect("client registry poisoned")
            .remove(&id);
    }

    /// The entry of a connection, if it is still open.
    pub fn get(&self, id: u64) -> Option<Arc<ClientEntry>> {
        self.entries
            .lock()
            .expect("client registry poisoned")
            .get(&id)
            .cloned()
    }

    /// Update the fields that changed.
    pub fn update(&self, id: u64, update: &ClientUpdate<'_>) {
        let entries = self.entries.lock().expect("client registry poisoned");
        let Some(entry) = entries.get(&id) else {
            return;
        };
        let mut meta = entry.meta.lock().expect("client meta poisoned");
        if let Some(name) = update.name {
            meta.name = name.to_vec();
        }
        meta.last_cmd = update.last_cmd.to_vec();
        meta.last_active_ms = update.now_ms;
        meta.resp = update.resp;
        meta.input_len = update.input_len;
        meta.output_len = update.output_len;
    }

    /// The number of registered connections.
    pub fn len(&self) -> usize {
        self.entries.lock().expect("client registry poisoned").len()
    }

    /// Whether no connection is registered.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// A snapshot of every registered connection.
    pub fn snapshot(&self, now_ms: u64) -> Vec<ClientSnapshot> {
        let entries = self.entries.lock().expect("client registry poisoned");
        let mut out = Vec::with_capacity(entries.len());
        for entry in entries.values() {
            let meta = entry.meta.lock().expect("client meta poisoned");
            out.push(ClientSnapshot {
                id: entry.id,
                addr: entry.addr.clone(),
                laddr: entry.laddr.clone(),
                fd: entry.fd,
                name: meta.name.clone(),
                age: now_ms.saturating_sub(entry.created_ms) / 1000,
                idle: now_ms.saturating_sub(meta.last_active_ms) / 1000,
                last_cmd: meta.last_cmd.clone(),
                resp: meta.resp,
                input_len: meta.input_len,
                output_len: meta.output_len,
            });
        }
        out.sort_by_key(|snapshot| snapshot.id);
        out
    }

    /// Kill the connections that match the filters.
    ///
    /// Returns how many connections were killed. The owning worker closes the
    /// connection; this function only marks it and wakes the worker.
    pub fn kill(&self, filter: &KillFilter, now_ms: u64) -> usize {
        let entries = self.entries.lock().expect("client registry poisoned");
        let mut killed = 0usize;
        for entry in entries.values() {
            if !filter.matches(entry, now_ms) {
                continue;
            }
            entry.kill.store(true, Ordering::Release);
            let _ = entry.waker.wake();
            killed += 1;
        }
        killed
    }
}

/// The filters of `CLIENT KILL`.
#[derive(Debug, Default)]
pub struct KillFilter {
    /// Kill this identifier.
    pub id: Option<u64>,
    /// Kill the connections with this peer address.
    pub addr: Option<String>,
    /// Kill the connections with this local address.
    pub laddr: Option<String>,
    /// Kill the connections of this kind: `normal`, `master`, `replica` or `pubsub`.
    pub kind: Option<String>,
    /// Kill the connections that are older than this many seconds.
    pub max_age: Option<u64>,
    /// Skip the connection that runs the command.
    pub skip_me: bool,
    /// The identifier of the connection that runs the command.
    pub self_id: u64,
}

impl KillFilter {
    /// Whether the connection matches the filters.
    fn matches(&self, entry: &ClientEntry, now_ms: u64) -> bool {
        if let Some(id) = self.id {
            if entry.id != id {
                return false;
            }
        }
        if let Some(addr) = &self.addr {
            if &entry.addr != addr {
                return false;
            }
        }
        if let Some(laddr) = &self.laddr {
            if &entry.laddr != laddr {
                return false;
            }
        }
        if let Some(kind) = &self.kind {
            let kind = kind.to_ascii_lowercase();
            let matches = match kind.as_str() {
                "normal" => true,
                "master" | "slave" | "replica" => false,
                "pubsub" => false,
                _ => false,
            };
            if !matches {
                return false;
            }
        }
        if let Some(max_age) = self.max_age {
            // Killed when the connection is at least `max_age` seconds old.
            let age = now_ms.saturating_sub(entry.created_ms) / 1000;
            if age < max_age {
                return false;
            }
        }
        !(self.skip_me && entry.id == self.self_id)
    }
}

/// The identifier of the connection that runs a command.
pub fn self_id(ctx_id: u64) -> u64 {
    ctx_id
}
