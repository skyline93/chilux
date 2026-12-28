//! Small shared helpers: temporary paths, directory fsync and wall-clock time.

use std::fs::File;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use crossbeam_channel::Receiver;

use super::format::ACK_TIMEOUT_MS;
use super::journal::Ack;

// ── Helpers ───────────────────────────────────────────────────────────────────────────

/// Path for a temporary sibling of `target`.
pub(super) fn temp_path(target: &Path) -> PathBuf {
    let name = target
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_else(|| "chilux.tmp".to_owned());
    let counter = TEMP_ID.fetch_add(1, Ordering::Relaxed);
    target.with_file_name(format!(".{name}.tmp.{}.{counter}", std::process::id()))
}

static TEMP_ID: AtomicU64 = AtomicU64::new(0);

/// fsync the directory so the rename itself survives a crash.
pub(super) fn sync_dir(path: &Path) -> io::Result<()> {
    let Some(dir) = path.parent() else {
        return Ok(());
    };
    let dir = if dir.as_os_str().is_empty() {
        Path::new(".")
    } else {
        dir
    };
    match File::open(dir) {
        Ok(f) => f.sync_all(),
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(err) => Err(err),
    }
}

/// Wait for an `appendfsync always` acknowledgement.
///
/// Returns the failure message when the journal could not write or fsync the batch, or
/// when the journal thread did not answer in time. `None` means the batch is durable.
pub fn wait_ack(rx: Option<Receiver<Ack>>) -> Option<String> {
    let rx = rx?;
    match rx.recv_timeout(std::time::Duration::from_millis(ACK_TIMEOUT_MS)) {
        Ok(Ok(())) => None,
        Ok(Err(message)) => Some(message),
        Err(_) => Some("timed out waiting for the append-only file".to_owned()),
    }
}

/// Current wall-clock time in Unix milliseconds.
pub fn wall_now_ms_u64() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64)
}

/// Convert a monotonic expiry (milliseconds since this process's epoch) to Unix
/// milliseconds.
pub fn expire_to_unix(now_ms: u64, expire_ms: u64) -> u64 {
    expire_to_unix_at(wall_now_ms_u64(), now_ms, expire_ms)
}

/// [`expire_to_unix`] with a caller-supplied wall clock, for loops that convert many
/// entries in one pass.
pub fn expire_to_unix_at(wall_now_ms: u64, now_ms: u64, expire_ms: u64) -> u64 {
    if expire_ms == 0 {
        0
    } else {
        wall_now_ms.saturating_add(expire_ms.saturating_sub(now_ms))
    }
}
