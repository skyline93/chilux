//! On-disk formats: the record encoding, the section framing and the checksums.

/// Snapshot file magic.
pub(super) const SNAPSHOT_MAGIC: &[u8; 8] = b"CHLXSNP1";
/// Snapshot footer magic.
pub(super) const SNAPSHOT_END: &[u8; 8] = b"CHLXEND1";
/// Journal file magic.
pub(super) const AOF_MAGIC: &[u8; 8] = b"CHLXAOF1";
/// On-disk format version of the journal; bump when the record encoding changes.
pub(super) const FORMAT_VERSION: u32 = 1;
/// Snapshot format version: 2 adds the replication and journal metadata after the
/// fixed header. Version 1 files are still read.
pub(super) const SNAPSHOT_VERSION: u32 = 2;
/// Bytes of the snapshot metadata block: replication id, epoch, stream offset and
/// journal watermark.
pub(super) const SNAPSHOT_METADATA_LEN: usize = 40 + 8 + 8 + 8;
/// Largest accepted journal batch or snapshot section. A corrupt length must not make the
/// loader allocate unbounded memory.
pub const MAX_SECTION_LEN: usize = 512 * 1024 * 1024;
/// Maximum key length accepted from disk (matches the protocol layer).
pub(super) const MAX_KEY_LEN: usize = 64 * 1024;

/// How often `appendfsync always` waits for the journal thread, and how often a write
/// under that policy waits before giving up on the ack (a dead journal thread must not
/// hang a client forever).
pub(super) const ACK_TIMEOUT_MS: u64 = 10_000;

/// `appendfsync` policy.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum FsyncPolicy {
    /// fsync after every batch, before the reply leaves.
    Always,
    /// fsync once per second in the background.
    #[default]
    EverySec,
    /// Leave flushing to the operating system.
    No,
}

impl FsyncPolicy {
    /// Parse `always`, `everysec` or `no`.
    pub fn parse(s: &str) -> Option<Self> {
        match s.to_ascii_lowercase().as_str() {
            "always" => Some(Self::Always),
            "everysec" => Some(Self::EverySec),
            "no" => Some(Self::No),
            _ => None,
        }
    }

    /// Canonical name.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Always => "always",
            Self::EverySec => "everysec",
            Self::No => "no",
        }
    }

    /// Compact form used by INFO and CONFIG.
    pub const fn as_u8(self) -> u8 {
        match self {
            Self::Always => 0,
            Self::EverySec => 1,
            Self::No => 2,
        }
    }

    /// Inverse of [`Self::as_u8`].
    pub const fn from_u8(value: u8) -> Self {
        match value {
            0 => Self::Always,
            2 => Self::No,
            _ => Self::EverySec,
        }
    }
}

impl core::fmt::Display for FsyncPolicy {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// One absolute effect of a write command.
///
/// The replay path never re-evaluates a command: it applies the value, expiry or deletion
/// that the command produced. That keeps concurrent `INCR` / `APPEND` deterministic.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Record {
    /// Key holds `value` until `expire_unix_ms` (`0` = no expiry).
    Set {
        /// Key.
        key: Vec<u8>,
        /// Value.
        value: Vec<u8>,
        /// Absolute expiry in Unix milliseconds; `0` means none.
        expire_unix_ms: u64,
    },
    /// Key was deleted.
    Del {
        /// Key.
        key: Vec<u8>,
    },
    /// Key's expiry was changed; `0` removes it.
    Expire {
        /// Key.
        key: Vec<u8>,
        /// Absolute expiry in Unix milliseconds; `0` means none.
        expire_unix_ms: u64,
    },
    /// Move `src` to `dst`; both the value and the expiry travel with the record so replay
    /// does not depend on the source key still being present.
    Rename {
        /// Source key.
        src: Vec<u8>,
        /// Destination key.
        dst: Vec<u8>,
        /// Value that moved.
        value: Vec<u8>,
        /// Absolute expiry in Unix milliseconds; `0` means none.
        expire_unix_ms: u64,
    },
    /// Remove every key.
    Flush,
}

impl Record {
    pub(super) fn encode(&self, out: &mut Vec<u8>) {
        match self {
            Self::Set {
                key,
                value,
                expire_unix_ms,
            } => {
                out.push(1);
                put_bytes(out, key);
                put_bytes(out, value);
                out.extend_from_slice(&expire_unix_ms.to_le_bytes());
            }
            Self::Del { key } => {
                out.push(2);
                put_bytes(out, key);
            }
            Self::Expire {
                key,
                expire_unix_ms,
            } => {
                out.push(3);
                put_bytes(out, key);
                out.extend_from_slice(&expire_unix_ms.to_le_bytes());
            }
            Self::Rename {
                src,
                dst,
                value,
                expire_unix_ms,
            } => {
                out.push(5);
                put_bytes(out, src);
                put_bytes(out, dst);
                put_bytes(out, value);
                out.extend_from_slice(&expire_unix_ms.to_le_bytes());
            }
            Self::Flush => out.push(4),
        }
    }

    pub(super) fn decode(input: &mut &[u8]) -> Option<Self> {
        let tag = take_u8(input)?;
        Some(match tag {
            1 => Self::Set {
                key: take_bytes(input)?,
                value: take_bytes(input)?,
                expire_unix_ms: take_u64(input)?,
            },
            2 => Self::Del {
                key: take_bytes(input)?,
            },
            3 => Self::Expire {
                key: take_bytes(input)?,
                expire_unix_ms: take_u64(input)?,
            },
            4 => Self::Flush,
            5 => Self::Rename {
                src: take_bytes(input)?,
                dst: take_bytes(input)?,
                value: take_bytes(input)?,
                expire_unix_ms: take_u64(input)?,
            },
            _ => return None,
        })
    }
}

pub(super) fn put_bytes(out: &mut Vec<u8>, bytes: &[u8]) {
    out.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
    out.extend_from_slice(bytes);
}

pub(super) fn take_u8(input: &mut &[u8]) -> Option<u8> {
    let (&first, rest) = input.split_first()?;
    *input = rest;
    Some(first)
}

pub(super) fn take_u32(input: &mut &[u8]) -> Option<u32> {
    if input.len() < 4 {
        return None;
    }
    let value = u32::from_le_bytes(input[..4].try_into().ok()?);
    *input = &input[4..];
    Some(value)
}

pub(super) fn take_u64(input: &mut &[u8]) -> Option<u64> {
    if input.len() < 8 {
        return None;
    }
    let value = u64::from_le_bytes(input[..8].try_into().ok()?);
    *input = &input[8..];
    Some(value)
}

pub(super) fn take_bytes(input: &mut &[u8]) -> Option<Vec<u8>> {
    let len = take_u32(input)? as usize;
    if len > input.len() {
        return None;
    }
    let (head, rest) = input.split_at(len);
    *input = rest;
    Some(head.to_vec())
}

/// CRC32C (Castagnoli), reflected polynomial `0x82F63B78`, table-driven.
pub fn crc32c(data: &[u8]) -> u32 {
    let mut crc = u32::MAX;
    for &byte in data {
        crc = (crc >> 8) ^ CRC_TABLE[((crc ^ u32::from(byte)) & 0xFF) as usize];
    }
    !crc
}

static CRC_TABLE: [u32; 256] = build_crc_table();

const fn build_crc_table() -> [u32; 256] {
    let mut table = [0u32; 256];
    let mut i = 0;
    while i < 256 {
        let mut crc = i as u32;
        let mut bit = 0;
        while bit < 8 {
            crc = if crc & 1 != 0 {
                (crc >> 1) ^ 0x82F6_3B78
            } else {
                crc >> 1
            };
            bit += 1;
        }
        table[i] = crc;
        i += 1;
    }
    table
}
