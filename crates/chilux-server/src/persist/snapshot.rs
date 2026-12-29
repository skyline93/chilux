//! Snapshots: the shard section format, the reader and the writer.

use std::fs::{self, File, OpenOptions};
use std::io::{self, BufReader, BufWriter, Read, Write};
use std::path::Path;

use super::format::*;
use super::journal::PersistConfig;
use super::util::*;
use crate::dispatch::{Db, ShardRecords};

// ── Snapshot ──────────────────────────────────────────────────────────────────────────

/// One shard section of a snapshot.
#[derive(Debug, Default)]
pub struct SnapshotSection {
    /// Segment index this section was written from.
    pub shard: u32,
    /// First sequence number the segment had not yet used when the section was copied.
    pub next_seq: u64,
    /// Live entries: key, value, absolute Unix expiry (`0` = none).
    pub records: Vec<(Vec<u8>, Vec<u8>, u64)>,
}

/// Snapshot read from disk or streamed by a master.
#[derive(Debug, Default)]
pub struct Snapshot {
    /// Created-at Unix milliseconds.
    pub created_unix_ms: u64,
    /// Replication id of the lineage the snapshot was taken from.
    pub replid: String,
    /// Replication epoch (`0` until epochs are used).
    pub epoch: u64,
    /// Replication stream offset at the time of the snapshot.
    pub offset: u64,
    /// Bytes written to the journal at the time of the snapshot.
    pub aof_watermark: u64,
    /// Shard sections.
    pub sections: Vec<SnapshotSection>,
}

/// The metadata block of a version 2 snapshot header.
pub(super) fn encode_metadata(db: &Db) -> [u8; SNAPSHOT_METADATA_LEN] {
    let mut out = [0u8; SNAPSHOT_METADATA_LEN];
    let replid = db
        .replication()
        .map(|replication| replication.replid())
        .unwrap_or_default();
    let bytes = replid.as_bytes();
    let n = bytes.len().min(40);
    out[..n].copy_from_slice(&bytes[..n]);
    let offset = db
        .replication()
        .map_or(0, |replication| replication.offset());
    let watermark = db
        .persistence()
        .map_or(0, |persistence| persistence.aof_current_size());
    out[40..48].copy_from_slice(&0u64.to_le_bytes());
    out[48..56].copy_from_slice(&offset.to_le_bytes());
    out[56..64].copy_from_slice(&watermark.to_le_bytes());
    out
}

/// Decode the metadata block of a version 2 snapshot header.
pub(super) fn decode_metadata(bytes: &[u8; SNAPSHOT_METADATA_LEN]) -> (String, u64, u64, u64) {
    let replid = String::from_utf8_lossy(&bytes[..40])
        .trim_end_matches('\0')
        .to_owned();
    let epoch = u64::from_le_bytes(bytes[40..48].try_into().expect("8 bytes"));
    let offset = u64::from_le_bytes(bytes[48..56].try_into().expect("8 bytes"));
    let watermark = u64::from_le_bytes(bytes[56..64].try_into().expect("8 bytes"));
    (replid, epoch, offset, watermark)
}

/// Write a snapshot to `cfg.dir/cfg.dbfilename` via a temporary file and an atomic rename.
pub fn write_snapshot(db: &Db, cfg: &PersistConfig) -> io::Result<u64> {
    db.tick();
    let target = cfg.snapshot_path();
    let tmp = temp_path(&target);
    let now = wall_now_ms_u64();
    let shards = db.segment_count();
    let mut total = 0u64;

    {
        let file = OpenOptions::new()
            .create(true)
            .truncate(true)
            .write(true)
            .open(&tmp)?;
        let mut out = BufWriter::new(file);
        out.write_all(SNAPSHOT_MAGIC)?;
        out.write_all(&SNAPSHOT_VERSION.to_le_bytes())?;
        out.write_all(&(shards as u32).to_le_bytes())?;
        out.write_all(&now.to_le_bytes())?;
        out.write_all(&encode_metadata(db))?;

        // Without a journal that is replayed on restart the snapshot is the
        // only durability, so it must be a real point in time: stream every
        // shard under all read locks, materialising one shard at a time. With
        // an AOF enabled the sequence watermark lets replicas catch up and the
        // shard-at-a-time copy stays cheap.
        let journal_replayed = db
            .persistence()
            .is_some_and(|persistence| persistence.cfg.appendonly);
        if journal_replayed {
            for shard in 0..shards {
                let (next_seq, records) = db.snapshot_shard(shard);
                write_section(&mut out, shard, next_seq, records, &mut total)?;
            }
        } else {
            db.snapshot_consistent_into(|shard, next_seq, records| {
                write_section(&mut out, shard, next_seq, records, &mut total)
            })?;
        }
        out.write_all(SNAPSHOT_END)?;
        out.write_all(&total.to_le_bytes())?;
        out.flush()?;
        out.get_ref().sync_all()?;
    }

    fs::rename(&tmp, &target)?;
    sync_dir(&target)?;
    Ok(total)
}

fn write_section<W: io::Write>(
    out: &mut W,
    shard: usize,
    next_seq: u64,
    records: ShardRecords,
    total: &mut u64,
) -> io::Result<()> {
    let section = SnapshotSection {
        shard: shard as u32,
        next_seq,
        records,
    };
    let mut payload = Vec::with_capacity(32 + section.records.len() * 32);
    encode_section(&section, &mut payload);
    out.write_all(&(payload.len() as u32).to_le_bytes())?;
    out.write_all(&crc32c(&payload).to_le_bytes())?;
    out.write_all(&payload)?;
    *total += section.records.len() as u64;
    Ok(())
}

pub(super) fn encode_section(section: &SnapshotSection, out: &mut Vec<u8>) {
    out.extend_from_slice(&section.shard.to_le_bytes());
    out.extend_from_slice(&section.next_seq.to_le_bytes());
    out.extend_from_slice(&(section.records.len() as u32).to_le_bytes());
    for (key, value, expire) in &section.records {
        put_bytes(out, key);
        put_bytes(out, value);
        out.extend_from_slice(&expire.to_le_bytes());
    }
}

pub(super) fn decode_section(payload: &[u8]) -> Option<SnapshotSection> {
    let mut input = payload;
    let shard = take_u32(&mut input)?;
    let next_seq = take_u64(&mut input)?;
    let count = take_u32(&mut input)? as usize;
    // A record is at least 24 bytes; reject absurd counts before allocating.
    if count > payload.len() / 24 + 1 {
        return None;
    }
    let mut records = Vec::with_capacity(count);
    for _ in 0..count {
        let key = take_bytes(&mut input)?;
        let value = take_bytes(&mut input)?;
        let expire = take_u64(&mut input)?;
        if key.len() > MAX_KEY_LEN {
            return None;
        }
        records.push((key, value, expire));
    }
    if !input.is_empty() {
        return None;
    }
    Some(SnapshotSection {
        shard,
        next_seq,
        records,
    })
}

/// Stream a snapshot file into `db`, one section at a time.
///
/// The file is never held in memory as a whole, so restoring a large snapshot does not
/// need a second copy of the data set. The database is expected to be empty.
pub fn load_snapshot_file(path: &Path, db: &Db) -> io::Result<u64> {
    let file = File::open(path)?;
    let mut rd = BufReader::new(file);
    let mut header = [0u8; 24];
    rd.read_exact(&mut header)?;
    if &header[..8] != SNAPSHOT_MAGIC {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("{} is not a chilux snapshot", path.display()),
        ));
    }
    let version = u32::from_le_bytes(header[8..12].try_into().expect("4 bytes"));
    if version != 1 && version != SNAPSHOT_VERSION {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("unsupported snapshot format version {version}"),
        ));
    }
    if version >= 2 {
        let mut metadata = [0u8; SNAPSHOT_METADATA_LEN];
        rd.read_exact(&mut metadata)?;
    }
    let shards = u32::from_le_bytes(header[12..16].try_into().expect("4 bytes")) as usize;
    if shards == 0 || shards > 1_000_000 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "snapshot shard count is invalid",
        ));
    }

    let mut loaded = 0u64;
    for _ in 0..shards {
        let mut frame = [0u8; 8];
        rd.read_exact(&mut frame)?;
        let len = u32::from_le_bytes(frame[..4].try_into().expect("4 bytes")) as usize;
        let want = u32::from_le_bytes(frame[4..].try_into().expect("4 bytes"));
        if len == 0 || len > MAX_SECTION_LEN {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "snapshot section is too large",
            ));
        }
        let mut payload = vec![0u8; len];
        rd.read_exact(&mut payload)?;
        if crc32c(&payload) != want {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "snapshot section CRC mismatch",
            ));
        }
        let section = decode_section(&payload).ok_or_else(|| {
            io::Error::new(io::ErrorKind::InvalidData, "malformed snapshot section")
        })?;
        drop(payload);
        for (key, value, expire_unix_ms) in section.records {
            db.replay_record(&Record::Set {
                key,
                value,
                expire_unix_ms,
            });
            loaded += 1;
        }
    }
    let mut end = [0u8; 16];
    rd.read_exact(&mut end)?;
    if &end[..8] != SNAPSHOT_END {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "snapshot footer is missing",
        ));
    }
    let declared = u64::from_le_bytes(end[8..16].try_into().expect("8 bytes"));
    if declared != loaded {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "snapshot footer record count mismatch",
        ));
    }
    Ok(loaded)
}

/// Read and validate a snapshot file.
pub fn read_snapshot(path: &Path) -> io::Result<Snapshot> {
    let file = File::open(path)?;
    let mut rd = BufReader::new(file);
    let mut header = [0u8; 24];
    rd.read_exact(&mut header)?;
    if &header[..8] != SNAPSHOT_MAGIC {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("{} is not a chilux snapshot", path.display()),
        ));
    }
    let version = u32::from_le_bytes(header[8..12].try_into().expect("4 bytes"));
    if version != 1 && version != SNAPSHOT_VERSION {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("unsupported snapshot format version {version}"),
        ));
    }
    let (replid, epoch, offset, aof_watermark) = if version >= 2 {
        let mut metadata = [0u8; SNAPSHOT_METADATA_LEN];
        rd.read_exact(&mut metadata)?;
        decode_metadata(&metadata)
    } else {
        (String::new(), 0, 0, 0)
    };
    let shards = u32::from_le_bytes(header[12..16].try_into().expect("4 bytes")) as usize;
    let created_unix_ms = u64::from_le_bytes(header[16..24].try_into().expect("8 bytes"));
    if shards == 0 || shards > 1_000_000 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "snapshot shard count is invalid",
        ));
    }

    let mut sections = Vec::with_capacity(shards);
    for _ in 0..shards {
        let mut frame = [0u8; 8];
        rd.read_exact(&mut frame)?;
        let len = u32::from_le_bytes(frame[..4].try_into().expect("4 bytes")) as usize;
        let want = u32::from_le_bytes(frame[4..].try_into().expect("4 bytes"));
        if len == 0 || len > MAX_SECTION_LEN {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "snapshot section is too large",
            ));
        }
        let mut payload = vec![0u8; len];
        rd.read_exact(&mut payload)?;
        if crc32c(&payload) != want {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "snapshot section CRC mismatch",
            ));
        }
        let section = decode_section(&payload).ok_or_else(|| {
            io::Error::new(io::ErrorKind::InvalidData, "malformed snapshot section")
        })?;
        sections.push(section);
    }
    let mut end = [0u8; 16];
    rd.read_exact(&mut end)?;
    if &end[..8] != SNAPSHOT_END {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "snapshot footer is missing",
        ));
    }
    let declared = u64::from_le_bytes(end[8..16].try_into().expect("8 bytes"));
    let actual: u64 = sections.iter().map(|s| s.records.len() as u64).sum();
    if declared != actual {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "snapshot footer record count mismatch",
        ));
    }
    Ok(Snapshot {
        created_unix_ms,
        replid,
        epoch,
        offset,
        aof_watermark,
        sections,
    })
}

/// Encode a section for the replication handshake, in the same format as a snapshot
/// section (length and CRC framed by the caller).
pub fn encode_section_payload(section: &SnapshotSection) -> Vec<u8> {
    let mut payload = Vec::new();
    encode_section(section, &mut payload);
    payload
}

/// Decode a section received from a master.
pub fn decode_section_payload(payload: &[u8]) -> Option<SnapshotSection> {
    decode_section(payload)
}
