//! Persistence: snapshot format, append-only journal and crash recovery.
//!
//! A write command produces an absolute-effect record while it still holds its segment
//! lock. Records carry a per-segment sequence number, so the single journal thread can
//! restore the order in which mutations became visible even though writes execute on
//! several threads. Journal batches are framed with a length and CRC32C; replay stops at
//! the first incomplete or corrupt batch and truncates the file there, which makes a
//! `kill -9` at any point recoverable.
//!
//! Snapshots are also written shard by shard: the writer copies one shard under its read
//! lock, releases the lock, and then writes the section. There is no `fork`, so the
//! process image is not duplicated; a shard is the largest write stall.

mod aof;
mod format;
mod journal;
mod pump;
mod snapshot;
mod util;

pub use aof::{ReplayStats, open_database, replay_aof, write_aof_image};
pub use format::{FsyncPolicy, MAX_SECTION_LEN, Record, crc32c};
pub use journal::{
    Ack, JournalMsg, LogEntry, LogHandle, LogMsg, OriginTag, PersistConfig, PersistStatus,
    Persistence,
};
pub use pump::start;
pub use snapshot::{
    Snapshot, SnapshotSection, decode_section_payload, encode_section_payload, load_snapshot_file,
    read_snapshot, write_snapshot,
};
pub use util::{expire_to_unix, expire_to_unix_at, wait_ack, wall_now_ms_u64};

#[cfg(test)]
mod tests {
    use std::fs::{self, File};
    use std::io::Write;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU64, Ordering};

    use super::aof::*;
    use super::format::*;
    use super::*;
    use crate::dispatch::Db;

    struct TempDir(PathBuf);

    impl TempDir {
        fn new(tag: &str) -> Self {
            static NEXT: AtomicU64 = AtomicU64::new(0);
            let path = std::env::temp_dir().join(format!(
                "chilux-{tag}-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            ));
            fs::create_dir_all(&path).expect("create temp dir");
            Self(path)
        }

        fn config(&self, appendonly: bool) -> PersistConfig {
            PersistConfig {
                dir: self.0.clone(),
                dbfilename: "dump.chlx".to_owned(),
                appendfilename: "appendonly.aof".to_owned(),
                appendonly,
                appendfsync: FsyncPolicy::EverySec,
            }
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn crc32c_matches_the_standard_check_value() {
        assert_eq!(crc32c(b"123456789"), 0xE306_9283);
        assert_eq!(crc32c(b""), 0);
    }

    #[test]
    fn record_codes_round_trip() {
        let records = [
            Record::Set {
                key: b"k".to_vec(),
                value: b"v".to_vec(),
                expire_unix_ms: 123,
            },
            Record::Del {
                key: b"gone".to_vec(),
            },
            Record::Expire {
                key: b"t".to_vec(),
                expire_unix_ms: 0,
            },
            Record::Rename {
                src: b"a".to_vec(),
                dst: b"b".to_vec(),
                value: b"v".to_vec(),
                expire_unix_ms: 7,
            },
            Record::Flush,
        ];
        for record in records {
            let mut encoded = Vec::new();
            record.encode(&mut encoded);
            let mut input = encoded.as_slice();
            assert_eq!(Record::decode(&mut input), Some(record));
            assert!(input.is_empty());
        }
    }

    #[test]
    fn snapshot_writes_the_version_two_metadata() {
        let tmp = TempDir::new("snapshot-v2");
        let cfg = tmp.config(false);
        let db = Db::new(0);
        db.tick();
        db.set(b"k", b"v", 0).expect("set");
        write_snapshot(&db, &cfg).expect("snapshot");
        let raw = fs::read(cfg.snapshot_path()).expect("read");
        let version = u32::from_le_bytes(raw[8..12].try_into().expect("4 bytes"));
        assert_eq!(version, 2, "new snapshots are written in version 2");
        let snapshot = read_snapshot(&cfg.snapshot_path()).expect("read");
        assert_eq!(snapshot.epoch, 0);
        assert_eq!(snapshot.offset, 0);
        // The database has no replication or journal attached in this test.
        assert_eq!(snapshot.replid, "");
        assert_eq!(snapshot.aof_watermark, 0);
    }

    #[test]
    fn a_version_one_snapshot_is_still_read() {
        let tmp = TempDir::new("snapshot-v1");
        let cfg = tmp.config(false);
        // Build a version 1 file by hand: no metadata block after the fixed header.
        let section = SnapshotSection {
            shard: 0,
            next_seq: 1,
            records: vec![(b"old".to_vec(), b"value".to_vec(), 0)],
        };
        let payload = encode_section_payload(&section);
        let mut file = Vec::new();
        file.extend_from_slice(SNAPSHOT_MAGIC);
        file.extend_from_slice(&1u32.to_le_bytes());
        file.extend_from_slice(&1u32.to_le_bytes());
        file.extend_from_slice(&42u64.to_le_bytes());
        file.extend_from_slice(&(payload.len() as u32).to_le_bytes());
        file.extend_from_slice(&crc32c(&payload).to_le_bytes());
        file.extend_from_slice(&payload);
        file.extend_from_slice(SNAPSHOT_END);
        file.extend_from_slice(&1u64.to_le_bytes());
        fs::write(cfg.snapshot_path(), &file).expect("write");

        let snapshot = read_snapshot(&cfg.snapshot_path()).expect("read v1");
        assert_eq!(snapshot.created_unix_ms, 42);
        assert_eq!(snapshot.replid, "");
        assert_eq!(snapshot.epoch, 0);
        assert_eq!(snapshot.offset, 0);
        assert_eq!(snapshot.aof_watermark, 0);
        assert_eq!(snapshot.sections.len(), 1);

        let restored = Db::new(0);
        let loaded = load_snapshot_file(&cfg.snapshot_path(), &restored).expect("load v1");
        assert_eq!(loaded, 1);
        assert_eq!(
            restored.get(b"old").map(|v| v.value().to_vec()),
            Some(b"value".to_vec())
        );
    }

    #[test]
    fn snapshot_round_trip_keeps_values_and_expiry() {
        let tmp = TempDir::new("snapshot");
        let cfg = tmp.config(false);
        let db = Db::new(0);
        db.tick();
        db.set(b"plain", b"value", 0).expect("set");
        let expire = db.expire_in_ms(60_000).expect("future");
        db.set(b"ttl", b"soon", expire).expect("set");

        let written = write_snapshot(&db, &cfg).expect("snapshot");
        assert_eq!(written, 2);
        let snapshot = read_snapshot(&cfg.snapshot_path()).expect("read");
        assert_eq!(snapshot.sections.len(), 1);
        let mut records = snapshot.sections[0].records.clone();
        records.sort_by(|a, b| a.0.cmp(&b.0));
        assert_eq!(records.len(), 2);
        assert_eq!(records[0].0, b"plain");
        assert_eq!(records[0].1, b"value");
        assert_eq!(records[0].2, 0);
        assert_eq!(records[1].0, b"ttl");
        assert!(records[1].2 > wall_now_ms_u64());
    }

    #[test]
    fn aof_image_replays_into_a_fresh_database() {
        let tmp = TempDir::new("aof-image");
        let cfg = tmp.config(true);
        let db = Db::new(0);
        db.tick();
        db.set(b"a", b"1", 0).expect("set");
        db.set(b"b", b"2", db.expire_in_ms(60_000).expect("ttl"))
            .expect("set");
        let count = write_aof_image(&cfg.aof_path(), &db).expect("image");
        assert_eq!(count, 2);

        let restored = Db::new(0);
        let stats = replay_aof(&cfg.aof_path(), &restored).expect("replay");
        assert_eq!(stats.records, 2);
        assert!(!stats.truncated);
        assert_eq!(
            restored.get(b"a").map(|v| v.value().to_vec()),
            Some(b"1".to_vec())
        );
        assert!(restored.get(b"b").is_some());
    }

    #[test]
    fn aof_replay_applies_effects_in_order_and_truncates_a_torn_tail() {
        let tmp = TempDir::new("aof-torn");
        let path = tmp.config(true).aof_path();
        let mut file = File::create(&path).expect("create");
        write_aof_header(&mut file).expect("header");
        let entries = [
            LogEntry {
                seg: 0,
                seq: 0,
                record: Record::Set {
                    key: b"k".to_vec(),
                    value: b"one".to_vec(),
                    expire_unix_ms: 0,
                },
                ack: None,
                origin: None,
            },
            LogEntry {
                seg: 0,
                seq: 1,
                record: Record::Rename {
                    src: b"k".to_vec(),
                    dst: b"moved".to_vec(),
                    value: b"one".to_vec(),
                    expire_unix_ms: 0,
                },
                ack: None,
                origin: None,
            },
            LogEntry {
                seg: 0,
                seq: 2,
                record: Record::Flush,
                ack: None,
                origin: None,
            },
            LogEntry {
                seg: 0,
                seq: 3,
                record: Record::Set {
                    key: b"final".to_vec(),
                    value: b"yes".to_vec(),
                    expire_unix_ms: 0,
                },
                ack: None,
                origin: None,
            },
        ];
        let mut bytes = Vec::new();
        for entry in &entries {
            write_batch(&mut bytes, entry);
        }
        file.write_all(&bytes).expect("batches");
        file.write_all(b"torn").expect("torn tail");
        let good = file.metadata().expect("meta").len() - 4;
        drop(file);

        let db = Db::new(0);
        let stats = replay_aof(&path, &db).expect("replay");
        assert!(stats.truncated);
        assert_eq!(stats.batches, 4);
        assert_eq!(db.get(b"k").map(|v| v.value().to_vec()), None);
        assert_eq!(db.get(b"moved").map(|v| v.value().to_vec()), None);
        assert_eq!(
            db.get(b"final").map(|v| v.value().to_vec()),
            Some(b"yes".to_vec())
        );
        assert_eq!(fs::metadata(&path).expect("meta").len(), good);
    }

    #[test]
    fn empty_journal_is_initialised() {
        let tmp = TempDir::new("aof-empty");
        let path = tmp.config(true).aof_path();
        File::create(&path).expect("create");
        let stats = replay_aof(&path, &Db::new(0)).expect("replay");
        assert_eq!(stats.batches, 0);
        let len = fs::metadata(&path).expect("meta").len();
        assert_eq!(len, (AOF_MAGIC.len() + 4) as u64);
    }
}
