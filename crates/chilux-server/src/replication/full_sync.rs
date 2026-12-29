//! The full-synchronisation worker and the command encoder for the stream.

use std::sync::Arc;

use chilux_proto::{RespVersion, Writer};

use super::types::*;
use crate::dispatch::Db;
use crate::persist::{Record, SnapshotSection, crc32c, encode_section_payload};

pub(super) fn full_sync_worker(
    db: Arc<Db>,
    hub: Arc<Replication>,
    id: u64,
    sink: Arc<ReplicaSink>,
) {
    for shard in 0..db.segment_count() {
        // The shard is streamed in bounded chunks, so one in-flight synchronisation
        // never holds a whole shard in memory.
        db.snapshot_shard_chunks(shard, FULL_SYNC_CHUNK, |records| {
            let section = SnapshotSection {
                shard: shard as u32,
                next_seq: 0,
                records,
            };
            let payload = encode_section_payload(&section);
            let mut frame = Vec::with_capacity(payload.len() + 8);
            frame.extend_from_slice(&(payload.len() as u32).to_le_bytes());
            frame.extend_from_slice(&crc32c(&payload).to_le_bytes());
            frame.extend_from_slice(&payload);
            if !sink.push_blocking(frame) {
                hub.drop_replica(id);
            }
        });
    }
    if !sink.push_blocking(vec![0u8; 8]) {
        hub.drop_replica(id);
        return;
    }

    // The sections are on their way; now stream everything that happened during the
    // copy. The buffered commands are replayed in order, so the replica's offset
    // stays in step with the master's.
    let mut replicas = hub.replicas.lock().expect("replicas poisoned");
    let Some(replica) = replicas.iter_mut().find(|replica| replica.id == id) else {
        return;
    };
    let pending = std::mem::take(&mut replica.pending);
    replica.pending_bytes = 0;
    for (_, _, bytes) in pending {
        if !replica.sink.push(bytes) {
            replica.sink.close();
            break;
        }
    }
    replica.synced = true;
    if replica.sink.is_closed() {
        replicas.retain(|replica| replica.id != id);
    }
}

pub(super) fn encode_command(record: &Record) -> Vec<u8> {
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
