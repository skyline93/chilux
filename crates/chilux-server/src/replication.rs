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
//! the same shard section the snapshot file uses. A replica stages the sections and only
//! installs them once the whole stream has been validated, so the old data set stays
//! readable while the new one is on its way. Afterwards the command stream (`SET ... PXAT`,
//! `DEL`, `PEXPIREAT`, `PERSIST`, `FLUSHALL`) is applied.

mod full_sync;
mod hub;
mod hub_sync;
mod lifecycle;
mod replica_client;
mod types;

pub use types::{
    DEFAULT_BACKLOG_SIZE, DRAIN_CHUNK, LinkState, PsyncRequest, REPLICA_INPUT_LIMIT, ReplicaInfo,
    ReplicaSink, ReplicaState, Replication, ReplicationLimits, ReplicationStats,
};

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::dispatch::Db;
    use crate::persist::{LogEntry, Record};

    /// A sink whose wake handle points at a real event loop.
    fn test_sink() -> Arc<ReplicaSink> {
        let loop_handle = crate::evloop::new().expect("event loop");
        let waker = loop_handle.waker();
        // The event loop is kept alive by the waker's file descriptor.
        std::mem::forget(loop_handle);
        ReplicaSink::new(waker)
    }

    fn test_replication() -> (Arc<Replication>, Arc<Db>) {
        let db = Arc::new(Db::new(0));
        let repl = Arc::new(Replication::new("a".repeat(40)));
        repl.bind_self(&repl);
        repl.bind(&db);
        (repl, db)
    }

    fn set_entry(seq: u64, key: &[u8], value: &[u8]) -> LogEntry {
        LogEntry {
            seg: 0,
            seq,
            record: Record::Set {
                key: key.to_vec(),
                value: value.to_vec(),
                expire_unix_ms: 0,
            },
            ack: None,
            origin: None,
        }
    }

    fn drain(sink: &ReplicaSink) -> Vec<u8> {
        let mut out = Vec::new();
        sink.drain_into(&mut out, 1 << 20);
        out
    }

    #[test]
    fn partial_resync_sends_the_header_before_any_published_byte() {
        let (repl, _db) = test_replication();
        repl.publish(&set_entry(0, b"k", b"v"));
        let sink = test_sink();
        let req = PsyncRequest {
            replid: repl.replid(),
            offset: 0,
        };
        repl.serve_psync(req, Arc::clone(&sink), "127.0.0.1:1234", 0)
            .expect("partial resync");

        // A command published after the replica attached must not precede the header.
        repl.publish(&set_entry(1, b"j", b"w"));
        let out = drain(&sink);
        assert!(out.starts_with(b"+CONTINUE\r\n"), "{out:?}");
        let header_end = out
            .windows(2)
            .position(|window| window == b"\r\n")
            .expect("header terminator")
            + 2;
        assert!(
            out[header_end..].starts_with(b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n"),
            "{out:?}"
        );
        // The command published later follows the backlog.
        assert!(out.windows(3).any(|window| window == b"j\r\n"), "{out:?}");
    }

    #[test]
    fn partial_resync_accepts_only_offsets_inside_the_backlog() {
        let (repl, _db) = test_replication();
        let mut limits = repl.limits();
        limits.backlog_size = 32;
        repl.set_limits(limits);
        repl.publish(&set_entry(0, b"k", b"v"));
        repl.publish(&set_entry(1, b"k", b"v"));
        repl.publish(&set_entry(2, b"k", b"v"));
        let end = repl.offset();
        let start = repl.backlog_start();
        assert!(start > 0, "the backlog must have dropped its oldest bytes");

        // An offset before the backlog start cannot be served from it.
        let sink = test_sink();
        repl.serve_psync(
            PsyncRequest {
                replid: repl.replid(),
                offset: (start - 1) as i64,
            },
            Arc::clone(&sink),
            "127.0.0.1:1234",
            0,
        )
        .expect("full resync");
        assert!(
            drain(&sink).starts_with(b"+FULLRESYNC "),
            "an offset before the backlog forces a full sync"
        );

        // An offset past the end of the backlog cannot be served either.
        let sink = test_sink();
        repl.serve_psync(
            PsyncRequest {
                replid: repl.replid(),
                offset: (end + 1) as i64,
            },
            Arc::clone(&sink),
            "127.0.0.1:1234",
            0,
        )
        .expect("full resync");
        assert!(drain(&sink).starts_with(b"+FULLRESYNC "));

        // The end of the backlog is a valid resume point.
        let sink = test_sink();
        repl.serve_psync(
            PsyncRequest {
                replid: repl.replid(),
                offset: end as i64,
            },
            Arc::clone(&sink),
            "127.0.0.1:1234",
            0,
        )
        .expect("partial resync");
        let out = drain(&sink);
        assert!(out.starts_with(b"+CONTINUE\r\n"), "{out:?}");
        assert_eq!(out.len(), "+CONTINUE\r\n".len());
    }

    #[test]
    fn a_closed_replica_is_not_left_attached() {
        let (repl, _db) = test_replication();
        let sink = test_sink();
        sink.close();
        let result = repl.serve_psync(
            PsyncRequest {
                replid: repl.replid(),
                offset: 0,
            },
            Arc::clone(&sink),
            "127.0.0.1:1234",
            0,
        );
        assert!(result.is_err());
        assert_eq!(repl.connected_replicas(), 0);
    }

    #[test]
    fn a_promoted_replica_gets_a_new_replication_id() {
        let (repl, _db) = test_replication();
        let before = repl.replid();
        repl.replicaof_no_one();
        let after = repl.replid();
        assert_ne!(before, after);
        assert_eq!(after.len(), 40);
        assert!(!repl.is_replica());
    }

    #[test]
    fn a_partial_drain_keeps_the_unread_tail() {
        let sink = test_sink();
        let payload: Vec<u8> = (0..1024u32).map(|i| (i % 251) as u8).collect();
        assert!(sink.push(payload.clone()));
        let mut first = Vec::new();
        assert_eq!(sink.drain_into(&mut first, 300), 300);
        let mut rest = Vec::new();
        let moved = sink.drain_into(&mut rest, 4096);
        assert_eq!(moved, payload.len() - 300);
        assert_eq!(first, payload[..300]);
        assert_eq!(rest, payload[300..]);
    }

    #[test]
    fn the_backlog_is_bounded_by_its_configured_size() {
        let (repl, _db) = test_replication();
        let mut limits = repl.limits();
        limits.backlog_size = 32;
        repl.set_limits(limits);
        for i in 0..10u64 {
            repl.publish(&set_entry(i, b"key", b"value"));
        }
        assert!(repl.backlog_len() <= 32);
        assert!(repl.backlog_start() > 0, "old bytes must be dropped");
    }

    /// Attach a replica that completed its handshake.
    fn attach_replica(repl: &Arc<Replication>) -> (u64, Arc<ReplicaSink>) {
        let sink = test_sink();
        let id = repl
            .serve_psync(
                PsyncRequest {
                    replid: repl.replid(),
                    offset: 0,
                },
                Arc::clone(&sink),
                "127.0.0.1:1234",
                0,
            )
            .expect("partial resync");
        (id, sink)
    }

    #[test]
    fn an_online_replica_counts_from_the_offset_it_acknowledged() {
        let (repl, _db) = test_replication();
        let (id, _sink) = attach_replica(&repl);

        // The replica has not acknowledged anything yet, so it is behind the
        // master's current offset.
        repl.publish(&set_entry(0, b"k", b"v"));
        assert_eq!(repl.count_acks(0), 1);
        assert_eq!(repl.count_acks(repl.offset()), 0);

        repl.note_ack(id, repl.offset());
        assert_eq!(repl.count_acks(repl.offset()), 1);
        assert_eq!(repl.count_acks(repl.offset() + 1), 0);
    }

    #[test]
    fn a_replica_is_good_from_the_moment_it_attaches() {
        let (repl, _db) = test_replication();
        let (id, _sink) = attach_replica(&repl);

        // The age of the acknowledgement starts when the replica attaches, so
        // a replica that has not acknowledged yet still counts as good.
        assert_eq!(repl.good_replicas(10), 1);

        repl.note_ack(id, repl.offset());
        assert_eq!(repl.good_replicas(10), 1);
        // A limit of zero accepts every online replica.
        assert_eq!(repl.good_replicas(0), 1);
    }

    #[test]
    fn a_disconnected_replica_counts_for_nothing() {
        let (repl, _db) = test_replication();
        let (id, sink) = attach_replica(&repl);
        repl.note_ack(id, repl.offset());
        assert_eq!(repl.good_replicas(10), 1);

        sink.close();
        assert_eq!(repl.good_replicas(10), 0);
        assert_eq!(repl.count_acks(0), 0);
    }

    #[test]
    fn an_error_message_is_shortened_and_cleaned() {
        let (repl, _db) = test_replication();
        repl.set_last_error("boom\r\nsecond line");
        assert_eq!(repl.last_error(), "boom  second line");
        repl.set_last_error(&"x".repeat(500));
        let message = repl.last_error();
        assert_eq!(message.chars().count(), 203);
        assert!(message.ends_with("..."));
    }
}
