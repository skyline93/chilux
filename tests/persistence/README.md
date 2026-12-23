# Persistence and replication checks

These scripts exercise the durability and replication paths end to end. They are not part
of `cargo test` because they start real server processes and depend on wall-clock timing;
run them after changing the journal, snapshot or replication code, and before a release.

Build a binary first:

```bash
cargo build --release
```

## Crash consistency

```bash
tests/persistence/crash.py --iterations 100
```

Each iteration starts a server with the append-only journal, writes a baseline, writes a
burst of values, sends `SIGKILL`, restarts and verifies:

- no torn or intermediate value is visible;
- the baseline (written more than a second before the kill) survived;
- under `appendfsync always`, every acknowledged write survived;
- a truncated tail is repaired instead of blocking startup.

The script alternates `always` and `everysec` and reports the machine with the result.
Use `--bin PATH` (or `CHILUX_BIN`) to test a different binary and `--threads N` to change
the data-plane thread count.

## Snapshot write latency

```bash
tests/persistence/snapshot_latency.py --keys 1000000 --value-size 1024
```

Preloads about 1 GB, measures single-request `SET` latency for a baseline window, then
triggers `BGSAVE` and measures again until the snapshot completes. Report the dataset size,
snapshot duration and both p99 values together; the probe includes Python overhead in both
phases, so use the ratio, not the absolute microseconds, as the signal.

## Replication

```bash
tests/persistence/replication.py [--lag 5000]
```

Starts a master and a replica, attaches with `REPLICAOF`, checks the full synchronisation
and a mixed incremental stream (`SET`, `INCR`, `APPEND`, `EXPIRE`, `RENAME`, `DEL`,
`FLUSHALL`), bounds replication lag with 5,000 writes, then promotes the replica with
`REPLICAOF NO ONE` and verifies that it accepts writes. The lag figure starts after the
master's reply and stops at the first successful replica read, so it includes one GET
round-trip and is an upper bound.

The master keeps a 1 MiB backlog; a reconnect within that window resumes with `+CONTINUE`
instead of another full snapshot. Both scripts remove their temporary directories.
