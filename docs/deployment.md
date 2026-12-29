# Deployment

chilux ships as a single self-contained binary. This document covers container and
systemd deployments and how to run the benchmark harness against a containerized server.

## Docker

Build the image (multi-stage, static musl binary on a `scratch` runtime):

```bash
docker build -t chilux .
```

The image builds dependencies with `cargo-chef`, so a source-only change reuses the
compiled dependency layer. It runs as UID/GID `65532`, has OCI labels, and ships a
`HEALTHCHECK` that runs `chilux --healthcheck`: the binary connects to the local port,
sends `PING` and accepts any RESP reply (including `NOAUTH`), so a dead event loop fails
the probe. The scratch image has no shell, so no external client is needed. The working
directory is `/data`, owned by the runtime user, so persistence flags can write there.
The toolchain comes from `rust-toolchain.toml`; the base image is pinned by digest so the
compiler and Alpine base cannot change underneath a release.
If the container is started on a non-default port, also set
`CHILUX_HEALTHCHECK_PORT` for the probe.

For authentication, prefer mounting a password file and using
`--requirepass-file /run/secrets/...` (or the `CHILUX_REQUIREPASS` environment variable)
over `--requirepass`, which is visible in the container's command line.

Start the server:

```bash
docker run --rm -p 6379:6379 -v chilux-data:/data chilux --dir /data --appendonly yes
```

Pass server flags after the image name; they replace the default command:

```bash
docker run --rm -p 6379:6379 -p 9100:9100 chilux \
  --bind 0.0.0.0 --port 6379 --threads 0 --maxmemory 512mb --maxmemory-policy allkeys-lru \
  --metrics-bind 0.0.0.0 --metrics-port 9100
```

Notes:

- The default container command binds to `0.0.0.0` so the port is reachable from the host.
  The server prints a startup warning for any non-loopback bind; use `--requirepass` and a
  firewall when the port is exposed to untrusted networks.
- When enabling the Prometheus endpoint inside a container, pass `--metrics-bind 0.0.0.0`
  so the port is reachable through `-p`.
- The build produces a binary for the build platform (`linux/amd64` or `linux/arm64`).
  Use `docker buildx build --platform linux/amd64` or `--platform linux/arm64` (with QEMU
  registered) to target another architecture. Releases publish both architectures.
- Releases publish a portable `x86_64-linux-musl` build, an
  `x86_64_v3-linux-musl` build (`-C target-cpu=x86-64-v3`, requires AVX2/BMI2) and an
  `aarch64-linux-musl` build. Pass
  `--build-arg RUSTFLAGS="-C target-cpu=x86-64-v3"` to reproduce the v3 variant.
- The macOS builds are published as `aarch64-apple-darwin` and `x86_64-apple-darwin`
  tarballs, so a host without a Rust toolchain can run the server directly.

### Container + benchmark in one command

With the image built and a load generator available on the host (`redis-benchmark` or
`memtier_benchmark`), the following starts a container named `chilux-bench`, runs a
benchmark, and removes the container:

```bash
docker run --rm --name chilux-bench -d -p 6379:6379 chilux --bind 0.0.0.0 --port 6379
redis-benchmark -h 127.0.0.1 -p 6379 -t set,get -n 100000 -q
docker rm -f chilux-bench
```

For the full scenario matrix, start the container, then point `bench/run.sh` at it:

```bash
docker run --rm -d --name chilux-bench -p 6379:6379 chilux --bind 0.0.0.0 --port 6379
CHILUX_HOST=127.0.0.1 CHILUX_PORT=6379 bench/run.sh --target chilux
docker rm -f chilux-bench
```

Container networking adds a veth hop between the client and the server; for strict
latency comparisons run the binary directly on the host. See
[benchmarking.md](benchmarking.md).

## systemd

Install the binary and unit file:

```bash
sudo install -m 0755 target/release/chilux /usr/local/bin/chilux
sudo install -m 0644 packaging/chilux.service /etc/systemd/system/chilux.service
sudo systemctl daemon-reload
sudo systemctl enable --now chilux
```

Edit `ExecStart` in `/etc/systemd/system/chilux.service` to adjust flags. The unit runs
the service as a dynamic unprivileged user with filesystem and capability restrictions,
and allows the three `io_uring_*` syscalls on top of `@system-service` for the io_uring
backend. Snapshots and the journal are written to `/var/lib/chilux` (`StateDirectory`),
the only writable path; back that directory up if persistence is enabled.

Check status and logs:

```bash
systemctl status chilux
journalctl -u chilux -f
```

## Building a static binary manually

On a Linux host with the musl target installed:

```bash
rustup target add x86_64-unknown-linux-musl
cargo build --release --locked --target x86_64-unknown-linux-musl -p chilux-server
ldd target/x86_64-unknown-linux-musl/release/chilux   # reports "not a dynamic executable"
```

On other hosts, use the Dockerfile above. The workspace pins the Rust toolchain in
`rust-toolchain.toml`.

## Runtime characteristics

- **Memory**: `--maxmemory` is a global budget covering entry storage, slot arrays and
  timing-wheel storage. Connection buffers and allocator bookkeeping are outside it and are
  bounded by `--client-output-buffer-limit`, `--proto-max-bulk-len` and `--maxclients`.
- **File descriptors**: size `LimitNOFILE` above the expected connection count (the unit
  file sets `65536`).
- **Threads**: `--threads 0` selects the available parallelism; `--threads 1` runs a
  single lock-free event loop.
- **Snapshots without an AOF**: `SAVE`/`BGSAVE` stream every shard under all segment
  read locks so the file is a real point in time; writes block for the duration of the
  snapshot and its disk I/O. Enable `--appendonly yes` for a journaled, cheaper
  snapshot path.
- **Replica memory**: a full synchronisation loads the master's data set even when it
  exceeds the replica's `maxmemory` (Redis semantics), so size the replica host for the
  master's working set.


## Persistence and replication

Persist data by giving the container or host a writable directory and enabling the journal:

```bash
chilux --dir /var/lib/chilux --appendonly yes --appendfsync everysec
```

`--appendfsync everysec` loses at most about one second of acknowledged writes on a crash.
Use `always` when every acknowledged write must be durable, at the cost of one fsync per
write batch. `SAVE`/`BGSAVE` additionally write `dump.chlx`, which is useful for backups:

```bash
redis-cli BGSAVE
redis-cli LASTSAVE
```

Both the snapshot and the journal are validated with CRC32C. An incomplete tail left by a
crash is truncated during startup instead of preventing the server from starting.

Follow a master with:

```bash
redis-cli REPLICAOF 10.0.0.10 6379
redis-cli INFO replication      # master_link_status:up
```

A replica receives a full snapshot, then the incremental command stream. The master keeps a
16 MiB backlog by default (`--repl-backlog-size`), so a short network interruption resumes
with a partial resynchronisation instead of another full snapshot. An unauthenticated replica
needs `--masterauth` (or `--masterauth-file` / `CHILUX_MASTERAUTH`) to follow a master that
sets `--requirepass`. A replica answers client writes with the Redis `READONLY` error unless
`--replica-read-only no`. Manual promotion:

```bash
redis-cli -h 10.0.0.11 REPLICAOF NO ONE
```

Point former clients at the promoted node. There is no automatic failover yet: a replica is
promoted by hand, and the replicas stay read-only until it is done. A client that needs its
write to be replicated before it proceeds can wait for it with `WAIT`, and a master that
lost its replicas can refuse writes with `--min-replicas-to-write`, so an isolated master
does not accept writes that no replica will ever receive.

The journal grows with the write volume. Compact it with `BGREWRITEAOF`, which writes a
fresh image of the data set in a background thread and replaces the journal with an atomic
rename; wait for `aof_rewrite_in_progress:0` and `aof_last_bgrewrite_status:ok`:

```bash
redis-cli BGREWRITEAOF
redis-cli INFO persistence
```

While the image is written the journal writer is paused: the writes that arrive during the
rewrite are queued and appended to the new file afterwards, so a crash at any point leaves
either the old journal or the complete new one. The rewrite is also started automatically
once the journal is larger than `auto-aof-rewrite-min-size` (64 MiB) and has grown by
`auto-aof-rewrite-percentage` percent (100 %) since the last rewrite; both thresholds are
runtime-settable with `CONFIG SET`.

For a cold backup, take a snapshot with `BGSAVE` and wait for `rdb_bgsave_in_progress:0`,
copy `dump.chlx` out of `--dir`, and restore by starting a server with that file and no
journal (when a journal exists it is authoritative).

Snapshots are written in format version 2, whose header records the replication id, the
epoch (`0` until epochs are used), the replication stream offset and the journal watermark
at the time of the snapshot. Version 1 files, written by earlier builds, are read
directly with those fields as zero and are rewritten as version 2 by the next `SAVE` or
`BGSAVE`. A version 2 snapshot cannot be read by a build that only knows version 1; to go
back to one, restore the data with this build and export it into a snapshot with that
build.
