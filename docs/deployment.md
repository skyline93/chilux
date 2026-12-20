# Deployment

chilux ships as a single self-contained binary. This document covers container and
systemd deployments and how to run the benchmark harness against a containerized server.

## Docker

Build the image (multi-stage, static musl binary on a `scratch` runtime):

```bash
docker build -t chilux .
```

Start the server:

```bash
docker run --rm -p 6379:6379 chilux
```

Pass server flags after the image name; they replace the default command:

```bash
docker run --rm -p 6379:6379 -p 9100:9100 chilux \
  --bind 0.0.0.0 --port 6379 --threads 0 --maxmemory 512mb --maxmemory-policy allkeys-lru \
  --metrics-bind 0.0.0.0 --metrics-port 9100
```

Notes:

- The default container command binds to `0.0.0.0` so the port is reachable from the host.
- When enabling the Prometheus endpoint inside a container, pass `--metrics-bind 0.0.0.0`
  so the port is reachable through `-p`.
- The build produces a binary for the build platform (`linux/amd64` or `linux/arm64`).
  Use `docker build --platform linux/amd64` on an x86_64 host or Buildx to target another
  architecture.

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
backend.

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

- **Memory**: `--maxmemory` bounds accounted memory; the process also holds allocator
  overhead and connection buffers.
- **File descriptors**: size `LimitNOFILE` above the expected connection count (the unit
  file sets `65536`).
- **Threads**: `--threads 0` selects the available parallelism; `--threads 1` runs a
  single lock-free event loop.
