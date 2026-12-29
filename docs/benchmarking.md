# Benchmarking

This document defines how chilux benchmarks are produced, so that anyone can reproduce the
same numbers on a clean machine. The harness lives in [`bench/`](../bench): scenarios are
declared in `bench/matrix.tsv`, executed by `bench/run.sh`, and summarized by
`bench/report.py`.

## 1. Machine tiers

| | Tier A: dedicated Linux host | Tier B: shared laptop |
|---|---|---|
| Hardware | x86_64 server | Apple Silicon notebook |
| Load generator | separate machine, or disjoint cores | same machine |
| Network | physical NIC | loopback |
| Valid for | publication, comparison with external data | relative chilux-vs-Redis comparison only |
| Not valid for | — | comparison with published Redis numbers, cross-machine comparison |

Rules for tier B:

1. Redis and chilux in the same table must be measured on the same day, with the same
   parameters, on the same machine. If the denominator changes, the conclusion is void.
2. When client and server share a machine, the client saturates first. If p99 jumps by an
   order of magnitude, check the load generator's CPU before blaming the server.
3. Notebooks throttle. During long matrices, watch `pmset -g thermlog` on macOS (or
   `powermetrics`) and check whether adjacent scenarios decline monotonically. Rerun in
   segments if throughput drops by more than 10%.

Do not mix data from different tiers in one table. Record the machine fingerprint in every
run's `meta.txt`.

## 2. Host preparation

### Linux (tier A)

```bash
# Fixed frequency, no power-saving downclocking.
sudo cpupower frequency-set -g performance

# Disable deep C-states via the kernel command line, in /etc/default/grub:
#   GRUB_CMDLINE_LINUX="... processor.max_cstate=1 intel_idle.max_cstate=1"
# then sudo update-grub && reboot

# Keep khugepaged from introducing jitter.
echo madvise | sudo tee /sys/kernel/mm/transparent_hugepage/enabled

# Keep interrupts away from the data-plane cores.
sudo systemctl stop irqbalance

# Record the machine fingerprint for the report.
lscpu | grep -E 'Model name|Socket|Core|Thread|MHz'
free -g
uname -r
```

The load generator must not share cores with the server. Prefer a separate machine. If only
one machine is available, pin the generator to disjoint physical cores
(`taskset -c 0-3 memtier_benchmark ...`) and state that client and server were co-located.

### macOS (tier B)

```bash
# Plug in, disable Low Power Mode; sleep interrupts long matrices.
caffeinate -dimsu &
pmset -g thermlog            # in another terminal, watch for throttling

brew install redis memtier_benchmark

# A performance-oriented Redis baseline: no persistence, io-threads enabled.
redis-server --port 6379 --save '' --appendonly no \
  --io-threads 4 --daemonize yes --pidfile /tmp/redis.pid
```

macOS has no governor, C-state or THP knobs. Use arm64 builds of every tool (no Rosetta),
close background workloads, and keep the machine on power.

The default `net.inet.tcp.maxsockbuf` is 131072 bytes, which caps a single connection's send
buffer at 128 KB. A pipeline-16 batch of 10 KB replies is 160 KB, which forces a partial send
and an extra writable wakeup. Large-value scenarios may widen the limit:

```bash
sysctl net.inet.tcp.maxsockbuf                  # current value
sudo sysctl -w net.inet.tcp.maxsockbuf=2097152  # 2 MB, reset on reboot
```

If this is changed, state it in the report's environment section; otherwise the numbers are
not comparable with those from a default host.

## 3. Tools

```bash
# Load generators and clients
brew install memtier_benchmark redis           # macOS
sudo apt install redis-tools                   # redis-benchmark, redis-cli
# Some distributions do not package memtier; build from source:
#   git clone https://github.com/RedisLabs/memtier_benchmark && cd $_ && autoreconf -ivf && ./configure && make -j

# Redis baseline
brew install redis                             # macOS
sudo apt install redis-server                  # Ubuntu, or build a pinned version from source

# Profiling
sudo apt install linux-tools-common linux-tools-generic   # perf
```

Smoke-test the harness with `bench/run.sh --duration 5` (every scenario runs for five
seconds).

## 4. Build and release profile

The workspace `[profile.release]` uses `lto = "fat"`, `codegen-units = 1`,
`panic = "abort"`, and keeps line tables for profiling. These settings favor steady-state
throughput and are the profile all published numbers use; do not change them for a benchmark
run without re-measuring the full matrix and updating this section.

Benchmark builds may add:

```bash
RUSTFLAGS="-C target-cpu=native" cargo build --release
```

`target-cpu=native` is typically worth 5–15% but produces a non-portable binary. Releases
publish three Linux tarballs: the default `x86_64-linux-musl` and `aarch64-linux-musl`
builds use the default target, and `x86_64_v3-linux-musl` is built with
`-C target-cpu=x86-64-v3` and requires AVX2/BMI2 (Haswell or newer). The macOS tarballs are
built for the default target of their platform. The report must state which flags were
used. The Redis baseline build must also be documented (distribution
package or a pinned source build).

## 5. Running the matrix

`bench/run.sh` preloads data: before every GET or mixed scenario it writes SETs for 15
seconds with that scenario's value size, and it flushes the database when the size changes.
Do not flush or preload manually; otherwise reads may run against an empty database or values
left over from a previous scenario.

```bash
# 1) Start the Redis baseline.
redis-server --port 6379 --save '' --appendonly no --io-threads 4

# 2) Run the matrix against Redis (15 scenarios including 2 smoke tests; about 15 minutes
#    with preload).
REDIS_HOST=127.0.0.1 REDIS_PORT=6379 bench/run.sh --server redis

# 3) Start chilux.
cargo run --release -- --port 6380
CHILUX_HOST=127.0.0.1 CHILUX_PORT=6380 bench/run.sh --target chilux

# 4) Compare against Redis (matched by scenario id, with a ratio column).
bench/report.py bench/results/<chilux-run> --baseline bench/results/<redis-run>
```

A run directory contains:

```
bench/results/<run_id>/
├── meta.txt            machine, versions, server addresses
├── manifest.tsv        scenario parameters and raw output paths
├── summary.csv         machine-readable summary
├── summary.md          human-readable table with vs-baseline ratios
├── <scenario-id>/raw.txt     load generator output
└── <scenario-id>/time.txt    load generator real/user/sys seconds
```

`bench/run.sh` records the load generator's CPU with bash's `time` keyword: user+sys
seconds divided by wall-clock seconds, where 100% is one full core. It also divides that
figure by the generator's thread count, because a single saturated generator thread — not
total process CPU — is what limits a multi-threaded run. The manifest stores both
(`client_cpu_pct`, `client_thread_cpu_pct`). The client CPU percentage must be part of
every report. Rows whose per-thread client CPU exceeds 80% are marked `void` by
`bench/report.py`: the generator, not the server, was the bottleneck.

## 6. Sampling and profiling

```bash
# Server RSS / CPU while a load test is running (in another terminal)
bench/collect.sh --pid "$(pgrep -f 'chilux --port 6380')" --out results/cpu.csv --duration 120

# Cycles per operation: sample the server PID for 60 seconds
perf stat -p <PID> -e cycles,instructions,cache-misses,branch-misses -- sleep 60

# Hot functions
perf top -p <PID>
perf record -p <PID> -g -- sleep 30 && perf report
```

Divide `cycles` and `instructions` by the operation count from the same interval to get
per-operation values.

## 7. Validity checklist

Any hit invalidates the data:

- [ ] Client CPU above 80%.
- [ ] Redis left at defaults: no io-threads, persistence still enabled.
- [ ] More than 15% difference between two runs with no explanation.
- [ ] Throughput reported without p99.
- [ ] Only averages reported, without dispersion.
- [ ] Working set smaller than half of memory (cache behavior not exercised).
- [ ] Data collected on macOS is presented as absolute instead of relative.
- [ ] The best-looking run was selected.
- [ ] Value size, key distribution or hit rate omitted.
- [ ] Client and server on the same cores.

## 8. Definition of reproducible

Someone who checks out the repository and runs

```bash
cargo build --release
bench/run.sh --server redis
```

should obtain numbers within 10% of a published run. If not, the environment specification is
missing something: fix the documentation before tuning the code.

## 9. Persistence and replication measurements

Persistence changes the write path, so a run with `--appendonly yes` is not comparable with
a run without it. Record all of the following next to every persistence number:

- the `--appendfsync` policy (`always`, `everysec` or `no`) and whether the journal was on;
- the data directory and whether it was on the same filesystem as the benchmark;
- the journal size before and after the run;
- the load generator's client CPU, as for every other row.

Use the same binary, machine and day for the baseline (`--appendonly no`) and each policy,
and run them back to back. `always` fsyncs once per write batch, so its single-request
throughput is bounded by the storage device; state the device. `everysec` may show a
burst of write-back latency once per second. A snapshot taken during a run (`BGSAVE`) is a
separate variable: either keep snapshots out of the run or report their timing and size.

For replication, record the replica's `INFO replication` offset and link status at the
start and end of the measurement, and report the lag distribution from the same monitor
that produced the throughput numbers. A replica that is still receiving its full snapshot
is not yet a valid measurement point.

`bench/persistence.sh` runs the 32 B GET (`persist-get-32-p16`) and 1 KB mixed (`persist-mix-1k-p16`) rows
against each policy with a fresh data directory per mode; it delegates to `bench/run.sh`,
so the raw output, client CPU and void-row rules are unchanged:

```bash
cargo build --release
bench/persistence.sh --duration 20 --threads 4 --port 6380
```

Read the resulting `summary.md` per mode and state the fsync policy, device and journal
size with the numbers. The journal is append-only in this version; note its growth when a
run spans a large preload.
