---
name: chilux-bench-matrix
description: Run the chilux benchmark matrix against a Redis baseline, including preload, client-CPU accounting and void-row detection. Use when measuring throughput or latency, comparing chilux with Redis, or reproducing a benchmark report.
---

# Benchmark matrix

## Preconditions

- Read `docs/benchmarking.md` sections 1, 2 and 5 first.
- Know the machine tier: tier A (dedicated Linux host) is required for absolute
  throughput numbers; tier B (client and server on one machine) is only valid
  for relative ratios and must never be presented as an absolute result.
- `memtier_benchmark` and `redis-benchmark` must be installed. `bench/run.sh`
  preflights both and exits if either is missing.
- Stop background load and record the host fingerprint (`uname -a`, CPU model,
  memory) next to the results.

## Procedure

1. Start the Redis baseline with persistence off:

   ```bash
   redis-server --port 6379 --save '' --appendonly no --io-threads 4
   ```

2. Run the matrix against Redis:

   ```bash
   REDIS_HOST=127.0.0.1 REDIS_PORT=6379 bench/run.sh --server redis
   ```

3. Build and start chilux:

   ```bash
   cargo build --release
   target/release/chilux --port 6380
   ```

4. Run the same rows pointed at chilux:

   ```bash
   CHILUX_HOST=127.0.0.1 CHILUX_PORT=6380 bench/run.sh --target chilux
   ```

5. Compare against the Redis run:

   ```bash
   bench/report.py bench/results/<chilux-run> --baseline bench/results/<redis-run>
   ```

## Option semantics

- `--target <redis|chilux>` overrides the address for every row.
- `--server <name>` filters the matrix's `server` column. Every row currently
  has `server = redis`, so `--server chilux` matches nothing; `run.sh` now exits
  with "no scenarios matched" instead of silently doing nothing.
- `--only <regex>` selects scenario ids; `--duration` overrides the measurement
  time; `--dry-run` prints the commands.

## Validity gates

- Every row must have `client_thread_cpu_pct <= 80`. Above that,
  `report.py` marks the row `void`: the load generator was the bottleneck.
- A void row is not a server result. Add generator threads, raise connections,
  or move the generator to another host, then rerun.
- Do not lower pipeline depth or data size just to make a row pass; that changes
  the scenario rather than removing the bottleneck.

## Pitfalls

- Do not preload or flush manually. `run.sh` preloads per scenario (15 seconds
  of SETs) and flushes when the value size changes.
- Run the scripts with bash. In zsh, an unquoted `$args` is not word-split and
  the whole string arrives as one option.
- memtier accepts only long options (`--threads --clients --pipeline
  --data-size`); short options fail with a misleading protocol error.
- On macOS the generator saturates before the server for most GET rows; treat
  those runs as harness checks only.

## Output

Each run writes `bench/results/<run_id>/` with `meta.txt`, `manifest.tsv`,
`summary.csv`, `summary.md`, per-scenario `raw.txt` and `time.txt`. Keep the
directory until the report is written.
