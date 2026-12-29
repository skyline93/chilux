---
name: chilux-compat-diff
description: Compare chilux reply bytes with a real Redis server using chilux-diff after command, parser or dispatcher changes. Use when adding a command, changing reply encoding, or investigating a client-visible behavior difference.
---

# Differential testing

`chilux-diff` sends the same deterministic command sequence to Redis and to
chilux and compares every reply byte for byte.

## Setup

```bash
cargo build --release -p chilux-compat

redis-server --port 6379 --save '' --appendonly no &
target/release/chilux --port 6390 &
```

Both instances are cleared with `FLUSHALL` at the start. Never point the tool at
a database whose contents you need.

## Run

```bash
target/release/chilux-diff \
  --redis 127.0.0.1:6379 --chilux 127.0.0.1:6390 \
  --ops 10000
```

Options:

- `--ops N` — commands per worker (default 10000).
- `--seed N` — fixed PRNG seed; a failure can be replayed exactly.
- `--threads N` — one connection pair per thread with its own `tN:` key prefix.

Use `--threads` to exercise the shared store:

```bash
target/release/chilux-diff --redis 127.0.0.1:6379 --chilux 127.0.0.1:6390 \
  --ops 20000 --threads 6 --seed 42
```

## Why some commands never appear

The generator only uses deterministic commands. It excludes `TIME`, `CLIENT
ID/INFO`, time-dependent `TTL`/`PTTL` reads and `EXPIRE GT/LT`, because their
replies legitimately differ between two servers. Do not "fix" a difference by
adding those commands to the comparison.

## Classifying a difference

1. Unsupported command: expected at v0.1; document it in `docs/commands.md`,
   not as a protocol bug.
2. Reply-shape difference (RESP2/RESP3, integer vs bulk string, error text):
   fix the encoder or dispatcher.
3. Value/semantic difference: minimize with the recorded seed and op index,
   then add the case to the regression set.

## Done criteria

`replies byte-identical` for the default run and for a multithreaded run. Record
the Redis version and the seed in the result.
