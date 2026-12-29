---
name: chilux-stability
description: Run chilux fuzzing, sanitizers, Miri and the mixed-load soak test, and evaluate the release gates. Use before a release, after parser/store/concurrency changes, or for a 72-hour stability run.
---

# Stability verification

## Fuzzing

```bash
cd fuzz
cargo +nightly fuzz run parse    -- -max_total_time=300
cargo +nightly fuzz run pipeline -- -max_total_time=300
cargo +nightly fuzz run commands -- -max_total_time=300
cargo +nightly fuzz run all      -- -max_total_time=300
```

Longer campaigns for parser or dispatcher changes. Crash inputs land in
`fuzz/artifacts/` (ignored); re-run a crashing input with
`cargo +nightly fuzz run <target> artifacts/<target>/<file>`. CI runs 20 seconds
per target as a smoke check, not as coverage.

`cargo-fuzz` defaults `--target` to the triple its own binary was built for, so
a prebuilt (musl) install makes it build for static musl, which AddressSanitizer
cannot link. Pass the host triple explicitly when that happens:

```bash
triple="$(rustc +nightly -vV | sed -n 's/^host: //p')"
cargo +nightly fuzz run --target "$triple" parse -- -max_total_time=300
```

## Sanitizers

Nightly plus `rust-src` is required:

```bash
rustup +nightly component add rust-src llvm-tools-preview
host="$(rustc -vV | sed -n 's/^host: //p')"

RUSTFLAGS="-Zsanitizer=address" cargo +nightly test -Zbuild-std \
  --target "$host" -p chilux-proto -p chilux-store
RUSTFLAGS="-Zsanitizer=thread" cargo +nightly test -Zbuild-std \
  --target x86_64-unknown-linux-gnu -p chilux-store
```

ThreadSanitizer is most reliable on Linux x86_64. Miri covers pure-logic crates
only (it cannot execute the server's syscalls):

```bash
cargo +nightly miri test -p chilux-time
```

## Soak

```bash
cargo build --release
target/release/chilux --port 6390 &
pid=$!
python3 bench/soak.py --port 6390 --rss-pid "$pid" \
  --duration 259200 --max-slope 1.0 --output soak-72h.json
```

The workload mixes reads, writes, expiries, deletes, counters, multi-key reads,
scans and pings, verifies every reply, and samples RSS. Gates: zero errors and
an RSS slope at or below `--max-slope` MB/hour (default 1.0).

Run a 72-hour soak under `tmux` or `systemd-run` so a closed terminal or a
sleeping host does not truncate it. Record the achieved duration, error count
and slope; a shorter run does not satisfy a 72-hour requirement.

## Reporting

State exactly what ran: target and duration, sanitizer and target triple,
soak duration and slope. A gate that was not run is "not run", not "passed".
