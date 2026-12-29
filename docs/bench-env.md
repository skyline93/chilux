# Benchmark runner environment

The Linux benchmark gate compares criterion micro-benchmarks against
`bench/baseline-linux-x86_64.tsv`. This document defines the host the baseline
and the gate must run on; `docs/benchmarking.md` §2 has the full host
preparation commands and §3 the tool list.

## Host profile (tier A)

| Item | Requirement |
|---|---|
| Machine | Dedicated x86_64 Linux server (physical or fixed cloud instance); no other workloads |
| Load generator for throughput reports | A separate machine, or cores disjoint from the server (pinned with `taskset`) |
| CPU governor | `performance` (fixed frequency) |
| C-states | Deep C-states disabled (`processor.max_cstate=1 intel_idle.max_cstate=1`) |
| Transparent huge pages | `madvise` |
| Interrupts | `irqbalance` stopped, NIC interrupts kept off the data-plane cores |
| Network | Physical NIC for throughput reports; loopback only for harness checks |
| Toolchain | Installed with `rustup show` (no version repeated in scripts) |
| Tools | `memtier_benchmark`, `redis-benchmark`, `redis-server` (pinned distribution package or source build) |

Record the machine fingerprint with every run (`meta.txt` of `bench/run.sh`):

```bash
lscpu | grep -E 'Model name|Socket|Core|Thread|MHz'
free -g
uname -r
cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_governor
cat /sys/kernel/mm/transparent_hugepage/enabled
```

## Gate

1. Register the host as a self-hosted GitHub Actions runner with labels
   `self-hosted`, `linux`, `x86_64`, `bench` and give it the fixed profile
   above. The runner must not share the machine with other CI jobs.
2. On that runner, create the baseline once with:

   ```bash
   cargo xtask bench-check --update
   ```

   and commit `bench/baseline-linux-x86_64.tsv` produced there. Baselines are
   machine-specific: regenerate after any hardware or kernel change and record
   the new profile in the commit message.
3. The nightly `bench-check` job then runs `cargo xtask bench-check` on the
   runner and fails when a benchmark is more than 5 % slower than the baseline.

The baseline and the self-hosted runner are not in place yet; the nightly job
reports that the gate is skipped and the benchmark report records the tier A
goals as unverified. See `docs/bench-reports/v0.2.md`.
