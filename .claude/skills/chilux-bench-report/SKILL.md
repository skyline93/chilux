---
name: chilux-bench-report
description: Write or review a chilux benchmark report from matrix output, with the required method labels, client-CPU columns, void rows, target table and reproduction commands. Use after a matrix run, before a release, or when comparing results with earlier reports.
---

# Benchmark report

## Required content

1. **Conclusion first**: a short table of what is met, what is not, and the
   overall verdict. Never bury an unmet must-have target.
2. **Environment**: machine tier, OS, CPU, memory, load-generator versions,
   Redis version, build flags (`target-cpu` if used), server addresses.
3. **Full matrix**: one row per scenario with Redis ops/s, chilux ops/s, ratio,
   chilux p50/p99, client CPU per generator thread, and status (`ok`/`void`).
4. **Target table**: each target, achieved value, threshold, pass/fail and the
   measurement method.
5. **Unmet items**: why each failed and what would be needed to verify it.
6. **Reproduction commands**: exact `bench/run.sh` and client commands, with
   `--target chilux` (not `--server chilux`).

## Evidence rules

- Reproduce numbers yourself; never cite published or third-party results.
- Measured numbers state the method: tool and version, host, command, duration.
- Estimates are labelled as estimates and never used as conclusions.
- Any row with client CPU above 80% per generator thread is `void`. Report it
  as void and exclude it from pass/fail claims.
- Keep the raw run directory (`manifest.tsv`, `summary.csv`, `raw.txt`,
  `time.txt`) available next to the report.

## Workflow

1. Generate the summary; do not hand-edit its numbers:

   ```bash
   bench/report.py bench/results/<chilux-run> --baseline bench/results/<redis-run>
   ```

2. Cross-check units and sources. Mixing MiB and MB changed a ratio once
   (154.4 MiB vs 96.5 MB vs 161.8 MB vs 96.5 MB); state the unit for every
   memory figure and take RSS from one source consistently.
3. Recompute every ratio from the two raw numbers and note the formula.
4. Check that every target in the plan appears in the table, including targets
   that were not measured (mark them "not measured", not "pass").
5. For supplementary runs (single connection, rate-limited tail latency,
   multi-key reads), list the command and the client CPU next to the result.

## Pitfalls

- Do not compare a p99 from a throughput-bound run with a latency-target run;
  say which run mode was used.
- "Estimated" must stay an estimate. Do not turn an extrapolation into a
  verdict.
- A target that could not be measured on the available hardware is unverified,
  not failed and not passed.
