---
name: chilux-perf-diagnose
description: Diagnose why chilux throughput or tail latency misses a target, separating client-side saturation from server-side cost. Use when a benchmark looks slow, when results disagree between machines, or before tuning server code.
---

# Performance diagnosis

## Order of investigation

1. **Client CPU first.** Read `client_thread_cpu_pct` in `manifest.tsv` or the
   void column in `summary.md`. A saturated generator makes every server-side
   conclusion invalid.
2. **Equal-client-cost check.** Compare microseconds per operation on both
   servers for the same pipeline depth. If Redis and chilux cost the client the
   same per op, the run is client-bound and says nothing about server limits.
3. **Headroom test.** Increase generator threads (for example `--threads 8`)
   while keeping the scenario fixed. Throughput should rise if the server has
   headroom. If it falls, the client or the host is the bottleneck.
4. **Server-side cost.** Only after the three checks above:

   ```bash
   bench/collect.sh --pid <server-pid> --out /tmp/server.csv --interval 1 --duration 60
   ps -o pid,pcpu,rss,command -p <server-pid>
   perf stat -p <server-pid> -e cycles,instructions -a sleep 30   # Linux
   sample <server-pid> 10                                        # macOS
   ```

   For hot functions use `perf record` plus a flame graph on Linux. Record
   cycles per operation, not just CPU percent.
5. **Code path check.** Look at write batching (`flush_to`), syscall count per
   response, `TCP_NODELAY`, allocator, and whether the run fell back from
   io_uring to epoll/mio.

## Decision rules

- Client-bound: move the generator to another host or add threads; do not tune
  the server from this run.
- Server-bound: isolate one variable at a time (backend, allocator, pipeline
  depth, value size) and rerun the same scenario at least three times.
- Tail latency: compare p99 at a fixed throughput (rate-limited run), not at
  peak throughput, otherwise the two servers are measured under different load.

## Pitfalls

- More generator threads can *lower* throughput on a shared machine because the
  server loses CPU; that is host contention, not a regression.
- A tier-B (same-machine) result never proves an absolute server limit.
- Do not change `[profile.release]` during diagnosis; read
  `docs/benchmarking.md` section 4 first.
