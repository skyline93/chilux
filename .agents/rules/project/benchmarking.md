# Benchmarking and performance claims

- Reproduce every benchmark number yourself. Never cite published or
  third-party results.
- State the measurement method for every measured number, and mark estimates as
  estimates. Estimates are never presented as conclusions.
- Record client CPU for every benchmark run. A run whose client CPU exceeds 80%
  of one core per client thread is void and must be reported as void, not as a
  result.
- Read `docs/benchmarking.md` section 4 before changing `[profile.release]`.
- Run the matrix with `bench/run.sh` and summarize it with `bench/report.py`;
  keep the raw output and machine details next to the report.
- `bench/soak.py` owns the stability gate: zero errors and an RSS slope below
  the configured limit.
