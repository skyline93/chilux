# Benchmark summary

run: `bench/results/v0.2/chilux`

| id | server | test | size | pipe | conns | client CPU %/thread | ops/s | p50 ms | p99 ms | status |
|---|---|---|---|---|---|---|---|---|---|---|
| v02-p1-get-32-p16 | chilux | get | 32 | 16 | 64 | 43.6 | 2,827,063 | 0.303 | 1.319 | ok |
| v02-p2-set-32-p1 | chilux | set | 32 | 1 | 64 | 35.2 | 188,440 | 0.327 | 0.735 | ok |
| v02-p3-mix-1k-p16 | chilux | mixed | 1024 | 16 | 64 | 41.9 | 2,563,655 | 0.319 | 1.623 | ok |
