# Benchmark summary

run: `bench/results/v0.2/redis`

| id | server | test | size | pipe | conns | client CPU %/thread | ops/s | p50 ms | p99 ms | status |
|---|---|---|---|---|---|---|---|---|---|---|
| v02-p1-get-32-p16 | redis | get | 32 | 16 | 64 | 30.1 | 2,286,012 | 0.439 | 0.831 | ok |
| v02-p2-set-32-p1 | redis | set | 32 | 1 | 64 | 36.7 | 194,255 | 0.319 | 0.655 | ok |
| v02-p3-mix-1k-p16 | redis | mixed | 1024 | 16 | 64 | 31.4 | 1,910,369 | 0.511 | 1.103 | ok |
