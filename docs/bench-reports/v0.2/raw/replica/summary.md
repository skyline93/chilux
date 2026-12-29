# Benchmark summary

run: `bench/results/v0.2/replica`

| id | server | test | size | pipe | conns | client CPU %/thread | ops/s | p50 ms | p99 ms | status |
|---|---|---|---|---|---|---|---|---|---|---|
| persist-get-32-p16 | chilux | get | 32 | 16 | 64 | 38.1 | 2,813,854 | 0.287 | 1.663 | ok |
| persist-mix-1k-p16 | chilux | mixed | 1024 | 16 | 64 | 32.2 | 2,381,643 | 0.343 | 1.807 | ok |
