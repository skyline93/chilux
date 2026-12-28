# Benchmark summary

run: `/Users/greene/Workspace/chilux/bench/results/persistence-20261228-195002/always`

| id | server | test | size | pipe | conns | client CPU %/thread | ops/s | p50 ms | p99 ms | status |
|---|---|---|---|---|---|---|---|---|---|---|
| persist-get-32-p16 | chilux | get | 32 | 16 | 64 | 45.8 | 2,949,104 | 0.311 | 1.031 | ok |
| persist-mix-1k-p16 | chilux | mixed | 1024 | 16 | 64 | 0.1 | 1,387 | 716.799 | 1449.983 | ok |
