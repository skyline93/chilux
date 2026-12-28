# Benchmark summary

run: `/Users/greene/Workspace/chilux/bench/results/persistence-20261228-195002/everysec`

| id | server | test | size | pipe | conns | client CPU %/thread | ops/s | p50 ms | p99 ms | status |
|---|---|---|---|---|---|---|---|---|---|---|
| persist-get-32-p16 | chilux | get | 32 | 16 | 64 | 42.5 | 2,920,757 | 0.319 | 0.831 | ok |
| persist-mix-1k-p16 | chilux | mixed | 1024 | 16 | 64 | 26.6 | 2,031,749 | 0.431 | 1.815 | ok |
