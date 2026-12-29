# Compatibility with Redis

chilux speaks RESP2/RESP3 and implements a focused subset of the Redis command
set: strings, expiry and keyspace commands, administrative and replication
commands. See [commands.md](commands.md) for the complete list. Commands that
are not implemented answer `ERR unknown command`, like Redis does for a command
it does not know.

## Deviations from Redis

| Command | Difference |
|---|---|
| `WAIT` on a replica | Redis refuses the command with an error; chilux answers with the number of downstream replicas, which is `0` because cascading is out of scope. The behaviour on a master matches Redis. |

## Upstream Redis test suite

A subset of the upstream Redis TCL test suite runs against chilux in CI. The
tests come from a pinned Redis release and exercise the single-instance,
no-persistence path.

- **Redis version**: 7.2.5 (tarball checksum pinned in `tests/tcl/run.sh`).
- **Runner**: `tests/tcl/run.sh` fetches the pinned source into
  `target/redis-tcl`, installs `tests/tcl/redis-server` as `src/redis-server`,
  and runs the selected units with `tclsh tests/test_helper.tcl --single <unit>
  --clients 1 --singledb --skipfile tests/tcl/skipfile.txt`.
- **Server shim**: `tests/tcl/redis-server` translates the test configuration
  to chilux flags (port, bind, dir, persistence, auth, memory, replica
  settings), prints the two startup markers the harness waits for, and then
  replaces itself with chilux so the PID the harness tracks is the server.
- **Units**: `unit/quit`, `unit/type/incr`, `unit/expire`. They cover the
  connection lifecycle, the counter commands and the expiry family.
- **Skip list**: `tests/tcl/skipfile.txt` names the individual tests that
  depend on commands or features that are intentionally out of scope. The CI
  job fails on any test that is not in the skip list and does not pass.

Run the subset locally with:

```bash
cargo build --release -p chilux-server
tests/tcl/run.sh
```

The CLI accepts unit names as arguments to run a single unit, for example
`tests/tcl/run.sh unit/type/incr`. `CHILUX_BIN` overrides the binary and
`REDIS_TCL_CACHE` the source cache directory.

### Skipped tests and why

| Reason | Examples |
|---|---|
| Commands outside the command set | `INCRBYFLOAT`, `SETRANGE`, `COPY`, `OBJECT`, `DUMP`, `EXPIRE` options such as `NX`/`XX`/`GT`/`LT` |
| Non-string data types | tests that build a list, set, hash or sorted set to check that a string command fails on it |
| Persistence reload | tests that turn on `appendonly` / `aof-use-rdb-preamble` and reload through the journal manifest |
| Replication / master-replica wiring | tests that set `repl-ping-replica-period` or compare the stream on a replica |
| Expiry edge cases on unsupported commands | `EXPIRETIME`, `PEXPIRETIME`, overflow checks for `EXPIRE` with huge integers |
| Encoding introspection | tests that assert `OBJECT ENCODING` or `OBJECT REFCOUNT` |

The skip list is exact test names or `/regular expressions` matching test
names. Adding a test to it is a deliberate decision: the test depends on
something out of scope, and the corresponding row above says what.
