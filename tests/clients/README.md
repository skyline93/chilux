# Client smoke tests

These scripts verify that common Redis client libraries can connect to chilux, negotiate
both RESP2 and RESP3 (where the library supports it), and run the basic string, TTL,
multi-key, scan, info and pipeline operations.

| Directory | Library | Requirement |
|---|---|---|
| `python/` | `redis-py` | Python 3 with `venv` (the runner creates `.venv` and installs `requirements.txt`) |
| `go/` | `go-redis/v9` | Go 1.22+ (modules are downloaded on first run) |
| `node/` | `node-redis` v5 | Node.js 18+ (dependencies are installed on first run) |
| `java/` | `jedis` 5 | JDK 17+ and `curl` (jars are downloaded from Maven Central on first run) |

Run all clients against a freshly started `target/release/chilux`:

```bash
tests/clients/run.sh
```

Run against an already running server:

```bash
CHILUX_HOST=127.0.0.1 CHILUX_PORT=6379 tests/clients/run.sh --external python go
```

Environment overrides:

- `CHILUX_BIN` — server binary to launch (default `target/release/chilux`)
- `CHILUX_HOST`, `CHILUX_PORT` — listen address for the launched server (default
  `127.0.0.1:16379`)
- `MAVEN_MIRROR` — Maven repository base URL for the Java dependencies

Downloaded dependencies (`.venv`, `node_modules`, `.jars`) are local build artifacts and
are ignored by git.
