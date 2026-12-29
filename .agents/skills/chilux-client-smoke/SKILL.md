---
name: chilux-client-smoke
description: Verify chilux with real Redis clients in Python, Go, Node.js and Java after protocol, command, server or packaging changes. Use before a release, after touching the parser or dispatcher, or when checking that a packaged build still works.
---

# Client smoke tests

## Run

```bash
tests/clients/run.sh                 # builds target/release/chilux, starts it, runs all four
tests/clients/run.sh python go       # subset
CHILUX_HOST=127.0.0.1 CHILUX_PORT=6379 tests/clients/run.sh --external
```

The script starts the server on port 16379 by default, waits for `redis-cli
PING`, runs each client, and kills the server on exit. Without `--external`, set
`CHILUX_BIN` to test a specific binary.

Each client covers PING, SET/GET, TTL, MGET/MSET, SCAN, INFO, pipelining and
DEL, and removes its keys.

## Dependencies

- `redis-cli` for readiness checks.
- Python virtualenv under `tests/clients/python/.venv` (created on first run).
- Node modules under `tests/clients/node/node_modules` (`npm install`).
- Go module cache (`go mod download`).
- Java: `tests/clients/java/run.sh` downloads jedis and its dependencies from
  Maven Central into `.jars/` on first run.

CI runs the same script on Ubuntu; a local failure should be reproduced there.

## Triage

- Server did not start: read `/tmp/chilux-client-smoke.log`; the script prints it
  when startup fails.
- One client fails while others pass: check its dependency install first, then
  the command it exercised.
- Port already in use: pick another port with `CHILUX_PORT`.
- Do not treat a missing dependency as a protocol failure.

## Done criteria

`client smoke: all selected clients passed` from the script, with the server log
free of errors. Record client versions when the result goes into a report.
