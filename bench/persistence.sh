#!/usr/bin/env bash
# Compare the write path under each persistence mode on the same machine and binary.
#
# Runs the existing matrix rows for the 32 B GET and 1 KB mixed scenarios against
# chilux with:
#   none       --appendonly no
#   everysec   --appendonly yes --appendfsync everysec
#   always     --appendonly yes --appendfsync always
#   no         --appendonly yes --appendfsync no
#
# Each mode gets its own data directory and run directory. Client CPU, raw tool
# output and the manifest come from bench/run.sh, so the normal validity rules
# (80% client CPU => void) apply.
#
# Usage: bench/persistence.sh [--duration SECONDS] [--threads N] [--port PORT]

set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
BIN="$ROOT/target/release/chilux"
PORT=6380
THREADS=4
DURATION=20

while [[ $# -gt 0 ]]; do
  case "$1" in
    --duration) DURATION="$2"; shift 2 ;;
    --threads) THREADS="$2"; shift 2 ;;
    --port) PORT="$2"; shift 2 ;;
    --bin) BIN="$2"; shift 2 ;;
    *) echo "unknown argument: $1" >&2; exit 2 ;;
  esac
done

[[ -x "$BIN" ]] || { echo "missing binary: $BIN (run cargo build --release)" >&2; exit 2; }

RUN_ID="$(date +%Y%m%d-%H%M%S)"
BASE="$ROOT/bench/results/persistence-$RUN_ID"
mkdir -p "$BASE"

cleanup() {
  if [[ -n "${SERVER_PID:-}" ]]; then
    kill -9 "$SERVER_PID" 2>/dev/null || true
    wait "$SERVER_PID" 2>/dev/null || true
  fi
}
trap cleanup EXIT

for mode in none everysec always no; do
  case "$mode" in
    none)     args=(--appendonly no) ;;
    everysec) args=(--appendonly yes --appendfsync everysec) ;;
    always)   args=(--appendonly yes --appendfsync always) ;;
    no)       args=(--appendonly yes --appendfsync no) ;;
  esac

  dir="$BASE/data-$mode"
  out="$BASE/$mode"
  mkdir -p "$dir"
  echo "== $mode: ${args[*]:-no persistence}"
  "$BIN" --port "$PORT" --threads "$THREADS" --dir "$dir" "${args[@]}" \
    > "$dir/server.log" 2>&1 &
  SERVER_PID=$!
  for _ in $(seq 1 100); do
    redis-cli -p "$PORT" ping >/dev/null 2>&1 && break
    sleep 0.05
  done
  redis-cli -p "$PORT" ping >/dev/null 2>&1 || {
    echo "server did not start for $mode; see $dir/server.log" >&2
    exit 1
  }

  CHILUX_PORT="$PORT" "$ROOT/bench/run.sh" \
    --target chilux \
    --only 'persist-get-32-p16|persist-mix-1k-p16' \
    --duration "$DURATION" \
    --out "$out"
  {
    echo "persistence_mode: $mode"
    echo "append_args: ${args[*]:-none}"
    echo "journal_size_bytes: $(stat -f%z "$dir/appendonly.aof" 2>/dev/null || stat -c%s "$dir/appendonly.aof" 2>/dev/null || echo 0)"
    echo "server_log: $dir/server.log"
  } >> "$out/meta.txt"
  cp "$dir/server.log" "$out/server.log"

  kill -9 "$SERVER_PID" 2>/dev/null || true
  wait "$SERVER_PID" 2>/dev/null || true
  SERVER_PID=""
done

echo
echo "results: $BASE"
for mode in none everysec always no; do
  echo "--- $mode"
  cat "$BASE/$mode/summary.md"
done
