#!/usr/bin/env bash
# Run a pinned subset of the upstream Redis TCL test suite against chilux.
#
# The Redis source is fetched from GitHub into a cache directory (target/), and
# the server shim in this directory is installed as `src/redis-server`. Only
# single-instance, no-persistence units that match chilux's command set are
# run; see docs/compatibility.md for the list and the skip file.
#
# Usage: tests/tcl/run.sh [unit ...]
# Environment:
#   CHILUX_BIN  path to the chilux binary (default: target/release/chilux)
#   REDIS_TCL_CACHE  cache directory for the Redis source (default: target/redis-tcl)
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$HERE/../.." && pwd)"
REDIS_VERSION="7.2.5"
REDIS_SHA256="98a8502a2e902d2a9785ef46a69a5f8d5e24cbf9ea3ae4d845afcfc6778aa783"
CACHE="${REDIS_TCL_CACHE:-$ROOT/target/redis-tcl}"
SRC="$CACHE/redis-$REDIS_VERSION"
CHILUX_BIN="${CHILUX_BIN:-$ROOT/target/release/chilux}"

if [[ $# -gt 0 ]]; then
  UNITS=("$@")
else
  UNITS=(unit/quit unit/type/incr unit/expire)
fi

if [[ ! -x "$CHILUX_BIN" ]]; then
  echo "chilux binary not found: $CHILUX_BIN (cargo build --release -p chilux-server)" >&2
  exit 2
fi
if ! command -v tclsh >/dev/null 2>&1; then
  echo "tclsh is required (apt install tcl / brew install tcl-tk)" >&2
  exit 2
fi

if [[ ! -f "$SRC/tests/test_helper.tcl" ]]; then
  # A cache directory can be left half-populated (a cancelled extraction or a
  # restored CI cache); start from a clean extraction.
  rm -rf "$SRC"
  mkdir -p "$CACHE"
  archive="$CACHE/redis-$REDIS_VERSION.tar.gz"
  verify() {
    if command -v sha256sum >/dev/null 2>&1; then
      echo "$REDIS_SHA256  $archive" | sha256sum -c - >/dev/null 2>&1
    else
      echo "$REDIS_SHA256  $archive" | shasum -a 256 -c - >/dev/null 2>&1
    fi
  }
  if [[ ! -f "$archive" ]] || ! verify; then
    echo "fetching Redis $REDIS_VERSION test suite"
    rm -f "$archive"
    curl -fsSL --retry 3 -o "$archive" \
      "https://github.com/redis/redis/archive/refs/tags/$REDIS_VERSION.tar.gz"
    verify
  fi
  rm -rf "$SRC"
  tar -xzf "$archive" -C "$CACHE"
fi

cp "$HERE/redis-server" "$SRC/src/redis-server"
chmod +x "$SRC/src/redis-server"

cd "$SRC"
status=0
for unit in "${UNITS[@]}"; do
  echo "=== upstream redis test: $unit"
  log="$CACHE/${unit//\//-}.log"
  if ! CHILUX_BIN="$CHILUX_BIN" tclsh tests/test_helper.tcl \
      --single "$unit" --clients 1 --singledb --skipfile "$HERE/skipfile.txt" \
      >"$log" 2>&1; then
    cat "$log"
    status=1
    continue
  fi
  if ! grep -q "All tests passed without errors" "$log"; then
    cat "$log"
    status=1
    continue
  fi
  tail -n 12 "$log" | sed -n '/done\]/p'
done
exit "$status"
