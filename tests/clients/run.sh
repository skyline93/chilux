#!/usr/bin/env bash
# Client compatibility smoke tests: redis-py, go-redis, node-redis and jedis.
#
# Usage:
#   tests/clients/run.sh                  # build/start target/release/chilux and run all clients
#   CHILUX_HOST=... CHILUX_PORT=... tests/clients/run.sh --external
#   tests/clients/run.sh python go        # run a subset
#
# Each client connects to the server, exercises PING, string commands, TTL, MGET/MSET,
# SCAN, INFO, pipelining and DEL, and cleans up its keys.
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
HERE="$ROOT/tests/clients"
PORT="${CHILUX_PORT:-16379}"
HOST="${CHILUX_HOST:-127.0.0.1}"
EXTERNAL=0
SELECTED=()

for arg in "$@"; do
    case "$arg" in
        --external) EXTERNAL=1 ;;
        python|go|node|java) SELECTED+=("$arg") ;;
        *) echo "unknown argument: $arg" >&2; exit 2 ;;
    esac
done
if [ "${#SELECTED[@]}" -eq 0 ]; then
    SELECTED=(python go node java)
fi

SERVER_PID=""
cleanup() {
    if [ -n "$SERVER_PID" ]; then
        kill "$SERVER_PID" 2>/dev/null || true
        wait "$SERVER_PID" 2>/dev/null || true
    fi
}
trap cleanup EXIT

if [ "$EXTERNAL" -eq 0 ]; then
    BIN="${CHILUX_BIN:-$ROOT/target/release/chilux}"
    if [ ! -x "$BIN" ]; then
        echo "building chilux (release)..."
        (cd "$ROOT" && cargo build --release -p chilux-server)
    fi
    "$BIN" --bind "$HOST" --port "$PORT" >/tmp/chilux-client-smoke.log 2>&1 &
    SERVER_PID=$!
    for _ in $(seq 1 100); do
        if redis-cli -h "$HOST" -p "$PORT" ping 2>/dev/null | grep -q PONG; then
            break
        fi
        if ! kill -0 "$SERVER_PID" 2>/dev/null; then
            echo "chilux exited during startup:" >&2
            cat /tmp/chilux-client-smoke.log >&2
            exit 1
        fi
        sleep 0.05
    done
else
    export CHILUX_PORT="$PORT"
fi
export CHILUX_HOST="$HOST" CHILUX_PORT="$PORT"

FAILED=0
run_client() {
    local name="$1"
    echo "== $name =="
    case "$name" in
        python)
            local venv="$HERE/python/.venv"
            if [ ! -x "$venv/bin/python" ]; then
                python3 -m venv "$venv"
                "$venv/bin/pip" install -q -r "$HERE/python/requirements.txt"
            fi
            "$venv/bin/python" "$HERE/python/smoke.py" || FAILED=1
            ;;
        go)
            (cd "$HERE/go" && go mod download && go run .) || FAILED=1
            ;;
        node)
            if [ ! -d "$HERE/node/node_modules" ]; then
                (cd "$HERE/node" && npm install --silent)
            fi
            (cd "$HERE/node" && node smoke.mjs) || FAILED=1
            ;;
        java)
            "$HERE/java/run.sh" || FAILED=1
            ;;
    esac
}

for client in "${SELECTED[@]}"; do
    run_client "$client"
done

if [ "$FAILED" -ne 0 ]; then
    echo "client smoke: FAILED" >&2
    exit 1
fi
echo "client smoke: all selected clients passed"
