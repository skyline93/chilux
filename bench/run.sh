#!/usr/bin/env bash
# Run the scenarios in bench/matrix.tsv, keep the raw tool output in a run
# directory, and summarize it with report.py.
#
# Usage:
#   bench/run.sh                          # all scenarios, hitting Redis on 127.0.0.1:6379
#   bench/run.sh --server redis           # only rows whose server column names that server
#   bench/run.sh --target chilux          # point every matrix row at chilux (CHILUX_* address)
#   bench/run.sh --only base-get          # only rows whose id matches the regex
#   bench/run.sh --duration 10            # override the measurement time (useful for smoke runs)
#   bench/run.sh --dry-run                # print the commands without running them
#
# Server addresses (environment):
#   REDIS_HOST=127.0.0.1 REDIS_PORT=6379 CHILUX_HOST=127.0.0.1 CHILUX_PORT=6379
#
# Performance numbers are only meaningful on a dedicated Linux benchmark host. Running on
# macOS only proves that the harness works. Every run also records the load generator's CPU
# time; report.py marks rows above 80% client CPU per generator thread as void.

set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
MATRIX="$ROOT/bench/matrix.tsv"
OUT=""
ONLY=""
SERVER_FILTER=""
TARGET=""
DURATION_OVERRIDE=""
DRY_RUN=0

REDIS_HOST="${REDIS_HOST:-127.0.0.1}"
REDIS_PORT="${REDIS_PORT:-6379}"
CHILUX_HOST="${CHILUX_HOST:-127.0.0.1}"
CHILUX_PORT="${CHILUX_PORT:-6379}"

while [[ $# -gt 0 ]]; do
  case "$1" in
    --matrix)   MATRIX="$2"; shift 2 ;;
    --out)      OUT="$2"; shift 2 ;;
    --only)     ONLY="$2"; shift 2 ;;
    --server)   SERVER_FILTER="$2"; shift 2 ;;
    --target)   TARGET="$2"; shift 2 ;;
    --duration) DURATION_OVERRIDE="$2"; shift 2 ;;
    --dry-run)  DRY_RUN=1; shift ;;
    -h|--help)  sed -n '2,19p' "$0" | sed 's/^# \{0,1\}//'; exit 0 ;;
    *) echo "unknown argument: $1" >&2; exit 2 ;;
  esac
done

[[ -f "$MATRIX" ]] || { echo "matrix not found: $MATRIX" >&2; exit 2; }

# ── Preflight ───────────────────────────────────────────────────────────
# The file starts with a comment block, so header rows cannot be skipped by
# line number alone.
methods="$(awk -F'\t' '$1 != "id" && $1 !~ /^#/ && NF > 1 {print $2}' "$MATRIX" | sort -u)"
missing=0
for tool in $methods; do
  case "$tool" in
    memtier)
      command -v memtier_benchmark >/dev/null 2>&1 || {
        echo "missing memtier_benchmark" >&2
        echo "  macOS: brew install memtier_benchmark" >&2
        echo "  Ubuntu: sudo apt install memtier-benchmark (or build from source)" >&2
        missing=1
      } ;;
    redis-benchmark)
      command -v redis-benchmark >/dev/null 2>&1 || {
        echo "missing redis-benchmark" >&2
        echo "  macOS: brew install redis" >&2
        missing=1
      } ;;
    *) echo "unknown tool: $tool" >&2; missing=1 ;;
  esac
done
if [[ $missing -eq 1 && $DRY_RUN -eq 0 ]]; then
  exit 1
fi

RUN_ID="$(date +%Y%m%d-%H%M%S)"
OUT="${OUT:-$ROOT/bench/results/$RUN_ID}"
MANIFEST="$OUT/manifest.tsv"

if [[ $DRY_RUN -eq 0 ]]; then
  mkdir -p "$OUT"
  {
    echo "run_id: $RUN_ID"
    echo "date: $(date -u +%Y-%m-%dT%H:%M:%SZ)"
    echo "host: $(hostname)"
    echo "uname: $(uname -srm)"
    echo "rustc: $(rustc --version 2>/dev/null || echo n/a)"
    echo "matrix: $MATRIX"
    echo "redis: $REDIS_HOST:$REDIS_PORT"
    echo "chilux: $CHILUX_HOST:$CHILUX_PORT"
    echo "memtier: $(memtier_benchmark --version 2>/dev/null | head -1 || echo n/a)"
  } > "$OUT/meta.txt"
  printf 'id\ttool\tserver\ttest\tdata_size\tpipeline\tconnections\tseconds\tclient_cpu_pct\tclient_thread_cpu_pct\traw\n' > "$MANIFEST"
fi

# ── Main loop ───────────────────────────────────────────────────────────
ran=0
skipped=0
db_size=""

while IFS=$'\t' read -r id tool server test ratio data_size pipeline threads clients key_max key_pattern seconds notes; do
  [[ -z "${id:-}" ]] && continue
  [[ "$id" == "id" || "$id" == \#* ]] && continue

  if [[ -n "$ONLY" && ! "$id" =~ $ONLY ]]; then skipped=$((skipped+1)); continue; fi
  if [[ -n "$SERVER_FILTER" && "$server" != "$SERVER_FILTER" ]]; then skipped=$((skipped+1)); continue; fi
  # --target overrides the server column, so one matrix can be pointed at either server
  # without duplicating it.
  [[ -n "$TARGET" ]] && server="$TARGET"

  case "$server" in
    redis) host="$REDIS_HOST"; port="$REDIS_PORT" ;;
    chilux) host="$CHILUX_HOST"; port="$CHILUX_PORT" ;;
    *) echo "unknown server: $server (row $id)" >&2; exit 2 ;;
  esac

  [[ -n "$DURATION_OVERRIDE" ]] && seconds="$DURATION_OVERRIDE"

  dir="$OUT/$id"
  raw="$dir/raw.txt"

  # GET and mixed scenarios must run against a database preloaded with this scenario's value
  # size; otherwise the reads miss, or they hit values of another size left by an earlier SET
  # scenario. db_size tracks the value size currently in the database, and a size change
  # flushes and reloads (the preload only writes SETs and is not reported).
  if [[ "$tool" == "memtier" && ( "$test" == "get" || "$test" == "mixed" ) && "$db_size" != "$data_size" ]]; then
    preload_cmd=(memtier_benchmark
      -s "$host" -p "$port"
      --protocol redis
      --threads "$threads" --clients "$clients"
      --pipeline "$pipeline"
      --data-size "$data_size"
      --key-maximum "$key_max"
      --key-pattern P:P
      --test-time 15
      --hide-histogram
      --ratio 1:0)
    if [[ $DRY_RUN -eq 1 ]]; then
      printf '[preload %sB] %s\n' "$data_size" "${preload_cmd[*]}"
    else
      # Flush before changing the value size, so a 10 KB dataset cannot leak into later
      # scenarios.
      if command -v redis-cli >/dev/null 2>&1; then
        redis-cli -h "$host" -p "$port" flushall >/dev/null 2>&1 || true
      fi
      echo "  ~ preload ${data_size}B values"
      "${preload_cmd[@]}" > "$OUT/_preload-$data_size.txt" 2>&1 || true
    fi
    db_size="$data_size"
  fi

  if [[ "$tool" == "memtier" ]]; then
    total_conns=$((threads * clients))
    cmd=(memtier_benchmark
      -s "$host" -p "$port"
      --protocol redis
      --threads "$threads" --clients "$clients"
      --pipeline "$pipeline"
      --data-size "$data_size"
      --key-maximum "$key_max"
      --key-pattern "$key_pattern"
      --test-time "$seconds"
      --hide-histogram
      --print-percentiles 50,99,99.9)
    case "$test" in
      get)   cmd+=(--ratio 0:1) ;;
      set)   cmd+=(--ratio 1:0) ;;
      mixed) cmd+=(--ratio "${ratio:-1:1}") ;;
      *) echo "unknown test: $test (row $id)" >&2; exit 2 ;;
    esac
  else
    total_conns="$clients"
    # redis-benchmark has no time-based mode; it uses a fixed request count and ignores the
    # seconds column.
    rb_test="$test"
    [[ "$test" == "mixed" ]] && rb_test="get,set"
    cmd=(redis-benchmark
      -h "$host" -p "$port"
      -n 1000000 -c "$clients" -P "$pipeline" -d "$data_size"
      -t "$rb_test" --csv)
  fi

  if [[ $DRY_RUN -eq 1 ]]; then
    printf '[%s] %s\n' "$id" "${cmd[*]}"
    if [[ "$tool" == "memtier" && "$test" == "set" ]]; then db_size="$data_size"; fi
    ran=$((ran+1))
    continue
  fi

  echo "> $id  ($server $host:$port, ${seconds}s)"
  mkdir -p "$dir"
  # The load generator's CPU is measured with bash's time keyword: user+sys
  # seconds over real seconds, where 100 is one full core. Dividing by the
  # generator's thread count gives the per-thread share reported by the rule
  # below; a thread above 80% means the client, not the server, is the limit.
  TIMEFORMAT=$'real %3R\nuser %3U\nsys %3S'
  run_ok=0
  if { time "${cmd[@]}" > "$raw" 2>&1; } 2> "$dir/time.txt"; then run_ok=1; fi
  if [[ $run_ok -eq 0 ]]; then
    echo "  failed, see $raw" >&2
    printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n' \
      "$id" "$tool" "$server" "$test" "$data_size" "$pipeline" "$total_conns" "$seconds" "" "" "FAILED" >> "$MANIFEST"
    continue
  fi
  client_cpu="$(awk '
    $1 == "real" { real = $2 }
    $1 == "user" { user = $2 }
    $1 == "sys"  { sys = $2 }
    END { if (real > 0) printf "%.1f", (user + sys) / real * 100 }
  ' "$dir/time.txt")"
  if [[ "$tool" == "memtier" ]]; then gen_threads="$threads"; else gen_threads=1; fi
  thread_cpu="$(awk -v cpu="$client_cpu" -v t="$gen_threads" \
    'BEGIN { if (t > 0) printf "%.1f", cpu / t }')"
  if [[ -n "$thread_cpu" ]] && awk -v cpu="$thread_cpu" 'BEGIN { exit !(cpu > 80) }'; then
    echo "  client CPU ${thread_cpu}% per thread (>80%: result is void)" >&2
  fi
  printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n' \
    "$id" "$tool" "$server" "$test" "$data_size" "$pipeline" "$total_conns" "$seconds" "$client_cpu" "$thread_cpu" "$raw" >> "$MANIFEST"
  if [[ "$tool" == "memtier" && "$test" == "set" ]]; then db_size="$data_size"; fi
  ran=$((ran+1))
done < "$MATRIX"

echo
echo "ran $ran scenarios, skipped $skipped."
if [[ $DRY_RUN -eq 0 && $ran -eq 0 ]]; then
  # A filter that matches nothing usually means a typo or the wrong flag
  # (--server filters the matrix's server column; --target repoints every row).
  echo "no scenarios matched; check --only/--server/--target" >&2
  exit 1
fi

if [[ $DRY_RUN -eq 0 && $ran -gt 0 ]]; then
  echo "results: $OUT"
  if command -v python3 >/dev/null 2>&1; then
    python3 "$ROOT/bench/report.py" "$OUT"
  else
    echo "python3 not available; skipping the summary, raw output is in $OUT"
  fi
fi
