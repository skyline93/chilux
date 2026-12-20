#!/usr/bin/env bash
# Sample the RSS and CPU of a server process, for post-mortem analysis when
# throughput meets the target but memory does not.
#
# Usage:
#   bench/collect.sh --pid 12345 --out results/server.csv
#   bench/collect.sh --pid 12345 --out cpu.csv --interval 0.5 --duration 120
#
# Output CSV: ts,rss_kb,cpu_pct
# Portable: ps rss/pcpu work on both macOS and Linux.
# Note: ts has one-second resolution, so with --interval below one second
# several rows share a timestamp; sort by row number in that case.

set -euo pipefail

pid=""
out=""
interval="1"
duration="0"

while [[ $# -gt 0 ]]; do
  case "$1" in
    --pid)      pid="$2"; shift 2 ;;
    --out)      out="$2"; shift 2 ;;
    --interval) interval="$2"; shift 2 ;;
    --duration) duration="$2"; shift 2 ;;
    -h|--help)  sed -n '2,11p' "$0" | sed 's/^# \{0,1\}//'; exit 0 ;;
    *) echo "unknown argument: $1" >&2; exit 2 ;;
  esac
done

[[ -n "$pid" && -n "$out" ]] || { echo "usage: collect.sh --pid <pid> --out <file.csv>" >&2; exit 2; }
kill -0 "$pid" 2>/dev/null || { echo "pid $pid not running" >&2; exit 1; }

mkdir -p "$(dirname "$out")"
echo "ts,rss_kb,cpu_pct" > "$out"

deadline=0
if [[ "$duration" != "0" ]]; then
  deadline=$(( $(date +%s) + duration ))
fi

while kill -0 "$pid" 2>/dev/null; do
  if [[ $deadline -ne 0 && $(date +%s) -ge $deadline ]]; then
    break
  fi
  sample="$(ps -o rss=,pcpu= -p "$pid" 2>/dev/null | awk 'NR==1 {printf "%s,%s", $1, $2}')"
  [[ -n "$sample" ]] && echo "$(date +%s),$sample" >> "$out"
  sleep "$interval"
done

echo "wrote $out ($(wc -l < "$out" | tr -d ' ') lines)"
