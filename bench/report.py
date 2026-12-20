#!/usr/bin/env python3
"""Summarize the raw output of bench/run.sh into summary.csv / summary.md.

Usage:
    bench/report.py <run_dir> [--baseline <run_dir>] [--debug]

Parsing conventions (the parsers cannot be calibrated when the load tools are
not installed locally; use --debug on the first run to verify):
  - memtier_benchmark: read the "Totals" line of the text output and take the
    last 8 columns:
      ops/s, hits/s, misses/s, avg, p50, p99, p99.9, KB/s
  - redis-benchmark --csv: every line after the first is
      test, rps, avg_ms, min, p50, p95, p99, max
"""

from __future__ import annotations

import csv
import os
import sys

FIELDS = [
    "id", "server", "tool", "test", "data_size", "pipeline",
    "connections", "client_cpu_pct", "client_thread_cpu_pct",
    "rps", "p50_ms", "p99_ms", "p999_ms", "status",
]

# Rows whose load generator saturated a client thread are not valid server
# results. The per-thread figure is process CPU divided by the number of
# generator threads, so each value is a share of one core.
MAX_CLIENT_CPU_PCT = 80.0


def parse_memtier(path: str) -> dict | None:
    try:
        text = open(path, encoding="utf-8", errors="replace").read()
    except OSError:
        return None
    for line in text.splitlines():
        s = line.strip()
        if not s.startswith("Totals"):
            continue
        parts = s.split()
        if len(parts) < 9:
            continue
        tail = parts[-8:]
        try:
            return {
                "rps": float(tail[0]),
                "p50_ms": float(tail[4]),
                "p99_ms": float(tail[5]),
                "p999_ms": float(tail[6]),
            }
        except ValueError:
            continue
    return None


def parse_redis_benchmark(path: str, want_test: str) -> dict | None:
    rows = []
    try:
        with open(path, encoding="utf-8", errors="replace", newline="") as fh:
            for row in csv.reader(fh):
                if len(row) >= 8 and row[0].lower() != "test":
                    rows.append(row)
    except OSError:
        return None
    if not rows:
        return None
    wanted = {"get": "get", "set": "set"}.get(want_test.lower())
    chosen = rows[0]
    if wanted:
        for row in rows:
            if row[0].lower() == wanted:
                chosen = row
                break
    try:
        return {
            "rps": float(chosen[1]),
            "p50_ms": float(chosen[4]),
            "p99_ms": float(chosen[6]),
            "p999_ms": "",
        }
    except ValueError:
        return None


def read_manifest(run_dir: str) -> list[dict]:
    path = os.path.join(run_dir, "manifest.tsv")
    if not os.path.exists(path):
        sys.exit(f"manifest not found: {path}")
    with open(path, encoding="utf-8") as fh:
        reader = csv.DictReader(fh, delimiter="\t")
        return list(reader)


def summarize(run_dir: str, debug: bool) -> list[dict]:
    out = []
    for entry in read_manifest(run_dir):
        raw = entry.get("raw", "")
        row = {k: entry.get(k, "") for k in FIELDS}
        row["status"] = "ok"

        if raw == "FAILED" or not os.path.exists(raw):
            row["status"] = "failed"
            out.append(row)
            continue

        if entry["tool"] == "memtier":
            parsed = parse_memtier(raw)
        else:
            parsed = parse_redis_benchmark(raw, entry.get("test", ""))

        if parsed is None:
            row["status"] = "unparsed"
            out.append(row)
            if debug:
                print(f"[warn] cannot parse {raw}", file=sys.stderr)
            continue

        row.update({k: parsed.get(k, "") for k in ("rps", "p50_ms", "p99_ms", "p999_ms")})
        try:
            thread_cpu = float(row.get("client_thread_cpu_pct") or "")
        except ValueError:
            thread_cpu = None
        if thread_cpu is not None and thread_cpu > MAX_CLIENT_CPU_PCT:
            row["status"] = "void"
        out.append(row)
        if debug:
            print(f"[ok] {entry['id']}: {parsed}", file=sys.stderr)
    return out


def load_summary(run_dir: str) -> dict:
    path = os.path.join(run_dir, "summary.csv")
    if not os.path.exists(path):
        return {}
    with open(path, encoding="utf-8") as fh:
        return {(r["id"], r["server"]): r for r in csv.DictReader(fh)}


def write_csv(rows: list[dict], run_dir: str) -> str:
    path = os.path.join(run_dir, "summary.csv")
    with open(path, "w", encoding="utf-8", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=FIELDS)
        writer.writeheader()
        writer.writerows(rows)
    return path


def write_markdown(rows: list[dict], baseline: dict, run_dir: str) -> str:
    has_baseline = bool(baseline)
    header = ("| id | server | test | size | pipe | conns | client CPU %/thread "
              "| ops/s | p50 ms | p99 ms | status |")
    sep = "|---|---|---|---|---|---|---|---|---|---|---|"
    if has_baseline:
        header += " vs baseline |"
        sep += "---|"

    lines = [header, sep]
    for r in rows:
        rps = r["rps"]
        if r["status"] in ("failed", "unparsed"):
            lines.append(f"| {r['id']} | {r['server']} | {r['test']} | {r['data_size']} | "
                         f"{r['pipeline']} | {r['connections']} | — | — | — | — | "
                         f"{r['status']} |"
                         + (" — |" if has_baseline else ""))
            continue
        cells = [
            r["id"], r["server"], r["test"], str(r["data_size"]),
            str(r["pipeline"]), str(r["connections"]),
            f"{r['client_thread_cpu_pct']}" if r["client_thread_cpu_pct"] != "" else "—",
            f"{rps:,.0f}" if rps != "" else "—",
            f"{r['p50_ms']}" if r["p50_ms"] != "" else "—",
            f"{r['p99_ms']}" if r["p99_ms"] != "" else "—",
            r["status"],
        ]
        line = "| " + " | ".join(cells) + " |"
        if has_baseline:
            base = baseline.get((r["id"], "redis"))
            if base and base.get("rps") and rps:
                line += f" {rps / float(base['rps']):.2f}× |"
            else:
                line += " — |"
        lines.append(line)

    path = os.path.join(run_dir, "summary.md")
    with open(path, "w", encoding="utf-8") as fh:
        fh.write("# Benchmark summary\n\n")
        fh.write(f"run: `{run_dir}`\n\n")
        fh.write("\n".join(lines) + "\n")
        bad = [r["id"] for r in rows if r["status"] in ("failed", "unparsed")]
        if bad:
            fh.write("\nNo data:" + ", ".join(f"`{b}`" for b in bad) + "\n")
        void = [r["id"] for r in rows if r["status"] == "void"]
        if void:
            fh.write(f"\nVoid (client CPU above {MAX_CLIENT_CPU_PCT:g}% per thread):"
                     + ", ".join(f"`{b}`" for b in void) + "\n")
    return path


def main() -> None:
    args = sys.argv[1:]
    if not args:
        sys.exit(__doc__)
    run_dir = args[0]
    baseline_dir = None
    debug = False
    i = 1
    while i < len(args):
        if args[i] == "--baseline" and i + 1 < len(args):
            baseline_dir = args[i + 1]
            i += 2
        elif args[i] == "--debug":
            debug = True
            i += 1
        else:
            sys.exit(f"unknown argument: {args[i]}")

    rows = summarize(run_dir, debug)
    csv_path = write_csv(rows, run_dir)
    baseline = load_summary(baseline_dir) if baseline_dir else {}
    md_path = write_markdown(rows, baseline, run_dir)

    print(f"summary: {csv_path}")
    print(f"markdown: {md_path}")
    bad = [r["id"] for r in rows if r["status"] in ("failed", "unparsed")]
    if bad:
        print(f"warning: {len(bad)} scenarios produced no data ({', '.join(bad)})", file=sys.stderr)
    void = [r["id"] for r in rows if r["status"] == "void"]
    if void:
        print(f"warning: {len(void)} scenarios are void (client CPU > "
              f"{MAX_CLIENT_CPU_PCT:g}% per thread): {', '.join(void)}", file=sys.stderr)


if __name__ == "__main__":
    main()
