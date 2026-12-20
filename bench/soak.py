#!/usr/bin/env python3
"""Mixed-load soak test for chilux.

Runs a deterministic mixed workload (reads, writes, expiries, deletes, counters,
multi-key reads, scans, pings) against a running server, verifies every reply, and
samples the server's resident set size (RSS) at a fixed interval. On exit it prints a
summary and checks the release gates:

  * zero errors (connection errors and unexpected error replies), and
  * RSS slope below --max-slope MB/hour (default 1.0).

The workload is driven by asyncio streams with pipelining and a raw RESP parser so it
has no third-party dependencies. Example:

  chilux --port 6390 &
  python3 bench/soak.py --port 6390 --rss-pid $! --duration 600 --output soak.json
"""

from __future__ import annotations

import argparse
import asyncio
import json
import math
import random
import subprocess
import sys
import time
from pathlib import Path

WRITE_PROB = 0.35
DELETE_PROB = 0.05
EXPIRE_PROB = 0.05
INCR_PROB = 0.08
MGET_PROB = 0.07
SCAN_PROB = 0.02
TTL_PROB = 0.08
APPEND_PROB = 0.05
EXISTS_PROB = 0.05
PING_PROB = 0.05


class ReplyError(Exception):
    """A server returned an error reply or a malformed reply."""


class RespParser:
    """Incremental RESP2/RESP3 reply parser over an asyncio StreamReader."""

    def __init__(self, reader: asyncio.StreamReader) -> None:
        self._reader = reader

    async def _line(self) -> bytes:
        line = await self._reader.readuntil(b"\r\n")
        return line[:-2]

    async def _bulk(self, length: int) -> bytes | None:
        if length < 0:
            return None
        data = await self._reader.readexactly(length + 2)
        return data[:-2]

    async def reply(self):
        line = await self._line()
        if not line:
            raise ReplyError("empty line")
        kind = line[:1]
        rest = line[1:]
        if kind in (b"+", b":"):
            return rest
        if kind == b"-":
            raise ReplyError(rest.decode("utf-8", "replace"))
        if kind == b"$":
            return await self._bulk(int(rest))
        if kind in (b"*", b"~", b">"):
            n = int(rest)
            if n < 0:
                return None
            return [await self.reply() for _ in range(n)]
        if kind == b"%":
            n = int(rest)
            if n < 0:
                return None
            out = {}
            for _ in range(n):
                key = await self.reply()
                out[key] = await self.reply()
            return out
        if kind == b"_":
            return None
        if kind == b"#":
            return rest == b"t"
        if kind == b",":
            return float(rest)
        raise ReplyError(f"unknown reply type {kind!r}")


def encode(args: list[bytes]) -> bytes:
    out = [b"*%d\r\n" % len(args)]
    for arg in args:
        out.append(b"$%d\r\n" % len(arg))
        out.append(arg)
        out.append(b"\r\n")
    return b"".join(out)


class Counters:
    def __init__(self) -> None:
        self.ops = 0
        self.errors = 0
        self.error_samples: list[str] = []
        self.bytes_in = 0
        self.bytes_out = 0

    def fail(self, message: str) -> None:
        self.errors += 1
        if len(self.error_samples) < 20:
            self.error_samples.append(message)


def make_command(rng: random.Random, keyspace: int, value_size: int) -> list[bytes]:
    roll = rng.random()
    key = b"soak:" + str(rng.randrange(keyspace)).encode()
    if roll < PING_PROB:
        return [b"PING"]
    if roll < PING_PROB + WRITE_PROB:
        value = rng.randbytes(value_size)
        if rng.random() < 0.15:
            ttl = str(rng.randrange(1, 3600)).encode()
            return [b"SET", key, value, b"EX", ttl]
        return [b"SET", key, value]
    if roll < PING_PROB + WRITE_PROB + EXPIRE_PROB:
        return [b"EXPIRE", key, str(rng.randrange(1, 3600)).encode()]
    if roll < PING_PROB + WRITE_PROB + EXPIRE_PROB + DELETE_PROB:
        return [b"DEL", key]
    if roll < PING_PROB + WRITE_PROB + EXPIRE_PROB + DELETE_PROB + INCR_PROB:
        return [b"INCR", b"soak:counter:" + str(rng.randrange(64)).encode()]
    if roll < PING_PROB + WRITE_PROB + EXPIRE_PROB + DELETE_PROB + INCR_PROB + MGET_PROB:
        keys = [b"soak:" + str(rng.randrange(keyspace)).encode() for _ in range(rng.randrange(1, 9))]
        return [b"MGET", *keys]
    if roll < (
        PING_PROB + WRITE_PROB + EXPIRE_PROB + DELETE_PROB + INCR_PROB + MGET_PROB + SCAN_PROB
    ):
        cursor = b"0" if rng.random() < 0.7 else str(rng.randrange(1 << 20)).encode()
        return [b"SCAN", cursor, b"COUNT", str(rng.randrange(1, 100)).encode()]
    if roll < (
        PING_PROB
        + WRITE_PROB
        + EXPIRE_PROB
        + DELETE_PROB
        + INCR_PROB
        + MGET_PROB
        + SCAN_PROB
        + TTL_PROB
    ):
        return [b"TTL", key]
    if roll < (
        PING_PROB
        + WRITE_PROB
        + EXPIRE_PROB
        + DELETE_PROB
        + INCR_PROB
        + MGET_PROB
        + SCAN_PROB
        + TTL_PROB
        + APPEND_PROB
    ):
        return [b"APPEND", key, rng.randbytes(rng.randrange(1, 16))]
    if roll < (
        PING_PROB
        + WRITE_PROB
        + EXPIRE_PROB
        + DELETE_PROB
        + INCR_PROB
        + MGET_PROB
        + SCAN_PROB
        + TTL_PROB
        + APPEND_PROB
        + EXISTS_PROB
    ):
        return [b"EXISTS", key]
    return [b"GET", key]


async def worker(
    host: str,
    port: int,
    worker_id: int,
    stop: asyncio.Event,
    counters: Counters,
    args: argparse.Namespace,
) -> None:
    rng = random.Random(args.seed + worker_id * 7919)
    while not stop.is_set():
        try:
            reader, writer = await asyncio.wait_for(
                asyncio.open_connection(host, port), timeout=5
            )
        except Exception as exc:  # noqa: BLE001
            counters.fail(f"connect: {exc!r}")
            await asyncio.sleep(0.1)
            continue
        parser = RespParser(reader)
        try:
            while not stop.is_set():
                batch = [
                    make_command(rng, args.keyspace, args.value_size)
                    for _ in range(args.pipeline)
                ]
                payload = b"".join(encode(cmd) for cmd in batch)
                writer.write(payload)
                await writer.drain()
                counters.bytes_out += len(payload)
                for cmd in batch:
                    try:
                        await parser.reply()
                    except asyncio.IncompleteReadError as exc:
                        raise ConnectionError("server closed connection") from exc
                    counters.ops += 1
                if args.rate > 0:
                    await asyncio.sleep(len(batch) / args.rate)
        except Exception as exc:  # noqa: BLE001
            counters.fail(f"worker {worker_id}: {exc!r}")
        finally:
            writer.close()
            try:
                await writer.wait_closed()
            except Exception:  # noqa: BLE001
                pass


async def sample_rss(pid: int) -> int:
    """Return resident set size of `pid` in KiB."""
    proc = await asyncio.create_subprocess_exec(
        "ps",
        "-o",
        "rss=",
        "-p",
        str(pid),
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.DEVNULL,
    )
    out, _ = await proc.communicate()
    if proc.returncode != 0 or not out.strip():
        raise RuntimeError(f"cannot read RSS for pid {pid}")
    return int(out.strip().split()[0])


def resolve_pid(requested: int) -> int:
    if requested > 0:
        return requested
    proc = subprocess.run(
        ["pgrep", "-x", "chilux"], capture_output=True, text=True, check=False
    )
    pids = [int(line) for line in proc.stdout.split() if line.strip().isdigit()]
    if not pids:
        raise SystemExit("soak.py: no chilux process found; pass --rss-pid")
    return pids[-1]


def linear_slope_mb_per_hour(samples: list[tuple[float, float]]) -> float:
    """Least-squares slope of RSS (MiB) against time (seconds), returned in MiB/hour."""
    n = len(samples)
    if n < 2:
        return 0.0
    mean_t = sum(t for t, _ in samples) / n
    mean_m = sum(m for _, m in samples) / n
    num = sum((t - mean_t) * (m - mean_m) for t, m in samples)
    den = sum((t - mean_t) ** 2 for t, _ in samples)
    if den == 0:
        return 0.0
    return num / den * 3600.0


async def run(args: argparse.Namespace) -> int:
    pid = resolve_pid(args.rss_pid)
    counters = Counters()
    stop = asyncio.Event()
    samples: list[tuple[float, float]] = []
    start = time.monotonic()

    # Warm up briefly so the initial allocations are not counted as growth.
    if args.warmup > 0:
        print(f"soak: warmup {args.warmup:.1f}s ...", flush=True)
        warm_stop = asyncio.Event()
        warm_counters = Counters()
        warm_tasks = [
            asyncio.create_task(
                worker(args.host, args.port, i, warm_stop, warm_counters, args)
            )
            for i in range(args.clients)
        ]
        await asyncio.sleep(args.warmup)
        warm_stop.set()
        await asyncio.gather(*warm_tasks, return_exceptions=True)
        if warm_counters.errors:
            print(f"soak: warmup errors: {warm_counters.errors}", flush=True)
        start = time.monotonic()

    tasks = [
        asyncio.create_task(worker(args.host, args.port, i, stop, counters, args))
        for i in range(args.clients)
    ]

    last_report = start
    while time.monotonic() - start < args.duration:
        await asyncio.sleep(min(args.interval, max(0.0, args.duration - (time.monotonic() - start))))
        elapsed = time.monotonic() - start
        try:
            rss = await sample_rss(pid)
        except Exception as exc:  # noqa: BLE001
            print(f"soak: RSS sample failed: {exc}", flush=True)
            continue
        samples.append((elapsed, rss / 1024.0))
        if time.monotonic() - last_report >= args.report_interval:
            last_report = time.monotonic()
            print(
                f"soak: t={elapsed:6.1f}s ops={counters.ops} errors={counters.errors} "
                f"rss={rss / 1024.0:.1f}MiB",
                flush=True,
            )

    stop.set()
    await asyncio.gather(*tasks, return_exceptions=True)
    elapsed = time.monotonic() - start

    # Drop the first sample if enough remain, to avoid counting warmup transients.
    stable = samples[1:] if len(samples) > 8 else samples
    slope = linear_slope_mb_per_hour(stable)
    rss_first = stable[0][1] if stable else float("nan")
    rss_last = stable[-1][1] if stable else float("nan")

    summary = {
        "host": args.host,
        "port": args.port,
        "pid": pid,
        "elapsed_s": round(elapsed, 3),
        "clients": args.clients,
        "pipeline": args.pipeline,
        "keyspace": args.keyspace,
        "value_size": args.value_size,
        "seed": args.seed,
        "ops": counters.ops,
        "ops_per_sec": round(counters.ops / elapsed, 1) if elapsed > 0 else 0.0,
        "errors": counters.errors,
        "error_samples": counters.error_samples,
        "rss_first_mib": round(rss_first, 3),
        "rss_last_mib": round(rss_last, 3),
        "rss_slope_mib_per_hour": round(slope, 4),
        "max_slope_mib_per_hour": args.max_slope,
        "samples": [[round(t, 3), round(rss, 3)] for t, rss in samples],
        "pass": counters.errors == 0 and math.isfinite(slope) and slope < args.max_slope,
    }

    if args.output:
        Path(args.output).write_text(json.dumps(summary, indent=2) + "\n")
    print(
        f"soak: {summary['ops']} ops in {summary['elapsed_s']}s "
        f"({summary['ops_per_sec']} ops/s), errors={summary['errors']}, "
        f"RSS {summary['rss_first_mib']} -> {summary['rss_last_mib']} MiB, "
        f"slope {summary['rss_slope_mib_per_hour']} MiB/h "
        f"(limit {summary['max_slope_mib_per_hour']} MiB/h): "
        f"{'PASS' if summary['pass'] else 'FAIL'}",
        flush=True,
    )
    for sample in counters.error_samples:
        print(f"soak: error sample: {sample}", flush=True)
    return 0 if summary["pass"] else 1


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=6379)
    parser.add_argument("--duration", type=float, default=60.0, help="measurement seconds")
    parser.add_argument("--warmup", type=float, default=5.0, help="warmup seconds")
    parser.add_argument("--clients", type=int, default=8)
    parser.add_argument("--pipeline", type=int, default=8)
    parser.add_argument("--rate", type=float, default=0.0, help="per-client ops/s limit (0 = unlimited)")
    parser.add_argument("--keyspace", type=int, default=10000)
    parser.add_argument("--value-size", type=int, default=64)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--interval", type=float, default=5.0, help="RSS sample interval (s)")
    parser.add_argument("--report-interval", type=float, default=30.0)
    parser.add_argument("--rss-pid", type=int, default=0, help="server pid (0 = auto-detect)")
    parser.add_argument("--max-slope", type=float, default=1.0, help="RSS slope limit in MiB/hour")
    parser.add_argument("--output", default="", help="write a JSON summary here")
    args = parser.parse_args()
    return asyncio.run(run(args))


if __name__ == "__main__":
    sys.exit(main())
