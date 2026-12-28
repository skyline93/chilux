#!/usr/bin/env python3
"""Measure write latency while a snapshot is written, without `fork`.

The server writes a snapshot shard by shard; this script answers two questions:

  * how long does a 1 GB snapshot take?
  * does a single-request writer see a p99 spike compared with an idle snapshot?

Usage:
    tests/persistence/snapshot_latency.py [--keys N] [--value-size BYTES]
                                          [--baseline SECONDS] [--bin PATH]

Both phases run on the same server, same machine and same day. The probe is
single-threaded and its Python overhead is included in both measurements, so
the baseline is an upper bound on the server's own idle latency. Report the
dataset size, snapshot duration and both p99 values together.
"""

from __future__ import annotations

import argparse
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import time
from pathlib import Path

from crash import Resp, free_port, kill, ROOT, wait_port_free


def start(binary: str, port: int, directory: str, threads: int) -> subprocess.Popen:
    wait_port_free(port)
    process = subprocess.Popen(
        [binary, "--port", str(port), "--threads", str(threads), "--dir", directory],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.PIPE,
    )
    deadline = time.time() + 5
    while time.time() < deadline:
        if process.poll() is not None:
            err = process.stderr.read().decode("utf-8", "replace")
            raise RuntimeError(f"server exited during startup: {err}")
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.1):
                return process
        except OSError:
            time.sleep(0.02)
    kill(process)
    raise RuntimeError("server did not start")


def preload(client: Resp, keys: int, value_size: int) -> None:
    value = "x" * value_size
    batch = 128
    done = 0
    while done < keys:
        n = min(batch, keys - done)
        commands = [("SET", f"k{done + i}", value) for i in range(n)]
        replies = client.pipeline(commands)
        if any(reply != b"OK" for reply in replies):
            raise RuntimeError("preload failed")
        done += n
        if done % (batch * 64) == 0:
            print(f"  preloaded {done}/{keys}", file=sys.stderr)


def percentile(sorted_ns: list[int], fraction: float) -> float:
    if not sorted_ns:
        return 0.0
    index = min(len(sorted_ns) - 1, int(len(sorted_ns) * fraction))
    return sorted_ns[index] / 1_000_000.0


def probe(client: Resp, duration: float, counter: int) -> tuple[list[int], int]:
    latencies: list[int] = []
    deadline = time.perf_counter() + duration
    while time.perf_counter() < deadline:
        key = f"probe:{counter}"
        counter += 1
        command = f"*3\r\n$3\r\nSET\r\n${len(key)}\r\n{key}\r\n$1\r\n1\r\n".encode()
        started = time.perf_counter_ns()
        client.sock.sendall(command)
        reply = client._read()
        if reply != b"OK":
            raise RuntimeError(f"probe SET failed: {reply!r}")
        latencies.append(time.perf_counter_ns() - started)
    return latencies, counter


def bgsave_in_progress(client: Resp) -> bool:
    body = client.command("INFO", "persistence").decode()
    for line in body.splitlines():
        if line.startswith("rdb_bgsave_in_progress:"):
            return line.endswith(":1")
    return False


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--keys", type=int, default=None)
    parser.add_argument("--value-size", type=int, default=1024)
    parser.add_argument("--baseline", type=float, default=5.0)
    parser.add_argument("--threads", type=int, default=4)
    parser.add_argument(
        "--quick",
        action="store_true",
        help="short run for CI: a smaller data set",
    )
    parser.add_argument(
        "--bin",
        default=os.environ.get(
            "CHILUX_BIN",
            str(ROOT / "target/release/chilux")
            if (ROOT / "target/release/chilux").exists()
            else str(ROOT / "target/debug/chilux"),
        ),
    )
    args = parser.parse_args()
    # An explicit flag always wins; `--quick` only lowers the default.
    keys = args.keys if args.keys is not None else (50_000 if args.quick else 1_000_000)
    if not Path(args.bin).exists():
        print(f"binary not found: {args.bin}", file=sys.stderr)
        return 2

    directory = tempfile.mkdtemp(prefix="chilux-snapshot-latency-")
    port = free_port()
    server = None
    data = probe_client = control = None
    try:
        server = start(args.bin, port, directory, args.threads)
        data = Resp(port, timeout=30)
        probe_client = Resp(port, timeout=30)
        control = Resp(port, timeout=30)

        total = keys * args.value_size
        print(
            f"dataset: {keys} keys x {args.value_size} B = {total / 1e9:.2f} GB; "
            f"threads={args.threads}; {args.bin}"
        )
        started = time.time()
        preload(data, keys, args.value_size)
        print(f"preload: {time.time() - started:.1f}s, dbsize={data.command('DBSIZE')}")

        counter = 0
        cpu0, wall0 = time.process_time(), time.perf_counter()
        baseline, counter = probe(probe_client, args.baseline, counter)
        baseline_cpu = (time.process_time() - cpu0) / (time.perf_counter() - wall0) * 100
        baseline.sort()

        started = time.time()
        cpu0, wall0 = time.process_time(), time.perf_counter()
        reply = control.command("BGSAVE")
        if reply != b"Background saving started":
            raise RuntimeError(f"BGSAVE failed: {reply!r}")
        during: list[int] = []
        while bgsave_in_progress(control):
            batch, counter = probe(probe_client, 0.02, counter)
            during.extend(batch)
        snapshot_seconds = time.time() - started
        snapshot_cpu = (time.process_time() - cpu0) / (time.perf_counter() - wall0) * 100
        during.sort()

        print(f"snapshot: {snapshot_seconds:.2f}s")
        print(
            f"probe CPU (1 thread): baseline {baseline_cpu:.1f}% of one core, "
            f"snapshot {snapshot_cpu:.1f}%"
        )
        print(
            f"baseline: n={len(baseline)} p50={percentile(baseline, 0.50):.3f}ms "
            f"p99={percentile(baseline, 0.99):.3f}ms max={percentile(baseline, 1.0):.3f}ms"
        )
        print(
            f"snapshot: n={len(during)} p50={percentile(during, 0.50):.3f}ms "
            f"p99={percentile(during, 0.99):.3f}ms max={percentile(during, 1.0):.3f}ms"
        )
        p99_ratio = percentile(during, 0.99) / max(percentile(baseline, 0.99), 1e-9)
        print(f"p99 ratio (snapshot / baseline): {p99_ratio:.2f}x")

        snapshot_path = Path(directory) / "dump.chlx"
        if snapshot_path.exists():
            print(f"snapshot file: {snapshot_path.stat().st_size / 1e9:.2f} GB")

        # Restart: the server loads the snapshot before it binds the port, so the time
        # until the first successful connection is the restore time.
        data.close(); probe_client.close(); control.close()
        data = probe_client = control = None
        kill(server)
        server = None
        started = time.time()
        server = start(args.bin, port, directory, args.threads)
        restore_seconds = time.time() - started
        try:
            restored = Resp(port, timeout=30)
            dbsize = restored.command("DBSIZE")
            print(f"restore: {restore_seconds:.2f}s, dbsize={dbsize}")
            restored.close()
        except Exception:
            if server.poll() is not None:
                err = server.stderr.read().decode("utf-8", "replace")
                print(f"restored server exited with {server.returncode}:\n{err}", file=sys.stderr)
            else:
                kill(server)
                err = server.stderr.read().decode("utf-8", "replace")
                print(f"restored server did not answer; stderr:\n{err}", file=sys.stderr)
            raise
        return 0
    finally:
        for client in (data, probe_client, control):
            if client is not None:
                client.close()
        if server is not None:
            kill(server)
        shutil.rmtree(directory, ignore_errors=True)


if __name__ == "__main__":
    sys.exit(main())
