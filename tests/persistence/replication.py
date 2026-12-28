#!/usr/bin/env python3
"""End-to-end replication check: full sync, incremental stream, manual promotion.

Usage:
    tests/persistence/replication.py [--bin PATH]

Starts a master and a replica on free ports, attaches the replica with
`REPLICAOF`, verifies the initial full synchronisation and a mixed incremental
stream (SET/INCR/APPEND/EXPIRE/RENAME/DEL/FLUSHALL), then promotes the replica
with `REPLICAOF NO ONE` and checks that it accepts writes as a master.
"""

from __future__ import annotations

import argparse
import os
import shutil
import subprocess
import sys
import tempfile
import time
from pathlib import Path

from crash import Resp, free_port, kill, ROOT


def start(binary: str, port: int, directory: str, threads: int) -> subprocess.Popen:
    process = subprocess.Popen(
        [
            binary,
            "--port",
            str(port),
            "--threads",
            str(threads),
            "--dir",
            directory,
        ],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.PIPE,
    )
    import socket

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


def wait_for(predicate, timeout: float = 5.0, interval: float = 0.02):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if predicate():
            return True
        time.sleep(interval)
    return False


def info_field(client: Resp, section: str, field: str) -> str:
    body = client.command("INFO", section).decode()
    for line in body.splitlines():
        if line.startswith(field + ":"):
            return line.split(":", 1)[1]
    return ""


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--lag",
        type=int,
        default=None,
        help="number of writes used to bound replication lag; 0 disables the check",
    )
    parser.add_argument(
        "--quick",
        action="store_true",
        help="short run for CI: fewer lag probes",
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
    lag = args.lag if args.lag is not None else (200 if args.quick else 5000)
    if not Path(args.bin).exists():
        print(f"binary not found: {args.bin}", file=sys.stderr)
        return 2

    directory = tempfile.mkdtemp(prefix="chilux-replication-")
    master_port = free_port()
    replica_port = free_port()
    master = replica = None
    mc = rc = None
    failures: list[str] = []

    def check(name: str, condition: bool, detail: str = "") -> None:
        if condition:
            print(f"  ok   {name}")
        else:
            failures.append(f"{name} {detail}".strip())
            print(f"  FAIL {name} {detail}".strip())

    try:
        os.makedirs(directory + "/master", exist_ok=True)
        os.makedirs(directory + "/replica", exist_ok=True)
        master = start(args.bin, master_port, directory + "/master", 4)
        replica = start(args.bin, replica_port, directory + "/replica", 4)
        mc = Resp(master_port)
        rc = Resp(replica_port)

        mc.command("SET", "before", "full-sync")
        mc.command("SET", "ttl-before", "x")
        mc.command("EXPIRE", "ttl-before", "600")

        print("replication: attach")
        rc.command("REPLICAOF", "127.0.0.1", str(master_port))
        linked = wait_for(
            lambda: info_field(rc, "replication", "master_link_status") == "up",
            timeout=5,
        )
        check("link is up", linked, info_field(rc, "replication", "master_link_status"))
        check("full sync copied a key", rc.command("GET", "before") == b"full-sync")
        check(
            "full sync copied a TTL",
            rc.command("TTL", "ttl-before") not in (None, -1, -2),
        )

        print("replication: incremental stream")
        mc.command("SET", "after", "1")
        mc.command("INCR", "counter")
        mc.command("APPEND", "after", "-tail")
        mc.command("EXPIRE", "after", "600")
        mc.command("RENAME", "before", "renamed")
        mc.command("DEL", "counter")
        writable = wait_for(lambda: rc.command("GET", "after") == b"1-tail", timeout=5)
        check("SET/APPEND reached the replica", writable)
        check("RENAME reached the replica", rc.command("GET", "renamed") == b"full-sync")
        check("DEL reached the replica", rc.command("GET", "counter") is None)
        check(
            "EXPIRE reached the replica",
            rc.command("TTL", "after") not in (None, -1, -2),
        )

        mc.command("FLUSHALL")
        mc.command("SET", "final", "value")
        flushed = wait_for(lambda: rc.command("GET", "final") == b"value", timeout=5)
        check("FLUSHALL reached the replica", flushed)
        check("FLUSHALL removed old keys", rc.command("GET", "renamed") is None)
        check("replica sees only the post-flush key", rc.command("DBSIZE") == 1)

        if lag:
            print(f"replication: lag bound ({lag} writes)")
            latencies = []
            cpu0, wall0 = time.process_time(), time.perf_counter()
            for i in range(lag):
                payload = str(time.perf_counter_ns())
                mc.command("SET", f"lag:{i}", payload)
                seen_at = time.perf_counter_ns()
                while True:
                    value = rc.command("GET", f"lag:{i}")
                    if value is not None and value.decode() == payload:
                        break
                latencies.append((time.perf_counter_ns() - seen_at) / 1_000_000.0)
            cpu = (time.process_time() - cpu0) / (time.perf_counter() - wall0) * 100
            latencies.sort()

            def pct(fraction: float) -> float:
                index = min(len(latencies) - 1, int(len(latencies) * fraction))
                return latencies[index]

            print(
                f"  lag: p50={pct(0.50):.3f}ms p99={pct(0.99):.3f}ms "
                f"max={pct(1.0):.3f}ms, probe CPU={cpu:.1f}% of one thread "
                f"(upper bound: includes one GET round-trip)"
            )

        print("replication: manual promotion")
        rc.command("REPLICAOF", "NO", "ONE")
        promoted = wait_for(
            lambda: info_field(rc, "replication", "role") == "master", timeout=5
        )
        check("replica becomes master", promoted)
        check("promoted master accepts writes", rc.command("SET", "promoted", "yes") == b"OK")
        check("promoted master keeps the data", rc.command("GET", "final") == b"value")

        if failures:
            print(f"\n{len(failures)} failure(s)")
            return 1
        print("\nreplication checks passed")
        return 0
    finally:
        for client in (mc, rc):
            if client is not None:
                client.close()
        for process in (replica, master):
            if process is not None:
                kill(process)
        shutil.rmtree(directory, ignore_errors=True)


if __name__ == "__main__":
    sys.exit(main())
