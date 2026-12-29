#!/usr/bin/env python3
"""Replication health and write-gate check.

Starts a master and a replica on free ports and verifies that the reported
state is truthful:

  * a master without replicas refuses writes when `min-replicas-to-write` is set,
  * the master's per-replica line reports the state, the offset and the age of
    the last acknowledgement,
  * the replica reports the master it follows, the replication id and the
    offsets it applied,
  * the Prometheus endpoint exposes the same figures,
  * a master that lost its replica refuses writes again once the last
    acknowledgement is older than `min-replicas-max-lag`.

Usage:
    tests/persistence/replication_health.py [--bin PATH]
"""

from __future__ import annotations

import argparse
import os
import shutil
import subprocess
import sys
import tempfile
import time
import urllib.request
from pathlib import Path

from crash import Resp, free_port, kill, ROOT


def start(
    binary: str, port: int, directory: str, threads: int, extra: list[str]
) -> subprocess.Popen:
    process = subprocess.Popen(
        [
            binary,
            "--port",
            str(port),
            "--threads",
            str(threads),
            "--dir",
            directory,
            *extra,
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


def replica_lines(client: Resp) -> list[str]:
    body = client.command("INFO", "replication").decode()
    return [line for line in body.splitlines() if line.startswith("slave")]


def metrics(port: int) -> str:
    with urllib.request.urlopen(f"http://127.0.0.1:{port}/metrics", timeout=5) as response:
        return response.read().decode()


def command(client: Resp, *args: str) -> bytes:
    """Run a command and return the reply, error replies included.

    The shared client raises on an error reply, so the error is turned back
    into a reply here: a refused write is the outcome under test.
    """
    try:
        return client.command(*args)
    except RuntimeError as err:
        return b"-" + str(err).encode()


def metric_value(body: str, name: str) -> float | None:
    for line in body.splitlines():
        if line.startswith(name + " ") or line.startswith(name + "{"):
            try:
                return float(line.rsplit(" ", 1)[1])
            except (IndexError, ValueError):
                return None
    return None


def main() -> int:
    parser = argparse.ArgumentParser()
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
    if not Path(args.bin).exists():
        print(f"binary not found: {args.bin}", file=sys.stderr)
        return 2

    directory = tempfile.mkdtemp(prefix="chilux-replication-health-")
    master_port = free_port()
    replica_port = free_port()
    master_metrics = free_port()
    replica_metrics = free_port()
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
        master = start(
            args.bin,
            master_port,
            directory + "/master",
            4,
            [
                "--min-replicas-to-write",
                "1",
                "--min-replicas-max-lag",
                "2",
                "--repl-timeout",
                "2",
                "--metrics-port",
                str(master_metrics),
            ],
        )
        replica = start(
            args.bin,
            replica_port,
            directory + "/replica",
            4,
            ["--metrics-port", str(replica_metrics)],
        )
        mc = Resp(master_port)
        rc = Resp(replica_port)

        print("health: a master without replicas")
        check(
            "the master reports no replicas",
            info_field(mc, "replication", "connected_slaves") == "0",
            info_field(mc, "replication", "connected_slaves"),
        )
        refused = command(mc, "SET", "k", "v")
        check(
            "a write is refused without a replica",
            refused.startswith(b"-NOREPLICAS"),
            refused.decode(),
        )
        check(
            "the gate is reported in INFO",
            info_field(mc, "replication", "min_replicas_to_write") == "1",
            info_field(mc, "replication", "min_replicas_to_write"),
        )
        check(
            "the lag limit is reported in INFO",
            info_field(mc, "replication", "min_replicas_max_lag") == "2",
            info_field(mc, "replication", "min_replicas_max_lag"),
        )
        check(
            "a read is still served",
            mc.command("GET", "k") is None,
        )

        print("health: attach a replica")
        rc.command("REPLICAOF", "127.0.0.1", str(master_port))
        linked = wait_for(
            lambda: info_field(rc, "replication", "master_link_status") == "up",
            timeout=5,
        )
        check("the replica sees the master", linked)
        attached = wait_for(
            lambda: info_field(mc, "replication", "connected_slaves") == "1",
            timeout=5,
        )
        check("the master sees the replica", attached)

        lines = replica_lines(mc)
        check("the master reports the replica", len(lines) == 1, str(lines))
        if lines:
            fields = dict(
                part.split("=", 1) for part in lines[0].split(":", 1)[1].split(",") if "=" in part
            )
            check(
                "the replica is online",
                fields.get("state") == "online",
                str(fields),
            )
            check(
                "the age of the acknowledgement is reported",
                int(fields.get("last_ack_ms", "0")) > 0,
                str(fields),
            )
            check(
                "the byte lag is reported",
                "lag" in fields,
                str(fields),
            )
            check(
                "the time lag is reported",
                "lag_seconds" in fields,
                str(fields),
            )

        print("health: a write is accepted with a replica")
        accepted = command(mc, "SET", "k", "v")
        check("the write is accepted", accepted == b"OK", accepted.decode())
        check(
            "the write reached the replica",
            wait_for(lambda: rc.command("GET", "k") == b"v", timeout=5),
        )
        # The replica acknowledges the stream it applied, so the offset the
        # master reports for it moves forward.
        acknowledged = wait_for(
            lambda: any(
                int(
                    dict(
                        part.split("=", 1)
                        for part in line.split(":", 1)[1].split(",")
                        if "=" in part
                    ).get("offset", "0")
                )
                > 0
                for line in replica_lines(mc)
            ),
            timeout=5,
        )
        check("the master sees the acknowledged offset", acknowledged, str(replica_lines(mc)))

        print("health: the replica reports the master")
        check("the role is replica", info_field(rc, "replication", "role") == "slave")
        replid = info_field(rc, "replication", "master_replid")
        check(
            "the replication id is a 40 character id",
            len(replid) == 40 and all(c in "0123456789abcdef" for c in replid),
            replid,
        )
        check(
            "the replica applied an offset",
            int(info_field(rc, "replication", "slave_repl_offset")) > 0,
            info_field(rc, "replication", "slave_repl_offset"),
        )
        check(
            "the master offset matches the applied offset",
            info_field(rc, "replication", "master_repl_offset")
            == info_field(rc, "replication", "slave_repl_offset"),
        )
        check(
            "the replica counts its synchronisations",
            int(info_field(rc, "replication", "sync_full_total")) >= 1,
            info_field(rc, "replication", "sync_full_total"),
        )
        check(
            "the link state is reported",
            info_field(rc, "replication", "master_link_state") == "online",
            info_field(rc, "replication", "master_link_state"),
        )

        print("health: the metrics endpoint")
        body = metrics(master_metrics)
        check(
            "the master counts its replicas",
            metric_value(body, "chilux_replication_connected_replicas") == 1,
            body,
        )
        check(
            "the good replicas are counted",
            metric_value(body, "chilux_replication_good_replicas") == 1,
            body,
        )
        check(
            "the write gate is exposed",
            metric_value(body, "chilux_replication_min_replicas_to_write") == 1,
            body,
        )
        replica_body = metrics(replica_metrics)
        check(
            "the link state is exposed",
            'chilux_replication_link_state{state="online"} 1' in replica_body,
            replica_body,
        )

        print("health: the master loses its replica")
        kill(replica)
        replica = None
        rc.close()
        rc = None
        # The acknowledgement ages out after `min-replicas-max-lag` seconds.
        stale = wait_for(
            lambda: command(mc, "SET", "after", "loss").startswith(b"-NOREPLICAS"),
            timeout=10,
            interval=0.1,
        )
        check("the write is refused once the replica is gone", stale)
        check(
            "the good replicas drop to zero",
            wait_for(
                lambda: metric_value(metrics(master_metrics), "chilux_replication_good_replicas")
                == 0,
                timeout=10,
                interval=0.1,
            ),
        )

        if failures:
            print(f"\n{len(failures)} failure(s)")
            return 1
        print("\nreplication health checks passed")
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
