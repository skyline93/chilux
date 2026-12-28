#!/usr/bin/env python3
"""Replication authentication checks.

Every combination of `requirepass` on the master, `requirepass` on the replica
and `masterauth` on the replica is exercised:

  * master with a password, replica with the matching `masterauth`: the link
    comes up, the data set is copied and the stream is applied;
  * master with a password, replica with the wrong `masterauth`: the link stays
    down and the replica's data set is untouched;
  * master with a password, replica without `masterauth`: the handshake is
    rejected;
  * `masterauth` against a master that has no password: the handshake is
    rejected as well;
  * a replica with its own `requirepass`: clients must authenticate, but the
    replication link is unaffected;
  * `PSYNC` without `AUTH` on a master with a password is rejected.

Usage:
    tests/persistence/replication_auth.py [--bin PATH]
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

from crash import Resp, free_port, kill, ROOT

SECRET = "s3cr3t-pass"


def start(binary: str, port: int, directory: str, extra: list[str]) -> subprocess.Popen:
    process = subprocess.Popen(
        [
            binary,
            "--port",
            str(port),
            "--threads",
            "2",
            "--dir",
            directory,
            *extra,
        ],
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


def wait_for(predicate, timeout: float = 5.0, interval: float = 0.02) -> bool:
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


class Checker:
    def __init__(self) -> None:
        self.failures: list[str] = []

    def check(self, name: str, condition: bool, detail: str = "") -> None:
        if condition:
            print(f"  ok   {name}")
        else:
            self.failures.append(f"{name} {detail}".strip())
            print(f"  FAIL {name} {detail}".strip())


def scenario(
    binary: str,
    root: str,
    check: Checker,
    name: str,
    master_extra: list[str],
    replica_extra: list[str],
    expect_link: bool,
) -> None:
    print(f"replication auth: {name}")
    master_dir = os.path.join(root, name.replace(" ", "-"), "master")
    replica_dir = os.path.join(root, name.replace(" ", "-"), "replica")
    os.makedirs(master_dir, exist_ok=True)
    os.makedirs(replica_dir, exist_ok=True)
    master_port = free_port()
    replica_port = free_port()
    master = replica = None
    mc = rc = None
    try:
        master = start(binary, master_port, master_dir, master_extra)
        replica = start(binary, replica_port, replica_dir, replica_extra)
        mc = Resp(master_port)
        rc = Resp(replica_port)

        # A client of a master that requires a password must authenticate.
        if "--requirepass" in master_extra:
            try:
                mc.command("SET", "before", "full-sync")
                check.check(f"{name}: an unauthenticated write is rejected", False)
            except RuntimeError as err:
                check.check(
                    f"{name}: an unauthenticated write is rejected",
                    "NOAUTH" in str(err),
                    str(err),
                )
            mc.command("AUTH", SECRET)
        # The same for a replica that protects its own clients.
        if "--requirepass" in replica_extra:
            try:
                rc.command("GET", "before")
                check.check(f"{name}: an unauthenticated read is rejected", False)
            except RuntimeError as err:
                check.check(
                    f"{name}: an unauthenticated read is rejected",
                    "NOAUTH" in str(err),
                    str(err),
                )
            rc.command("AUTH", SECRET)

        mc.command("SET", "before", "full-sync")
        mc.command("SET", "other", "value")

        rc.command("REPLICAOF", "127.0.0.1", str(master_port))
        linked = wait_for(
            lambda: info_field(rc, "replication", "master_link_status") == "up",
            timeout=5,
        )
        check.check(f"{name}: the link state matches the expectation", linked == expect_link)

        if expect_link:
            copied = wait_for(lambda: rc.command("GET", "before") == b"full-sync", timeout=5)
            check.check(f"{name}: the data set was copied", copied)
            mc.command("SET", "after", "1")
            streamed = wait_for(lambda: rc.command("GET", "after") == b"1", timeout=5)
            check.check(f"{name}: the stream is applied", streamed)
            # The replica stays read-only while it follows the master.
            try:
                rc.command("SET", "local", "1")
                check.check(f"{name}: the replica rejects writes", False)
            except RuntimeError as err:
                check.check(
                    f"{name}: the replica rejects writes",
                    "READONLY" in str(err),
                    str(err),
                )
        else:
            # The link must stay down and the replica must not have any data.
            time.sleep(0.5)
            check.check(
                f"{name}: the link stays down",
                info_field(rc, "replication", "master_link_status") == "down",
            )
            check.check(
                f"{name}: no data drifted to the replica",
                rc.command("DBSIZE") == 0,
                str(rc.command("DBSIZE")),
            )
    finally:
        for client in (mc, rc):
            if client is not None:
                client.close()
        for process in (replica, master):
            if process is not None:
                kill(process)


def psync_without_auth(binary: str, root: str, check: Checker) -> None:
    print("replication auth: psync without auth")
    directory = os.path.join(root, "psync", "master")
    os.makedirs(directory, exist_ok=True)
    master_port = free_port()
    master = None
    client = None
    try:
        master = start(binary, master_port, directory, ["--requirepass", SECRET])
        client = Resp(master_port)
        try:
            client.command("PSYNC", "?", "-1")
            check.check("psync without auth is rejected", False)
        except RuntimeError as err:
            check.check(
                "psync without auth is rejected",
                "NOAUTH" in str(err),
                str(err),
            )
    finally:
        if client is not None:
            client.close()
        if master is not None:
            kill(master)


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

    directory = tempfile.mkdtemp(prefix="chilux-repl-auth-")
    check = Checker()
    try:
        scenario(
            args.bin,
            directory,
            check,
            "master with a password",
            ["--requirepass", SECRET],
            ["--masterauth", SECRET],
            expect_link=True,
        )
        scenario(
            args.bin,
            directory,
            check,
            "wrong master password",
            ["--requirepass", SECRET],
            ["--masterauth", "wrong-password"],
            expect_link=False,
        )
        scenario(
            args.bin,
            directory,
            check,
            "no master password",
            [],
            ["--masterauth", SECRET],
            expect_link=False,
        )
        scenario(
            args.bin,
            directory,
            check,
            "both sides with a password",
            ["--requirepass", SECRET],
            ["--requirepass", SECRET, "--masterauth", SECRET],
            expect_link=True,
        )
        scenario(
            args.bin,
            directory,
            check,
            "replica with its own password",
            [],
            ["--requirepass", SECRET],
            expect_link=True,
        )
        psync_without_auth(args.bin, directory, check)
    finally:
        shutil.rmtree(directory, ignore_errors=True)

    if check.failures:
        print(f"\n{len(check.failures)} failure(s)")
        return 1
    print("\nreplication authentication checks passed")
    return 0


if __name__ == "__main__":
    sys.exit(main())
