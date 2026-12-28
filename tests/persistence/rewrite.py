#!/usr/bin/env python3
"""Append-only journal rewrite checks.

Covers `BGREWRITEAOF`, the automatic threshold and the crash safety of the
rewritten journal:

  * the file shrinks and the data set survives a restart;
  * writes that happen during the rewrite reach the new journal;
  * the automatic trigger rewrites once the thresholds are crossed;
  * a server without a journal refuses the command.

Usage:
    tests/persistence/rewrite.py [--bin PATH]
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


def start(binary: str, port: int, directory: str, extra: list[str]) -> subprocess.Popen:
    wait_port_free(port)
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
    deadline = time.time() + 8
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


def connect(port: int) -> Resp:
    deadline = time.time() + 8
    while time.time() < deadline:
        try:
            return Resp(port)
        except OSError:
            time.sleep(0.05)
    raise RuntimeError("server did not accept a connection")


def wait_for(predicate, timeout: float = 10.0, interval: float = 0.05) -> bool:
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

    directory = tempfile.mkdtemp(prefix="chilux-rewrite-")
    failures: list[str] = []

    def check(name: str, condition: bool, detail: str = "") -> None:
        if condition:
            print(f"  ok   {name}")
        else:
            failures.append(f"{name} {detail}".strip())
            print(f"  FAIL {name} {detail}".strip())

    journal = os.path.join(directory, "appendonly.aof")
    server = client = None
    port = free_port()
    try:
        print("rewrite: the journal shrinks and keeps the data")
        server = start(args.bin, port, directory, ["--appendonly", "yes"])
        client = connect(port)
        for i in range(400):
            client.command("SET", f"key:{i}", "x" * 200)
            if i % 4 == 0:
                client.command("DEL", f"key:{i}")
        before = os.path.getsize(journal)
        reply = client.command("BGREWRITEAOF")
        check(
            "BGREWRITEAOF starts",
            reply == b"Background append only file rewriting started",
            str(reply),
        )
        check(
            "the rewrite finishes",
            wait_for(lambda: info_field(client, "persistence", "aof_rewrite_in_progress") == "0"),
        )
        check(
            "the rewrite succeeded",
            info_field(client, "persistence", "aof_last_bgrewrite_status") == "ok",
        )
        check(
            "the rewrite is counted",
            info_field(client, "persistence", "aof_rewrites") == "1",
            info_field(client, "persistence", "aof_rewrites"),
        )
        after = os.path.getsize(journal)
        check("the journal shrank", after < before, f"{before} -> {after}")
        check(
            "the reported size is the file size",
            info_field(client, "persistence", "aof_current_size") == str(after),
        )

        print("rewrite: writes during the rewrite survive")
        # Start a rewrite while a second connection keeps writing.
        writer = connect(port)
        client.command("BGREWRITEAOF")
        concurrent = 0
        deadline = time.time() + 1.0
        while time.time() < deadline:
            writer.command("SET", f"during:{concurrent}", "y" * 200)
            concurrent += 1
        writer.close()
        check(
            "the rewrite finishes",
            wait_for(lambda: info_field(client, "persistence", "aof_rewrite_in_progress") == "0"),
        )
        check(
            "the writes during the rewrite are in memory",
            int(client.command("DBSIZE")) >= concurrent,
            str(client.command("DBSIZE")),
        )

        print("rewrite: the data set survives a restart")
        client.close()
        client = None
        kill(server)
        server = start(args.bin, port, directory, ["--appendonly", "yes"])
        client = connect(port)
        check(
            "the keys are back",
            client.command("GET", "key:1") == b"x" * 200,
        )
        check(
            "the deleted keys stay deleted",
            client.command("GET", "key:0") is None,
        )
        check(
            "the keys written during the rewrite are back",
            client.command("GET", "during:0") == b"y" * 200,
        )

        print("rewrite: the automatic trigger")
        client.command("CONFIG", "SET", "auto-aof-rewrite-percentage", "0")
        client.command("CONFIG", "SET", "auto-aof-rewrite-min-size", "4kb")
        settings = client.command(
            "CONFIG", "GET", "auto-aof-rewrite-percentage", "auto-aof-rewrite-min-size"
        )
        check(
            "the thresholds are reported",
            b"auto-aof-rewrite-percentage" in settings
            and b"auto-aof-rewrite-min-size" in settings,
            str(settings),
        )
        rewrites_before = int(info_field(client, "persistence", "aof_rewrites"))
        for i in range(50):
            client.command("SET", f"auto:{i}", "z" * 200)
        triggered = wait_for(
            lambda: int(info_field(client, "persistence", "aof_rewrites")) > rewrites_before,
            timeout=15,
        )
        check("the automatic threshold triggers a rewrite", triggered)
        check(
            "the journal is healthy afterwards",
            info_field(client, "persistence", "aof_last_write_status") == "ok",
        )
        client.close()
        client = None
        kill(server)
        server = None

        print("rewrite: a server without a journal")
        port2 = free_port()
        directory2 = tempfile.mkdtemp(prefix="chilux-rewrite-off-")
        try:
            server = start(args.bin, port2, directory2, [])
            client = connect(port2)
            try:
                client.command("BGREWRITEAOF")
                check("BGREWRITEAOF is refused without a journal", False)
            except RuntimeError as err:
                check(
                    "BGREWRITEAOF is refused without a journal",
                    "journal is not enabled" in str(err),
                    str(err),
                )
        finally:
            if client is not None:
                client.close()
                client = None
            if server is not None:
                kill(server)
                server = None
            shutil.rmtree(directory2, ignore_errors=True)
    finally:
        if client is not None:
            client.close()
        if server is not None:
            kill(server)
        shutil.rmtree(directory, ignore_errors=True)

    if failures:
        print(f"\n{len(failures)} failure(s)")
        return 1
    print("\njournal rewrite checks passed")
    return 0


if __name__ == "__main__":
    sys.exit(main())
