#!/usr/bin/env python3
"""End-to-end check of the `WAIT` command.

Starts a master and a replica and verifies that `WAIT` behaves like Redis:

  * `WAIT` reports the number of replicas that acknowledged the client's own
    write,
  * a pipelined write is waited for with the offset of that write,
  * a timeout answers with the count that was reached, never with an error,
  * a client that waits does not hold up the other clients of its worker,
  * a client that gives up or is killed leaves no trace behind.

Usage:
    tests/persistence/wait.py [--bin PATH] [--backend NAME]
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


def start(binary: str, port: int, directory: str, threads: int, backend: str):
    process = subprocess.Popen(
        [
            binary,
            "--port",
            str(port),
            "--threads",
            str(threads),
            "--dir",
            directory,
            "--backend",
            backend,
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


def wait_for(predicate, timeout: float = 5.0, interval: float = 0.02):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if predicate():
            return True
        time.sleep(interval)
    return False


def waiting_client_id(client: Resp) -> int | None:
    """The identifier of the connection that waits for a deferred reply."""
    for line in client.command("CLIENT", "LIST").decode().splitlines():
        fields = dict(part.split("=", 1) for part in line.split() if "=" in part)
        if fields.get("cmd", "").lower() == "wait":
            return int(fields["id"])
    return None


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
    parser.add_argument(
        "--backend",
        default=os.environ.get("CHILUX_BACKEND", "mio"),
        help="event-loop backend to exercise",
    )
    args = parser.parse_args()
    if not Path(args.bin).exists():
        print(f"binary not found: {args.bin}", file=sys.stderr)
        return 2

    directory = tempfile.mkdtemp(prefix="chilux-wait-")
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
        master = start(args.bin, master_port, directory + "/master", 4, args.backend)
        replica = start(args.bin, replica_port, directory + "/replica", 4, args.backend)
        mc = Resp(master_port)
        rc = Resp(replica_port)

        print("wait: attach a replica")
        rc.command("REPLICAOF", "127.0.0.1", str(master_port))
        linked = wait_for(
            lambda: info_field(rc, "replication", "master_link_status") == "up",
            timeout=5,
        )
        check("the replica sees the master", linked)

        print("wait: a write is acknowledged")
        mc.command("SET", "k", "v")
        count = mc.command("WAIT", "1", "5000")
        check("one replica acknowledged", count == 1, str(count))

        print("wait: no replica is needed")
        count = mc.command("WAIT", "0", "0")
        check("the count is the number of online replicas", count == 1, str(count))

        print("wait: a pipelined write uses its own offset")
        replies = mc.pipeline([("SET", "p", "1"), ("WAIT", "1", "5000"), ("GET", "p")])
        check(
            "the pipelined reply is in order",
            replies == [b"OK", 1, b"1"],
            str(replies),
        )

        print("wait: the commands behind a deferred reply keep their order")
        # The wait blocks (there is one replica, not two), so the commands
        # behind it have to wait for its reply.
        replies = mc.pipeline([("SET", "q", "2"), ("WAIT", "2", "500"), ("GET", "q")])
        check(
            "the replies are in order",
            replies == [b"OK", 1, b"2"],
            str(replies),
        )

        print("wait: a timeout answers with the count")
        started = time.perf_counter()
        count = mc.command("WAIT", "2", "300")
        elapsed = time.perf_counter() - started
        check("the count is the number that acknowledged", count == 1, str(count))
        check("the timeout was honoured", elapsed >= 0.25, f"{elapsed:.3f}s")

        print("wait: a waiting client does not hold up its worker")
        other = Resp(master_port)
        other.sock.sendall(b"*3\r\n$4\r\nWAIT\r\n$1\r\n2\r\n$4\r\n1000\r\n")
        time.sleep(0.2)
        started = time.perf_counter()
        value = mc.command("GET", "k")
        elapsed = time.perf_counter() - started
        check("the other client is served", value == b"v", str(value))
        check("the other client was not delayed", elapsed < 0.5, f"{elapsed:.3f}s")
        check(
            "the waiting client is reported",
            info_field(mc, "clients", "blocked_clients") == "1",
            info_field(mc, "clients", "blocked_clients"),
        )
        count = other._read()
        check("the waiting client is answered", count == 1, str(count))
        check(
            "no client is left waiting",
            wait_for(
                lambda: info_field(mc, "clients", "blocked_clients") == "0",
                timeout=2,
            ),
            info_field(mc, "clients", "blocked_clients"),
        )
        other.close()

        print("wait: a client that gives up leaves no trace")
        quitter = Resp(master_port)
        quitter.sock.sendall(b"*3\r\n$4\r\nWAIT\r\n$1\r\n2\r\n$4\r\n300\r\n")
        time.sleep(0.1)
        quitter.close()
        check(
            "the server drops the client",
            wait_for(
                lambda: info_field(mc, "clients", "blocked_clients") == "0",
                timeout=2,
            ),
            info_field(mc, "clients", "blocked_clients"),
        )
        check("the server still serves", mc.command("GET", "k") == b"v")

        print("wait: a killed client leaves no trace")
        killer = Resp(master_port)
        killer.sock.sendall(b"*3\r\n$4\r\nWAIT\r\n$1\r\n2\r\n$4\r\n5000\r\n")
        time.sleep(0.2)
        check(
            "the client is waiting",
            info_field(mc, "clients", "blocked_clients") == "1",
            info_field(mc, "clients", "blocked_clients"),
        )
        identifier = waiting_client_id(mc)
        check("the waiting connection is listed", identifier is not None)
        mc.command("CLIENT", "KILL", "ID", str(identifier))
        check(
            "the killed client is dropped",
            wait_for(
                lambda: info_field(mc, "clients", "blocked_clients") == "0",
                timeout=2,
            ),
            info_field(mc, "clients", "blocked_clients"),
        )
        killer.close()

        print("wait: the replica has no downstream replicas")
        count = rc.command("WAIT", "1", "100")
        check("the replica reports zero", count == 0, str(count))

        print("wait: the master without a replica")
        kill(replica)
        replica = None
        rc.close()
        rc = None
        wait_for(
            lambda: info_field(mc, "replication", "connected_slaves") == "0",
            timeout=5,
        )
        started = time.perf_counter()
        count = mc.command("WAIT", "1", "300")
        elapsed = time.perf_counter() - started
        check("no replica acknowledged", count == 0, str(count))
        check("the timeout was honoured", elapsed >= 0.25, f"{elapsed:.3f}s")

        if failures:
            print(f"\n{len(failures)} failure(s)")
            return 1
        print("\nwait checks passed")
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
