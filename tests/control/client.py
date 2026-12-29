#!/usr/bin/env python3
"""CLIENT LIST and CLIENT KILL checks.

Covers the registry of open connections and the two commands that read it:
the fields of `CLIENT LIST`, `CLIENT INFO` matching the LIST line, killing by
identifier, address, type and age, and the cleanup when a connection closes.

Usage:
    tests/control/client.py [--bin PATH]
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

ROOT = Path(__file__).resolve().parents[2]

LIST_FIELDS = (
    "id",
    "addr",
    "laddr",
    "fd",
    "name",
    "age",
    "idle",
    "flags",
    "db",
    "sub",
    "psub",
    "ssub",
    "multi",
    "qbuf",
    "qbuf-free",
    "argv-mem",
    "multi-mem",
    "rbs",
    "rbp",
    "obl",
    "oll",
    "omem",
    "tot-mem",
    "events",
    "cmd",
    "user",
    "redir",
    "resp",
    "lib-name",
    "lib-ver",
)


def free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


class Client:
    """A small RESP2 client."""

    def __init__(self, port: int, timeout: float = 5.0):
        self.sock = socket.create_connection(("127.0.0.1", port), timeout=timeout)
        self.sock.settimeout(timeout)
        self.buf = bytearray()

    def close(self) -> None:
        try:
            self.sock.close()
        except OSError:
            pass

    def _line(self) -> bytes:
        while b"\r\n" not in self.buf:
            chunk = self.sock.recv(65536)
            if not chunk:
                raise EOFError("connection closed")
            self.buf.extend(chunk)
        line, _, rest = bytes(self.buf).partition(b"\r\n")
        self.buf = bytearray(rest)
        return line

    def _read(self):
        line = self._line()
        if not line:
            raise EOFError("empty reply")
        tag, body = line[:1], line[1:]
        if tag == b"+":
            return body
        if tag == b"-":
            raise RuntimeError(body.decode("utf-8", "replace"))
        if tag == b":":
            return int(body)
        if tag == b"$":
            length = int(body)
            if length < 0:
                return None
            while len(self.buf) < length + 2:
                chunk = self.sock.recv(65536)
                if not chunk:
                    raise EOFError("connection closed")
                self.buf.extend(chunk)
            value = bytes(self.buf[:length])
            self.buf = bytearray(self.buf[length + 2 :])
            return value
        if tag == b"*":
            count = int(body)
            if count < 0:
                return None
            return [self._read() for _ in range(count)]
        raise RuntimeError(f"unsupported reply: {line!r}")

    def command(self, *args: str):
        payload = [f"*{len(args)}\r\n".encode()]
        for arg in args:
            raw = arg.encode()
            payload.append(f"${len(raw)}\r\n".encode() + raw + b"\r\n")
        self.sock.sendall(b"".join(payload))
        return self._read()

    def closed(self) -> bool:
        """Whether the server closed this connection."""
        try:
            self.sock.settimeout(1.0)
            self.sock.sendall(b"*1\r\n$4\r\nPING\r\n")
            reply = self.sock.recv(64)
            return reply == b""
        except TimeoutError:
            # Nothing arrived in time; the connection is still open.
            return False
        except (OSError, EOFError):
            return True


def parse_list(reply: bytes) -> list[dict[str, str]]:
    lines = reply.decode().strip("\r\n")
    entries = []
    for line in lines.split("\r\n"):
        if not line:
            continue
        fields = {}
        for token in line.split(" "):
            if "=" in token:
                key, value = token.split("=", 1)
                fields[key] = value
        entries.append(fields)
    return entries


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
    process.kill()
    raise RuntimeError("server did not start")


def wait_for(predicate, timeout: float = 5.0, interval: float = 0.05) -> bool:
    deadline = time.time() + timeout
    while time.time() < deadline:
        if predicate():
            return True
        time.sleep(interval)
    return False


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--threads", type=int, default=4, help="worker threads of the server"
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
    if not Path(args.bin).exists():
        print(f"binary not found: {args.bin}", file=sys.stderr)
        return 2

    directory = tempfile.mkdtemp(prefix="chilux-client-")
    failures: list[str] = []

    def check(name: str, condition: bool, detail: str = "") -> None:
        if condition:
            print(f"  ok   {name}")
        else:
            failures.append(f"{name} {detail}".strip())
            print(f"  FAIL {name} {detail}".strip())

    clients: list[Client] = []
    server = None
    try:
        port = free_port()
        server = start(args.bin, port, directory, args.threads)
        admin = Client(port)
        clients.append(admin)

        print("client: the list of connections")
        other = Client(port)
        clients.append(other)
        other.command("CLIENT", "SETNAME", "worker-1")
        other.command("GET", "missing")

        listing = admin.command("CLIENT", "LIST")
        entries = parse_list(listing)
        check("a connection per open client", len(entries) == 2, str(len(entries)))
        first = entries[0]
        missing = [field for field in LIST_FIELDS if field not in first]
        check("all documented fields are present", not missing, str(missing))
        check("identifiers are unique", len({e["id"] for e in entries}) == len(entries))
        check("the list is ordered by identifier", [int(e["id"]) for e in entries] == sorted(int(e["id"]) for e in entries))
        named = [e for e in entries if e["name"] == "worker-1"]
        check("CLIENT SETNAME is visible", len(named) == 1)
        if named:
            check("the last command is reported", named[0]["cmd"] == "GET", named[0]["cmd"])

        print("client: CLIENT INFO matches the list")
        info = admin.command("CLIENT", "INFO").decode()
        mine = [e for e in entries if e["id"] == info.split(" ")[0].split("=")[1]]
        check("CLIENT INFO describes the caller", len(mine) == 1)
        if mine:
            info_fields = dict(
                token.split("=", 1) for token in info.split(" ") if "=" in token
            )
            for field in ("addr", "laddr", "fd", "resp", "user", "db"):
                check(
                    f"field {field} agrees with CLIENT LIST",
                    info_fields.get(field) == mine[0].get(field),
                    f"{info_fields.get(field)} != {mine[0].get(field)}",
                )

        print("client: filters")
        by_id = parse_list(admin.command("CLIENT", "LIST", "ID", named[0]["id"]))
        check("CLIENT LIST ID selects one client", len(by_id) == 1 and by_id[0]["id"] == named[0]["id"])
        by_ids = parse_list(
            admin.command("CLIENT", "LIST", "ID", entries[0]["id"], entries[1]["id"])
        )
        check("CLIENT LIST ID accepts several identifiers", len(by_ids) == 2)
        normal = parse_list(admin.command("CLIENT", "LIST", "TYPE", "normal"))
        check("CLIENT LIST TYPE normal lists every client", len(normal) == 2)
        replica = parse_list(admin.command("CLIENT", "LIST", "TYPE", "replica"))
        check("CLIENT LIST TYPE replica is empty", replica == [])

        print("client: killing by identifier")
        victim = Client(port)
        clients.append(victim)
        # Ask the connection itself: in shared mode the acceptor may not have
        # registered it yet when the listing runs.
        victim_id = str(victim.command("CLIENT", "ID"))
        check(
            "CLIENT KILL ID answers the number killed",
            admin.command("CLIENT", "KILL", "ID", victim_id) == 1,
        )
        check("the killed connection is closed", wait_for(victim.closed, timeout=3))
        check(
            "the killed client leaves the list",
            wait_for(
                lambda: all(
                    e["id"] != victim_id
                    for e in parse_list(admin.command("CLIENT", "LIST"))
                )
            ),
        )

        print("client: the killer is skipped by default")
        my_id = info.split(" ")[0].split("=")[1]
        check(
            "CLIENT KILL ID of the caller kills nothing",
            admin.command("CLIENT", "KILL", "ID", my_id) == 0,
        )
        check("the caller is still connected", admin.command("PING") == b"PONG")

        print("client: killing by address")
        peer = Client(port)
        clients.append(peer)
        # Ask the connection itself: it may not be registered yet when the
        # listing runs.
        peer_info = dict(
            token.split("=", 1)
            for token in peer.command("CLIENT", "INFO").decode().split(" ")
            if "=" in token
        )
        peer_addr = peer_info["addr"]
        check(
            "CLIENT KILL ADDR answers the number killed",
            admin.command("CLIENT", "KILL", "ADDR", peer_addr) == 1,
        )
        check("the connection with that address is closed", wait_for(peer.closed, timeout=3))

        print("client: killing by type and age")
        old = Client(port)
        clients.append(old)
        old_id = str(old.command("CLIENT", "ID"))
        time.sleep(1.2)
        # The filters combine: only the old connection is selected.
        killed = admin.command(
            "CLIENT", "KILL", "ID", old_id, "TYPE", "normal", "MAXAGE", "1"
        )
        check("CLIENT KILL MAXAGE kills the old connection", killed == 1, str(killed))
        check("the old connection is closed", wait_for(old.closed, timeout=3))

        print("client: killing everything including the caller")
        extra = Client(port)
        clients.append(extra)
        # Wait until the server has accepted it: a connection that is still in
        # the accept queue is not in the registry yet and would survive the kick.
        extra.command("PING")
        # SKIPME no also kills the caller; the reply is still written first.
        try:
            reply = admin.command("CLIENT", "KILL", "TYPE", "normal", "SKIPME", "no")
            check("CLIENT KILL SKIPME no answers the count", isinstance(reply, int) and reply >= 1, str(reply))
        except (EOFError, OSError):
            check("CLIENT KILL SKIPME no answers the count", False, "the reply was lost")
        check("the caller is closed after its reply", wait_for(admin.closed, timeout=3))
        check("the other connection is closed too", wait_for(extra.closed, timeout=3))

        print("client: the registry is cleaned up")
        fresh = Client(port)
        clients.append(fresh)
        check(
            "only the fresh connection is listed",
            wait_for(lambda: len(parse_list(fresh.command("CLIENT", "LIST"))) == 1),
            str(parse_list(fresh.command("CLIENT", "LIST"))),
        )
    finally:
        for client in clients:
            client.close()
        if server is not None:
            server.kill()
            server.wait()
        shutil.rmtree(directory, ignore_errors=True)

    if failures:
        print(f"\n{len(failures)} failure(s)")
        return 1
    print("\nclient registry checks passed")
    return 0


if __name__ == "__main__":
    sys.exit(main())
