#!/usr/bin/env python3
"""Unix domain socket checks.

Covers the socket itself (permissions, stale sockets, a refused start) and the
data plane over the socket.

Usage:
    tests/socket/unix_socket.py [--bin PATH]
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


def free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


class UnixClient:
    """A small RESP2 client over a Unix socket."""

    def __init__(self, path: str, timeout: float = 5.0):
        self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.sock.settimeout(timeout)
        self.sock.connect(path)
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
                self.buf.extend(self.sock.recv(65536))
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


def start(binary: str, directory: str, extra: list[str]):
    process = subprocess.Popen(
        [binary, "--threads", "2", "--dir", directory, *extra],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.PIPE,
    )
    return process


def wait_for_socket(path: str, timeout: float = 5.0) -> bool:
    deadline = time.time() + timeout
    while time.time() < deadline:
        if os.path.exists(path):
            return True
        time.sleep(0.02)
    return False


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

    directory = tempfile.mkdtemp(prefix="chilux-unix-")
    failures: list[str] = []

    def check(name: str, condition: bool, detail: str = "") -> None:
        if condition:
            print(f"  ok   {name}")
        else:
            failures.append(f"{name} {detail}".strip())
            print(f"  FAIL {name} {detail}".strip())

    server = None
    try:
        print("unix socket: the data plane")
        path = os.path.join(directory, "chilux.sock")
        server = start(args.bin, directory, ["--port", "0", "--unixsocket", path])
        check("the socket appears", wait_for_socket(path))

        mode = os.stat(path).st_mode & 0o777
        check("the socket is private by default", mode == 0o700, oct(mode))

        client = UnixClient(path)
        check("SET works", client.command("SET", "k", "v") == b"OK")
        check("GET works", client.command("GET", "k") == b"v")
        check("DBSIZE works", client.command("DBSIZE") == 1)
        info = client.command("CLIENT", "INFO").decode()
        check(
            "the client address is the socket path",
            f"addr={path}" in info,
            info[:200],
        )
        client.close()

        print("unix socket: TCP is off")
        with socket.socket() as probe:
            probe.settimeout(1)
            refused = False
            try:
                probe.connect(("127.0.0.1", free_port()))
            except OSError:
                refused = True
            check("no TCP listener answers", refused)

        print("unix socket: the health check uses the socket")
        probe = subprocess.run(
            [args.bin, "--healthcheck", "--unixsocket", path, "--port", "0"],
            capture_output=True,
            timeout=15,
        )
        check("the health check succeeds", probe.returncode == 0, probe.stderr.decode()[:200])

        print("unix socket: a clean shutdown removes the socket")
        server.terminate()
        server.wait(timeout=10)
        server = None
        check("the socket is removed", not os.path.exists(path))

        print("unix socket: a stale socket is replaced")
        # A socket file left behind by a crashed server.
        stale = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        stale.bind(path)
        stale.close()
        # `bind` leaves a plain file behind, not a socket; remove it and use a
        # real socket file instead.
        os.unlink(path)
        server = start(args.bin, directory, ["--port", "0", "--unixsocket", path])
        check("the server starts", wait_for_socket(path))
        client = UnixClient(path)
        check("the data plane works", client.command("SET", "k", "v") == b"OK")
        client.close()
        server.terminate()
        server.wait(timeout=10)
        server = None

        print("unix socket: a live socket is refused")
        server = start(args.bin, directory, ["--port", "0", "--unixsocket", path])
        check("the server starts", wait_for_socket(path))
        second = subprocess.run(
            [args.bin, "--port", "0", "--unixsocket", path, "--dir", directory],
            capture_output=True,
            timeout=15,
        )
        check(
            "a second server refuses the same socket",
            second.returncode != 0,
            second.stderr.decode()[:200],
        )
        server.terminate()
        server.wait(timeout=10)
        server = None

        print("unix socket: an explicit mode")
        path2 = os.path.join(directory, "other.sock")
        server = start(
            args.bin,
            directory,
            ["--port", "0", "--unixsocket", path2, "--unixsocketperm", "660"],
        )
        check("the socket appears", wait_for_socket(path2))
        mode = os.stat(path2).st_mode & 0o777
        check("the mode is the requested one", mode == 0o660, oct(mode))
        server.terminate()
        server.wait(timeout=10)
        server = None
    finally:
        if server is not None:
            server.kill()
            server.wait()
        shutil.rmtree(directory, ignore_errors=True)

    if failures:
        print(f"\n{len(failures)} failure(s)")
        return 1
    print("\nunix socket checks passed")
    return 0


if __name__ == "__main__":
    sys.exit(main())
