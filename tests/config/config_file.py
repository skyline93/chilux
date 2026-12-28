#!/usr/bin/env python3
"""Configuration-file checks.

Covers the file format, the precedence between the file and the command line,
the error messages, the secret-file rule and `CONFIG REWRITE`.

Usage:
    tests/config/config_file.py [--bin PATH]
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


class Resp:
    """A very small RESP2 client."""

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


def start(binary: str, port: int, directory: str, extra: list[str]):
    """Start a server; return (process, error output)."""
    process = subprocess.Popen(
        [
            binary,
            "--port",
            str(port),
            "--threads",
            "1",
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
    process.kill()
    raise RuntimeError("server did not start")


def wait_port(port: int, timeout: float = 5.0) -> bool:
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.1):
                return True
        except OSError:
            time.sleep(0.02)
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

    directory = tempfile.mkdtemp(prefix="chilux-config-")
    failures: list[str] = []

    def check(name: str, condition: bool, detail: str = "") -> None:
        if condition:
            print(f"  ok   {name}")
        else:
            failures.append(f"{name} {detail}".strip())
            print(f"  FAIL {name} {detail}".strip())

    def fails_to_start(extra: list[str], expect: str) -> None:
        """Start a server that must refuse to run."""
        port = free_port()
        process = subprocess.Popen(
            [args.bin, "--port", str(port), "--threads", "1", "--dir", directory, *extra],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.PIPE,
        )
        try:
            _, err = process.communicate(timeout=10)
        except subprocess.TimeoutExpired:
            process.kill()
            _, err = process.communicate()
            check("the server refuses to start", False, "it kept running")
            return
        message = err.decode("utf-8", "replace")
        check(
            "the server refuses to start",
            expect in message,
            message.strip()[:200],
        )

    try:
        print("configuration: the file is read")
        conf = os.path.join(directory, "chilux.conf")
        with open(conf, "w", encoding="utf-8") as handle:
            handle.write("# a comment\n\nport {}\nmaxmemory 128mb\nthreads 1\n".format(free_port()))
        port = free_port()
        with open(conf, "w", encoding="utf-8") as handle:
            handle.write(f"# a comment\n\nport {port}\nmaxmemory 128mb\nappendonly no\n")
        server = start(args.bin, port, directory, ["--config", conf])
        try:
            client = Resp(port)
            check(
                "the port comes from the file",
                info_field(client, "server", "tcp_port") == str(port),
            )
            check(
                "maxmemory comes from the file",
                info_field(client, "memory", "maxmemory") == str(128 * 1024 * 1024),
            )
            check(
                "the configuration file is reported",
                info_field(client, "server", "config_file") == conf,
            )
            client.close()
        finally:
            server.kill()
            server.wait()

        print("configuration: the command line wins")
        port = free_port()
        with open(conf, "w", encoding="utf-8") as handle:
            handle.write(f"port {free_port()}\nmaxmemory 128mb\n")
        server = start(args.bin, port, directory, ["--config", conf])
        try:
            client = Resp(port)
            check(
                "the command line overrides the file",
                info_field(client, "server", "tcp_port") == str(port),
            )
            client.close()
        finally:
            server.kill()
            server.wait()

        print("configuration: errors name the file and the line")
        bad = os.path.join(directory, "bad.conf")
        with open(bad, "w", encoding="utf-8") as handle:
            handle.write("port 6380\ncluster-enabled yes\n")
        fails_to_start(["--config", bad], "cluster-enabled")
        with open(bad, "w", encoding="utf-8") as handle:
            handle.write("port not-a-number\n")
        fails_to_start(["--config", bad], "bad.conf:1")
        fails_to_start(["--config", os.path.join(directory, "missing.conf")], "missing.conf")

        print("configuration: a file with a password must be private")
        secret = os.path.join(directory, "secret.conf")
        with open(secret, "w", encoding="utf-8") as handle:
            handle.write("requirepass hunter2\n")
        os.chmod(secret, 0o644)
        fails_to_start(["--config", secret], "password")
        os.chmod(secret, 0o600)
        port = free_port()
        with open(secret, "w", encoding="utf-8") as handle:
            handle.write(f"port {port}\nrequirepass hunter2\n")
        server = start(args.bin, port, directory, ["--config", secret])
        try:
            client = Resp(port)
            check("a private file with a password is accepted", True)
            client.close()
        finally:
            server.kill()
            server.wait()

        print("configuration: CONFIG REWRITE")
        port = free_port()
        with open(conf, "w", encoding="utf-8") as handle:
            handle.write(f"port {port}\nmaxmemory 64mb\n")
        server = start(args.bin, port, directory, ["--config", conf])
        try:
            client = Resp(port)
            check(
                "CONFIG REWRITE succeeds",
                client.command("CONFIG", "REWRITE") == b"OK",
            )
            client.close()
        finally:
            server.kill()
            server.wait()
        rewritten = Path(conf).read_text(encoding="utf-8")
        check(
            "the rewritten file holds the effective port",
            f"port {port}" in rewritten,
            rewritten[:200],
        )
        check(
            "the rewritten file holds the effective maxmemory",
            str(64 * 1024 * 1024) in rewritten,
            rewritten[:200],
        )
        # The rewritten file must start the server with the same settings.
        port2 = free_port()
        with open(conf, "w", encoding="utf-8") as handle:
            handle.write(rewritten.replace(f"port {port}", f"port {port2}"))
        server = start(args.bin, port2, directory, ["--config", conf])
        try:
            client = Resp(port2)
            check(
                "the rewritten file starts the server",
                info_field(client, "server", "tcp_port") == str(port2),
            )
            client.close()
        finally:
            server.kill()
            server.wait()

        print("configuration: CONFIG REWRITE without a file")
        port = free_port()
        server = start(args.bin, port, directory, [])
        try:
            client = Resp(port)
            try:
                client.command("CONFIG", "REWRITE")
                check("CONFIG REWRITE reports the missing file", False)
            except RuntimeError as err:
                check(
                    "CONFIG REWRITE reports the missing file",
                    "without a config file" in str(err),
                    str(err),
                )
            client.close()
        finally:
            server.kill()
            server.wait()
    finally:
        shutil.rmtree(directory, ignore_errors=True)

    if failures:
        print(f"\n{len(failures)} failure(s)")
        return 1
    print("\nconfiguration checks passed")
    return 0


if __name__ == "__main__":
    sys.exit(main())
