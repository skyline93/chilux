#!/usr/bin/env python3
"""Crash-consistency check for the chilux append-only journal.

Each iteration starts a server, writes a durable baseline, writes a burst of
values, kills the process with SIGKILL and starts it again. It then checks:

  * no torn or intermediate value is visible (every value is one that was sent),
  * the baseline (written more than a second before the kill) survived,
  * under `appendfsync always`, every acknowledged write survived,
  * a torn journal tail is accepted and truncated instead of refusing to start.

Usage:
    tests/persistence/crash.py [--iterations N] [--threads N] [--bin PATH]

The default binary is target/release/chilux, falling back to target/debug/chilux.
Exit status is non-zero when any iteration fails.
"""

from __future__ import annotations

import argparse
import os
import random
import shutil
import signal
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


def wait_port_free(port: int, timeout: float = 5.0) -> None:
    """Wait until a listener can bind `port` again.

    After a SIGKILL, an io_uring server's listening socket is released
    asynchronously: it stays in LISTEN for a few milliseconds with no process
    left to serve it. A restarted server that has not bound yet lets the
    readiness probe reach that dying listener, which accepts the connection
    and then resets it once the kernel tears the ring down.
    """
    deadline = time.time() + timeout
    while True:
        with socket.socket() as sock:
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            try:
                sock.bind(("127.0.0.1", port))
                return
            except OSError:
                pass
        if time.time() >= deadline:
            raise RuntimeError(f"port {port} was still in use after {timeout}s")
        time.sleep(0.005)


class Resp:
    def __init__(self, port: int, timeout: float = 3.0):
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

    def pipeline(self, commands: list[tuple[str, ...]]) -> list:
        payload = []
        for args in commands:
            payload.append(f"*{len(args)}\r\n".encode())
            for arg in args:
                raw = arg.encode()
                payload.append(f"${len(raw)}\r\n".encode() + raw + b"\r\n")
        self.sock.sendall(b"".join(payload))
        return [self._read() for _ in commands]


def start_server(binary: str, port: int, directory: str, policy: str, threads: int):
    wait_port_free(port)
    process = subprocess.Popen(
        [
            binary,
            "--port",
            str(port),
            "--threads",
            str(threads),
            "--dir",
            directory,
            "--appendonly",
            "yes",
            "--appendfsync",
            policy,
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


def kill(process: subprocess.Popen) -> None:
    if process.poll() is None:
        try:
            os.kill(process.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
    try:
        process.wait(timeout=5)
    except subprocess.TimeoutExpired:
        pass


def one_iteration(binary: str, policy: str, threads: int, index: int) -> str | None:
    directory = tempfile.mkdtemp(prefix=f"chilux-crash-{index}-")
    port = free_port()
    process = None
    client = None
    try:
        process = start_server(binary, port, directory, policy, threads)
        client = Resp(port)

        baseline = {f"base:{i}": f"b{i}" for i in range(40)}
        replies = client.pipeline([("SET", key, value) for key, value in baseline.items()])
        assert all(reply == b"OK" for reply in replies), replies
        # Let `everysec` reach its fsync before the burst starts.
        time.sleep(1.5)

        sent: dict[str, str] = {}
        acked_at: dict[str, float] = {}
        deadline = time.time() + random.uniform(0.05, 0.30)
        counter = 0
        while time.time() < deadline:
            batch = []
            for _ in range(16):
                key = f"burst:{index}:{counter}"
                value = f"v{counter}"
                sent[key] = value
                batch.append(("SET", key, value))
                counter += 1
            replies = client.pipeline(batch)
            now = time.time()
            for (_, key, _), reply in zip(batch, replies):
                if reply != b"OK":
                    raise RuntimeError(f"SET failed: {reply!r}")
                acked_at[key] = now
        killed_at = time.time()
        client.close()
        client = None
        kill(process)
        process = None

        # Restart and inspect.
        process = start_server(binary, port, directory, policy, threads)
        client = Resp(port)
        keys = client.command("KEYS", "*")
        assert isinstance(keys, list) or keys is None
        restored: dict[str, str] = {}
        for key_bytes in keys or []:
            key = key_bytes.decode()
            value = client.command("GET", key)
            restored[key] = None if value is None else value.decode()

        for key, value in restored.items():
            if value is None:
                return f"key {key} present but nil"
            if key in baseline:
                if value != baseline[key]:
                    return f"baseline {key} changed to {value!r}"
            elif key in sent:
                if value != sent[key]:
                    return f"torn value {key}: {value!r} != {sent[key]!r}"
            else:
                return f"unknown key {key} with value {value!r}"

        for key, value in baseline.items():
            if restored.get(key) != value:
                return f"baseline {key} lost (policy={policy})"

        if policy == "always":
            for key in acked_at:
                if key not in restored:
                    return f"acknowledged {key!r} lost under appendfsync always (dbsize={len(restored)}, sent={len(sent)}, sample={sorted(restored)[:3]})"
        else:
            # everysec: anything acknowledged more than 1.2 s before the kill must
            # be on disk; the baseline phase covers that window.
            for key, stamp in acked_at.items():
                if killed_at - stamp > 1.2 and key not in restored:
                    return f"{key} lost {killed_at - stamp:.2f}s before the kill"
        return None
    except Exception:
        if process is not None:
            kill(process)
            err = process.stderr.read().decode("utf-8", "replace")
            if err:
                print(f"server stderr:\n{err}", file=sys.stderr)
        raise
    finally:
        if client is not None:
            client.close()
        if process is not None:
            kill(process)
        shutil.rmtree(directory, ignore_errors=True)


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--iterations", type=int, default=None)
    parser.add_argument("--threads", type=int, default=None)
    parser.add_argument(
        "--quick",
        action="store_true",
        help="short run for CI: three iterations instead of a hundred",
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
    # An explicit flag always wins; `--quick` only lowers the defaults.
    iterations = args.iterations if args.iterations is not None else (3 if args.quick else 100)
    threads = args.threads if args.threads is not None else 4
    if not Path(args.bin).exists():
        print(f"binary not found: {args.bin}", file=sys.stderr)
        return 2

    print(f"crash test: {iterations} iterations, {threads} threads, {args.bin}")
    print(f"host: {os.uname().sysname} {os.uname().release} {os.uname().machine}")
    failures = 0
    started = time.time()
    for i in range(iterations):
        policy = "always" if i % 2 == 0 else "everysec"
        problem = one_iteration(args.bin, policy, threads, i)
        if problem:
            failures += 1
            print(f"[{i:3d}] {policy:8s} FAIL: {problem}")
        else:
            print(f"[{i:3d}] {policy:8s} ok")
    elapsed = time.time() - started
    print(f"\n{iterations - failures}/{iterations} iterations recovered cleanly in {elapsed:.1f}s")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
