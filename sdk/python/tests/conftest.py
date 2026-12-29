"""Fixtures: real chilux servers on free ports, plus a scripted raw server."""

from __future__ import annotations

import os
import shutil
import socket
import subprocess
import tempfile
import threading
import time
from collections.abc import Callable, Iterator
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[3]
STARTUP_TIMEOUT = 20.0


def free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def server_binary() -> Path:
    override = os.environ.get("CHILUX_BIN")
    return Path(override) if override else ROOT / "target" / "release" / "chilux"


def require_binary() -> Path:
    binary = server_binary()
    if not binary.exists():
        pytest.skip(f"{binary} is missing; build it with `cargo build --release -p chilux-server`")
    return binary


class Server:
    """A chilux server started for one test."""

    def __init__(
        self,
        *args: str,
        unix_socket: bool = False,
        metrics: bool = False,
        config: str | None = None,
    ) -> None:
        self.port = free_port()
        self.metrics_port = free_port() if metrics else None
        self.directory = Path(tempfile.mkdtemp(prefix="chilux-sdk-"))
        self.unix_socket = str(self.directory / "chilux.sock") if unix_socket else None
        self.config_path: Path | None = None
        argv = [str(require_binary())]
        if config is not None:
            self.config_path = self.directory / "chilux.conf"
            self.config_path.write_text(config)
            argv += ["--config", str(self.config_path)]
        argv += ["--port", str(self.port), "--dir", str(self.directory)]
        if self.unix_socket is not None:
            argv += ["--unixsocket", self.unix_socket]
        if self.metrics_port is not None:
            argv += ["--metrics-port", str(self.metrics_port)]
        argv += list(args)
        self.argv = argv
        self.process = subprocess.Popen(argv, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        self._wait_ready()

    def _wait_ready(self) -> None:
        deadline = time.monotonic() + STARTUP_TIMEOUT
        while time.monotonic() < deadline:
            if self.process.poll() is not None:
                raise RuntimeError(f"the server exited early: {self.argv}")
            if self.unix_socket is not None and not Path(self.unix_socket).exists():
                time.sleep(0.05)
                continue
            try:
                with socket.create_connection(("127.0.0.1", self.port), timeout=0.2):
                    return
            except OSError:
                time.sleep(0.05)
        raise RuntimeError(f"the server did not start: {self.argv}")

    def stop(self) -> None:
        if self.process.poll() is None:
            self.process.terminate()
            try:
                self.process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                self.process.kill()
                self.process.wait(timeout=10)
        shutil.rmtree(self.directory, ignore_errors=True)


def request_end(buf: bytes) -> int | None:
    """The length of the first multibulk request in `buf`, or `None` when it is partial."""
    if not buf:
        return None
    if buf[:1] != b"*":
        raise AssertionError(f"the SDK sent an inline command: {buf[:32]!r}")
    line_end = buf.find(b"\r\n")
    if line_end < 0:
        return None
    count = int(buf[1:line_end])
    position = line_end + 2
    for _ in range(count):
        if position >= len(buf):
            return None
        if buf[position : position + 1] != b"$":
            raise AssertionError(f"unexpected request element: {buf[position : position + 8]!r}")
        line_end = buf.find(b"\r\n", position)
        if line_end < 0:
            return None
        length = int(buf[position + 1 : line_end])
        position = line_end + 2 + length + 2
        if position > len(buf):
            return None
    return position


def read_request(sock: socket.socket) -> bytes:
    """Read one whole request; the SDK only ever sends multibulk."""
    buf = bytearray()
    while True:
        end = request_end(bytes(buf))
        if end is not None:
            return bytes(buf[:end])
        chunk = sock.recv(65536)
        if not chunk:
            raise AssertionError("the client closed before sending a command")
        buf += chunk


class RawServer:
    """A TCP server that hands every connection to a scripted handler."""

    def __init__(self, handler: Callable[[socket.socket], None]) -> None:
        self.port = free_port()
        self._handler = handler
        self._listener = socket.socket()
        self._listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._listener.bind(("127.0.0.1", self.port))
        self._listener.listen(8)
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._serve, daemon=True)
        self._thread.start()

    def _serve(self) -> None:
        self._listener.settimeout(0.2)
        while not self._stop.is_set():
            try:
                connection, _ = self._listener.accept()
            except TimeoutError:
                continue
            except OSError:
                return
            threading.Thread(target=self._handle, args=(connection,), daemon=True).start()

    def _handle(self, connection: socket.socket) -> None:
        with connection:
            try:
                self._handler(connection)
            except OSError:
                pass

    def stop(self) -> None:
        self._stop.set()
        self._listener.close()
        self._thread.join(timeout=5)


@pytest.fixture
def server() -> Iterator[Server]:
    instance = Server()
    try:
        yield instance
    finally:
        instance.stop()


@pytest.fixture
def auth_server() -> Iterator[Server]:
    instance = Server("--requirepass", "secret")
    try:
        yield instance
    finally:
        instance.stop()


@pytest.fixture
def unix_server() -> Iterator[Server]:
    instance = Server(unix_socket=True)
    try:
        yield instance
    finally:
        instance.stop()


@pytest.fixture
def metrics_server() -> Iterator[Server]:
    instance = Server(metrics=True)
    try:
        yield instance
    finally:
        instance.stop()


@pytest.fixture
def timeout_server() -> Iterator[Server]:
    instance = Server("--timeout", "1")
    try:
        yield instance
    finally:
        instance.stop()


@pytest.fixture
def small_buffer_server() -> Iterator[Server]:
    """A server whose output buffer limit makes chunked pipelining mandatory."""
    instance = Server("--client-output-buffer-limit", "4mb")
    try:
        yield instance
    finally:
        instance.stop()


@pytest.fixture
def aof_server() -> Iterator[Server]:
    instance = Server("--appendonly", "yes")
    try:
        yield instance
    finally:
        instance.stop()


@pytest.fixture
def debug_server() -> Iterator[Server]:
    instance = Server("--enable-debug-command")
    try:
        yield instance
    finally:
        instance.stop()


@pytest.fixture
def config_server() -> Iterator[Server]:
    instance = Server(config="maxmemory 0\n")
    try:
        yield instance
    finally:
        instance.stop()


@pytest.fixture
def replication() -> Iterator[tuple[Server, Server]]:
    """A master and a replica that follows it."""
    master = Server()
    replica = Server("--replicaof", "127.0.0.1", str(master.port))
    try:
        _wait_for_replica(replica)
        yield master, replica
    finally:
        replica.stop()
        master.stop()


def _wait_for_replica(replica: Server) -> None:
    from chilux import Client

    deadline = time.monotonic() + STARTUP_TIMEOUT
    with Client("127.0.0.1", replica.port) as client:
        while time.monotonic() < deadline:
            replication_info = client.info("replication").get("Replication", {})
            if replication_info.get("master_link_status") == "up":
                return
            time.sleep(0.05)
    raise RuntimeError("the replica did not connect to the master")


@pytest.fixture
def raw_server() -> Iterator[Callable[[Callable[[socket.socket], None]], RawServer]]:
    started: list[RawServer] = []

    def start(handler: Callable[[socket.socket], None]) -> RawServer:
        instance = RawServer(handler)
        started.append(instance)
        return instance

    try:
        yield start
    finally:
        for instance in started:
            instance.stop()
