"""Synchronous connection: one socket, its handshake and its reply reader.

A connection carries one in-flight command or one pipeline chunk at a time.
Replies are strictly ordered and carry no correlation id, so the connection is
exclusive while it is in use.
"""

from __future__ import annotations

import select
import socket
import time
from collections.abc import Sequence
from typing import Any

from . import errors
from .resp import (
    DEFAULT_LIMITS,
    Incomplete,
    Limits,
    decode,
    encode,
    hello_args,
    hello_result,
    parse,
    text,
)

__all__ = ["Connection"]

# Reading at least as much as is already buffered keeps the parser's retry work
# amortised instead of quadratic on large replies.
READ_SIZE = 64 * 1024
MAX_READ = 64 * 1024 * 1024


def _deadline(timeout: float | None) -> float | None:
    return None if timeout is None else time.monotonic() + timeout


class Connection:
    """A TCP or Unix domain socket to a chilux server."""

    def __init__(
        self,
        *,
        host: str = "127.0.0.1",
        port: int = 6379,
        unix_socket: str | None = None,
        password: str | None = None,
        username: str = "default",
        client_name: str | None = None,
        protocol: int = 3,
        connect_timeout: float | None = 5.0,
        read_timeout: float | None = None,
        write_timeout: float | None = None,
        decode_responses: bool = False,
        limits: Limits = DEFAULT_LIMITS,
    ) -> None:
        self.host = host
        self.port = port
        self.unix_socket = unix_socket
        self.password = password
        self.username = username
        self.client_name = client_name
        self.protocol = protocol
        self.connect_timeout = connect_timeout
        self.read_timeout = read_timeout
        self.write_timeout = write_timeout
        self.decode_responses = decode_responses
        self.limits = limits
        self.last_used = time.monotonic()
        self.hello: dict[str, Any] = {}
        self.server_version: str | None = None
        self._sock: socket.socket | None = None
        self._buf = bytearray()
        self._pos = 0

    @property
    def closed(self) -> bool:
        return self._sock is None

    def connect(self) -> None:
        """Open the socket and run the handshake."""
        if self._sock is not None:
            return
        self._sock = self._open()
        try:
            self._handshake()
        except BaseException:
            self.close()
            raise

    def close(self) -> None:
        sock, self._sock = self._sock, None
        self._buf.clear()
        self._pos = 0
        if sock is not None:
            try:
                sock.close()
            except OSError:
                pass

    def send_command(self, args: Sequence[Any]) -> None:
        self.send_payload(encode(args, self.limits))

    def send_payload(self, payload: bytes) -> None:
        sock = self._socket()
        self._arm(_deadline(self.write_timeout))
        try:
            sock.sendall(payload)
        except TimeoutError as exc:
            raise errors.TimeoutError("writing a command timed out") from exc
        except OSError as exc:
            raise errors.ConnectionError(f"writing a command failed: {exc}") from exc

    def read_reply(self) -> Any:
        """Read one reply. An error reply is returned as `ErrorReply`, not raised."""
        deadline = _deadline(self.read_timeout)
        while True:
            parsed = parse(self._buf, self._pos, self.limits)
            if isinstance(parsed, Incomplete):
                self._fill(deadline)
                continue
            value, self._pos = parsed
            self._compact()
            return decode(value) if self.decode_responses else value

    def ping(self) -> bool:
        """Round-trip a `PING`; used as an optional liveness check on borrow."""
        try:
            reply = self._request(["PING"])
        except errors.ChiluxError:
            return False
        return isinstance(reply, (bytes, str)) and text(reply).upper() == "PONG"

    def is_reusable(self) -> bool:
        """Whether the socket still looks usable, without sending anything.

        A readable socket holds either a reply nobody asked for or the end of the
        stream; both mean the connection must not be handed out again.
        """
        sock = self._sock
        if sock is None:
            return False
        try:
            readable, _, _ = select.select([sock], [], [], 0)
        except (OSError, ValueError):
            return False
        return not readable

    def _socket(self) -> socket.socket:
        sock = self._sock
        if sock is None:
            raise errors.ConnectionError("the connection is closed")
        return sock

    def _open(self) -> socket.socket:
        if self.unix_socket is not None:
            sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            sock.settimeout(self.connect_timeout)
            try:
                sock.connect(self.unix_socket)
            except TimeoutError as exc:
                sock.close()
                raise errors.TimeoutError(f"connecting to {self.unix_socket} timed out") from exc
            except OSError as exc:
                sock.close()
                raise errors.ConnectionError(
                    f"cannot connect to {self.unix_socket}: {exc}"
                ) from exc
            return sock
        try:
            sock = socket.create_connection((self.host, self.port), timeout=self.connect_timeout)
        except TimeoutError as exc:
            raise errors.TimeoutError(f"connecting to {self.host}:{self.port} timed out") from exc
        except OSError as exc:
            raise errors.ConnectionError(
                f"cannot connect to {self.host}:{self.port}: {exc}"
            ) from exc
        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        return sock

    def _handshake(self) -> None:
        for protocol in self._handshake_protocols():
            reply = self._request(
                hello_args(protocol, self.password, self.username, self.client_name)
            )
            mapping = hello_result(reply)
            if mapping is None:
                continue
            self.hello = mapping
            self.server_version = text(mapping.get("version"))
            negotiated = mapping.get("proto")
            self.protocol = negotiated if isinstance(negotiated, int) else protocol
            return
        raise errors.NoProtoError("the server supports neither RESP3 nor RESP2")

    def _handshake_protocols(self) -> list[int]:
        # A server without RESP3 still speaks RESP2.
        return [self.protocol] if self.protocol == 2 else [self.protocol, 2]

    def _request(self, args: Sequence[Any]) -> Any:
        self.send_command(args)
        return self.read_reply()

    def _arm(self, deadline: float | None) -> None:
        sock = self._socket()
        if deadline is None:
            sock.settimeout(None)
            return
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise errors.TimeoutError("the operation timed out")
        sock.settimeout(remaining)

    def _fill(self, deadline: float | None) -> None:
        sock = self._socket()
        want = min(max(READ_SIZE, len(self._buf) - self._pos), MAX_READ)
        self._arm(deadline)
        try:
            chunk = sock.recv(want)
        except TimeoutError as exc:
            raise errors.TimeoutError("reading a reply timed out") from exc
        except OSError as exc:
            raise errors.ConnectionError(f"reading a reply failed: {exc}") from exc
        if not chunk:
            if self._pos >= len(self._buf):
                raise errors.ConnectionClosedError("the server closed the connection")
            raise errors.IncompleteReplyError(
                "the server closed the connection in the middle of a reply"
            )
        self._buf += chunk

    def _compact(self) -> None:
        if self._pos == 0:
            return
        if self._pos >= len(self._buf):
            self._buf.clear()
            self._pos = 0
        elif self._pos >= READ_SIZE:
            del self._buf[: self._pos]
            self._pos = 0
