"""asyncio connection: the same protocol shell over asyncio streams.

Only the IO differs from the synchronous connection; encoding, parsing and the
handshake are shared.
"""

from __future__ import annotations

import asyncio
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

__all__ = ["AsyncConnection"]

# Reading at least as much as is already buffered keeps the parser's retry work
# amortised instead of quadratic on large replies.
READ_SIZE = 64 * 1024
MAX_READ = 64 * 1024 * 1024


def _deadline(timeout: float | None) -> float | None:
    return None if timeout is None else time.monotonic() + timeout


async def _with_deadline(awaitable: Any, deadline: float | None) -> Any:
    if deadline is None:
        return await awaitable
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        close = getattr(awaitable, "close", None)
        if close is not None:
            close()
        raise errors.TimeoutError("the operation timed out")
    return await asyncio.wait_for(awaitable, remaining)


class AsyncConnection:
    """A TCP or Unix domain socket to a chilux server, driven by asyncio."""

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
        self._reader: asyncio.StreamReader | None = None
        self._writer: asyncio.StreamWriter | None = None
        self._buf = bytearray()
        self._pos = 0

    @property
    def closed(self) -> bool:
        return self._writer is None

    async def connect(self) -> None:
        """Open the socket and run the handshake."""
        if self._writer is not None:
            return
        self._reader, self._writer = await self._open()
        try:
            await self._handshake()
        except BaseException:
            await self.close()
            raise

    async def close(self) -> None:
        writer, self._writer = self._writer, None
        self._reader = None
        self._buf.clear()
        self._pos = 0
        if writer is not None:
            writer.close()
            try:
                await writer.wait_closed()
            except OSError:
                pass

    async def send_command(self, args: Sequence[Any]) -> None:
        await self.send_payload(encode(args, self.limits))

    async def send_payload(self, payload: bytes) -> None:
        writer = self._stream_writer()
        try:
            writer.write(payload)
            await _with_deadline(writer.drain(), _deadline(self.write_timeout))
        except TimeoutError as exc:
            raise errors.TimeoutError("writing a command timed out") from exc
        except OSError as exc:
            raise errors.ConnectionError(f"writing a command failed: {exc}") from exc

    async def read_reply(self) -> Any:
        """Read one reply. An error reply is returned as `ErrorReply`, not raised."""
        deadline = _deadline(self.read_timeout)
        while True:
            parsed = parse(self._buf, self._pos, self.limits)
            if isinstance(parsed, Incomplete):
                await self._fill(deadline)
                continue
            value, self._pos = parsed
            self._compact()
            return decode(value) if self.decode_responses else value

    async def ping(self) -> bool:
        """Round-trip a `PING`; used as an optional liveness check on borrow."""
        try:
            reply = await self._request(["PING"])
        except errors.ChiluxError:
            return False
        return isinstance(reply, (bytes, str)) and text(reply).upper() == "PONG"

    def is_reusable(self) -> bool:
        """Whether the socket still looks usable, without sending anything."""
        writer = self._writer
        if writer is None or writer.is_closing():
            return False
        sock = writer.get_extra_info("socket")
        if sock is None:
            return False
        try:
            readable, _, _ = select.select([sock], [], [], 0)
        except (OSError, ValueError):
            return False
        return not readable

    def _stream_writer(self) -> asyncio.StreamWriter:
        writer = self._writer
        if writer is None:
            raise errors.ConnectionError("the connection is closed")
        return writer

    def _stream_reader(self) -> asyncio.StreamReader:
        reader = self._reader
        if reader is None:
            raise errors.ConnectionError("the connection is closed")
        return reader

    async def _open(self) -> tuple[asyncio.StreamReader, asyncio.StreamWriter]:
        if self.unix_socket is not None:
            target = self.unix_socket
            opener = asyncio.open_unix_connection(target)
        else:
            target = f"{self.host}:{self.port}"
            opener = asyncio.open_connection(self.host, self.port)
        try:
            reader, writer = await _with_deadline(opener, _deadline(self.connect_timeout))
        except TimeoutError as exc:
            raise errors.TimeoutError(f"connecting to {target} timed out") from exc
        except OSError as exc:
            raise errors.ConnectionError(f"cannot connect to {target}: {exc}") from exc
        if self.unix_socket is None:
            sock = writer.get_extra_info("socket")
            if sock is not None:
                sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        return reader, writer

    async def _handshake(self) -> None:
        for protocol in self._handshake_protocols():
            reply = await self._request(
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

    async def _request(self, args: Sequence[Any]) -> Any:
        await self.send_command(args)
        return await self.read_reply()

    async def _fill(self, deadline: float | None) -> None:
        reader = self._stream_reader()
        want = min(max(READ_SIZE, len(self._buf) - self._pos), MAX_READ)
        try:
            chunk = await _with_deadline(reader.read(want), deadline)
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
