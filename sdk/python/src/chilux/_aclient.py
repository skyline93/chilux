"""The asyncio client: the same command layer over asyncio streams.

Every command method inherited from the command layer answers a coroutine, so
`await client.get(key)` is how a command is run. Only `scan_iter`, `reset`,
`quit`, `metrics` and `close` are defined here, because they need the shell.
"""

from __future__ import annotations

from collections.abc import AsyncIterator, Sequence
from typing import Any

from . import errors
from ._aconnection import AsyncConnection
from ._apool import AsyncConnectionPool
from .admin import Converter, _AdminCommands, _ok, _status
from .client import BulkT, _Commands, _scan, _scan_args
from .metrics import AsyncMetricsClient
from .pipeline import AsyncPipeline
from .resp import DEFAULT_LIMITS, Limits

__all__ = ["AsyncClient"]


class AsyncClient(_Commands, _AdminCommands):
    """An asyncio client over a bounded pool of connections."""

    def __init__(
        self,
        host: str = "127.0.0.1",
        port: int = 6379,
        *,
        password: str | None = None,
        username: str = "default",
        client_name: str | None = None,
        protocol: int = 3,
        decode: bool = True,
        connect_timeout: float | None = 5.0,
        read_timeout: float | None = None,
        write_timeout: float | None = None,
        max_connections: int = 10,
        idle_timeout: float | None = None,
        ping_on_borrow: bool = False,
        unix_socket: str | None = None,
        metrics_host: str | None = None,
        metrics_port: int | None = None,
        metrics_timeout: float | None = 5.0,
        limits: Limits = DEFAULT_LIMITS,
    ) -> None:
        self.host = host
        self.port = port
        self.password = password
        self.username = username
        self.client_name = client_name
        self.protocol = protocol
        self.decode = decode
        self.connect_timeout = connect_timeout
        self.read_timeout = read_timeout
        self.write_timeout = write_timeout
        self.unix_socket = unix_socket
        self.metrics_host = metrics_host or host
        self.metrics_port = metrics_port
        self.metrics_timeout = metrics_timeout
        self.limits = limits
        self._pool = AsyncConnectionPool(
            self._new_connection,
            max_connections=max_connections,
            idle_timeout=idle_timeout,
            ping_on_borrow=ping_on_borrow,
        )

    @property
    def pool(self) -> AsyncConnectionPool:
        return self._pool

    def _new_connection(self) -> AsyncConnection:
        return AsyncConnection(
            host=self.host,
            port=self.port,
            unix_socket=self.unix_socket,
            password=self.password,
            username=self.username,
            client_name=self.client_name,
            protocol=self.protocol,
            connect_timeout=self.connect_timeout,
            read_timeout=self.read_timeout,
            write_timeout=self.write_timeout,
            decode_responses=self.decode,
            limits=self.limits,
        )

    async def _execute(self, args: Sequence[Any], converter: Converter | None = None) -> Any:
        async with self._pool.connection() as connection:
            await connection.send_command(args)
            reply = errors.raise_for_error(await connection.read_reply())
        return converter(reply) if converter is not None else reply

    def pipeline(
        self, *, chunk_commands: int = 16, chunk_bytes: int = 1024 * 1024
    ) -> AsyncPipeline:
        """A pipeline that sends its commands in bounded chunks."""
        return AsyncPipeline(self._pool, chunk_commands=chunk_commands, chunk_bytes=chunk_bytes)

    async def scan_iter(
        self,
        match: str | None = None,
        count: int | None = None,
        type: str | None = None,
    ) -> AsyncIterator[BulkT]:
        """Iterate the key space with `SCAN`; each round trip borrows a connection."""
        cursor = 0
        while True:
            cursor, keys = await self._execute(_scan_args(cursor, match, count, type), _scan)
            for key in keys:
                yield key
            if cursor == 0:
                return

    async def reset(self) -> bool:
        """`RESET` on one connection, which is then discarded.

        `RESET` clears the protocol version, the connection name and the
        authentication, so the connection cannot go back into the pool.
        """
        connection = await self._pool.acquire()
        try:
            await connection.send_command(["RESET"])
            reply = errors.raise_for_error(await connection.read_reply())
        finally:
            await self._pool.release(connection, discard=True)
        return _status(reply).upper() == "RESET"

    async def quit(self) -> bool:
        """`QUIT` on one connection; the server closes it, so it is discarded."""
        connection = await self._pool.acquire()
        try:
            await connection.send_command(["QUIT"])
            reply = errors.raise_for_error(await connection.read_reply())
        finally:
            await self._pool.release(connection, discard=True)
        return _ok(reply)

    async def metrics(self) -> dict[str, float]:
        """Scrape the Prometheus endpoint into metric name to value."""
        return (await self._metrics_client().scrape()).values

    async def metrics_text(self) -> str:
        """The raw exposition text of the Prometheus endpoint."""
        return (await self._metrics_client().scrape()).text

    def _metrics_client(self) -> AsyncMetricsClient:
        if self.metrics_port is None:
            raise ValueError("scraping metrics needs metrics_port")
        return AsyncMetricsClient(
            self.metrics_host, self.metrics_port, timeout=self.metrics_timeout
        )

    async def close(self) -> None:
        await self._pool.close()

    async def __aenter__(self) -> AsyncClient:
        return self

    async def __aexit__(self, *exc: object) -> None:
        await self.close()
