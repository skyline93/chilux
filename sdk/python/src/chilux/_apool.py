"""asyncio connection pool.

There is one kind of connection: chilux has no pub/sub and no blocking
commands, so no connection is ever reserved for out-of-band replies.
"""

from __future__ import annotations

import asyncio
import contextlib
import time
from collections import deque
from collections.abc import AsyncIterator, Callable

from . import errors
from ._aconnection import AsyncConnection

__all__ = ["AsyncConnectionPool"]


class AsyncConnectionPool:
    """A bounded pool of connections, reused most-recently-used first."""

    def __init__(
        self,
        factory: Callable[[], AsyncConnection],
        *,
        max_connections: int = 10,
        idle_timeout: float | None = None,
        ping_on_borrow: bool = False,
    ) -> None:
        self._factory = factory
        self._max_connections = max_connections
        self._idle_timeout = idle_timeout
        self._ping_on_borrow = ping_on_borrow
        self._idle: deque[AsyncConnection] = deque()
        self._slots = asyncio.Semaphore(max_connections)
        self._closed = False

    @property
    def idle_connections(self) -> int:
        return len(self._idle)

    async def acquire(self, timeout: float | None = None) -> AsyncConnection:
        """Take a connection, waiting for a free slot when the pool is full."""
        if self._closed:
            raise errors.ConnectionError("the connection pool is closed")
        try:
            if timeout is None:
                await self._slots.acquire()
            else:
                await asyncio.wait_for(self._slots.acquire(), timeout)
        except TimeoutError as exc:
            raise errors.TimeoutError("timed out waiting for a free connection") from exc
        try:
            return await self._take()
        except BaseException:
            self._slots.release()
            raise

    async def release(self, connection: AsyncConnection, *, discard: bool = False) -> None:
        """Return a connection, or close it when it must not be reused.

        `RESET` is deliberately not sent: it clears authentication, so using it
        as pool cleanup would force a handshake on every borrow.
        """
        try:
            if discard or self._closed or connection.closed or not connection.is_reusable():
                await connection.close()
            else:
                connection.last_used = time.monotonic()
                self._idle.append(connection)
        finally:
            self._slots.release()

    @contextlib.asynccontextmanager
    async def connection(self, *, discard: bool = False) -> AsyncIterator[AsyncConnection]:
        connection = await self.acquire()
        try:
            yield connection
        except errors.ConnectionError:
            # The connection may have left a partial reply on the wire.
            await self.release(connection, discard=True)
            raise
        except BaseException:
            await self.release(connection, discard=discard)
            raise
        else:
            await self.release(connection, discard=discard)

    async def close(self) -> None:
        self._closed = True
        while self._idle:
            await self._idle.pop().close()

    async def __aenter__(self) -> AsyncConnectionPool:
        return self

    async def __aexit__(self, *exc: object) -> None:
        await self.close()

    async def _take(self) -> AsyncConnection:
        while self._idle:
            connection = self._idle.pop()
            if await self._usable(connection):
                return connection
            await connection.close()
        connection = self._factory()
        await connection.connect()
        return connection

    async def _usable(self, connection: AsyncConnection) -> bool:
        """Whether an idle connection may be handed out again."""
        if connection.closed or not connection.is_reusable():
            return False
        if (
            self._idle_timeout is not None
            and time.monotonic() - connection.last_used > self._idle_timeout
        ):
            return False
        if self._ping_on_borrow and not await connection.ping():
            return False
        return True
