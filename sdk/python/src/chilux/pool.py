"""Synchronous connection pool.

There is one kind of connection: chilux has no pub/sub and no blocking
commands, so no connection is ever reserved for out-of-band replies.
"""

from __future__ import annotations

import contextlib
import threading
import time
from collections import deque
from collections.abc import Callable, Iterator

from . import errors
from ._connection import Connection

__all__ = ["ConnectionPool"]


class ConnectionPool:
    """A bounded pool of connections, reused most-recently-used first."""

    def __init__(
        self,
        factory: Callable[[], Connection],
        *,
        max_connections: int = 10,
        idle_timeout: float | None = None,
        ping_on_borrow: bool = False,
    ) -> None:
        self._factory = factory
        self._max_connections = max_connections
        self._idle_timeout = idle_timeout
        self._ping_on_borrow = ping_on_borrow
        self._idle: deque[Connection] = deque()
        self._slots = threading.BoundedSemaphore(max_connections)
        self._closed = False

    @property
    def idle_connections(self) -> int:
        return len(self._idle)

    def acquire(self, timeout: float | None = None) -> Connection:
        """Take a connection, waiting for a free slot when the pool is full."""
        if self._closed:
            raise errors.ConnectionError("the connection pool is closed")
        if not self._slots.acquire(timeout=timeout):
            raise errors.TimeoutError("timed out waiting for a free connection")
        try:
            return self._take()
        except BaseException:
            self._slots.release()
            raise

    def release(self, connection: Connection, *, discard: bool = False) -> None:
        """Return a connection, or close it when it must not be reused.

        `RESET` is deliberately not sent: it clears authentication, so using it
        as pool cleanup would force a handshake on every borrow.
        """
        try:
            if discard or self._closed or not self._live(connection):
                connection.close()
            else:
                connection.last_used = time.monotonic()
                self._idle.append(connection)
        finally:
            self._slots.release()

    @contextlib.contextmanager
    def connection(self, *, discard: bool = False) -> Iterator[Connection]:
        connection = self.acquire()
        try:
            yield connection
        except errors.ConnectionError:
            # The connection may have left a partial reply on the wire.
            self.release(connection, discard=True)
            raise
        except BaseException:
            self.release(connection, discard=discard)
            raise
        else:
            self.release(connection, discard=discard)

    def close(self) -> None:
        self._closed = True
        while self._idle:
            self._idle.pop().close()

    def __enter__(self) -> ConnectionPool:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    def _take(self) -> Connection:
        while self._idle:
            connection = self._idle.pop()
            if self._usable(connection):
                return connection
            connection.close()
        connection = self._factory()
        connection.connect()
        return connection

    def _live(self, connection: Connection) -> bool:
        """Whether a returned connection may go back into the pool."""
        return not connection.closed and connection.is_reusable()

    def _usable(self, connection: Connection) -> bool:
        """Whether an idle connection may be handed out again."""
        if not self._live(connection):
            return False
        if (
            self._idle_timeout is not None
            and time.monotonic() - connection.last_used > self._idle_timeout
        ):
            return False
        if self._ping_on_borrow and not connection.ping():
            return False
        return True
