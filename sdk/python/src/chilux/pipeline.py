"""Pipelines: one batch of commands, sent in bounded chunks.

A pipeline queues commands and sends them in chunks bounded by both a command
count and a byte budget. The count matches the number of commands the server
parses per event, and the byte budget keeps a chunk far below the default
`--client-output-buffer-limit`. Exactly as many replies as commands are read
per chunk.

An unbounded chunk stalls: the server stops reading once its output buffer is
full, while the client is still writing and has not started reading, so neither
side makes progress.

`WAIT` must not head a large batch: the server defers its reply and stops
reading until it arrives, so the commands behind it would wait too.
"""

from __future__ import annotations

from collections.abc import Iterator, Sequence
from typing import Any

from . import errors
from ._apool import AsyncConnectionPool
from .admin import Converter, _AdminCommands
from .client import _Commands
from .pool import ConnectionPool
from .resp import DEFAULT_LIMITS, Limits, encode

__all__ = ["AsyncPipeline", "Pipeline"]

# The server parses this many commands per event.
DEFAULT_CHUNK_COMMANDS = 16
# Far below the default 64 MiB output buffer limit.
DEFAULT_CHUNK_BYTES = 1024 * 1024


def _chunks(
    queued: list[tuple[bytes, Converter | None]],
    chunk_commands: int,
    chunk_bytes: int,
) -> Iterator[list[tuple[bytes, Converter | None]]]:
    chunk: list[tuple[bytes, Converter | None]] = []
    size = 0
    for entry in queued:
        payload = len(entry[0])
        if chunk and (len(chunk) >= chunk_commands or size + payload > chunk_bytes):
            yield chunk
            chunk, size = [], 0
        chunk.append(entry)
        size += payload
    if chunk:
        yield chunk


class _PipelineQueue:
    """The queueing half shared by both pipelines."""

    def __init__(
        self,
        *,
        chunk_commands: int = DEFAULT_CHUNK_COMMANDS,
        chunk_bytes: int = DEFAULT_CHUNK_BYTES,
        limits: Limits = DEFAULT_LIMITS,
    ) -> None:
        if chunk_commands < 1 or chunk_bytes < 1:
            raise ValueError("a pipeline needs a positive chunk size")
        self.chunk_commands = chunk_commands
        self.chunk_bytes = chunk_bytes
        self.limits = limits
        self._queue: list[tuple[bytes, Converter | None]] = []

    def _execute(self, args: Sequence[Any], converter: Converter | None = None) -> Any:
        """Queue one command; the reply is collected by `execute`."""
        self._queue.append((encode(args, self.limits), converter))
        return self

    def __len__(self) -> int:
        return len(self._queue)

    def reset(self) -> None:
        """Drop every queued command."""
        self._queue.clear()

    def _take(self) -> list[tuple[bytes, Converter | None]]:
        queued, self._queue = self._queue, []
        return queued


class Pipeline(_PipelineQueue, _Commands, _AdminCommands):
    """A synchronous pipeline over one pooled connection."""

    def __init__(
        self,
        pool: ConnectionPool,
        *,
        chunk_commands: int = DEFAULT_CHUNK_COMMANDS,
        chunk_bytes: int = DEFAULT_CHUNK_BYTES,
        limits: Limits = DEFAULT_LIMITS,
    ) -> None:
        super().__init__(chunk_commands=chunk_commands, chunk_bytes=chunk_bytes, limits=limits)
        self._pool = pool

    def __enter__(self) -> Pipeline:
        return self

    def __exit__(self, *exc: object) -> None:
        self.reset()

    def execute(self, *, raise_on_error: bool = True) -> list[Any]:
        """Send every queued command and collect the replies in order.

        With `raise_on_error` an error reply raises the mapped exception; the
        connection is discarded, because replies may still be queued on it.
        Without it the exception object takes the place of the reply.
        """
        queued = self._take()
        if not queued:
            return []
        results: list[Any] = []
        connection = self._pool.acquire()
        try:
            for chunk in _chunks(queued, self.chunk_commands, self.chunk_bytes):
                connection.send_payload(b"".join(payload for payload, _ in chunk))
                for _, converter in chunk:
                    reply = connection.read_reply()
                    if isinstance(reply, errors.ErrorReply):
                        error = errors.error_from_reply(reply)
                        if raise_on_error:
                            raise error
                        results.append(error)
                        continue
                    results.append(converter(reply) if converter is not None else reply)
        except BaseException:
            self._pool.release(connection, discard=True)
            raise
        self._pool.release(connection)
        return results


class AsyncPipeline(_PipelineQueue, _Commands, _AdminCommands):
    """An asyncio pipeline over one pooled connection.

    The command methods queue without awaiting; only `execute` is a coroutine.
    """

    def __init__(
        self,
        pool: AsyncConnectionPool,
        *,
        chunk_commands: int = DEFAULT_CHUNK_COMMANDS,
        chunk_bytes: int = DEFAULT_CHUNK_BYTES,
        limits: Limits = DEFAULT_LIMITS,
    ) -> None:
        super().__init__(chunk_commands=chunk_commands, chunk_bytes=chunk_bytes, limits=limits)
        self._pool = pool

    async def __aenter__(self) -> AsyncPipeline:
        return self

    async def __aexit__(self, *exc: object) -> None:
        self.reset()

    async def execute(self, *, raise_on_error: bool = True) -> list[Any]:
        queued = self._take()
        if not queued:
            return []
        results: list[Any] = []
        connection = await self._pool.acquire()
        try:
            for chunk in _chunks(queued, self.chunk_commands, self.chunk_bytes):
                await connection.send_payload(b"".join(payload for payload, _ in chunk))
                for _, converter in chunk:
                    reply = await connection.read_reply()
                    if isinstance(reply, errors.ErrorReply):
                        error = errors.error_from_reply(reply)
                        if raise_on_error:
                            raise error
                        results.append(error)
                        continue
                    results.append(converter(reply) if converter is not None else reply)
        except BaseException:
            await self._pool.release(connection, discard=True)
            raise
        await self._pool.release(connection)
        return results
