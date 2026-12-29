"""Pipelines: bounded chunks, ordered replies and what an error does to the batch."""

from __future__ import annotations

import asyncio
import socket
from collections.abc import Callable
from typing import Any

import pytest

from chilux import AsyncClient, Client, errors
from chilux.pipeline import _chunks
from conftest import RawServer, Server, read_request, request_end

HELLO_REPLY = b"%1\r\n$5\r\nproto\r\n:3\r\n"


def read_requests(sock: socket.socket, count: int) -> None:
    """Consume `count` whole requests without answering them."""
    buf = bytearray()
    seen = 0
    while seen < count:
        end = request_end(bytes(buf))
        if end is not None:
            del buf[:end]
            seen += 1
            continue
        chunk = sock.recv(65536)
        if not chunk:
            raise AssertionError("the client closed before sending every command")
        buf += chunk


def test_chunks_are_bounded_by_count_and_bytes() -> None:
    queued = [(b"x" * 10, None) for _ in range(10)]
    assert [len(chunk) for chunk in _chunks(queued, 4, 1000)] == [4, 4, 2]
    assert [len(chunk) for chunk in _chunks(queued, 100, 25)] == [2, 2, 2, 2, 2]
    # A single command larger than the budget still gets a chunk of its own.
    oversized = [(b"x" * 100, None), (b"x" * 10, None)]
    assert [len(chunk) for chunk in _chunks(oversized, 100, 25)] == [1, 1]


def test_a_pipeline_needs_a_positive_chunk_size(server: Server) -> None:
    with Client("127.0.0.1", server.port) as client:
        with pytest.raises(ValueError):
            client.pipeline(chunk_commands=0)
        with pytest.raises(ValueError):
            client.pipeline(chunk_bytes=0)


def test_replies_come_back_in_order(server: Server) -> None:
    with Client("127.0.0.1", server.port) as client:
        pipeline = client.pipeline()
        for index in range(100):
            pipeline.set("k", index)
            pipeline.get("k")
        assert len(pipeline) == 200
        # Queueing does not borrow a connection.
        assert client.pool.idle_connections == 0
        replies = pipeline.execute()
        assert replies == [item for index in range(100) for item in (True, str(index))]
        assert len(pipeline) == 0
        assert client.pool.idle_connections == 1


def test_a_pipeline_of_one_command_per_chunk(server: Server) -> None:
    with Client("127.0.0.1", server.port) as client:
        pipeline = client.pipeline(chunk_commands=1)
        for _ in range(20):
            pipeline.incr("counter")
        assert pipeline.execute() == list(range(1, 21))


def test_an_empty_pipeline_answers_an_empty_list(server: Server) -> None:
    with Client("127.0.0.1", server.port) as client:
        pipeline = client.pipeline()
        assert pipeline.execute() == []
        pipeline.set("k", "v")
        pipeline.reset()
        assert pipeline.execute() == []
        assert client.dbsize() == 0


def test_a_ten_thousand_command_pipeline(server: Server) -> None:
    with Client("127.0.0.1", server.port) as client:
        pipeline = client.pipeline()
        for index in range(10_000):
            pipeline.set(f"key:{index}", index)
        assert pipeline.execute() == [True] * 10_000
        assert client.dbsize() == 10_000
        assert client.pool.idle_connections == 1

        reader = client.pipeline()
        for index in range(10_000):
            reader.get(f"key:{index}")
        assert reader.execute() == [str(index) for index in range(10_000)]


def test_an_unbounded_chunk_stalls_the_connection(small_buffer_server: Server) -> None:
    value = "x" * (32 * 1024)
    with Client("127.0.0.1", small_buffer_server.port, write_timeout=2.0) as client:
        client.set("big", value)
        chunked = client.pipeline()
        for _ in range(1000):
            chunked.set("big", value, get=True)
        replies = chunked.execute()
        assert len(replies) == 1000
        assert all(reply == value for reply in replies)

        # The same batch in one chunk queues every reply before the client reads
        # the first one. The server stops reading once its output buffer is
        # full, so the client waits in `sendall` for a server that waits for the
        # client: the write times out.
        whole = client.pipeline(chunk_commands=100_000, chunk_bytes=64 * 1024 * 1024)
        for _ in range(1000):
            whole.set("big", value, get=True)
        with pytest.raises(errors.ConnectionError):
            whole.execute()
        assert client.pool.idle_connections == 0


def test_an_error_reply_raises_and_discards_the_connection(server: Server) -> None:
    with Client("127.0.0.1", server.port) as client:
        pipeline = client.pipeline()
        pipeline.set("k", "v")
        pipeline.execute_command("NOPE")
        pipeline.get("k")
        with pytest.raises(errors.CommandError, match="unknown command"):
            pipeline.execute()
        # The replies behind the error are still on the wire.
        assert client.pool.idle_connections == 0
        assert client.get("k") == "v"


def test_an_error_reply_can_take_the_place_of_its_reply(server: Server) -> None:
    with Client("127.0.0.1", server.port) as client:
        pipeline = client.pipeline()
        pipeline.set("k", "v")
        pipeline.execute_command("NOPE")
        pipeline.get("k")
        replies = pipeline.execute(raise_on_error=False)
        assert replies[0] is True
        assert isinstance(replies[1], errors.CommandError)
        assert replies[2] == "v"
        assert client.pool.idle_connections == 1


def test_an_eof_in_the_middle_of_a_batch(
    raw_server: Callable[[Callable[[Any], None]], RawServer],
) -> None:
    def handler(connection: Any) -> None:
        read_request(connection)
        connection.sendall(HELLO_REPLY)
        read_requests(connection, 2)
        connection.sendall(b"+OK\r\n")

    server = raw_server(handler)
    with Client("127.0.0.1", server.port) as client:
        pipeline = client.pipeline()
        pipeline.ping()
        pipeline.ping()
        with pytest.raises(errors.ConnectionClosedError):
            pipeline.execute()
        assert client.pool.idle_connections == 0


def test_the_async_pipeline(server: Server) -> None:
    async def scenario() -> None:
        async with AsyncClient("127.0.0.1", server.port) as client:
            pipeline = client.pipeline()
            for index in range(50):
                pipeline.set(f"key:{index}", index)
            assert len(pipeline) == 50
            assert await pipeline.execute() == [True] * 50

            failing = client.pipeline()
            failing.get("key:1")
            failing.execute_command("NOPE")
            replies = await failing.execute(raise_on_error=False)
            assert replies[0] == "1"
            assert isinstance(replies[1], errors.CommandError)

            with pytest.raises(errors.CommandError):
                await client.pipeline().execute_command("NOPE").execute()

            assert {key async for key in client.scan_iter()} == {
                f"key:{index}" for index in range(50)
            }

    asyncio.run(scenario())
