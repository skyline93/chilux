"""Error mapping: every documented reply becomes its documented exception."""

from __future__ import annotations

import socket
import time
from collections.abc import Callable

import pytest

from chilux import Client, errors
from conftest import RawServer, Server, read_request

HELLO_REPLY = b"%1\r\n$5\r\nproto\r\n:3\r\n"

# The prefixes of docs/commands.md and the class each one maps to.
DOCUMENTED = [
    (b"ERR unknown command 'NOPE'", errors.CommandError),
    (b"WRONGTYPE Operation against a key holding the wrong kind of value", errors.WrongTypeError),
    (b"NOAUTH Authentication required.", errors.AuthError),
    (b"WRONGPASS invalid username-password pair or user is disabled.", errors.AuthError),
    (b"OOM command not allowed when used memory > 'maxmemory'.", errors.OutOfMemoryError),
    (b"READONLY You can't write against a read only replica.", errors.ReadOnlyError),
    (b"NOREPLICAS Not enough good replicas to write.", errors.NoReplicasError),
    (b"MISCONF Errors writing to the append only file: disk", errors.MisconfigError),
    (b"NOPROTO unsupported protocol version", errors.NoProtoError),
]


def test_every_documented_prefix_maps_to_its_class() -> None:
    for raw, expected in DOCUMENTED:
        error = errors.error_from_reply(errors.ErrorReply(raw))
        assert isinstance(error, expected), raw
        assert error.prefix == raw.split(b" ", 1)[0].decode()
        assert error.raw == raw


def test_an_unknown_prefix_is_a_plain_reply_error() -> None:
    error = errors.error_from_reply(errors.ErrorReply(b"SOMETHING new"))
    assert type(error) is errors.ReplyError
    assert error.message == "SOMETHING new"


def test_a_protocol_error_is_a_connection_error() -> None:
    error = errors.error_from_reply(errors.ErrorReply(b"ERR Protocol error: bad request"))
    assert isinstance(error, errors.ProtocolError)
    assert isinstance(error, errors.ConnectionError)


def test_raise_for_error_passes_replies_through() -> None:
    assert errors.raise_for_error(b"OK") == b"OK"
    with pytest.raises(errors.CommandError):
        errors.raise_for_error(errors.ErrorReply(b"ERR bad"))


@pytest.mark.parametrize("raw, expected", DOCUMENTED)
def test_a_client_maps_an_injected_error_reply(
    raw_server: Callable[[Callable[[socket.socket], None]], RawServer],
    raw: bytes,
    expected: type[errors.ReplyError],
) -> None:
    def handler(connection: socket.socket) -> None:
        read_request(connection)
        connection.sendall(HELLO_REPLY)
        read_request(connection)
        connection.sendall(b"-" + raw + b"\r\n")

    server = raw_server(handler)
    with Client("127.0.0.1", server.port) as client:
        with pytest.raises(expected):
            client.get("k")


def test_a_protocol_error_reply_discards_the_connection(
    raw_server: Callable[[Callable[[socket.socket], None]], RawServer],
) -> None:
    def handler(connection: socket.socket) -> None:
        read_request(connection)
        connection.sendall(HELLO_REPLY)
        read_request(connection)
        connection.sendall(b"-ERR Protocol error: too big request\r\n")

    server = raw_server(handler)
    with Client("127.0.0.1", server.port) as client:
        with pytest.raises(errors.ProtocolError):
            client.get("k")
        assert client.pool.idle_connections == 0


def test_a_clean_eof_at_a_reply_boundary(
    raw_server: Callable[[Callable[[socket.socket], None]], RawServer],
) -> None:
    def handler(connection: socket.socket) -> None:
        read_request(connection)
        connection.sendall(HELLO_REPLY)
        read_request(connection)

    server = raw_server(handler)
    with Client("127.0.0.1", server.port) as client:
        with pytest.raises(errors.ConnectionClosedError):
            client.get("k")


def test_an_eof_in_the_middle_of_a_reply(
    raw_server: Callable[[Callable[[socket.socket], None]], RawServer],
) -> None:
    def handler(connection: socket.socket) -> None:
        read_request(connection)
        connection.sendall(HELLO_REPLY)
        read_request(connection)
        connection.sendall(b"$10\r\nabc")

    server = raw_server(handler)
    with Client("127.0.0.1", server.port) as client:
        with pytest.raises(errors.IncompleteReplyError):
            client.get("k")


def test_a_read_timeout(
    raw_server: Callable[[Callable[[socket.socket], None]], RawServer],
) -> None:
    def handler(connection: socket.socket) -> None:
        read_request(connection)
        connection.sendall(HELLO_REPLY)
        read_request(connection)
        time.sleep(2)

    server = raw_server(handler)
    with Client("127.0.0.1", server.port, read_timeout=0.2) as client:
        with pytest.raises(errors.TimeoutError):
            client.get("k")


def test_a_refused_connection() -> None:
    from conftest import free_port

    port = free_port()
    with Client("127.0.0.1", port, connect_timeout=1.0) as client:
        with pytest.raises(errors.ConnectionError):
            client.get("k")


def test_the_server_errors_of_the_command_reference(server: Server) -> None:
    with Client("127.0.0.1", server.port) as client:
        with pytest.raises(errors.CommandError, match="unknown command"):
            client.execute_command("NOPE")
        with pytest.raises(errors.CommandError, match="wrong number of arguments"):
            client.execute_command("GET")
        with pytest.raises(errors.CommandError, match="syntax error"):
            client.execute_command("SET", "k", "v", "BOGUS")
        client.set("counter", "not a number")
        with pytest.raises(errors.CommandError, match="not an integer"):
            client.incr("counter")
        with pytest.raises(errors.CommandError, match="out of range"):
            client.select(1)


def test_an_unknown_command_is_never_retried(server: Server) -> None:
    with Client("127.0.0.1", server.port) as client:
        stats = client.info("stats")["Stats"]
        before = int(stats["total_commands_processed"])
        with pytest.raises(errors.CommandError):
            client.execute_command("NOPE")
        after = int(client.info("stats")["Stats"]["total_commands_processed"])
        assert after - before == 2


def test_authentication(auth_server: Server, server: Server) -> None:
    with Client("127.0.0.1", auth_server.port, password="secret") as client:
        assert client.ping() == "PONG"
    with Client("127.0.0.1", auth_server.port) as client:
        with pytest.raises(errors.AuthError):
            client.ping()
    with Client("127.0.0.1", auth_server.port, password="wrong") as client:
        with pytest.raises(errors.AuthError):
            client.ping()
    with Client("127.0.0.1", server.port) as client:
        with pytest.raises(errors.CommandError, match="no password is set"):
            client.auth("secret")


def test_a_read_only_replica_refuses_writes(replication: tuple[Server, Server]) -> None:
    _master, replica = replication
    with Client("127.0.0.1", replica.port) as client:
        with pytest.raises(errors.ReadOnlyError):
            client.set("k", "v")
        assert client.get("k") is None


def test_the_write_gate_reports_noreplicas(server: Server) -> None:
    with Client("127.0.0.1", server.port) as client:
        assert client.config_set_many({"min-replicas-to-write": 1, "min-replicas-max-lag": 0})
        with pytest.raises(errors.NoReplicasError):
            client.set("k", "v")
        assert client.config_set("min-replicas-to-write", 0)
        assert client.set("k", "v")


def test_out_of_memory(server: Server) -> None:
    with Client("127.0.0.1", server.port) as client:
        assert client.config_set("maxmemory", 1024)
        with pytest.raises(errors.OutOfMemoryError):
            client.set("k", "x" * 4096)
        assert client.config_set("maxmemory", 0)


def test_a_rejected_pair_changes_nothing(server: Server) -> None:
    with Client("127.0.0.1", server.port) as client:
        before = client.config_get("maxclients")["maxclients"]
        with pytest.raises(errors.CommandError):
            client.config_set_many({"maxclients": 100, "nonsense": 1})
        assert client.config_get("maxclients")["maxclients"] == before
