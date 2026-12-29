"""The command surface, the connection pool and the two client shells."""

from __future__ import annotations

import asyncio
import re
import time
import tomllib
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest

import chilux
from chilux import AsyncClient, Client, errors
from chilux.admin import _AdminCommands
from chilux.client import _Commands
from chilux.pipeline import AsyncPipeline, Pipeline
from conftest import ROOT, RawServer, Server, read_request

COMMAND_TABLE = ROOT / "crates" / "chilux-server" / "src" / "dispatch" / "command_info.rs"
PYPROJECT = Path(__file__).resolve().parents[1] / "pyproject.toml"

# Dispatchable, but absent from the server's command table.
UNLISTED = ["wait", "bgrewriteaof"]

# The replication stream is out of scope for v1, so `PSYNC` has no method.
WITHOUT_A_METHOD = {"psync"}

# Commands whose methods do not carry the command's own name.
METHODS = {
    "client": [
        "client_getname",
        "client_id",
        "client_info",
        "client_kill",
        "client_list",
        "client_setinfo",
        "client_setname",
    ],
    "command": ["command_count", "command_docs", "command_info"],
    "config": ["config_get", "config_rewrite", "config_set", "config_set_many"],
    "debug": [
        "debug_jmap",
        "debug_object",
        "debug_set_active_expire",
        "debug_sleep",
    ],
    "del": ["delete"],
    "info": ["chilux_version", "info"],
    "slaveof": ["replicaof"],
    "slowlog": ["slowlog_get", "slowlog_help", "slowlog_len", "slowlog_reset"],
}

# `QUIT` closes the connection and `RESET` drops its state, so a pipeline, which
# keeps using its connection, must not queue them.
SHELL_ONLY = {"quit", "reset"}

HELLO_REPLY = b"%1\r\n$5\r\nproto\r\n:3\r\n"


def server_commands() -> list[str]:
    """The command names of the server's own table."""
    source = COMMAND_TABLE.read_text(encoding="utf-8")
    start = source.index("const COMMANDS")
    end = source.index("];", start)
    return re.findall(r'"([a-z]+)"', source[start:end])


def methods_for(command: str) -> list[str]:
    return METHODS.get(command, [command])


def documented_methods() -> set[str]:
    names = {"execute_command"}
    for command in covered_commands():
        names.update(methods_for(command))
    return names


def covered_commands() -> list[str]:
    return [command for command in server_commands() + UNLISTED if command not in WITHOUT_A_METHOD]


def test_every_command_has_a_method() -> None:
    commands = covered_commands()
    assert len(commands) > 50
    for command in commands:
        for method in methods_for(command):
            assert callable(getattr(Client, method, None)), (command, method)
            assert callable(getattr(AsyncClient, method, None)), (command, method)
            if method not in SHELL_ONLY:
                assert callable(getattr(Pipeline, method, None)), (command, method)
                assert callable(getattr(AsyncPipeline, method, None)), (command, method)


def test_the_command_layer_has_no_method_without_a_command() -> None:
    layer = {
        name
        for owner in (_Commands, _AdminCommands)
        for name in dir(owner)
        if not name.startswith("_")
    }
    assert layer == documented_methods() - SHELL_ONLY


def test_the_replication_stream_is_out_of_scope() -> None:
    assert "psync" in server_commands()
    for shell in (Client, AsyncClient, Pipeline, AsyncPipeline):
        assert not any(name.startswith("psync") for name in dir(shell))


def test_the_sdk_version_matches_the_workspace() -> None:
    workspace = tomllib.loads((ROOT / "Cargo.toml").read_text(encoding="utf-8"))
    version = workspace["workspace"]["package"]["version"]
    assert chilux.__version__ == version
    manifest = tomllib.loads(PYPROJECT.read_text(encoding="utf-8"))
    assert manifest["project"]["version"] == version


def test_the_arguments_the_server_needs_are_checked_locally(server: Server) -> None:
    with Client("127.0.0.1", server.port) as client:
        with pytest.raises(ValueError):
            client.mget()
        with pytest.raises(ValueError):
            client.mset({})
        with pytest.raises(ValueError):
            client.delete()
        with pytest.raises(ValueError):
            client.unlink()
        with pytest.raises(ValueError):
            client.exists()
        with pytest.raises(ValueError):
            client.config_get()
        with pytest.raises(ValueError):
            client.config_set_many({})
        with pytest.raises(ValueError):
            client.command_info()
        with pytest.raises(ValueError):
            client.client_kill()
        with pytest.raises(ValueError):
            client.replconf()
        with pytest.raises(ValueError):
            client.replicaof("127.0.0.1")
        with pytest.raises(ValueError):
            client.hello(username="default")
        with pytest.raises(ValueError):
            client.hello(setname="named")
        with pytest.raises(ValueError):
            client.set("k", "v", ex=1, px=1)


def test_connection_commands(server: Server) -> None:
    with Client("127.0.0.1", server.port) as client:
        assert client.ping() == "PONG"
        assert client.ping("hi") == "hi"
        assert client.echo("hello") == "hello"
        assert client.select(0) is True
        assert client.execute_command("PING") == "PONG"
        hello = client.hello()
        assert hello["server"] == "chilux"
        assert hello["proto"] == 3
        assert client.hello(3, setname="named")["proto"] == 3
        assert client.client_getname() == "named"


def test_reset_and_quit(server: Server) -> None:
    with Client("127.0.0.1", server.port) as client:
        assert client.reset() is True
        assert client.pool.idle_connections == 0
        assert client.quit() is True
        assert client.ping() == "PONG"


def test_client_metadata(server: Server) -> None:
    with Client("127.0.0.1", server.port, client_name="sdk") as client:
        assert client.client_getname() == "sdk"
        assert client.client_setname("other") is True
        assert client.client_getname() == "other"
        assert client.client_setinfo("lib-name", "chilux") is True
        identifier = client.client_id()
        assert isinstance(identifier, int)
        info = client.client_info()
        assert info["id"] == str(identifier)
        assert info["name"] == "other"
        assert info["resp"] == "3"
        assert any(entry["id"] == str(identifier) for entry in client.client_list())
        assert client.client_list(type="normal")
        assert client.client_list(ids=[identifier])[0]["id"] == str(identifier)
        assert client.client_list(type="replica") == []


def test_client_kill_closes_another_connection(server: Server) -> None:
    with Client("127.0.0.1", server.port) as killer, Client("127.0.0.1", server.port) as victim:
        victim_id = victim.client_id()
        assert killer.client_kill(id=victim_id) == 1
        # The pool notices the closed socket and opens a new connection.
        assert victim.ping() == "PONG"
        assert victim.client_id() != victim_id


def test_string_commands(server: Server) -> None:
    with Client("127.0.0.1", server.port) as client:
        assert client.set("k", "v") is True
        assert client.get("k") == "v"
        assert client.get("missing") is None
        assert client.setnx("k", "x") is False
        assert client.setnx("new", "x") is True
        assert client.setex("e", 100, "v") is True
        assert client.psetex("ms", 100_000, "v") is True
        assert client.getset("k", "v2") == "v"
        assert client.get("k") == "v2"
        assert client.getdel("k") == "v2"
        assert client.get("k") is None
        assert client.getex("new", ex=100) == "x"
        assert client.getex("new", persist=True) == "x"
        assert client.ttl("new") == -1
        assert client.mget("new", "missing") == ["x", None]
        assert client.mset({"a": 1, "b": 2}) is True
        assert client.mget("a", "b") == ["1", "2"]
        assert client.append("a", "3") == 2
        assert client.strlen("a") == 2
        assert client.strlen("missing") == 0
        assert client.incr("n") == 1
        assert client.decr("n") == 0
        assert client.incrby("n", 5) == 5
        assert client.decrby("n", 2) == 3


def test_set_options(server: Server) -> None:
    with Client("127.0.0.1", server.port) as client:
        assert client.set("k", "v", nx=True) is True
        assert client.set("k", "v2", nx=True) is False
        assert client.set("k", "v2", xx=True) is True
        assert client.set("k", "v3", get=True) == "v2"
        assert client.set("missing", "v", xx=True) is False
        assert client.set("missing", "v", get=True) is None
        assert client.set("ttl", "v", ex=100) is True
        assert 0 < client.ttl("ttl") <= 100
        assert client.set("ttl", "v2", keepttl=True) is True
        assert client.ttl("ttl") > 0
        assert client.set("ms", "v", px=100_000) is True
        assert client.pttl("ms") > 0
        now = int(time.time())
        assert client.set("at", "v", exat=now + 100) is True
        assert client.set("at", "v", pxat=(now + 100) * 1000) is True
        assert client.ttl("at") > 0
        with pytest.raises(errors.CommandError, match="syntax error"):
            client.set("k", "v", nx=True, xx=True)


def test_key_commands(server: Server) -> None:
    with Client("127.0.0.1", server.port) as client:
        client.mset({"a": "1", "b": "2", "c": "3"})
        assert client.dbsize() == 3
        assert client.exists("a", "b", "missing") == 2
        assert client.exists("a", "a") == 2
        assert client.type("a") == "string"
        assert client.type("missing") == "none"
        assert sorted(client.keys("*")) == ["a", "b", "c"]
        assert client.keys("a*") == ["a"]
        assert client.randomkey() in {"a", "b", "c"}
        assert client.rename("a", "a2") is True
        assert client.get("a2") == "1"
        assert client.renamenx("a2", "b") is False
        assert client.renamenx("a2", "a3") is True
        with pytest.raises(errors.CommandError, match="no such key"):
            client.rename("missing", "x")
        assert client.delete("a3", "missing") == 1
        assert client.unlink("b", "missing") == 1
        assert client.dbsize() == 1
        assert client.flushdb() is True
        assert client.dbsize() == 0
        assert client.randomkey() is None
        client.set("k", "v")
        assert client.flushall() is True
        assert client.dbsize() == 0


def test_expiry_commands(server: Server) -> None:
    with Client("127.0.0.1", server.port) as client:
        client.mset({"a": "1", "b": "2", "c": "3", "d": "4"})
        assert client.ttl("a") == -1
        assert client.ttl("missing") == -2
        assert client.expire("a", 100) is True
        assert 0 < client.ttl("a") <= 100
        assert 0 < client.pttl("a") <= 100_000
        assert client.expire("a", 200, nx=True) is False
        assert client.expire("a", 200, xx=True) is True
        assert client.expire("a", 300, gt=True) is True
        assert client.expire("a", 150, gt=True) is False
        assert client.expire("a", 150, lt=True) is True
        assert client.persist("a") is True
        assert client.ttl("a") == -1
        assert client.persist("a") is False
        assert client.pexpire("b", 100_000) is True
        assert client.pttl("b") > 0
        now = int(time.time())
        assert client.expireat("c", now + 100) is True
        assert client.ttl("c") > 0
        assert client.pexpireat("c", (now + 200) * 1000) is True
        assert client.ttl("c") > 100
        # A time in the past deletes the key.
        assert client.expireat("d", 1) is True
        assert client.exists("d") == 0
        assert client.expire("missing", 100) is False
        with pytest.raises(errors.CommandError, match="not compatible"):
            client.expire("a", 100, nx=True, xx=True)


def test_scan_and_scan_iter(server: Server) -> None:
    with Client("127.0.0.1", server.port) as client:
        client.flushdb()
        expected = {f"key:{index}" for index in range(50)}
        keys = sorted(expected)
        client.mset({key: index for index, key in enumerate(keys)})
        cursor, keys = client.scan(0, count=10)
        assert isinstance(cursor, int)
        assert set(keys) <= expected
        assert set(client.scan_iter()) == expected
        assert set(client.scan_iter(match="key:1*")) == {
            key for key in expected if key.startswith("key:1")
        }
        assert set(client.scan_iter(count=100)) == expected
        assert client.scan(0, type="list")[1] == []
        assert client.scan(0, match="nothing*")[1] == []


def test_persistence_commands(server: Server, aof_server: Server) -> None:
    with Client("127.0.0.1", server.port) as client:
        assert client.lastsave() == 0
        client.set("k", "v")
        assert client.save() is True
        assert client.lastsave() > 0
        assert client.bgsave() == "Background saving started"
        with pytest.raises(errors.CommandError, match="append-only journal is not enabled"):
            client.bgrewriteaof()
    with Client("127.0.0.1", aof_server.port) as client:
        client.set("k", "v")
        assert client.bgrewriteaof() == "Background append only file rewriting started"


def test_replication_commands(replication: tuple[Server, Server]) -> None:
    _master, replica = replication
    with Client("127.0.0.1", replica.port) as client:
        assert client.replconf("listening-port", 1234) is True
        with pytest.raises(errors.ReadOnlyError):
            client.set("k", "v")
        assert client.replicaof() is True
        assert client.set("k", "v") is True


def test_wait_counts_the_replicas_that_acknowledged(replication: tuple[Server, Server]) -> None:
    master, replica = replication
    with Client("127.0.0.1", master.port) as client:
        client.set("k", "v")
        assert client.wait(1, 1000) == 1
        # A timeout is not an error: the reply carries the count that was reached.
        assert client.wait(2, 100) == 1
    with Client("127.0.0.1", replica.port) as client:
        # Cascading replication is out of scope, so a replica answers right away.
        assert client.wait(1, 100) == 0


def test_wait_without_replication(server: Server) -> None:
    with Client("127.0.0.1", server.port) as client:
        client.set("k", "v")
        assert client.wait(1, 100) == 0


def test_info(server: Server) -> None:
    with Client("127.0.0.1", server.port) as client:
        everything = client.info()
        assert set(everything) == {
            "Server",
            "Clients",
            "Memory",
            "Persistence",
            "Stats",
            "Replication",
            "CPU",
            "Cluster",
            "Keyspace",
        }
        assert all(
            isinstance(value, str) for section in everything.values() for value in section.values()
        )
        stats = client.info("stats")["Stats"]
        assert int(stats["total_commands_processed"]) > 0
        assert re.fullmatch(r"\d+\.\d+\.\d+", client.chilux_version())
        assert everything["Server"]["chilux_version"] == client.chilux_version()


def test_slowlog(server: Server) -> None:
    with Client("127.0.0.1", server.port) as client:
        # A disabled log records nothing, not even the command that resets it.
        assert client.config_set("slowlog-log-slower-than", -1) is True
        assert client.slowlog_reset() is True
        assert client.slowlog_len() == 0
        assert client.slowlog_get() == []
        assert client.slowlog_get(5) == []
        assert any(line.startswith("SLOWLOG GET") for line in client.slowlog_help())
        assert client.config_set("slowlog-log-slower-than", 0) is True
        client.set("k", "v")
        entries = client.slowlog_get()
        assert entries
        entry = entries[0]
        assert isinstance(entry.id, int)
        assert isinstance(entry.timestamp, int)
        assert entry.duration_us >= 0
        assert entry.args[0].upper() == "SET"
        assert entry.peer
        assert client.slowlog_len() >= 1
        assert client.slowlog_reset() is True
        assert client.slowlog_len() <= 1


def test_config(server: Server, config_server: Server) -> None:
    with Client("127.0.0.1", server.port) as client:
        values = client.config_get("maxmemory", "maxclients")
        assert values["maxmemory"] == "0"
        assert int(values["maxclients"]) > 0
        assert "maxmemory-policy" in client.config_get("maxmemory*")
        assert client.config_set("maxmemory", "1mb") is True
        assert client.config_get("maxmemory")["maxmemory"] == "1048576"
        assert client.config_set_many({"maxmemory": 0, "slowlog-max-len": 64}) is True
        assert client.config_get("slowlog-max-len")["slowlog-max-len"] == "64"
        assert client.config_get("requirepass")["requirepass"] == ""
        with pytest.raises(errors.CommandError, match="fixed at startup"):
            client.config_set("appendonly", "yes")
        with pytest.raises(errors.CommandError, match="Unknown option"):
            client.config_set("nonsense", 1)
        with pytest.raises(errors.CommandError, match="without a config file"):
            client.config_rewrite()
    with Client("127.0.0.1", config_server.port) as client:
        assert client.config_set("maxmemory", "1mb") is True
        assert client.config_rewrite() is True
        assert config_server.config_path is not None
        assert "maxmemory 1048576" in config_server.config_path.read_text()


def test_command_introspection(server: Server) -> None:
    with Client("127.0.0.1", server.port) as client:
        assert client.command_count() == len(server_commands())
        assert client.command_docs("get") == {}
        infos = client.command_info("get", "nope")
        assert infos[0] is not None
        assert infos[0].name == "get"
        assert infos[0].arity == 2
        assert infos[0].first_key == 1
        assert infos[0].flags == []
        assert infos[1] is None


def test_debug_commands(server: Server, debug_server: Server) -> None:
    with Client("127.0.0.1", server.port) as client:
        assert client.debug_sleep(0) is True
        assert client.debug_jmap() is True
        assert client.debug_set_active_expire(False) is True
        assert client.debug_set_active_expire(True) is True
        client.set("k", "v")
        assert "serializedlength:1" in client.debug_object("k")
        with pytest.raises(errors.CommandError, match="no such key"):
            client.debug_object("missing")
        with pytest.raises(errors.CommandError, match="disabled"):
            client.debug_sleep(0.01)
    with Client("127.0.0.1", debug_server.port) as client:
        assert client.debug_sleep(0.01) is True


def test_time(server: Server) -> None:
    with Client("127.0.0.1", server.port) as client:
        seconds, microseconds = client.time()
        assert abs(seconds - time.time()) < 60
        assert 0 <= microseconds < 1_000_000


@pytest.mark.parametrize("protocol", [2, 3])
def test_both_protocol_versions(server: Server, protocol: int) -> None:
    with Client("127.0.0.1", server.port, protocol=protocol) as client:
        assert client.hello(protocol)["proto"] == protocol
        assert client.command_docs("get") == {}
        assert client.set("k", "v", get=True) is None
        assert client.get("k") == "v"
        assert client.mget("k", "missing") == ["v", None]
        assert client.client_list()


def test_decode_responses(server: Server) -> None:
    with Client("127.0.0.1", server.port, decode=False) as client:
        client.set("k", "v")
        assert client.get("k") == b"v"
        assert client.mget("k") == [b"v"]
        # Status lines are text either way; bulk strings follow `decode`.
        assert client.ping() == "PONG"
        assert client.type("k") == "string"
        assert client.client_getname() == b""


def test_binary_values_round_trip(server: Server) -> None:
    payload = b"\x00\xff\r\nbinary"
    with Client("127.0.0.1", server.port, decode=False) as client:
        assert client.set(b"k\x00ey", payload) is True
        assert client.get(b"k\x00ey") == payload
        assert client.append(b"k\x00ey", b"\r\n") == len(payload) + 2
        assert client.get(b"k\x00ey") == payload + b"\r\n"


def test_the_pool_is_bounded(server: Server) -> None:
    with Client("127.0.0.1", server.port, max_connections=2) as client:
        with client.pool.connection() as first, client.pool.connection() as second:
            assert first is not second
            with pytest.raises(errors.TimeoutError):
                client.pool.acquire(timeout=0.2)
        assert client.pool.idle_connections == 2


def test_the_pool_reuses_one_connection(server: Server) -> None:
    with Client("127.0.0.1", server.port) as client:
        first = client.client_id()
        assert client.ping() == "PONG"
        assert client.pool.idle_connections == 1
        assert client.client_id() == first


def test_the_pool_never_resets_a_returned_connection(auth_server: Server) -> None:
    with Client("127.0.0.1", auth_server.port, password="secret") as client:
        first = client.client_id()
        assert client.ping() == "PONG"
        # A `RESET` on return would drop the authentication of this connection.
        assert client.client_id() == first
        assert client.ping() == "PONG"
        assert client.pool.idle_connections == 1


def test_the_pool_recovers_from_an_idle_disconnect(timeout_server: Server) -> None:
    with Client("127.0.0.1", timeout_server.port) as client:
        assert client.ping() == "PONG"
        first = client.client_id()
        time.sleep(2)
        assert client.ping() == "PONG"
        assert client.client_id() != first


def test_the_pool_drops_connections_past_their_idle_timeout(server: Server) -> None:
    with Client("127.0.0.1", server.port, idle_timeout=0.1) as client:
        first = client.client_id()
        time.sleep(0.2)
        assert client.client_id() != first


def test_ping_on_borrow_sends_a_ping(
    raw_server: Callable[[Callable[[Any], None]], RawServer],
) -> None:
    def handler(connection: Any) -> None:
        read_request(connection)
        connection.sendall(HELLO_REPLY)
        assert read_request(connection).startswith(b"*2\r\n$3\r\nGET\r\n")
        connection.sendall(b"$1\r\nv\r\n")
        # The second borrow checks the connection with a PING.
        assert read_request(connection).startswith(b"*1\r\n$4\r\nPING\r\n")
        connection.sendall(b"+PONG\r\n")
        assert read_request(connection).startswith(b"*2\r\n$3\r\nGET\r\n")
        connection.sendall(b"$1\r\nv\r\n")

    server = raw_server(handler)
    with Client("127.0.0.1", server.port, ping_on_borrow=True) as client:
        assert client.get("k") == "v"
        assert client.get("k") == "v"


def test_a_unix_socket(unix_server: Server) -> None:
    assert unix_server.unix_socket is not None
    with Client(unix_socket=unix_server.unix_socket) as client:
        assert client.ping() == "PONG"
        assert client.set("k", "v") is True
        assert client.get("k") == "v"
        assert client.client_info()["addr"] == unix_server.unix_socket


def test_the_async_client_answers_like_the_sync_one(server: Server) -> None:
    async def scenario() -> None:
        async with AsyncClient("127.0.0.1", server.port) as client:
            assert await client.ping() == "PONG"
            assert await client.set("k", "v") is True
            assert await client.get("k") == "v"
            assert await client.mget("k", "missing") == ["v", None]
            assert await client.incrby("n", 3) == 3
            assert await client.ttl("n") == -1
            assert await client.type("k") == "string"
            assert await client.dbsize() == 2
            assert (await client.info("server"))["Server"]["chilux_version"]
            assert await client.client_id() > 0
            assert await client.delete("k") == 1
            pipeline = client.pipeline()
            pipeline.set("a", "1")
            pipeline.get("a")
            assert await pipeline.execute() == [True, "1"]
            assert sorted([key async for key in client.scan_iter()]) == ["a", "n"]
            assert await client.reset() is True
            assert await client.quit() is True
            assert await client.ping() == "PONG"

    asyncio.run(scenario())


def test_the_async_client_maps_errors_and_recovers(server: Server) -> None:
    async def scenario() -> None:
        async with AsyncClient("127.0.0.1", server.port) as client:
            with pytest.raises(errors.CommandError, match="unknown command"):
                await client.execute_command("NOPE")
            assert await client.ping() == "PONG"
            assert await client.set("k", "v") is True
            assert await client.get("k") == "v"

    asyncio.run(scenario())


def test_the_async_client_over_a_unix_socket(unix_server: Server) -> None:
    assert unix_server.unix_socket is not None

    async def scenario() -> None:
        async with AsyncClient(unix_socket=unix_server.unix_socket) as client:
            assert await client.ping() == "PONG"
            assert await client.set("k", "v") is True
            assert await client.get("k") == "v"

    asyncio.run(scenario())
