"""The command layer and the synchronous client.

Every command in `docs/commands.md` has a method here. A method builds the wire
arguments and picks a converter for the reply; `_execute` does the IO. The
asyncio client and both pipelines reuse this layer and only replace `_execute`.

Simple-string replies (status lines) always come back as `str`. Bulk strings
honour `decode`: `str` when it is on, `bytes` when it is off.
"""

from __future__ import annotations

from collections.abc import Callable, Iterator, Mapping, Sequence
from typing import TYPE_CHECKING, Any

from . import errors
from ._connection import Connection
from .admin import Converter, _AdminCommands, _ok, _status
from .metrics import MetricsClient
from .pool import ConnectionPool
from .resp import DEFAULT_LIMITS, Limits, as_mapping, text

if TYPE_CHECKING:
    from .pipeline import Pipeline

__all__ = ["Client", "ArgT", "BulkT", "KeyT"]

# A key or a value as the caller writes it.
KeyT = str | bytes
ArgT = str | bytes | int | float
# A bulk string as it comes back, depending on `decode`.
BulkT = str | bytes


def _bool(reply: Any) -> bool:
    """An integer reply used as a flag, for example `EXPIRE`."""
    return bool(reply)


def _integer(reply: Any) -> int:
    if isinstance(reply, bool):
        return int(reply)
    if isinstance(reply, int):
        return reply
    raise errors.ProtocolError(f"expected an integer reply, got {reply!r}")


def _expiry_args(
    ex: int | None,
    px: int | None,
    exat: int | None,
    pxat: int | None,
) -> list[Any]:
    """The single expiry option of `SET`/`GETEX`, or nothing."""
    options = [
        (name, value)
        for name, value in (("EX", ex), ("PX", px), ("EXAT", exat), ("PXAT", pxat))
        if value is not None
    ]
    if len(options) > 1:
        raise ValueError("only one of ex, px, exat and pxat may be given")
    if not options:
        return []
    name, value = options[0]
    return [name, value]


def _expire_flags(nx: bool, xx: bool, gt: bool, lt: bool) -> list[str]:
    flags = []
    if nx:
        flags.append("NX")
    if xx:
        flags.append("XX")
    if gt:
        flags.append("GT")
    if lt:
        flags.append("LT")
    return flags


def _set_converter(get: bool) -> Converter:
    def convert(reply: Any) -> Any:
        if get:
            return reply
        return False if reply is None else _ok(reply)

    return convert


def _scan(reply: Any) -> tuple[int, list[Any]]:
    if not isinstance(reply, list) or len(reply) != 2 or not isinstance(reply[1], list):
        raise errors.ProtocolError("SCAN answered an unexpected reply")
    cursor, keys = reply
    return int(text(cursor)), keys


def _scan_args(
    cursor: int,
    match: str | None,
    count: int | None,
    type: str | None,
) -> list[Any]:
    args: list[Any] = ["SCAN", cursor]
    if match is not None:
        args += ["MATCH", match]
    if count is not None:
        args += ["COUNT", count]
    if type is not None:
        args += ["TYPE", type]
    return args


def _time(reply: Any) -> tuple[int, int]:
    if not isinstance(reply, list) or len(reply) != 2:
        raise errors.ProtocolError("TIME answered an unexpected reply")
    return int(text(reply[0])), int(text(reply[1]))


class _Commands:
    """One method per command; `_execute` comes from the client or pipeline."""

    _execute: Callable[..., Any]

    def execute_command(self, *args: ArgT) -> Any:
        """Send a command the SDK has no method for.

        An unknown command answers `ERR unknown command`, which is mapped like
        any other error; nothing is retried.
        """
        return self._execute(list(args))

    # Connection and protocol.

    def ping(self, message: ArgT | None = None) -> BulkT:
        args: list[Any] = ["PING"]
        if message is not None:
            args.append(message)
        return self._execute(args, _status if message is None else None)

    def echo(self, message: ArgT) -> BulkT:
        return self._execute(["ECHO", message])

    def hello(
        self,
        protocol: int | None = None,
        *,
        setname: str | None = None,
        username: str | None = None,
        password: str | None = None,
    ) -> dict[str, Any]:
        """`HELLO [protocol] [AUTH user password] [SETNAME name]`.

        The server reads the argument after `HELLO` as the protocol version, so
        the options need one; `HELLO` alone reports the current version.
        """
        args: list[Any] = ["HELLO"]
        if protocol is not None:
            args.append(protocol)
        elif setname is not None or password is not None or username is not None:
            raise ValueError("hello needs a protocol version to carry its options")
        if password is not None:
            args += ["AUTH", username or "default", password]
        elif username is not None:
            raise ValueError("hello needs a password to authenticate a username")
        if setname is not None:
            args += ["SETNAME", setname]
        return self._execute(args, as_mapping)

    def auth(self, password: str, username: str | None = None) -> bool:
        """`AUTH password` or `AUTH user password`."""
        args: list[Any] = ["AUTH", password] if username is None else ["AUTH", username, password]
        return self._execute(args, _ok)

    def select(self, index: int = 0) -> bool:
        """`SELECT index`; only database `0` exists."""
        return self._execute(["SELECT", index], _ok)

    # Strings.

    def get(self, key: KeyT) -> BulkT | None:
        return self._execute(["GET", key])

    def set(
        self,
        key: KeyT,
        value: ArgT,
        *,
        ex: int | None = None,
        px: int | None = None,
        exat: int | None = None,
        pxat: int | None = None,
        keepttl: bool = False,
        nx: bool = False,
        xx: bool = False,
        get: bool = False,
    ) -> bool | BulkT | None:
        """`SET key value` with its options.

        Answers `True` when the value was stored and `False` when the `NX`/`XX`
        condition failed. With `get=True` the previous value is answered
        instead, or `None` when there was none.
        """
        args: list[Any] = ["SET", key, value]
        args += _expiry_args(ex, px, exat, pxat)
        if keepttl:
            args.append("KEEPTTL")
        if nx:
            args.append("NX")
        if xx:
            args.append("XX")
        if get:
            args.append("GET")
        return self._execute(args, _set_converter(get))

    def setnx(self, key: KeyT, value: ArgT) -> bool:
        return self._execute(["SETNX", key, value], _bool)

    def setex(self, key: KeyT, seconds: int, value: ArgT) -> bool:
        return self._execute(["SETEX", key, seconds, value], _ok)

    def psetex(self, key: KeyT, milliseconds: int, value: ArgT) -> bool:
        return self._execute(["PSETEX", key, milliseconds, value], _ok)

    def getset(self, key: KeyT, value: ArgT) -> BulkT | None:
        return self._execute(["GETSET", key, value])

    def getdel(self, key: KeyT) -> BulkT | None:
        return self._execute(["GETDEL", key])

    def getex(
        self,
        key: KeyT,
        *,
        ex: int | None = None,
        px: int | None = None,
        exat: int | None = None,
        pxat: int | None = None,
        persist: bool = False,
    ) -> BulkT | None:
        args: list[Any] = ["GETEX", key]
        args += _expiry_args(ex, px, exat, pxat)
        if persist:
            args.append("PERSIST")
        return self._execute(args)

    def mget(self, *keys: KeyT) -> list[BulkT | None]:
        if not keys:
            raise ValueError("mget needs at least one key")
        return self._execute(["MGET", *keys])

    def mset(self, values: Mapping[KeyT, ArgT]) -> bool:
        """`MSET`, all pairs or none."""
        if not values:
            raise ValueError("mset needs at least one pair")
        args: list[Any] = ["MSET"]
        for key, value in values.items():
            args += [key, value]
        return self._execute(args, _ok)

    def append(self, key: KeyT, value: ArgT) -> int:
        return self._execute(["APPEND", key, value], _integer)

    def strlen(self, key: KeyT) -> int:
        return self._execute(["STRLEN", key], _integer)

    def incr(self, key: KeyT) -> int:
        return self._execute(["INCR", key], _integer)

    def decr(self, key: KeyT) -> int:
        return self._execute(["DECR", key], _integer)

    def incrby(self, key: KeyT, delta: int) -> int:
        return self._execute(["INCRBY", key, delta], _integer)

    def decrby(self, key: KeyT, delta: int) -> int:
        return self._execute(["DECRBY", key, delta], _integer)

    # Keys and expiry.

    def delete(self, *keys: KeyT) -> int:
        if not keys:
            raise ValueError("delete needs at least one key")
        return self._execute(["DEL", *keys], _integer)

    def unlink(self, *keys: KeyT) -> int:
        if not keys:
            raise ValueError("unlink needs at least one key")
        return self._execute(["UNLINK", *keys], _integer)

    def exists(self, *keys: KeyT) -> int:
        if not keys:
            raise ValueError("exists needs at least one key")
        return self._execute(["EXISTS", *keys], _integer)

    def type(self, key: KeyT) -> str:
        """`TYPE key`; `string` or `none`."""
        return self._execute(["TYPE", key], _status)

    def expire(
        self,
        key: KeyT,
        seconds: int,
        *,
        nx: bool = False,
        xx: bool = False,
        gt: bool = False,
        lt: bool = False,
    ) -> bool:
        args: list[Any] = ["EXPIRE", key, seconds, *_expire_flags(nx, xx, gt, lt)]
        return self._execute(args, _bool)

    def pexpire(
        self,
        key: KeyT,
        milliseconds: int,
        *,
        nx: bool = False,
        xx: bool = False,
        gt: bool = False,
        lt: bool = False,
    ) -> bool:
        args: list[Any] = ["PEXPIRE", key, milliseconds, *_expire_flags(nx, xx, gt, lt)]
        return self._execute(args, _bool)

    def expireat(
        self,
        key: KeyT,
        unix_seconds: int,
        *,
        nx: bool = False,
        xx: bool = False,
        gt: bool = False,
        lt: bool = False,
    ) -> bool:
        args: list[Any] = ["EXPIREAT", key, unix_seconds, *_expire_flags(nx, xx, gt, lt)]
        return self._execute(args, _bool)

    def pexpireat(
        self,
        key: KeyT,
        unix_milliseconds: int,
        *,
        nx: bool = False,
        xx: bool = False,
        gt: bool = False,
        lt: bool = False,
    ) -> bool:
        args: list[Any] = ["PEXPIREAT", key, unix_milliseconds, *_expire_flags(nx, xx, gt, lt)]
        return self._execute(args, _bool)

    def ttl(self, key: KeyT) -> int:
        """Remaining seconds: `-1` without an expiry, `-2` without the key."""
        return self._execute(["TTL", key], _integer)

    def pttl(self, key: KeyT) -> int:
        return self._execute(["PTTL", key], _integer)

    def persist(self, key: KeyT) -> bool:
        return self._execute(["PERSIST", key], _bool)

    def scan(
        self,
        cursor: int = 0,
        *,
        match: str | None = None,
        count: int | None = None,
        type: str | None = None,
    ) -> tuple[int, list[BulkT]]:
        return self._execute(_scan_args(cursor, match, count, type), _scan)

    def randomkey(self) -> BulkT | None:
        return self._execute(["RANDOMKEY"])

    def rename(self, key: KeyT, newkey: KeyT) -> bool:
        return self._execute(["RENAME", key, newkey], _ok)

    def renamenx(self, key: KeyT, newkey: KeyT) -> bool:
        return self._execute(["RENAMENX", key, newkey], _bool)

    def dbsize(self) -> int:
        return self._execute(["DBSIZE"], _integer)

    def keys(self, pattern: str = "*") -> list[BulkT]:
        """`KEYS pattern`; meant for small databases, use `scan_iter` otherwise."""
        return self._execute(["KEYS", pattern])

    def flushdb(self) -> bool:
        return self._execute(["FLUSHDB"], _ok)

    def flushall(self) -> bool:
        return self._execute(["FLUSHALL"], _ok)

    # Persistence and replication.

    def save(self) -> bool:
        return self._execute(["SAVE"], _ok)

    def bgsave(self) -> str:
        return self._execute(["BGSAVE"], _status)

    def bgrewriteaof(self) -> str:
        return self._execute(["BGREWRITEAOF"], _status)

    def lastsave(self) -> int:
        return self._execute(["LASTSAVE"], _integer)

    def replicaof(self, host: str | None = None, port: int | None = None) -> bool:
        """`REPLICAOF host port`, or `REPLICAOF NO ONE` without arguments."""
        if host is None and port is None:
            return self._execute(["REPLICAOF", "NO", "ONE"], _ok)
        if host is None or port is None:
            raise ValueError("replicaof needs both a host and a port, or neither")
        return self._execute(["REPLICAOF", host, port], _ok)

    def replconf(self, *options: ArgT) -> bool:
        """`REPLCONF option value ...`; accepted for client compatibility."""
        if not options:
            raise ValueError("replconf needs at least one option")
        return self._execute(["REPLCONF", *options], _ok)

    def wait(self, numreplicas: int, timeout_ms: int) -> int:
        """`WAIT numreplicas timeout`.

        Answers the number of replicas that acknowledged the writes of this
        connection. A timeout is not an error: the reply carries the count that
        was reached. Do not put `WAIT` at the head of a large pipeline batch:
        the server defers its reply and stops reading until it arrives.
        """
        return self._execute(["WAIT", numreplicas, timeout_ms], _integer)

    # Server.

    def time(self) -> tuple[int, int]:
        """`TIME`, as Unix seconds and microseconds."""
        return self._execute(["TIME"], _time)

    def debug_sleep(self, seconds: float) -> bool:
        return self._execute(["DEBUG", "SLEEP", seconds], _ok)

    def debug_jmap(self) -> bool:
        return self._execute(["DEBUG", "JMAP"], _ok)

    def debug_set_active_expire(self, enabled: bool) -> bool:
        return self._execute(["DEBUG", "SET-ACTIVE-EXPIRE", 1 if enabled else 0], _ok)

    def debug_object(self, key: KeyT) -> str:
        return self._execute(["DEBUG", "OBJECT", key], _status)


class Client(_Commands, _AdminCommands):
    """A synchronous client over a bounded pool of connections.

    One command runs on one connection at a time; the pool reuses connections
    most-recently-used first and never sends `RESET` on return, because `RESET`
    clears the authentication.
    """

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
        self._pool = ConnectionPool(
            self._new_connection,
            max_connections=max_connections,
            idle_timeout=idle_timeout,
            ping_on_borrow=ping_on_borrow,
        )

    @property
    def pool(self) -> ConnectionPool:
        return self._pool

    def _new_connection(self) -> Connection:
        return Connection(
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

    def _execute(self, args: Sequence[Any], converter: Converter | None = None) -> Any:
        with self._pool.connection() as connection:
            connection.send_command(args)
            reply = errors.raise_for_error(connection.read_reply())
        return converter(reply) if converter is not None else reply

    def pipeline(self, *, chunk_commands: int = 16, chunk_bytes: int = 1024 * 1024) -> Pipeline:
        """A pipeline that sends its commands in bounded chunks.

        `chunk_commands` matches the number of commands the server parses per
        event and `chunk_bytes` keeps a chunk well below the default
        `--client-output-buffer-limit`, which closes a connection that has more
        than that many bytes queued.
        """
        from .pipeline import Pipeline

        return Pipeline(self._pool, chunk_commands=chunk_commands, chunk_bytes=chunk_bytes)

    def scan_iter(
        self,
        match: str | None = None,
        count: int | None = None,
        type: str | None = None,
    ) -> Iterator[BulkT]:
        """Iterate the key space with `SCAN`; each round trip borrows a connection."""
        cursor = 0
        while True:
            cursor, keys = self.scan(cursor, match=match, count=count, type=type)
            yield from keys
            if cursor == 0:
                return

    def reset(self) -> bool:
        """`RESET` on one connection, which is then discarded.

        `RESET` clears the protocol version, the connection name and the
        authentication, so the connection cannot go back into the pool.
        """
        connection = self._pool.acquire()
        try:
            connection.send_command(["RESET"])
            reply = errors.raise_for_error(connection.read_reply())
        finally:
            self._pool.release(connection, discard=True)
        return _status(reply).upper() == "RESET"

    def quit(self) -> bool:
        """`QUIT` on one connection; the server closes it, so it is discarded."""
        connection = self._pool.acquire()
        try:
            connection.send_command(["QUIT"])
            reply = errors.raise_for_error(connection.read_reply())
        finally:
            self._pool.release(connection, discard=True)
        return _ok(reply)

    def metrics(self) -> dict[str, float]:
        """Scrape the Prometheus endpoint into metric name to value."""
        return self._metrics_client().scrape().values

    def metrics_text(self) -> str:
        """The raw exposition text of the Prometheus endpoint."""
        return self._metrics_client().scrape().text

    def _metrics_client(self) -> MetricsClient:
        if self.metrics_port is None:
            raise ValueError("scraping metrics needs metrics_port")
        return MetricsClient(self.metrics_host, self.metrics_port, timeout=self.metrics_timeout)

    def close(self) -> None:
        self._pool.close()

    def __enter__(self) -> Client:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()
