# Python SDK

`sdk/python` holds a first-party Python client for chilux. It has no runtime
dependency beyond the standard library, and it is asyncio-first: `AsyncClient`
runs the commands, `Client` is the synchronous facade over the same command
layer, the same parser and the same pool shape. Every command in
[docs/commands.md](commands.md) has a method on both.

The SDK does not consume the replication stream: `PSYNC` has no method, and a
command the server does not know answers `ERR unknown command`, which is mapped
like any other error and never retried.

## Requirements and installation

Python 3.11 or newer. The package is installed from a checkout:

```sh
pip install ./sdk/python              # runtime only
pip install -e './sdk/python[dev]'    # editable, with pytest, ruff and mypy
```

The version of the package is the workspace version in `Cargo.toml`;
`cargo xtask release-check` fails when the two disagree.

## Connecting

```python
from chilux import Client

with Client("127.0.0.1", 6379, password="secret", client_name="api") as client:
    client.set("greeting", "hello")
    print(client.get("greeting"))
```

`AsyncClient` takes the same arguments and answers a coroutine for every
command:

```python
import asyncio

from chilux import AsyncClient


async def main() -> None:
    async with AsyncClient("127.0.0.1", 6379) as client:
        await client.set("greeting", "hello")
        print(await client.get("greeting"))


asyncio.run(main())
```

| Argument | Default | Meaning |
|---|---|---|
| `host`, `port` | `127.0.0.1`, `6379` | The TCP address of the server. |
| `password`, `username` | `None`, `default` | Credentials for the handshake. |
| `client_name` | `None` | The connection name, sent with `SETNAME`. |
| `protocol` | `3` | `3` or `2`; a RESP3 handshake falls back to RESP2. |
| `decode` | `True` | Decode bulk strings and status lines to `str`; `False` keeps `bytes`. |
| `connect_timeout` | `5.0` | Seconds for opening the socket; `None` waits forever. |
| `read_timeout`, `write_timeout` | `None` | Seconds for one reply or one write; `None` waits forever. |
| `max_connections` | `10` | Size of the connection pool. |
| `idle_timeout` | `None` | Drop an idle connection that is older than this when it is borrowed. |
| `ping_on_borrow` | `False` | Send `PING` before handing out an idle connection. |
| `unix_socket` | `None` | Connect to this Unix domain socket instead of `host`/`port`. |
| `metrics_host`, `metrics_port` | `host`, `None` | The Prometheus endpoint; `metrics_port` is required to scrape. |
| `metrics_timeout` | `5.0` | Seconds for one scrape. |
| `limits` | `DEFAULT_LIMITS` | Parser limits: maximum line, bulk, element count and nesting depth. |

Every connection opens with `HELLO`, which carries the protocol version, the
credentials and the connection name. A server that answers `NOPROTO` to RESP3
is retried with RESP2; a server that answers it to both raises `NoProtoError`.

## Commands

| Method | Command |
|---|---|
| `execute_command(*args)` | Any command, with the reply as it arrived. |
| `ping(message=None)` | `PING [message]` |
| `echo(message)` | `ECHO` |
| `hello(protocol=None, *, setname=None, username=None, password=None)` | `HELLO` |
| `auth(password, username=None)` | `AUTH` |
| `select(index=0)` | `SELECT` |
| `reset()` | `RESET` |
| `quit()` | `QUIT` |
| `get(key)` | `GET` |
| `set(key, value, *, ex=None, px=None, exat=None, pxat=None, keepttl=False, nx=False, xx=False, get=False)` | `SET` |
| `setnx(key, value)` | `SETNX` |
| `setex(key, seconds, value)` / `psetex(key, milliseconds, value)` | `SETEX` / `PSETEX` |
| `getset(key, value)` / `getdel(key)` | `GETSET` / `GETDEL` |
| `getex(key, *, ex=None, px=None, exat=None, pxat=None, persist=False)` | `GETEX` |
| `mget(*keys)` / `mset(values)` | `MGET` / `MSET` |
| `append(key, value)` / `strlen(key)` | `APPEND` / `STRLEN` |
| `incr(key)` / `decr(key)` / `incrby(key, delta)` / `decrby(key, delta)` | `INCR` / `DECR` / `INCRBY` / `DECRBY` |
| `delete(*keys)` / `unlink(*keys)` / `exists(*keys)` | `DEL` / `UNLINK` / `EXISTS` |
| `type(key)` | `TYPE` |
| `expire(key, seconds, *, nx=False, xx=False, gt=False, lt=False)` | `EXPIRE` |
| `pexpire(key, milliseconds, ...)` / `expireat(key, unix_seconds, ...)` / `pexpireat(key, unix_milliseconds, ...)` | `PEXPIRE` / `EXPIREAT` / `PEXPIREAT` |
| `ttl(key)` / `pttl(key)` / `persist(key)` | `TTL` / `PTTL` / `PERSIST` |
| `scan(cursor=0, *, match=None, count=None, type=None)` / `scan_iter(...)` | `SCAN` |
| `randomkey()` | `RANDOMKEY` |
| `rename(key, newkey)` / `renamenx(key, newkey)` | `RENAME` / `RENAMENX` |
| `keys(pattern="*")` / `dbsize()` | `KEYS` / `DBSIZE` |
| `flushdb()` / `flushall()` | `FLUSHDB` / `FLUSHALL` |
| `save()` / `bgsave()` / `bgrewriteaof()` / `lastsave()` | `SAVE` / `BGSAVE` / `BGREWRITEAOF` / `LASTSAVE` |
| `replicaof(host=None, port=None)` / `replconf(*options)` | `REPLICAOF` / `REPLCONF` |
| `wait(numreplicas, timeout_ms)` | `WAIT` |
| `time()` | `TIME` |
| `debug_sleep(seconds)` / `debug_jmap()` / `debug_set_active_expire(enabled)` / `debug_object(key)` | `DEBUG SLEEP` / `DEBUG JMAP` / `DEBUG SET-ACTIVE-EXPIRE` / `DEBUG OBJECT` |
| `info(*sections)` / `chilux_version()` | `INFO` |
| `slowlog_get(count=None)` / `slowlog_len()` / `slowlog_reset()` / `slowlog_help()` | `SLOWLOG GET` / `LEN` / `RESET` / `HELP` |
| `client_list(*, type=None, ids=None)` / `client_info()` / `client_id()` / `client_getname()` / `client_setname(name)` / `client_setinfo(name, value)` | `CLIENT LIST` / `INFO` / `ID` / `GETNAME` / `SETNAME` / `SETINFO` |
| `client_kill(*, id=None, addr=None, laddr=None, type=None, maxage=None, skipme=None)` | `CLIENT KILL` |
| `config_get(*patterns)` / `config_set(name, value)` / `config_set_many(values)` / `config_rewrite()` | `CONFIG GET` / `SET` / `REWRITE` |
| `command_count()` / `command_info(*names)` / `command_docs(*names)` | `COMMAND COUNT` / `INFO` / `DOCS` |

The methods answer what the reply means rather than the raw wire value:
`set` answers `True` when the value was stored and `False` when `NX` or `XX`
failed, `expire` answers a boolean, `info` answers one dict per section,
`client_list` one dict per connection, `slowlog_get` a list of `SlowlogEntry`
and `command_info` a list of `CommandInfo`. Arguments the server would refuse
are refused locally: `hello` needs a protocol version to carry its options,
`mget` needs a key, `replicaof` needs both a host and a port or neither, and
`client_kill` needs a filter.

## Pipelines

A pipeline queues commands and sends them in chunks bounded by both a command
count and a byte budget, reading exactly as many replies as it sent per chunk.

```python
with Client("127.0.0.1", 6379) as client:
    pipeline = client.pipeline()
    for index in range(1000):
        pipeline.set(f"key:{index}", index)
    replies = pipeline.execute()  # in command order
```

The defaults are 16 commands and 1 MiB per chunk: the count matches the number
of commands the server parses per event, and the budget stays far below the
default `--client-output-buffer-limit`, which closes a connection that has more
bytes queued.

An unbounded chunk stalls. The server stops reading once its output buffer is
full, while the client is still writing and has not started reading, so neither
side makes progress and the client waits in its write until `write_timeout`
fires. Raising both bounds above the size of the batch reintroduces it.

`WAIT` must not head a large batch: the server defers its reply and stops
reading until it arrives, so the commands behind it wait too.

An error reply raises the mapped exception and discards the connection, because
the replies behind it may still be on the wire. With
`execute(raise_on_error=False)` the exception object takes the place of its
reply and the connection stays usable.

## Errors

| Exception | Raised for |
|---|---|
| `CommandError` | `ERR`, including `ERR unknown command`. |
| `WrongTypeError` | `WRONGTYPE`. |
| `AuthError` | `NOAUTH` and `WRONGPASS`. |
| `OutOfMemoryError` | `OOM`. |
| `ReadOnlyError` | `READONLY`. |
| `NoReplicasError` | `NOREPLICAS`. |
| `MisconfigError` | `MISCONF`. |
| `NoProtoError` | `NOPROTO`. |
| `ReplyError` | An error prefix the SDK does not know. |
| `ConnectionClosedError` | The server closed the connection at a reply boundary. |
| `IncompleteReplyError` | The server closed the connection in the middle of a reply. |
| `ProtocolError` | `ERR Protocol error`, or a reply that could not be parsed. |
| `TimeoutError` | A connect, read, write or pool wait exceeded its timeout. |
| `MetricsError` | The Prometheus endpoint answered something other than `200 OK`. |

Every error derives from `ChiluxError`. The reply errors derive from
`ReplyError`; the connection failures derive from `ConnectionError`, which
makes the three ways a connection can end distinguishable: a protocol error, an
end of stream in the middle of a reply, and a clean end of stream.

## Connection pool

The pool is bounded by `max_connections` and reuses connections
most-recently-used first. Borrowing waits for a free slot and raises
`TimeoutError` when none appears.

A connection is checked twice. On return it must still be open and must not be
readable: a readable socket holds either a reply nobody asked for or the end of
the stream, and either way the connection is closed. On borrow it must also be
younger than `idle_timeout`, and it is pinged first when `ping_on_borrow` is
set. A connection that fails a command with a `ConnectionError` is discarded
rather than returned.

`RESET` is deliberately not sent when a connection goes back into the pool: it
clears the authentication, so using it as pool cleanup would force a handshake
on every borrow. `reset()` and `quit()` run on a connection that is discarded
afterwards.

## Metrics

The Prometheus endpoint is a plain HTTP listener of its own, so scraping it does
not touch the connection pool.

```python
from chilux import Client, MetricsClient

with Client("127.0.0.1", 6379, metrics_port=9123) as client:
    values = client.metrics()  # {"chilux_up": 1.0, ...}
    text = client.metrics_text()  # the raw exposition

metrics = MetricsClient("127.0.0.1", 9123).scrape()
```

`metrics()` and `metrics_text()` need `metrics_port`, because `--metrics-port 0`
disables the endpoint. `parse_exposition` maps exposition text to series name
and value; the key is the series as written, labels included, so two samples of
one metric with different labels stay distinct. `MetricsClient` and
`AsyncMetricsClient` scrape one endpoint without a client.

## Development and tests

```sh
cargo xtask sdk
```

builds the server and then runs `ruff check`, `ruff format --check`, `mypy` and
`pytest` in `sdk/python/.venv`, creating the environment on first use. The test
suite starts real servers from `target/release/chilux`; set `CHILUX_BIN` to test
another binary. The parser tests need no server, and one of them feeds the
parser the bytes the Rust encoder produces, so a change in either implementation
shows up in the SDK suite.
