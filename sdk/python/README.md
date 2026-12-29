# chilux Python SDK

A zero-dependency client for the [chilux](../..) server, written against the
standard library only. It is asyncio-first: `AsyncClient` runs the commands and
`Client` is the synchronous facade over the same command layer, parser and
connection pool shape.

- No third-party runtime dependency; `pytest`, `ruff` and `mypy` are the `dev`
  extra.
- Python 3.11 or newer, typed (`py.typed`).
- RESP2 and RESP3, one method per command of [docs/commands.md](../../docs/commands.md).
- A bounded connection pool, chunked pipelining, typed error mapping, the admin
  commands and the Prometheus endpoint.

The SDK does not consume the replication stream: `PSYNC` has no method, and a
command the server does not know answers `ERR unknown command`, which is mapped
like any other error and never retried.

## Install

The SDK lives in this repository and is installed from a checkout:

```sh
pip install ./sdk/python            # runtime only
pip install -e './sdk/python[dev]'  # editable, with the checks
```

## Quick start

```python
from chilux import Client

with Client("127.0.0.1", 6379, password="secret") as client:
    client.set("greeting", "hello")
    print(client.get("greeting"))  # hello
    print(client.info("server")["Server"]["chilux_version"])
```

The same code with the asyncio client:

```python
import asyncio

from chilux import AsyncClient


async def main() -> None:
    async with AsyncClient("127.0.0.1", 6379) as client:
        await client.set("greeting", "hello")
        print(await client.get("greeting"))


asyncio.run(main())
```

## Pipelines

```python
with Client("127.0.0.1", 6379) as client:
    pipeline = client.pipeline()
    for index in range(1000):
        pipeline.set(f"key:{index}", index)
    replies = pipeline.execute()  # [True, True, ...] in command order
```

A pipeline sends its commands in chunks bounded by a command count and a byte
budget, and reads exactly as many replies as it sent per chunk. An unbounded
batch stalls: the server stops reading once its output buffer is full, while the
client is still writing and has not started reading. `WAIT` must not head a
large batch either, because the server defers its reply and stops reading until
it arrives.

## Errors

An error reply becomes the exception that describes it: `CommandError` (`ERR`),
`WrongTypeError`, `AuthError`, `OutOfMemoryError`, `ReadOnlyError`,
`NoReplicasError`, `MisconfigError` and `NoProtoError`, all under `ReplyError`.
A failure of the connection itself becomes a `ConnectionError`:
`ConnectionClosedError` for a clean end of stream at a reply boundary,
`IncompleteReplyError` for an end of stream in the middle of a reply, and
`ProtocolError` for a protocol error, which the server answers before closing
the connection. `errors.TimeoutError` is a `ConnectionError` too.

## Metrics

```python
with Client("127.0.0.1", 6379, metrics_port=9123) as client:
    values = client.metrics()  # {"chilux_up": 1.0, ...}
    text = client.metrics_text()  # the raw exposition
```

## Development

```sh
cargo xtask sdk    # builds the server, then runs ruff, mypy and pytest
```

The test suite starts real servers from `target/release/chilux`; set
`CHILUX_BIN` to test another binary.

## Documentation

[docs/python-sdk.md](../../docs/python-sdk.md) describes the connection, the
pool, the pipelines, the error mapping and every command method.

## License

Apache-2.0.
