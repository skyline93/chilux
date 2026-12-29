"""The Prometheus endpoint, which is a plain HTTP listener of its own.

The endpoint never speaks RESP, so scraping it does not touch the connection
pool. `--metrics-port 0` disables it, which is why the port is required here.
"""

from __future__ import annotations

import asyncio
import socket
from dataclasses import dataclass

from . import errors

__all__ = ["AsyncMetricsClient", "Metrics", "MetricsClient", "parse_exposition"]

# Far above any exposition this server writes; a larger answer is a mistake.
MAX_RESPONSE = 16 * 1024 * 1024


@dataclass(frozen=True, slots=True)
class Metrics:
    """One scrape: the exposition text and its parsed samples."""

    text: str
    values: dict[str, float]


def parse_exposition(body: str) -> dict[str, float]:
    """Parse exposition text into series name to value.

    The key is the series as written, labels included, so two samples of one
    metric with different labels stay distinct.
    """
    values: dict[str, float] = {}
    for line in body.splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        parts = line.split()
        if len(parts) < 2:
            raise errors.MetricsError(f"malformed exposition line {line!r}")
        try:
            values[parts[0]] = float(parts[1])
        except ValueError as exc:
            raise errors.MetricsError(f"malformed sample value in {line!r}") from exc
    return values


def _request(path: str, host: str, port: int) -> bytes:
    return f"GET {path} HTTP/1.1\r\nHost: {host}:{port}\r\nConnection: close\r\n\r\n".encode(
        "ascii"
    )


def _body(raw: bytes) -> str:
    head, separator, body = raw.partition(b"\r\n\r\n")
    if not separator:
        raise errors.MetricsError("the metrics endpoint closed before answering")
    status = head.split(b"\r\n", 1)[0].decode("ascii", "replace")
    parts = status.split(" ", 2)
    if len(parts) < 2 or parts[1] != "200":
        raise errors.MetricsError(f"the metrics endpoint answered {status!r}")
    if len(body) > MAX_RESPONSE:
        raise errors.MetricsError(f"the metrics endpoint answered {len(body)} bytes")
    return body.decode("utf-8", "replace")


def _metrics(raw: bytes) -> Metrics:
    text = _body(raw)
    return Metrics(text=text, values=parse_exposition(text))


class MetricsClient:
    """A scraper for `GET /metrics` over TCP."""

    def __init__(
        self,
        host: str,
        port: int,
        *,
        path: str = "/metrics",
        timeout: float | None = 5.0,
    ) -> None:
        self.host = host
        self.port = port
        self.path = path
        self.timeout = timeout

    def scrape(self) -> Metrics:
        try:
            with socket.create_connection((self.host, self.port), timeout=self.timeout) as sock:
                sock.sendall(_request(self.path, self.host, self.port))
                chunks: list[bytes] = []
                while True:
                    chunk = sock.recv(65536)
                    if not chunk:
                        break
                    chunks.append(chunk)
        except TimeoutError as exc:
            raise errors.TimeoutError("scraping the metrics endpoint timed out") from exc
        except OSError as exc:
            raise errors.ConnectionError(f"cannot scrape the metrics endpoint: {exc}") from exc
        return _metrics(b"".join(chunks))


class AsyncMetricsClient:
    """The asyncio scraper for `GET /metrics`."""

    def __init__(
        self,
        host: str,
        port: int,
        *,
        path: str = "/metrics",
        timeout: float | None = 5.0,
    ) -> None:
        self.host = host
        self.port = port
        self.path = path
        self.timeout = timeout

    async def scrape(self) -> Metrics:
        try:
            reader, writer = await asyncio.open_connection(self.host, self.port)
        except OSError as exc:
            raise errors.ConnectionError(f"cannot scrape the metrics endpoint: {exc}") from exc
        try:
            writer.write(_request(self.path, self.host, self.port))
            await writer.drain()
            raw = await asyncio.wait_for(reader.read(), self.timeout)
        except TimeoutError as exc:
            raise errors.TimeoutError("scraping the metrics endpoint timed out") from exc
        except OSError as exc:
            raise errors.ConnectionError(f"cannot scrape the metrics endpoint: {exc}") from exc
        finally:
            writer.close()
            try:
                await writer.wait_closed()
            except OSError:
                pass
        return _metrics(raw)
