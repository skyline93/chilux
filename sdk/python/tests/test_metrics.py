"""The Prometheus endpoint: exposition parsing and the two scrapers."""

from __future__ import annotations

import asyncio
import time
from collections.abc import Callable
from typing import Any

import pytest

from chilux import AsyncClient, AsyncMetricsClient, Client, MetricsClient, errors
from chilux.metrics import parse_exposition
from conftest import RawServer, Server, free_port

EXPOSITION = """# HELP chilux_up Whether the process is running.
# TYPE chilux_up gauge
chilux_up 1
chilux_build_info{version="0.2.0",allocator="system"} 1
chilux_process_cpu_seconds_total{mode="user"} 0.123456
"""


def test_parse_exposition_reads_every_sample() -> None:
    assert parse_exposition(EXPOSITION) == {
        "chilux_up": 1.0,
        'chilux_build_info{version="0.2.0",allocator="system"}': 1.0,
        'chilux_process_cpu_seconds_total{mode="user"}': 0.123456,
    }


def test_parse_exposition_of_an_empty_body() -> None:
    assert parse_exposition("") == {}
    assert parse_exposition("# HELP nothing\n") == {}


def test_parse_exposition_refuses_a_malformed_line() -> None:
    with pytest.raises(errors.MetricsError, match="malformed exposition line"):
        parse_exposition("chilux_up\n")
    with pytest.raises(errors.MetricsError, match="malformed sample value"):
        parse_exposition("chilux_up not-a-number\n")


def test_a_scrape_of_the_metrics_endpoint(metrics_server: Server) -> None:
    assert metrics_server.metrics_port is not None
    metrics = MetricsClient("127.0.0.1", metrics_server.metrics_port).scrape()
    assert "chilux_up 1" in metrics.text
    assert metrics.values["chilux_up"] == 1.0
    assert metrics.values["chilux_db_keys"] == 0.0
    assert any(name.startswith("chilux_build_info{") for name in metrics.values)


def test_the_client_scrapes_the_metrics_endpoint(metrics_server: Server) -> None:
    assert metrics_server.metrics_port is not None
    with Client(
        "127.0.0.1", metrics_server.port, metrics_port=metrics_server.metrics_port
    ) as client:
        client.mset({"a": "1", "b": "2"})
        values = client.metrics()
        assert values["chilux_up"] == 1.0
        assert values["chilux_db_keys"] == 2.0
        assert "chilux_up 1" in client.metrics_text()


def test_scraping_needs_a_metrics_port(server: Server) -> None:
    with Client("127.0.0.1", server.port) as client:
        with pytest.raises(ValueError):
            client.metrics()
        with pytest.raises(ValueError):
            client.metrics_text()


def test_an_answer_that_is_not_an_exposition_is_an_error(metrics_server: Server) -> None:
    assert metrics_server.metrics_port is not None
    # A path the endpoint does not serve.
    with pytest.raises(errors.MetricsError, match="404"):
        MetricsClient("127.0.0.1", metrics_server.metrics_port, path="/nope").scrape()
    # `/` answers a help text, which is not an exposition.
    with pytest.raises(errors.MetricsError):
        MetricsClient("127.0.0.1", metrics_server.metrics_port, path="/").scrape()


def test_a_refused_scrape() -> None:
    with pytest.raises(errors.ConnectionError):
        MetricsClient("127.0.0.1", free_port(), timeout=1.0).scrape()


def test_an_endpoint_that_closes_without_answering(
    raw_server: Callable[[Callable[[Any], None]], RawServer],
) -> None:
    def handler(connection: Any) -> None:
        # Reading the request first makes the close a clean end of stream.
        connection.recv(65536)

    server = raw_server(handler)
    with pytest.raises(errors.MetricsError, match="closed before answering"):
        MetricsClient("127.0.0.1", server.port).scrape()


def test_a_scrape_that_times_out(
    raw_server: Callable[[Callable[[Any], None]], RawServer],
) -> None:
    def handler(connection: Any) -> None:
        time.sleep(2)

    server = raw_server(handler)
    with pytest.raises(errors.TimeoutError):
        MetricsClient("127.0.0.1", server.port, timeout=0.2).scrape()


def test_the_async_scraper(metrics_server: Server) -> None:
    assert metrics_server.metrics_port is not None

    async def scenario() -> None:
        scraper = AsyncMetricsClient("127.0.0.1", metrics_server.metrics_port)
        metrics = await scraper.scrape()
        assert metrics.values["chilux_up"] == 1.0
        async with AsyncClient(
            "127.0.0.1", metrics_server.port, metrics_port=metrics_server.metrics_port
        ) as client:
            await client.mset({"a": "1"})
            assert (await client.metrics())["chilux_db_keys"] == 1.0
            assert "chilux_up 1" in await client.metrics_text()

    asyncio.run(scenario())
