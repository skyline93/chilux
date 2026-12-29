"""chilux: a zero-dependency Python client for the chilux server.

The client is asyncio-first: `AsyncClient` runs the commands, `Client` is the
synchronous facade over the same command layer, and both share one parser, one
connection pool shape and one pipeline implementation.
"""

from __future__ import annotations

from . import errors
from ._aclient import AsyncClient
from ._aconnection import AsyncConnection
from ._apool import AsyncConnectionPool
from ._connection import Connection
from .admin import CommandInfo, SlowlogEntry
from .client import ArgT, BulkT, Client, KeyT
from .errors import (
    AuthError,
    ChiluxError,
    CommandError,
    ConnectionClosedError,
    ConnectionError,
    ErrorReply,
    IncompleteReplyError,
    MetricsError,
    MisconfigError,
    NoProtoError,
    NoReplicasError,
    OutOfMemoryError,
    ProtocolError,
    ReadOnlyError,
    ReplyError,
    TimeoutError,
    WrongTypeError,
)
from .metrics import AsyncMetricsClient, Metrics, MetricsClient, parse_exposition
from .pipeline import AsyncPipeline, Pipeline
from .pool import ConnectionPool
from .resp import DEFAULT_LIMITS, INCOMPLETE, Limits, encode, parse

__version__ = "0.2.0"

__all__ = [
    "ArgT",
    "AsyncClient",
    "AsyncConnection",
    "AsyncConnectionPool",
    "AsyncMetricsClient",
    "AsyncPipeline",
    "AuthError",
    "BulkT",
    "ChiluxError",
    "Client",
    "CommandError",
    "CommandInfo",
    "Connection",
    "ConnectionClosedError",
    "ConnectionError",
    "ConnectionPool",
    "DEFAULT_LIMITS",
    "ErrorReply",
    "INCOMPLETE",
    "IncompleteReplyError",
    "KeyT",
    "Limits",
    "Metrics",
    "MetricsClient",
    "MetricsError",
    "MisconfigError",
    "NoProtoError",
    "NoReplicasError",
    "OutOfMemoryError",
    "Pipeline",
    "ProtocolError",
    "ReadOnlyError",
    "ReplyError",
    "SlowlogEntry",
    "TimeoutError",
    "WrongTypeError",
    "__version__",
    "encode",
    "errors",
    "parse",
    "parse_exposition",
]
