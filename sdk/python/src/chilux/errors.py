"""Error replies, the exceptions they map to, and connection-level failures.

A reply the server sent becomes a `ReplyError` subclass chosen by the error
prefix; a failure of the connection itself becomes a `ConnectionError`. A
protocol error is a connection error, because the server closes the connection
after it.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

__all__ = [
    "AuthError",
    "ChiluxError",
    "CommandError",
    "ConnectionClosedError",
    "ConnectionError",
    "ErrorReply",
    "IncompleteReplyError",
    "MetricsError",
    "MisconfigError",
    "NoProtoError",
    "NoReplicasError",
    "OutOfMemoryError",
    "ProtocolError",
    "ReadOnlyError",
    "ReplyError",
    "TimeoutError",
    "WrongTypeError",
    "error_from_reply",
    "raise_for_error",
]


class ChiluxError(Exception):
    """Base class of every error this package raises."""


class ConnectionError(ChiluxError):
    """A connect, read or write failure."""


class ConnectionClosedError(ConnectionError):
    """The server closed the connection at a reply boundary."""


class IncompleteReplyError(ConnectionError):
    """The server closed the connection in the middle of a reply."""


class ProtocolError(ConnectionError):
    """The server reported a protocol error, or a reply could not be parsed."""


class TimeoutError(ConnectionError):  # noqa: A001 - the name is part of the API
    """A socket operation exceeded its timeout."""


class MetricsError(ChiluxError):
    """The Prometheus endpoint answered something other than `200 OK`."""


@dataclass(frozen=True, slots=True)
class ErrorReply:
    """An error reply as it arrived on the wire, before it is mapped."""

    raw: bytes

    @property
    def prefix(self) -> bytes:
        """The error prefix, for example `b"WRONGTYPE"`."""
        head, _, _ = self.raw.partition(b" ")
        return head


class ReplyError(ChiluxError):
    """An error reply from the server."""

    def __init__(self, message: str, *, prefix: str = "", raw: bytes = b"") -> None:
        super().__init__(message)
        self.message = message
        self.prefix = prefix
        self.raw = raw


class CommandError(ReplyError):
    """`ERR`: a generic command failure."""


class WrongTypeError(ReplyError):
    """`WRONGTYPE`: the key holds another kind of value."""


class AuthError(ReplyError):
    """`NOAUTH` or `WRONGPASS`: the connection is not authenticated."""


class OutOfMemoryError(ReplyError):
    """`OOM`: the memory limit was reached under `noeviction`."""


class ReadOnlyError(ReplyError):
    """`READONLY`: a write reached a read-only replica."""


class NoReplicasError(ReplyError):
    """`NOREPLICAS`: too few replicas acknowledged recently."""


class MisconfigError(ReplyError):
    """`MISCONF`: the append-only journal could not be written."""


class NoProtoError(ReplyError):
    """`NOPROTO`: the requested protocol version does not exist."""


_ERROR_CLASSES: dict[bytes, type[ReplyError]] = {
    b"ERR": CommandError,
    b"WRONGTYPE": WrongTypeError,
    b"NOAUTH": AuthError,
    b"WRONGPASS": AuthError,
    b"OOM": OutOfMemoryError,
    b"READONLY": ReadOnlyError,
    b"NOREPLICAS": NoReplicasError,
    b"MISCONF": MisconfigError,
    b"NOPROTO": NoProtoError,
}


def error_from_reply(reply: ErrorReply) -> ChiluxError:
    """Map an error reply to the exception that describes it."""
    raw = reply.raw
    prefix = reply.prefix
    message = raw.decode("utf-8", "replace")
    if prefix == b"ERR" and raw.startswith(b"ERR Protocol error"):
        # The server closes the connection after this reply, so it is a
        # connection failure rather than a command failure.
        return ProtocolError(message)
    cls = _ERROR_CLASSES.get(prefix, ReplyError)
    return cls(message, prefix=prefix.decode("ascii", "replace"), raw=raw)


def raise_for_error(reply: Any) -> Any:
    """Return `reply`, or raise the mapped exception when it is an error reply."""
    if isinstance(reply, ErrorReply):
        raise error_from_reply(reply)
    return reply
