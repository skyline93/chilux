"""RESP2/RESP3 wire format: a multibulk encoder and a pure reply parser.

The parser performs no IO. `parse` reads one reply out of a caller-owned buffer
and reports how many bytes it used, or answers `INCOMPLETE` when the buffer does
not hold a whole reply yet. The same function backs the synchronous and the
asyncio connection shells and can be tested without a server.
"""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass
from typing import Any

from .errors import ErrorReply, ProtocolError, error_from_reply

__all__ = [
    "CRLF",
    "DEFAULT_LIMITS",
    "INCOMPLETE",
    "Incomplete",
    "Limits",
    "decode",
    "encode",
    "hello_args",
    "as_mapping",
    "hello_result",
    "parse",
    "text",
]

CRLF = b"\r\n"

# The server's own caps, from crates/chilux-proto/src/parser.rs.
MAX_ARGS = 1024 * 1024
MAX_BULK_LEN = 512 * 1024 * 1024
# Longest accepted header line, matching the server's inline cap. Reply headers
# are short, so a longer one means a corrupt or hostile stream.
MAX_LINE = 64 * 1024
# Nesting cap: the parser recurses, and RESP has no legitimate use for deep
# nesting.
MAX_DEPTH = 128
# Guards the integer conversion. CPython refuses more than 4300 digits, and the
# server only ever emits 64-bit integers.
MAX_DIGITS = 20


@dataclass(frozen=True, slots=True)
class Limits:
    """Caps that keep a corrupt or hostile length header from allocating memory."""

    max_line: int = MAX_LINE
    max_bulk: int = MAX_BULK_LEN
    max_elements: int = MAX_ARGS
    max_depth: int = MAX_DEPTH


DEFAULT_LIMITS = Limits()


class Incomplete:
    """Marker for a reply the buffer does not hold completely yet."""

    __slots__ = ()

    def __repr__(self) -> str:
        return "Incomplete"


INCOMPLETE = Incomplete()


class _NeedMore(Exception):
    """Internal signal: the buffer ends before the reply does."""


def encode(args: Iterable[Any], limits: Limits = DEFAULT_LIMITS) -> bytes:
    """Encode a command as a multibulk request.

    Inline commands exist only for manual debugging, so this never emits one.
    """
    encoded = [_encode_argument(arg) for arg in args]
    if not encoded:
        raise ValueError("a command needs at least one argument")
    if len(encoded) > limits.max_elements:
        raise ValueError(f"a command cannot carry more than {limits.max_elements} arguments")
    out = bytearray(b"*%d\r\n" % len(encoded))
    for arg in encoded:
        if len(arg) > limits.max_bulk:
            raise ValueError(
                f"argument of {len(arg)} bytes exceeds the {limits.max_bulk} byte bulk limit"
            )
        out += b"$%d\r\n" % len(arg)
        out += arg
        out += CRLF
    return bytes(out)


def _encode_argument(arg: Any) -> bytes:
    if isinstance(arg, bytes):
        return arg
    if isinstance(arg, (bytearray, memoryview)):
        return bytes(arg)
    if isinstance(arg, str):
        return arg.encode("utf-8")
    if isinstance(arg, bool):
        return b"1" if arg else b"0"
    if isinstance(arg, int):
        return b"%d" % arg
    if isinstance(arg, float):
        return repr(arg).encode("ascii")
    raise TypeError(f"cannot encode {type(arg).__name__} as a command argument")


def parse(
    buf: bytes | bytearray,
    offset: int = 0,
    limits: Limits = DEFAULT_LIMITS,
) -> tuple[Any, int] | Incomplete:
    """Parse the reply that starts at `buf[offset]`.

    Returns the reply and the offset just past it, or `INCOMPLETE` when more
    bytes are needed. Anything that cannot be a reply raises `ProtocolError`,
    so a corrupt stream never desynchronises the caller silently.
    """
    try:
        return _parse(buf, offset, limits, 0)
    except _NeedMore:
        return INCOMPLETE


def decode(value: Any) -> Any:
    """Turn every `bytes` in a reply into `str`, recursively.

    Error replies are left alone; they carry the raw bytes the mapping needs.
    """
    if isinstance(value, bytes):
        return value.decode("utf-8")
    if isinstance(value, list):
        return [decode(item) for item in value]
    if isinstance(value, dict):
        return {decode(key): decode(item) for key, item in value.items()}
    return value


def text(value: Any) -> Any:
    """Decode a `bytes` field of a reply for use as a plain value."""
    return value.decode("utf-8", "replace") if isinstance(value, bytes) else value


def as_mapping(reply: Any) -> dict[str, Any]:
    """Normalise a map reply: a map in RESP3, a flat array in RESP2."""
    if isinstance(reply, dict):
        items: Any = reply.items()
    elif isinstance(reply, list) and len(reply) % 2 == 0:
        items = zip(reply[::2], reply[1::2], strict=True)
    else:
        raise ProtocolError("HELLO did not answer a map")
    return {str(text(key)): value for key, value in items}


def hello_args(
    protocol: int,
    password: str | None,
    username: str,
    client_name: str | None,
) -> list[Any]:
    """Build the handshake: protocol version, optional `AUTH`, optional `SETNAME`."""
    args: list[Any] = ["HELLO", protocol]
    if password is not None:
        args += ["AUTH", username, password]
    if client_name is not None:
        args += ["SETNAME", client_name]
    return args


def hello_result(reply: Any) -> dict[str, Any] | None:
    """Interpret a `HELLO` reply.

    Returns the normalised map, or `None` when the server answered `NOPROTO`
    and the caller should retry with another protocol version.
    """
    if isinstance(reply, ErrorReply):
        if reply.prefix == b"NOPROTO":
            return None
        raise error_from_reply(reply)
    return as_mapping(reply)


def _parse(
    buf: bytes | bytearray,
    pos: int,
    limits: Limits,
    depth: int,
) -> tuple[Any, int]:
    if depth > limits.max_depth:
        raise ProtocolError(f"reply nests deeper than {limits.max_depth} levels")
    if pos >= len(buf):
        raise _NeedMore
    kind = buf[pos]
    if kind == 0x2B:  # + simple string
        line, pos = _line(buf, pos + 1, limits)
        return line, pos
    if kind == 0x2D:  # - error
        line, pos = _line(buf, pos + 1, limits)
        return ErrorReply(line), pos
    if kind == 0x3A:  # : integer
        line, pos = _line(buf, pos + 1, limits)
        return _integer(line), pos
    if kind == 0x24:  # $ bulk string
        line, pos = _line(buf, pos + 1, limits)
        length = _integer(line)
        if length == -1:
            return None, pos
        if length < 0:
            raise ProtocolError(f"invalid bulk length {length}")
        if length > limits.max_bulk:
            raise ProtocolError(
                f"bulk string of {length} bytes exceeds the {limits.max_bulk} byte limit"
            )
        end = pos + length
        if len(buf) < end + 2:
            raise _NeedMore
        if buf[end : end + 2] != CRLF:
            raise ProtocolError("bulk string is not terminated by CRLF")
        return bytes(buf[pos:end]), end + 2
    if kind in (0x2A, 0x25):  # * array, % map
        line, pos = _line(buf, pos + 1, limits)
        count = _integer(line)
        if count == -1:
            return None, pos
        if count < 0:
            raise ProtocolError(f"invalid element count {count}")
        if count > limits.max_elements:
            raise ProtocolError(
                f"aggregate of {count} elements exceeds the {limits.max_elements} element limit"
            )
        if kind == 0x2A:
            items: list[Any] = []
            for _ in range(count):
                item, pos = _parse(buf, pos, limits, depth + 1)
                items.append(item)
            return items, pos
        pairs: dict[Any, Any] = {}
        for _ in range(count):
            key, pos = _parse(buf, pos, limits, depth + 1)
            value, pos = _parse(buf, pos, limits, depth + 1)
            try:
                pairs[key] = value
            except TypeError:
                raise ProtocolError("map key is not hashable") from None
        return pairs, pos
    if kind == 0x23:  # # boolean
        line, pos = _line(buf, pos + 1, limits)
        if line == b"t":
            return True, pos
        if line == b"f":
            return False, pos
        raise ProtocolError(f"invalid boolean {line!r}")
    if kind == 0x5F:  # _ null
        line, pos = _line(buf, pos + 1, limits)
        if line:
            raise ProtocolError("null reply carries a payload")
        return None, pos
    if kind == 0x3E:  # > push
        raise ProtocolError("push frames are not supported; chilux has no pub/sub")
    raise ProtocolError(f"unknown reply type {bytes([kind])!r}")


def _line(buf: bytes | bytearray, pos: int, limits: Limits) -> tuple[bytes, int]:
    """Read one CRLF-terminated line; the offset points at its first byte."""
    # Bound the search: a line longer than the cap must not be scanned to the
    # end of the buffer on every retry.
    window_end = min(len(buf), pos + limits.max_line + 2)
    lf = buf.find(b"\n", pos, window_end)
    if lf < 0:
        if len(buf) - pos > limits.max_line + 1:
            raise ProtocolError(f"reply line longer than {limits.max_line} bytes")
        raise _NeedMore
    if lf == pos or buf[lf - 1] != 0x0D:
        raise ProtocolError("reply line is not terminated by CRLF")
    return bytes(buf[pos : lf - 1]), lf + 1


def _integer(line: bytes) -> int:
    body = line[1:] if line[:1] == b"-" else line
    if not body or not body.isdigit():
        raise ProtocolError(f"invalid integer header {line!r}")
    if len(body) > MAX_DIGITS:
        raise ProtocolError(f"integer header {line!r} is out of range")
    return int(line)
