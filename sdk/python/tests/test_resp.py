"""The wire format: encoding, parsing and the handshake helpers.

The parser tests need no server. The differential test feeds the parser the
bytes `chilux-proto::Writer` produces, so a change in either implementation
shows up here.
"""

from __future__ import annotations

import random
import shutil
import subprocess
from pathlib import Path
from typing import Any

import pytest

from chilux import resp
from chilux.errors import AuthError, ErrorReply, ProtocolError
from chilux.resp import (
    DEFAULT_LIMITS,
    INCOMPLETE,
    Incomplete,
    Limits,
    as_mapping,
    decode,
    encode,
    hello_args,
    hello_result,
    parse,
    text,
)

ROOT = Path(__file__).resolve().parents[3]


def _split(body: str) -> list[str]:
    """Split a spec body at its top-level commas."""
    items: list[str] = []
    depth = 0
    current = ""
    for char in body:
        if char in "[{":
            depth += 1
        elif char in "]}":
            depth -= 1
        if char == "," and depth == 0:
            items.append(current)
            current = ""
        else:
            current += char
    if current:
        items.append(current)
    return items


def _from_spec(spec: str) -> Any:
    """Turn the grammar of `reply_matrix` into the value the parser must answer."""
    if spec == "n":
        return None
    if spec == "t":
        return True
    if spec == "f":
        return False
    kind, body = spec[0], spec[2:]
    if kind == "s":
        return body.encode()
    if kind == "e":
        return ErrorReply(body.encode())
    if kind == "i":
        return int(body)
    if kind == "b":
        return bytes.fromhex(body)
    if kind == "a":
        return [_from_spec(item) for item in _split(body[1:-1])]
    if kind == "m":
        pairs = (item.split("=", 1) for item in _split(body[1:-1]))
        return {_from_spec(key): _from_spec(value) for key, value in pairs}
    raise AssertionError(f"unknown spec {spec!r}")


@pytest.fixture(scope="session")
def reply_matrix() -> list[tuple[str, str, bytes, str]]:
    cargo = shutil.which("cargo")
    if cargo is None:
        pytest.skip("cargo is not available")
    process = subprocess.run(
        [cargo, "run", "--quiet", "-p", "chilux-proto", "--example", "reply_matrix"],
        cwd=ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    if process.returncode != 0:
        pytest.fail(f"reply_matrix failed: {process.stderr}")
    rows = []
    for line in process.stdout.splitlines():
        name, version, payload, expect = line.split("\t")
        rows.append((name, version, bytes.fromhex(payload), expect))
    assert rows, "reply_matrix printed nothing"
    return rows


def test_parser_agrees_with_the_rust_encoder(
    reply_matrix: list[tuple[str, str, bytes, str]],
) -> None:
    for name, version, payload, expect in reply_matrix:
        parsed = parse(payload)
        assert not isinstance(parsed, Incomplete), (name, version)
        value, offset = parsed
        assert offset == len(payload), (name, version)
        assert value == _from_spec(expect), (name, version)


def test_every_prefix_of_a_reply_is_incomplete(
    reply_matrix: list[tuple[str, str, bytes, str]],
) -> None:
    for name, version, payload, _ in reply_matrix:
        for end in range(len(payload)):
            assert parse(payload[:end]) is INCOMPLETE, (name, version, end)


def test_parse_reports_the_offset() -> None:
    buf = b"+OK\r\n:7\r\n"
    value, offset = parse(buf)
    assert value == b"OK" and offset == 5
    value, offset = parse(buf, offset)
    assert value == 7 and offset == len(buf)


def test_nulls_in_both_protocols() -> None:
    assert parse(b"$-1\r\n") == (None, 5)
    assert parse(b"*-1\r\n") == (None, 5)
    assert parse(b"_\r\n") == (None, 3)


def test_map_and_boolean() -> None:
    assert parse(b"%1\r\n$1\r\nk\r\n$1\r\nv\r\n") == ({b"k": b"v"}, 18)
    assert parse(b"#t\r\n") == (True, 4)
    assert parse(b"#f\r\n") == (False, 4)


def test_unknown_type_byte_is_a_protocol_error() -> None:
    with pytest.raises(ProtocolError):
        parse(b"!bad\r\n")


def test_push_frames_are_refused() -> None:
    with pytest.raises(ProtocolError, match="push"):
        parse(b">2\r\n$7\r\nmessage\r\n")


def test_a_line_must_end_with_crlf() -> None:
    with pytest.raises(ProtocolError, match="CRLF"):
        parse(b"+OK\n")


def test_a_bulk_must_end_with_crlf() -> None:
    with pytest.raises(ProtocolError, match="CRLF"):
        parse(b"$2\r\nab\n\n")


def test_negative_lengths_are_refused() -> None:
    with pytest.raises(ProtocolError):
        parse(b"$-2\r\n")
    with pytest.raises(ProtocolError):
        parse(b"*-2\r\n")


def test_integer_headers_must_be_digits() -> None:
    for payload in (b":1x\r\n", b":\r\n", b": 1\r\n", b":--1\r\n"):
        with pytest.raises(ProtocolError):
            parse(payload)


def test_huge_integer_headers_are_refused() -> None:
    with pytest.raises(ProtocolError, match="out of range"):
        parse(b":" + b"9" * 30 + b"\r\n")


def test_limits_bound_a_hostile_stream() -> None:
    limits = Limits(max_line=16, max_bulk=8, max_elements=2, max_depth=2)
    with pytest.raises(ProtocolError, match="line longer"):
        parse(b"+" + b"a" * 32 + b"\r\n", 0, limits)
    with pytest.raises(ProtocolError, match="bulk string"):
        parse(b"$64\r\n" + b"a" * 64 + b"\r\n", 0, limits)
    with pytest.raises(ProtocolError, match="elements"):
        parse(b"*3\r\n:1\r\n:2\r\n:3\r\n", 0, limits)
    with pytest.raises(ProtocolError, match="nests deeper"):
        parse(b"*1\r\n*1\r\n*1\r\n:1\r\n", 0, limits)


def test_deep_nesting_is_refused() -> None:
    payload = b"*1\r\n" * 200 + b":1\r\n"
    with pytest.raises(ProtocolError, match="nests deeper"):
        parse(payload)


def test_an_unhashable_map_key_is_refused() -> None:
    with pytest.raises(ProtocolError, match="hashable"):
        parse(b"%1\r\n*1\r\n:1\r\n:2\r\n")


def test_a_null_must_not_carry_a_payload() -> None:
    with pytest.raises(ProtocolError, match="null"):
        parse(b"_x\r\n")


def test_random_streams_never_hang_or_misparse() -> None:
    rng = random.Random(20261229)
    for _ in range(4000):
        buf = bytes(rng.randrange(256) for _ in range(rng.randrange(0, 48)))
        try:
            parsed = parse(buf)
        except ProtocolError:
            continue
        if isinstance(parsed, Incomplete):
            continue
        value, offset = parsed
        assert 0 < offset <= len(buf)


def test_encode_writes_multibulk() -> None:
    assert encode(["GET", "k"]) == b"*2\r\n$3\r\nGET\r\n$1\r\nk\r\n"
    assert encode([b"SET", b"k", 1, 1.5, True]) == (
        b"*5\r\n$3\r\nSET\r\n$1\r\nk\r\n$1\r\n1\r\n$3\r\n1.5\r\n$1\r\n1\r\n"
    )


def test_encode_refuses_what_the_server_refuses() -> None:
    with pytest.raises(ValueError):
        encode([])
    with pytest.raises(ValueError):
        encode(["SET", "k", "v"], Limits(max_elements=2))
    with pytest.raises(ValueError):
        encode(["SET", "k", "v" * 16], Limits(max_bulk=4))
    with pytest.raises(TypeError):
        encode(["SET", "k", object()])


def test_decode_leaves_error_replies_alone() -> None:
    reply = ErrorReply(b"ERR bad")
    assert decode([b"a", reply, {b"k": b"v"}]) == ["a", reply, {"k": "v"}]
    assert decode(b"") == ""


def test_text_and_as_mapping() -> None:
    assert text(b"x") == "x"
    assert text("x") == "x"
    assert as_mapping({b"a": 1}) == {"a": 1}
    assert as_mapping([b"a", 1, b"b", 2]) == {"a": 1, "b": 2}
    with pytest.raises(ProtocolError):
        as_mapping([b"a"])


def test_hello_args() -> None:
    assert hello_args(3, None, "default", None) == ["HELLO", 3]
    assert hello_args(3, "pw", "default", "name") == [
        "HELLO",
        3,
        "AUTH",
        "default",
        "pw",
        "SETNAME",
        "name",
    ]


def test_hello_result() -> None:
    assert hello_result({b"proto": 3}) == {"proto": 3}
    assert hello_result([b"proto", 3]) == {"proto": 3}
    assert hello_result(ErrorReply(b"NOPROTO unsupported protocol version")) is None
    with pytest.raises(AuthError):
        hello_result(ErrorReply(b"WRONGPASS invalid username-password pair"))
    with pytest.raises(ProtocolError):
        hello_result(b"not a map")


def test_default_limits_match_the_server() -> None:
    assert DEFAULT_LIMITS.max_elements == resp.MAX_ARGS
    assert DEFAULT_LIMITS.max_bulk == resp.MAX_BULK_LEN
    assert DEFAULT_LIMITS.max_line == resp.MAX_LINE
