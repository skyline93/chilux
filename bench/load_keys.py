#!/usr/bin/env python3
"""Load fixed-size keys and values, for memory and TTL benchmarks (stdlib only).

Key = prefix + zero-padded index, padded to exactly --key-size bytes so every key has the
same length; value = --value-size bytes of a constant fill. --ttl-percent gives the first N
keys of every 100 an expiration via PX (for the 10% TTL preload used by memory scenarios).

Usage:
  bench/load_keys.py --port 6480 --count 1000000
  bench/load_keys.py --port 6480 --count 1000000 --ttl-percent 10 --ttl-ms 60000
  bench/load_keys.py --port 6480 --count 1000000 --no-pad   # match memtier's default keys
"""

import argparse
import socket
import sys


def bulk(b: bytes) -> bytes:
    return b"$" + str(len(b)).encode() + b"\r\n" + b + b"\r\n"


def make_key(prefix: bytes, i: int, key_size: int) -> bytes:
    digits = str(i).encode()
    key = prefix + digits
    if len(key) < key_size:
        key = prefix + b"0" * (key_size - len(prefix) - len(digits)) + digits
    if len(key) != key_size:
        raise SystemExit(f"key {i} is {len(key)} bytes, want {key_size}: adjust --prefix")
    return key


def plain_key(prefix: bytes, i: int) -> bytes:
    """memtier's default key format (prefix + decimal), so GETs hit."""
    return prefix + str(i).encode()


class Reader:
    def __init__(self, sock):
        self.sock = sock
        self.buf = b""

    def line(self) -> bytes:
        while b"\r\n" not in self.buf:
            chunk = self.sock.recv(65536)
            if not chunk:
                raise SystemExit("server closed connection while reading replies")
            self.buf += chunk
        line, self.buf = self.buf.split(b"\r\n", 1)
        return line

    def reply(self):
        line = self.line()
        kind, rest = line[:1], line[1:]
        if kind in (b"+", b"-"):
            return kind, rest
        if kind == b":":
            return kind, int(rest)
        if kind == b"$":
            n = int(rest)
            if n < 0:
                return kind, None
            while len(self.buf) < n + 2:
                chunk = self.sock.recv(65536)
                if not chunk:
                    raise SystemExit("server closed connection while reading bulk")
                self.buf += chunk
            body, self.buf = self.buf[:n], self.buf[n + 2 :]
            return kind, body
        if kind == b"*":
            n = int(rest)
            return kind, [self.reply() for _ in range(max(0, n))]
        raise SystemExit(f"unexpected reply: {line!r}")


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--port", type=int, required=True)
    ap.add_argument("--count", type=int, default=1_000_000)
    ap.add_argument("--key-size", type=int, default=16)
    ap.add_argument("--value-size", type=int, default=32)
    ap.add_argument("--prefix", default="key:")
    ap.add_argument(
        "--no-pad",
        action="store_true",
        help="do not pad; use memtier's default prefix+decimal keys (so GETs hit)",
    )
    ap.add_argument("--ttl-percent", type=int, default=0)
    ap.add_argument("--ttl-ms", type=int, default=60_000)
    ap.add_argument("--batch", type=int, default=1000)
    args = ap.parse_args()

    prefix = args.prefix.encode()
    value = b"v" * args.value_size
    sock = socket.create_connection((args.host, args.port))
    sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    reader = Reader(sock)

    done = 0
    while done < args.count:
        n = min(args.batch, args.count - done)
        out = bytearray()
        for i in range(done, done + n):
            key = (
                plain_key(prefix, i)
                if args.no_pad
                else make_key(prefix, i, args.key_size)
            )
            parts = [b"SET", key, value]
            if args.ttl_percent and i % 100 < args.ttl_percent:
                parts += [b"PX", str(args.ttl_ms).encode()]
            out += b"*" + str(len(parts)).encode() + b"\r\n"
            for p in parts:
                out += bulk(p)
        sock.sendall(out)
        for _ in range(n):
            kind, body = reader.reply()
            if kind != b"+":
                raise SystemExit(f"SET failed: {kind}{body!r}")
        done += n
        if done % 100_000 == 0 or done == args.count:
            print(f"\r{done}/{args.count}", end="", file=sys.stderr, flush=True)
    print(file=sys.stderr)
    sock.close()


if __name__ == "__main__":
    main()
