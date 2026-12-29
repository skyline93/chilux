"""Administrative commands: `INFO`, `SLOWLOG`, `CLIENT`, `CONFIG` and `COMMAND`.

The methods are shared by the synchronous client, the asyncio client and both
pipelines; only the IO shell differs.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Any

from . import errors
from .resp import as_mapping, text

__all__ = [
    "CommandInfo",
    "SlowlogEntry",
    "parse_client_line",
    "parse_client_list",
    "parse_info",
]


@dataclass(frozen=True, slots=True)
class SlowlogEntry:
    """One `SLOWLOG GET` entry."""

    id: int
    timestamp: int
    duration_us: int
    args: list[Any]
    peer: str
    name: str


@dataclass(frozen=True, slots=True)
class CommandInfo:
    """The `COMMAND INFO` metadata of one command."""

    name: str
    arity: int
    flags: list[Any]
    first_key: int
    last_key: int
    step: int


Converter = Callable[[Any], Any]


def _ok(reply: Any) -> bool:
    """Whether a reply is the `+OK` status line."""
    if isinstance(reply, (bytes, str)):
        return str(text(reply)).upper() == "OK"
    return bool(reply)


def parse_info(body: str) -> dict[str, dict[str, str]]:
    """Parse the `key:value` layout of `INFO` into one dict per section."""
    sections: dict[str, dict[str, str]] = {}
    current: dict[str, str] | None = None
    for line in body.splitlines():
        if not line.strip():
            continue
        if line.startswith("#"):
            current = {}
            sections[line[1:].strip()] = current
            continue
        if current is None:
            continue
        key, separator, value = line.partition(":")
        if separator:
            current[key.strip()] = value.strip()
    return sections


def parse_client_line(line: str) -> dict[str, str]:
    """Parse one `CLIENT LIST` line into its fields."""
    fields: dict[str, str] = {}
    for part in line.split():
        key, separator, value = part.partition("=")
        if separator:
            fields[key] = value
    return fields


def parse_client_list(body: str) -> list[dict[str, str]]:
    """Parse a `CLIENT LIST` reply into one dict per connection."""
    return [parse_client_line(line) for line in body.splitlines() if line.strip()]


def _info(reply: Any) -> dict[str, dict[str, str]]:
    return parse_info(text(reply))


def _chilux_version(reply: Any) -> str:
    server = parse_info(text(reply)).get("Server", {})
    version = server.get("chilux_version")
    if version is None:
        raise errors.ChiluxError("INFO server does not report chilux_version")
    return version


def _status(reply: Any) -> str:
    return str(text(reply))


def _client_list(reply: Any) -> list[dict[str, str]]:
    return parse_client_list(text(reply))


def _client_info(reply: Any) -> dict[str, str]:
    return parse_client_line(text(reply))


def _help_lines(reply: Any) -> list[str]:
    if not isinstance(reply, list):
        raise errors.ProtocolError("a HELP subcommand answered an unexpected reply")
    return [str(text(line)) for line in reply]


def _slowlog_entry(reply: Any) -> SlowlogEntry:
    if not isinstance(reply, list) or len(reply) != 6:
        raise errors.ProtocolError("SLOWLOG GET answered an unexpected entry")
    identifier, timestamp, duration, args, peer, name = reply
    return SlowlogEntry(
        id=int(identifier),
        timestamp=int(timestamp),
        duration_us=int(duration),
        args=list(args),
        peer=str(text(peer)),
        name=str(text(name)),
    )


def _slowlog_entries(reply: Any) -> list[SlowlogEntry]:
    if not isinstance(reply, list):
        raise errors.ProtocolError("SLOWLOG GET answered an unexpected reply")
    return [_slowlog_entry(entry) for entry in reply]


def _config_map(reply: Any) -> dict[str, str]:
    if not isinstance(reply, list) or len(reply) % 2:
        raise errors.ProtocolError("CONFIG GET answered an unexpected reply")
    return {str(text(reply[i])): str(text(reply[i + 1])) for i in range(0, len(reply), 2)}


def _command_info(reply: Any) -> list[CommandInfo | None]:
    if not isinstance(reply, list):
        raise errors.ProtocolError("COMMAND INFO answered an unexpected reply")
    out: list[CommandInfo | None] = []
    for entry in reply:
        if entry is None:
            out.append(None)
            continue
        if not isinstance(entry, list) or len(entry) != 6:
            raise errors.ProtocolError("COMMAND INFO answered an unexpected entry")
        name, arity, flags, first_key, last_key, step = entry
        out.append(
            CommandInfo(
                name=str(text(name)),
                arity=int(arity),
                flags=list(flags),
                first_key=int(first_key),
                last_key=int(last_key),
                step=int(step),
            )
        )
    return out


class _AdminCommands:
    """Admin command methods shared by every shell.

    `_execute` runs one command and applies a converter to its reply; the
    synchronous client, the asyncio client and both pipelines each provide
    their own.
    """

    _execute: Callable[..., Any]

    def info(self, *sections: str) -> dict[str, dict[str, str]]:
        """`INFO [section ...]`, parsed into one dict per section."""
        return self._execute(["INFO", *sections], _info)

    def chilux_version(self) -> str:
        """The server version from `INFO server`.

        `COMMAND COUNT` and `COMMAND INFO` under-report the command set, so this
        is the authoritative capability probe.
        """
        return self._execute(["INFO", "server"], _chilux_version)

    def slowlog_get(self, count: int | None = None) -> list[SlowlogEntry]:
        """`SLOWLOG GET [count]`, newest first."""
        args: list[Any] = ["SLOWLOG", "GET"]
        if count is not None:
            args.append(count)
        return self._execute(args, _slowlog_entries)

    def slowlog_len(self) -> int:
        return self._execute(["SLOWLOG", "LEN"])

    def slowlog_reset(self) -> bool:
        return self._execute(["SLOWLOG", "RESET"], _ok)

    def slowlog_help(self) -> list[str]:
        """`SLOWLOG HELP`; the server answers one line per subcommand."""
        return self._execute(["SLOWLOG", "HELP"], _help_lines)

    def client_list(
        self,
        *,
        type: str | None = None,
        ids: tuple[int, ...] | list[int] | None = None,
    ) -> list[dict[str, str]]:
        """`CLIENT LIST [TYPE normal] [ID id ...]`, one dict per connection."""
        args: list[Any] = ["CLIENT", "LIST"]
        if type is not None:
            args += ["TYPE", type]
        if ids:
            args += ["ID", *ids]
        return self._execute(args, _client_list)

    def client_info(self) -> dict[str, str]:
        """`CLIENT INFO` for the connection that runs the command."""
        return self._execute(["CLIENT", "INFO"], _client_info)

    def client_id(self) -> int:
        return self._execute(["CLIENT", "ID"])

    def client_getname(self) -> Any:
        """The connection name; empty when none was set."""
        return self._execute(["CLIENT", "GETNAME"])

    def client_setinfo(self, name: str, value: str) -> bool:
        """`CLIENT SETINFO name value`. The server accepts and ignores it; use
        `client_setname` to advertise the connection."""
        return self._execute(["CLIENT", "SETINFO", name, value], _ok)

    def client_setname(self, name: str) -> bool:
        """`CLIENT SETNAME`. The server ignores `CLIENT SETINFO`, so this is the
        only way for the SDK to advertise itself."""
        return self._execute(["CLIENT", "SETNAME", name], _ok)

    def client_kill(
        self,
        *,
        id: int | None = None,
        addr: str | None = None,
        laddr: str | None = None,
        type: str | None = None,
        maxage: int | None = None,
        skipme: bool | None = None,
    ) -> int:
        """`CLIENT KILL` with filters; answers the number of killed connections.

        The connection that runs the command is skipped unless `skipme=False`.
        """
        args: list[Any] = ["CLIENT", "KILL"]
        if id is not None:
            args += ["ID", id]
        if addr is not None:
            args += ["ADDR", addr]
        if laddr is not None:
            args += ["LADDR", laddr]
        if type is not None:
            args += ["TYPE", type]
        if maxage is not None:
            args += ["MAXAGE", maxage]
        if skipme is not None:
            args += ["SKIPME", "yes" if skipme else "no"]
        if len(args) == 2:
            raise ValueError("client_kill needs at least one filter")
        return self._execute(args)

    def config_get(self, *patterns: str) -> dict[str, str]:
        """`CONFIG GET pattern ...`, as a name to value dict."""
        if not patterns:
            raise ValueError("config_get needs at least one pattern")
        return self._execute(["CONFIG", "GET", *patterns], _config_map)

    def config_set(self, name: str, value: Any) -> bool:
        """`CONFIG SET name value`. The whole command is validated first, so a
        rejected pair changes nothing."""
        return self._execute(["CONFIG", "SET", name, value], _ok)

    def config_set_many(self, values: Mapping[str, Any]) -> bool:
        """`CONFIG SET` with several pairs, applied all or nothing."""
        if not values:
            raise ValueError("config_set_many needs at least one parameter")
        args: list[Any] = ["CONFIG", "SET"]
        for name, value in values.items():
            args += [name, value]
        return self._execute(args, _ok)

    def config_rewrite(self) -> bool:
        """`CONFIG REWRITE`; fails when the server runs without a config file."""
        return self._execute(["CONFIG", "REWRITE"], _ok)

    def command_count(self) -> int:
        """`COMMAND COUNT`.

        This under-reports: `WAIT` and `BGREWRITEAOF` are dispatchable but
        absent from the command table, so do not gate features on it.
        """
        return self._execute(["COMMAND", "COUNT"])

    def command_docs(self, *names: str) -> dict[str, Any]:
        """`COMMAND DOCS name ...`. The server answers an empty map, so this is
        only useful to prove that a client library's capability probe works."""
        args = ["COMMAND", "DOCS", *names]
        return self._execute(args, as_mapping)

    def command_info(self, *names: str) -> list[CommandInfo | None]:
        """`COMMAND INFO name ...`; `None` for a name the server does not know."""
        if not names:
            raise ValueError("command_info needs at least one command name")
        return self._execute(["COMMAND", "INFO", *names], _command_info)
