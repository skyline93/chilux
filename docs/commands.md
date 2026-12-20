# Command reference

chilux speaks RESP2 (and RESP3 after `HELLO 3`). Command names are case-insensitive.
Error replies follow Redis wording so that clients and scripts matching on error strings
continue to work.

## Connection and protocol

| Command | Description |
|---|---|
| `PING [message]` | Reply `PONG`, or echo `message` as a bulk string when given. |
| `ECHO message` | Return `message`. |
| `QUIT` | Reply `OK` and close the connection. |
| `HELLO [version] [SETNAME name]` | Switch protocol (`2` or `3`) and return server information. |
| `AUTH [user] password` | Accepted for single-user compatibility; v0.1 has no password-configured mode. |
| `SELECT index` | Only database `0` is available. |
| `CLIENT SETNAME/GETNAME/ID/INFO` | Connection metadata and introspection. |
| `COMMAND [INFO ...]` | Minimal `COMMAND` stub used by client libraries for capability probing. |
| `RESET` | Reset connection state (protocol, name, database selection). |

## Strings

| Command | Description |
|---|---|
| `GET key` | Return the value, or nil when the key does not exist. |
| `SET key value [EX s\|PX ms\|EXAT ts\|PXAT ts\|KEEPTTL] [NX\|XX] [GET]` | Set a string value with optional expiry and conditional behavior. |
| `SETNX key value` | Set only if the key does not exist. |
| `SETEX key seconds value` / `PSETEX key milliseconds value` | Set with an expiry. |
| `GETSET key value` | Return the old value and set a new one. |
| `GETDEL key` | Return the value and delete the key. |
| `GETEX key [EX s\|PX ms\|EXAT ts\|PXAT ts\|PERSIST]` | Return the value and update its expiry. |
| `MGET key [key ...]` | Return values for all keys in order. |
| `MSET key value [key value ...]` | Set multiple keys; not atomic across keys. |
| `APPEND key value` | Append to a string and return the new length. |
| `STRLEN key` | Return the value length, or `0` if missing. |
| `INCR key` / `DECR key` / `INCRBY key delta` / `DECRBY key delta` | 64-bit integer counters. Overflow returns `ERR increment or decrement would overflow`. |

## Keys and expiry

| Command | Description |
|---|---|
| `DEL key [key ...]` / `UNLINK key [key ...]` | Delete keys and return the number removed. |
| `EXISTS key [key ...]` | Count existing keys (duplicates count each time). |
| `TYPE key` | Return `string` or `none`. |
| `EXPIRE key seconds [NX\|XX\|GT\|LT]` / `PEXPIRE` | Set a relative expiry. |
| `EXPIREAT key unix-seconds [NX\|XX\|GT\|LT]` / `PEXPIREAT` | Set an absolute expiry. A past or zero time deletes the key. |
| `TTL key` / `PTTL key` | Return remaining time, `-1` when there is no expiry, `-2` when the key does not exist. |
| `PERSIST key` | Remove the expiry. |
| `SCAN cursor [MATCH pattern] [COUNT n] [TYPE type]` | Incrementally iterate keys. |
| `RANDOMKEY` | Return a random key, or nil when empty. |
| `RENAME key newkey` / `RENAMENX key newkey` | Rename a key; the expiry is preserved. `RENAMENX` returns `0` if the destination exists. |
| `DBSIZE` | Return the number of live keys. |
| `KEYS pattern` | Return all matching keys. Intended for debugging on small databases. |
| `FLUSHDB` / `FLUSHALL` | Remove all keys. |

## Server

| Command | Description |
|---|---|
| `INFO [section ...]` | Return server information. Supported sections: `Server`, `Clients`, `Memory`, `Persistence`, `Stats`, `Replication`, `CPU`, `Cluster`, `Keyspace`; `all`, `default` and `everything` select all sections. |
| `CONFIG GET pattern` / `CONFIG SET parameter value` | Inspect parameters; `maxmemory`, `maxmemory-policy`, `slowlog-log-slower-than` and `slowlog-max-len` take effect at runtime. |
| `SLOWLOG GET [count]` / `LEN` / `RESET` | Inspect and reset the slow log. |
| `TIME` | Return Unix seconds and microseconds. |
| `DEBUG SLEEP seconds`, `DEBUG JMAP`, `DEBUG SET-ACTIVE-EXPIRE 0\|1`, `DEBUG OBJECT key` | Diagnostic helpers used by Redis compatibility test suites. |

## Not implemented

The following Redis command families are intentionally out of scope for v0.1:

- Transactions: `MULTI`, `EXEC`, `WATCH`, `DISCARD`
- Scripting: `EVAL`, `EVALSHA`, `FCALL`
- Pub/Sub: `SUBSCRIBE`, `PSUBSCRIBE`, `PUBLISH`
- Streams, Lists, Sets, Sorted Sets, Hashes
- Cluster commands and ACL management
- Persistence and replication: `SAVE`, `BGSAVE`, `REPLICAOF`, `PSYNC`

## Error strings

| Situation | Reply |
|---|---|
| Unknown command | `ERR unknown command '<name>', with args beginning with: ` |
| Wrong arity | `ERR wrong number of arguments for '<command>' command` |
| Wrong value type | `WRONGTYPE Operation against a key holding the wrong kind of value` |
| Non-integer counter | `ERR value is not an integer or out of range` |
| Syntax error | `ERR syntax error` |
| Memory limit with `noeviction` | `OOM command not allowed when used memory > 'maxmemory'.` |
