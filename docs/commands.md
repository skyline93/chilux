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
| `AUTH [user] password` | Authenticate when `--requirepass` is configured (`user` must be `default`). Without a configured password, returns the Redis "no password is set" error. Until authentication succeeds, other commands return `NOAUTH Authentication required.` |
| `SELECT index` | Only database `0` is available. |
| `CLIENT SETNAME/GETNAME/ID/INFO` | Connection metadata and introspection. |
| `COMMAND COUNT` | Number of commands implemented by this server. `COMMAND INFO`/`DOCS` return an empty stub used by client libraries for capability probing. |
| `RESET` | Reset connection state (protocol, name, database selection). |

## Strings

| Command | Description |
|---|---|
| `GET key` | Return the value, or nil when the key does not exist. |
| `SET key value [EX s\|PX ms\|EXAT ts\|PXAT ts\|KEEPTTL] [NX\|XX] [GET]` | Set a string value with optional expiry and conditional behavior. The condition, TTL inheritance and write are one atomic operation. |
| `SETNX key value` | Set only if the key does not exist (atomic with the existence check). |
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
| `SCAN cursor [MATCH pattern] [COUNT n] [TYPE type]` | Incrementally iterate keys. The cursor survives table growth: a key present for the whole scan is returned even if the table rehashes underneath it. |
| `RANDOMKEY` | Return a random key, or nil when empty. |
| `RENAME key newkey` / `RENAMENX key newkey` | Rename a key; the expiry is preserved. Both segments are locked together, so readers never see both keys and a concurrent write is not lost. `RENAMENX` returns `0` if the destination exists. |
| `DBSIZE` | Return the number of live keys. |
| `KEYS pattern` | Return all matching keys. Intended for debugging on small databases. |
| `FLUSHDB` / `FLUSHALL` | Remove all keys. |

## Persistence and replication

| Command | Description |
|---|---|
| `SAVE` | Write a snapshot synchronously and reply `OK`. |
| `BGSAVE` | Start a snapshot in a background thread and reply `Background saving started`. One save runs at a time. |
| `LASTSAVE` | Unix time of the last successful snapshot (`0` before the first one). |
| `REPLICAOF host port` | Follow `host:port`: perform a full synchronisation, then apply the command stream. |
| `REPLICAOF NO ONE` | Stop following a master and become a master. This is the manual promotion path. |
| `PSYNC <replid> <offset>` | Replication handshake used by the built-in replica. Replies `+FULLRESYNC` plus a chunked snapshot, or `+CONTINUE` plus the retained backlog. |
| `REPLCONF <option> <value> ...` | Accepted for client compatibility; the offset acknowledgement it triggers is not required by this implementation. |

A snapshot is written shard by shard under a read lock, then atomically renamed into place;
there is no `fork`. The append-only journal stores absolute effects (`SET` with an absolute
expiry, `DEL`, `PEXPIREAT`, `PERSIST`, `RENAME`, `FLUSHALL`) framed with a length and CRC32C.
Replay stops at the first incomplete or corrupt frame and truncates the file at the last
complete one, so a `kill -9` at any point is recoverable.

`PSYNC` is a subset of the Redis handshake: the built-in replica uses it for full and
partial resynchronisation, but the snapshot framing is chilux-specific and the
`REPLCONF ACK` offsets are not used. Replicas accept client writes in this version; treat a
replica as read-only operationally until it is promoted.

## Server

| Command | Description |
|---|---|
| `INFO [section ...]` | Return server information. Supported sections: `Server`, `Clients`, `Memory`, `Persistence`, `Stats`, `Replication`, `CPU`, `Cluster`, `Keyspace`; `all`, `default` and `everything` select all sections. |
| `CONFIG GET pattern` / `CONFIG SET parameter value` | Inspect parameters; `maxmemory`, `maxmemory-policy`, `slowlog-log-slower-than` and `slowlog-max-len` take effect at runtime. Persistence parameters (`appendonly`, `appendfsync`, `appendfilename`, `dir`, `dbfilename`) and `save` are reported but fixed at startup. |
| `SLOWLOG GET [count]` / `LEN` / `RESET` | Inspect and reset the slow log. |
| `TIME` | Return Unix seconds and microseconds. |
| `DEBUG SLEEP seconds`, `DEBUG JMAP`, `DEBUG SET-ACTIVE-EXPIRE 0\|1`, `DEBUG OBJECT key` | Diagnostic helpers used by Redis compatibility test suites. `DEBUG SLEEP` with a positive duration requires `--enable-debug-command`. |

## Not implemented

The following Redis command families are intentionally out of scope:

- Transactions: `MULTI`, `EXEC`, `WATCH`, `DISCARD`
- Scripting: `EVAL`, `EVALSHA`, `FCALL`
- Pub/Sub: `SUBSCRIBE`, `PSUBSCRIBE`, `PUBLISH`
- Streams, Lists, Sets, Sorted Sets, Hashes
- Cluster commands and ACL management

## Error strings

| Situation | Reply |
|---|---|
| Unknown command | `ERR unknown command '<name>', with args beginning with: ` |
| Wrong arity | `ERR wrong number of arguments for '<command>' command` |
| Wrong value type | `WRONGTYPE Operation against a key holding the wrong kind of value` |
| Non-integer counter | `ERR value is not an integer or out of range` |
| Syntax error | `ERR syntax error` |
| Memory limit with `noeviction` | `OOM command not allowed when used memory > 'maxmemory'.` |
| Missing authentication | `NOAUTH Authentication required.` |
| Wrong password | `WRONGPASS invalid username-password pair or user is disabled.` |
| Persistence was not configured | `ERR persistence is not configured` |
| Replication was not configured | `ERR replication is not configured` |
| `REPLICAOF` with an invalid port | `ERR Invalid master port` |
