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
| `CLIENT SETNAME/GETNAME/ID/INFO/SETINFO` | Connection metadata and introspection. `SETINFO` accepts and ignores its arguments. A client that arrives over a Unix domain socket is reported with the path of the socket as its address. |
| `CLIENT LIST [TYPE normal] [ID id ...]` | One line per open connection in the Redis field format: `id= addr= laddr= fd= name= age= idle= flags= db= sub= psub= ssub= multi= qbuf= qbuf-free= argv-mem= multi-mem= rbs= rbp= obl= oll= omem= tot-mem= events= cmd= user= redir= resp= lib-name= lib-ver=`. The identifiers are unique across the server and only grow. `TYPE` only accepts `normal`; any other kind returns an empty reply, because only ordinary connections exist. |
| `CLIENT KILL <addr:port>` / `CLIENT KILL [ID id] [ADDR addr] [LADDR addr] [TYPE type] [MAXAGE seconds] [SKIPME yes\|no]` | Close the connections that match every filter (`MAXAGE` matches connections at least that old). The reply of the newer form is the number of connections killed; the connection that runs the command is skipped unless `SKIPME no` is given. The reply is written before the connection closes. |
| `COMMAND COUNT` | Number of commands implemented by this server. `COMMAND INFO` returns the name, arity, first key, last key and key step of each requested command (`null` for an unknown one); `COMMAND DOCS` returns an empty map used by client libraries for capability probing. |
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
| `MSET key value [key value ...]` | Set multiple keys. The whole batch is all-or-nothing: the memory for every pair is reserved before the first insert, so an over-budget batch applies nothing and returns the `OOM` error. The involved segments are locked in index order for the duration of the batch. |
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
| `BGREWRITEAOF` | Rewrite the append-only journal from the live data set in a background thread and reply `Background append only file rewriting started`. The journal is paused (queued writes are flushed and fsynced) while the image is written, so no effect is lost across the switch; the new file replaces the old one with an atomic rename. A server without a journal replies `ERR the append-only journal is not enabled`. |
| `BGSAVE` | Start a snapshot in a background thread and reply `Background saving started`. One save runs at a time. |
| `LASTSAVE` | Unix time of the last successful snapshot (`0` before the first one). |
| `REPLICAOF host port` (alias `SLAVEOF`) | Follow `host:port`: perform a full synchronisation, then apply the command stream. |
| `REPLICAOF NO ONE` (alias `SLAVEOF NO ONE`) | Stop following a master and become a master. This is the manual promotion path: the replication thread is stopped and joined before the reply, so no command from the old stream is applied afterwards, and the server gets a fresh replication id. |
| `PSYNC <replid> <offset>` | Replication handshake used by the built-in replica. Replies `+FULLRESYNC` plus a chunked snapshot, or `+CONTINUE` plus the retained backlog. |
| `REPLCONF <option> <value> ...` | Accepted for client compatibility; the offset acknowledgement it triggers is not required by this implementation. The replica sends `REPLCONF listening-port <port>` before the handshake. |
| `WAIT numreplicas timeout` | Wait until `numreplicas` replicas have acknowledged the writes this connection made, and answer with the number of replicas that acknowledged. `timeout` is in milliseconds; `0` waits forever. A timeout is not an error: the reply carries the number of replicas that acknowledged in time. The client stops reading while it waits, and the other clients of its worker are not held up. On a replica the number of downstream replicas is answered right away (`0`, because cascading is out of scope), where Redis refuses the command. |

A snapshot is written shard by shard under a read lock, then atomically renamed into place;
there is no `fork`. Without a journal the whole data set is copied under all segment read
locks at once, so the file is a real point in time; with `--appendonly yes` the copy is
shard-fuzzy instead and only each shard is locked, which is cheaper because the journal
covers the gap.

`WAIT` waits for the writes of the connection that runs it. Every write is tagged with
the connection that caused it, and the offset it reaches in the replication stream is
reported back when the ordering pump publishes it. The command answers as soon as enough
replicas have acknowledged that offset, and asks the replicas for an acknowledgement
while it waits, so the answer does not have to wait for the next tick. Because the reply
is deferred, the client stops reading until it arrives; the commands that were pipelined
behind it run afterwards, in order.

The append-only journal stores absolute effects (`SET` with an absolute expiry, `DEL`,
`PEXPIREAT`, `PERSIST` as an expiry of zero, `RENAME` and a flush marker written by both
`FLUSHDB` and `FLUSHALL`) framed with a length and CRC32C. Replay stops at the first
incomplete or corrupt frame and truncates the file at the last complete one, so a
`kill -9` at any point is recoverable. When the journal cannot be written or fsynced,
the write returns `MISCONF Errors writing to the append only file: <reason>` instead of
`OK`, and later writes stay rejected until the journal recovers.

`PSYNC` is a subset of the Redis handshake: the built-in replica uses it for full and
partial resynchronisation, but the snapshot framing is chilux-specific and the
`REPLCONF ACK` offsets are not used.

During a full synchronisation the replica keeps serving reads from its old data set: the
incoming sections are staged and only replace the live data set once every section has
arrived and every checksum has been verified. A broken transfer therefore leaves the old
data set intact.

A replica rejects writes while it follows a master, unless `--replica-read-only no` is
given: every mutating command returns `READONLY You can't write against a read only
replica.` The gate is lifted as soon as the replica is promoted.

The backlog retains the byte offsets `[start, end)`. A partial resynchronisation at
offset `x` is possible exactly when the replication id matches and `start <= x <= end`:
`x == end` resumes with `+CONTINUE` and joins the live stream, while `x < start` or
`x > end` falls back to a full synchronisation. The `+CONTINUE` header and the backlog
range are queued before the replica joins the live stream, so no published byte can
precede the header.

## Server

| Command | Description |
|---|---|
| `INFO [section ...]` | Return server information. Supported sections: `Server`, `Clients`, `Memory`, `Persistence`, `Stats`, `Replication`, `CPU`, `Cluster`, `Keyspace`; `all`, `default` and `everything` select all sections. |
| `CONFIG REWRITE` | Write the effective configuration back to the file the server was started with. Without `--config` it answers `ERR The server is running without a config file`. |
| `CONFIG GET pattern` / `CONFIG SET parameter value` | Inspect parameters. `maxmemory`, `maxmemory-policy`, `maxclients`, `timeout`, `requirepass`, `slowlog-log-slower-than`, `slowlog-max-len`, `replica-read-only`, `min-replicas-to-write`, `min-replicas-max-lag`, `auto-aof-rewrite-percentage` and `auto-aof-rewrite-min-size` take effect at runtime; the whole command is validated before any value is applied, so a rejected pair changes nothing. The persistence parameters (`appendonly`, `appendfsync`, `appendfilename`, `dir`, `dbfilename`) and `save` are fixed at startup and answer `ERR this parameter is fixed at startup`. Other known parameters answer `ERR CONFIG SET '<name>' requires a restart or is not supported by chilux`, and an unknown name answers `ERR Unknown option or number of arguments for CONFIG SET - '<name>'`. |
| `SLOWLOG GET [count]` / `LEN` / `RESET` / `HELP` | Inspect and reset the slow log. `GET` returns the ten newest entries unless a count is given. |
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
| Write on a read-only replica | `READONLY You can't write against a read only replica.` |
| The append-only file could not be written | `MISCONF Errors writing to the append only file: <reason>` |
