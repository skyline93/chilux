//! The `COMMAND` command and the table of implemented commands.

use super::*;

/// Commands implemented by [`dispatch`]. Keep in sync with the match arms.
const COMMANDS: &[&str] = &[
    "get",
    "set",
    "del",
    "ttl",
    "ping",
    "echo",
    "quit",
    "type",
    "mget",
    "mset",
    "incr",
    "decr",
    "time",
    "auth",
    "pttl",
    "keys",
    "scan",
    "info",
    "setnx",
    "getex",
    "setex",
    "hello",
    "debug",
    "reset",
    "append",
    "strlen",
    "exists",
    "getset",
    "getdel",
    "incrby",
    "decrby",
    "unlink",
    "psetex",
    "select",
    "client",
    "config",
    "dbsize",
    "expire",
    "rename",
    "command",
    "flushdb",
    "persist",
    "pexpire",
    "slowlog",
    "flushall",
    "expireat",
    "renamenx",
    "pexpireat",
    "randomkey",
    "psync",
    "replconf",
    "replicaof",
    "save",
    "bgsave",
    "lastsave",
    "slaveof",
];

pub(super) fn cmd_command(cmd: &Command<'_>, w: &mut Writer<'_>) {
    match cmd.get(1) {
        None => w.array(0),
        Some(sub) if eq(sub, b"count") => w.integer(COMMANDS.len() as i64),
        Some(sub) if eq(sub, b"info") => cmd_command_info(cmd, w),
        Some(sub) if eq(sub, b"docs") => w.map(0),
        Some(_) => w.array(0),
    }
}

/// `(arity, first key, last key, step)` for the implemented commands.
///
/// Arity is `-N` for commands with at least N arguments. Keyless commands use
/// `(0, 0, 0)` so clients never mistake an option for a key.
fn command_spec(name: &str) -> Option<(i64, i64, i64, i64)> {
    let spec = match name {
        // Keyless.
        "ping" => (-1, 0, 0, 0),
        "echo" => (2, 0, 0, 0),
        "quit" => (1, 0, 0, 0),
        "time" => (1, 0, 0, 0),
        "auth" => (-2, 0, 0, 0),
        "hello" => (-1, 0, 0, 0),
        "select" => (2, 0, 0, 0),
        "flushdb" | "flushall" => (-1, 0, 0, 0),
        "command" | "config" | "client" | "slowlog" | "info" | "debug" => (-1, 0, 0, 0),
        "dbsize" | "save" | "bgsave" | "bgrewriteaof" | "lastsave" | "randomkey" | "reset" => {
            (1, 0, 0, 0)
        }
        "keys" | "scan" => (-1, 0, 0, 0),
        "psync" | "replicaof" | "slaveof" => (3, 0, 0, 0),
        "replconf" => (-1, 0, 0, 0),
        // One key.
        "get" | "getdel" | "strlen" | "incr" | "decr" | "ttl" | "pttl" | "persist" | "type" => {
            (2, 1, 1, 1)
        }
        "setnx" | "getset" | "append" | "incrby" | "decrby" | "rename" | "renamenx" => (3, 1, 1, 1),
        "setex" | "psetex" => (4, 1, 1, 1),
        "set" | "getex" | "expire" | "pexpire" | "expireat" | "pexpireat" => (-3, 1, 1, 1),
        // Multiple keys.
        "del" | "unlink" | "exists" | "mget" => (-2, 1, -1, 1),
        "mset" => (-3, 1, -1, 2),
        _ => return None,
    };
    Some(spec)
}

/// Minimal `COMMAND INFO`: name, arity and key positions for implemented
/// commands, `null` for unknown names. Clients use this for capability and key
/// discovery; full per-command metadata is not maintained.
fn cmd_command_info(cmd: &Command<'_>, w: &mut Writer<'_>) {
    let names: Vec<&[u8]> = (2..cmd.len())
        .map(|i| cmd.get(i).expect("index in range"))
        .collect();
    w.array(names.len());
    for name in names {
        let known = COMMANDS
            .iter()
            .find(|candidate| eq(name, candidate.as_bytes()));
        match known {
            Some(canonical) => {
                let Some((arity, first, last, step)) = command_spec(canonical) else {
                    w.null();
                    continue;
                };
                w.array(6);
                w.bulk(canonical.as_bytes());
                w.integer(arity);
                w.array(0); // flags
                w.integer(first);
                w.integer(last);
                w.integer(step);
            }
            None => w.null(),
        }
    }
}
