use chilux_proto::{Writer, parse_command};

use super::*;

fn new_ctx() -> ConnCtx {
    ConnCtx::new(1, "127.0.0.1:50000".to_owned(), "127.0.0.1:6379".to_owned())
}

/// Run every command in the input and return the concatenated replies.
fn run(db: &mut Db, ctx: &mut ConnCtx, input: &[u8]) -> Vec<u8> {
    let mut out = Vec::new();
    let mut off = 0;
    while let Ok(Some((cmd, used))) = parse_command(input, off) {
        let mut w = Writer::new(&mut out, ctx.version);
        dispatch(db, &cmd, &mut w, ctx);
        off += used;
        if ctx.closing {
            break;
        }
    }
    assert_eq!(off, input.len(), "input was not fully parsed");
    out
}

/// Encode a space-separated command like `"SET k v"` as a RESP array and run it.
fn cmd(db: &mut Db, ctx: &mut ConnCtx, line: &str) -> Vec<u8> {
    let parts: Vec<&str> = line.split(' ').collect();
    let mut input = format!("*{}\r\n", parts.len()).into_bytes();
    for p in parts {
        input.extend_from_slice(format!("${}\r\n{}\r\n", p.len(), p).as_bytes());
    }
    run(db, ctx, &input)
}

fn s(v: &[u8]) -> String {
    String::from_utf8(v.to_vec()).expect("utf8")
}

#[test]
fn ping_and_echo() {
    let (mut db, mut ctx) = (Db::new(0), new_ctx());
    assert_eq!(s(&cmd(&mut db, &mut ctx, "PING")), "+PONG\r\n");
    assert_eq!(s(&cmd(&mut db, &mut ctx, "PING hey")), "$3\r\nhey\r\n");
    assert_eq!(s(&cmd(&mut db, &mut ctx, "ECHO hey")), "$3\r\nhey\r\n");
    assert_eq!(
        s(&cmd(&mut db, &mut ctx, "PING a b")),
        "-ERR wrong number of arguments for 'ping' command\r\n"
    );
}

#[test]
fn set_get_roundtrip() {
    let (mut db, mut ctx) = (Db::new(0), new_ctx());
    assert_eq!(s(&cmd(&mut db, &mut ctx, "SET k v")), "+OK\r\n");
    assert_eq!(s(&cmd(&mut db, &mut ctx, "GET k")), "$1\r\nv\r\n");
    assert_eq!(s(&cmd(&mut db, &mut ctx, "GET missing")), "$-1\r\n");
    // Overwrite
    assert_eq!(s(&cmd(&mut db, &mut ctx, "SET k v2")), "+OK\r\n");
    assert_eq!(s(&cmd(&mut db, &mut ctx, "GET k")), "$2\r\nv2\r\n");
}

#[test]
fn set_nx_xx_and_get() {
    let (mut db, mut ctx) = (Db::new(0), new_ctx());
    assert_eq!(s(&cmd(&mut db, &mut ctx, "SET k v NX")), "+OK\r\n");
    // NX fails without GET: returns null
    assert_eq!(s(&cmd(&mut db, &mut ctx, "SET k v2 NX")), "$-1\r\n");
    // XX + GET: returns the old value
    assert_eq!(s(&cmd(&mut db, &mut ctx, "SET k v3 XX GET")), "$1\r\nv\r\n");
    // XX fails
    assert_eq!(s(&cmd(&mut db, &mut ctx, "SET nope v XX")), "$-1\r\n");
    // NX + GET: GET returns null when the write succeeds
    assert_eq!(s(&cmd(&mut db, &mut ctx, "SET fresh v NX GET")), "$-1\r\n");
    assert_eq!(s(&cmd(&mut db, &mut ctx, "GET fresh")), "$1\r\nv\r\n");
    // NX and XX together are a syntax error
    assert_eq!(
        s(&cmd(&mut db, &mut ctx, "SET k v NX XX")),
        "-ERR syntax error\r\n"
    );
}

#[test]
fn set_expire_options() {
    let (mut db, mut ctx) = (Db::new(0), new_ctx());
    assert_eq!(s(&cmd(&mut db, &mut ctx, "SET k v PX 100")), "+OK\r\n");
    assert_eq!(s(&cmd(&mut db, &mut ctx, "GET k")), "$1\r\nv\r\n");
    db.advance_ms(100);
    assert_eq!(s(&cmd(&mut db, &mut ctx, "GET k")), "$-1\r\n");
    assert_eq!(s(&cmd(&mut db, &mut ctx, "EXISTS k")), ":0\r\n");

    // The expiry timestamp is in the past: the write succeeds but the key is immediately invisible
    assert_eq!(s(&cmd(&mut db, &mut ctx, "SET past v EXAT 1")), "+OK\r\n");
    assert_eq!(s(&cmd(&mut db, &mut ctx, "GET past")), "$-1\r\n");

    // KEEPTTL keeps the existing TTL
    assert_eq!(s(&cmd(&mut db, &mut ctx, "SET t v PX 100")), "+OK\r\n");
    assert_eq!(s(&cmd(&mut db, &mut ctx, "SET t v2 KEEPTTL")), "+OK\r\n");
    db.advance_ms(100);
    assert_eq!(s(&cmd(&mut db, &mut ctx, "GET t")), "$-1\r\n");

    // Overwriting without KEEPTTL clears the TTL
    assert_eq!(s(&cmd(&mut db, &mut ctx, "SET t v PX 100")), "+OK\r\n");
    assert_eq!(s(&cmd(&mut db, &mut ctx, "SET t v2")), "+OK\r\n");
    db.advance_ms(1000);
    assert_eq!(s(&cmd(&mut db, &mut ctx, "GET t")), "$2\r\nv2\r\n");
}

#[test]
fn set_expire_errors() {
    let (mut db, mut ctx) = (Db::new(0), new_ctx());
    assert_eq!(
        s(&cmd(&mut db, &mut ctx, "SET k v EX 0")),
        "-ERR invalid expire time in 'set' command\r\n"
    );
    assert_eq!(
        s(&cmd(&mut db, &mut ctx, "SET k v EX abc")),
        "-ERR value is not an integer or out of range\r\n"
    );
    assert_eq!(
        s(&cmd(&mut db, &mut ctx, "SET k v EX 1 PX 1")),
        "-ERR syntax error\r\n"
    );
    assert_eq!(
        s(&cmd(&mut db, &mut ctx, "SET k v KEEPTTL EX 1")),
        "-ERR syntax error\r\n"
    );
    assert_eq!(
        s(&cmd(&mut db, &mut ctx, "SET k v BOGUS")),
        "-ERR syntax error\r\n"
    );
}

#[test]
fn incr_decr_family() {
    let (mut db, mut ctx) = (Db::new(0), new_ctx());
    assert_eq!(s(&cmd(&mut db, &mut ctx, "INCR c")), ":1\r\n");
    assert_eq!(s(&cmd(&mut db, &mut ctx, "INCRBY c 41")), ":42\r\n");
    assert_eq!(s(&cmd(&mut db, &mut ctx, "DECR c")), ":41\r\n");
    assert_eq!(s(&cmd(&mut db, &mut ctx, "DECRBY c 40")), ":1\r\n");
    assert_eq!(s(&cmd(&mut db, &mut ctx, "GET c")), "$1\r\n1\r\n");

    assert_eq!(
        s(&cmd(&mut db, &mut ctx, "INCRBY c abc")),
        "-ERR value is not an integer or out of range\r\n"
    );
    assert_eq!(s(&cmd(&mut db, &mut ctx, "SET txt x")), "+OK\r\n");
    assert_eq!(
        s(&cmd(&mut db, &mut ctx, "INCR txt")),
        "-ERR value is not an integer or out of range\r\n"
    );
    assert_eq!(
        s(&cmd(&mut db, &mut ctx, "SET big 9223372036854775807")),
        "+OK\r\n"
    );
    assert_eq!(
        s(&cmd(&mut db, &mut ctx, "INCR big")),
        "-ERR increment or decrement would overflow\r\n"
    );
    // DECRBY i64::MIN cannot be negated
    assert_eq!(
        s(&cmd(&mut db, &mut ctx, "DECRBY c -9223372036854775808")),
        "-ERR increment or decrement would overflow\r\n"
    );
}

#[test]
fn incr_preserves_ttl() {
    let (mut db, mut ctx) = (Db::new(0), new_ctx());
    assert_eq!(s(&cmd(&mut db, &mut ctx, "SET c 1 PX 100")), "+OK\r\n");
    assert_eq!(s(&cmd(&mut db, &mut ctx, "INCR c")), ":2\r\n");
    db.advance_ms(100);
    assert_eq!(s(&cmd(&mut db, &mut ctx, "GET c")), "$-1\r\n");
}

#[test]
fn getex_adjusts_ttl() {
    let (mut db, mut ctx) = (Db::new(0), new_ctx());
    assert_eq!(s(&cmd(&mut db, &mut ctx, "SET k v")), "+OK\r\n");
    assert_eq!(s(&cmd(&mut db, &mut ctx, "GETEX k PX 100")), "$1\r\nv\r\n");
    db.advance_ms(100);
    assert_eq!(s(&cmd(&mut db, &mut ctx, "GET k")), "$-1\r\n");

    assert_eq!(s(&cmd(&mut db, &mut ctx, "SET k v PX 100")), "+OK\r\n");
    assert_eq!(s(&cmd(&mut db, &mut ctx, "GETEX k PERSIST")), "$1\r\nv\r\n");
    db.advance_ms(1000);
    assert_eq!(s(&cmd(&mut db, &mut ctx, "GET k")), "$1\r\nv\r\n");

    assert_eq!(s(&cmd(&mut db, &mut ctx, "GETEX missing")), "$-1\r\n");
    assert_eq!(
        s(&cmd(&mut db, &mut ctx, "GETEX k EX 0")),
        "-ERR invalid expire time in 'getex' command\r\n"
    );
    assert_eq!(
        s(&cmd(&mut db, &mut ctx, "GETEX k PERSIST EX 1")),
        "-ERR syntax error\r\n"
    );
    assert_eq!(
        s(&cmd(&mut db, &mut ctx, "GETEX k BOGUS")),
        "-ERR syntax error\r\n"
    );
}

#[test]
fn append_and_strlen() {
    let (mut db, mut ctx) = (Db::new(0), new_ctx());
    assert_eq!(s(&cmd(&mut db, &mut ctx, "APPEND k ab")), ":2\r\n");
    assert_eq!(s(&cmd(&mut db, &mut ctx, "APPEND k cd")), ":4\r\n");
    assert_eq!(s(&cmd(&mut db, &mut ctx, "GET k")), "$4\r\nabcd\r\n");
    assert_eq!(s(&cmd(&mut db, &mut ctx, "STRLEN k")), ":4\r\n");
    assert_eq!(s(&cmd(&mut db, &mut ctx, "STRLEN none")), ":0\r\n");
}

#[test]
fn getset_getdel_setnx() {
    let (mut db, mut ctx) = (Db::new(0), new_ctx());
    assert_eq!(s(&cmd(&mut db, &mut ctx, "GETSET k v")), "$-1\r\n");
    assert_eq!(s(&cmd(&mut db, &mut ctx, "GETSET k v2")), "$1\r\nv\r\n");
    assert_eq!(s(&cmd(&mut db, &mut ctx, "GETDEL k")), "$2\r\nv2\r\n");
    assert_eq!(s(&cmd(&mut db, &mut ctx, "GETDEL k")), "$-1\r\n");

    assert_eq!(s(&cmd(&mut db, &mut ctx, "SETNX n 1")), ":1\r\n");
    assert_eq!(s(&cmd(&mut db, &mut ctx, "SETNX n 2")), ":0\r\n");
    assert_eq!(s(&cmd(&mut db, &mut ctx, "GET n")), "$1\r\n1\r\n");
}

#[test]
fn setex_psetex() {
    let (mut db, mut ctx) = (Db::new(0), new_ctx());
    assert_eq!(s(&cmd(&mut db, &mut ctx, "SETEX k 1 v")), "+OK\r\n");
    assert_eq!(s(&cmd(&mut db, &mut ctx, "PSETEX p 100 v")), "+OK\r\n");
    db.advance_ms(100);
    assert_eq!(s(&cmd(&mut db, &mut ctx, "GET p")), "$-1\r\n");
    assert_eq!(s(&cmd(&mut db, &mut ctx, "GET k")), "$1\r\nv\r\n");
    assert_eq!(
        s(&cmd(&mut db, &mut ctx, "SETEX k 0 v")),
        "-ERR invalid expire time in 'setex' command\r\n"
    );
    assert_eq!(
        s(&cmd(&mut db, &mut ctx, "PSETEX k 0 v")),
        "-ERR invalid expire time in 'psetex' command\r\n"
    );
}

#[test]
fn mset_mget_del_exists_type() {
    let (mut db, mut ctx) = (Db::new(0), new_ctx());
    assert_eq!(s(&cmd(&mut db, &mut ctx, "MSET a 1 b 2")), "+OK\r\n");
    assert_eq!(
        s(&cmd(&mut db, &mut ctx, "MGET a b c")),
        "*3\r\n$1\r\n1\r\n$1\r\n2\r\n$-1\r\n"
    );
    assert_eq!(
        s(&cmd(&mut db, &mut ctx, "MSET a")),
        "-ERR wrong number of arguments for 'mset' command\r\n"
    );
    assert_eq!(s(&cmd(&mut db, &mut ctx, "EXISTS a c")), ":1\r\n");
    assert_eq!(s(&cmd(&mut db, &mut ctx, "TYPE a")), "+string\r\n");
    assert_eq!(s(&cmd(&mut db, &mut ctx, "TYPE c")), "+none\r\n");
    assert_eq!(s(&cmd(&mut db, &mut ctx, "DEL a b c")), ":2\r\n");
    assert_eq!(s(&cmd(&mut db, &mut ctx, "UNLINK a")), ":0\r\n");
    assert_eq!(
        s(&cmd(&mut db, &mut ctx, "UNLINK")),
        "-ERR wrong number of arguments for 'unlink' command\r\n"
    );
}

#[test]
fn hello_switches_protocol_version() {
    let (mut db, mut ctx) = (Db::new(0), new_ctx());
    let reply = cmd(&mut db, &mut ctx, "HELLO 3");
    let text = s(&reply);
    assert!(text.starts_with("%7\r\n"), "RESP3 map header: {text:?}");
    assert!(text.contains("proto"));
    assert_eq!(
        s(&cmd(&mut db, &mut ctx, "GET missing")),
        "_\r\n",
        "RESP3 null"
    );
    assert_eq!(s(&cmd(&mut db, &mut ctx, "MGET missing")), "*1\r\n_\r\n");

    let reply = cmd(&mut db, &mut ctx, "HELLO 2");
    let text = s(&reply);
    assert!(text.starts_with("*14\r\n"), "RESP2 flat array: {text:?}");
    assert_eq!(s(&cmd(&mut db, &mut ctx, "GET missing")), "$-1\r\n");

    assert_eq!(
        s(&cmd(&mut db, &mut ctx, "HELLO 9")),
        "-NOPROTO unsupported protocol version\r\n"
    );
    // The version is unchanged by a failed HELLO
    assert_eq!(s(&cmd(&mut db, &mut ctx, "GET missing")), "$-1\r\n");
}

#[test]
fn hello_auth_without_password_errors() {
    let (mut db, mut ctx) = (Db::new(0), new_ctx());
    assert_eq!(
        s(&cmd(&mut db, &mut ctx, "HELLO 3 AUTH default x")),
        "-ERR Client sent AUTH, but no password is set. \
         Did you mean AUTH <username> <password>?\r\n"
    );
    assert_eq!(
        s(&cmd(&mut db, &mut ctx, "AUTH secret")),
        "-ERR Client sent AUTH, but no password is set. \
         Did you mean AUTH <username> <password>?\r\n"
    );
}

#[test]
fn client_and_config() {
    let (mut db, mut ctx) = (Db::new(0), new_ctx());
    assert_eq!(s(&cmd(&mut db, &mut ctx, "CLIENT ID")), ":1\r\n");
    assert_eq!(s(&cmd(&mut db, &mut ctx, "CLIENT SETNAME app")), "+OK\r\n");
    assert_eq!(
        s(&cmd(&mut db, &mut ctx, "CLIENT GETNAME")),
        "$3\r\napp\r\n"
    );
    assert!(s(&cmd(&mut db, &mut ctx, "CLIENT INFO")).starts_with("$"));

    assert_eq!(
        s(&cmd(&mut db, &mut ctx, "CONFIG GET maxmemory")),
        "*2\r\n$9\r\nmaxmemory\r\n$1\r\n0\r\n"
    );
    assert_eq!(s(&cmd(&mut db, &mut ctx, "CONFIG GET nosuch")), "*0\r\n");
    assert_eq!(
        s(&cmd(&mut db, &mut ctx, "CONFIG SET maxmemory 0")),
        "+OK\r\n"
    );
    assert_eq!(s(&cmd(&mut db, &mut ctx, "COMMAND COUNT")), ":48\r\n");
}

#[test]
fn select_dbsize_flush_time() {
    let (mut db, mut ctx) = (Db::new(0), new_ctx());
    assert_eq!(s(&cmd(&mut db, &mut ctx, "SELECT 0")), "+OK\r\n");
    assert_eq!(
        s(&cmd(&mut db, &mut ctx, "SELECT 1")),
        "-ERR DB index is out of range\r\n"
    );
    assert_eq!(
        s(&cmd(&mut db, &mut ctx, "SELECT abc")),
        "-ERR value is not an integer or out of range\r\n"
    );

    assert_eq!(s(&cmd(&mut db, &mut ctx, "SET a 1")), "+OK\r\n");
    assert_eq!(s(&cmd(&mut db, &mut ctx, "SET b 2")), "+OK\r\n");
    assert_eq!(s(&cmd(&mut db, &mut ctx, "DBSIZE")), ":2\r\n");
    assert_eq!(s(&cmd(&mut db, &mut ctx, "FLUSHDB")), "+OK\r\n");
    assert_eq!(s(&cmd(&mut db, &mut ctx, "DBSIZE")), ":0\r\n");

    let reply = cmd(&mut db, &mut ctx, "TIME");
    assert!(s(&reply).starts_with("*2\r\n$"));

    assert_eq!(
        s(&cmd(&mut db, &mut ctx, "FLUSHALL ASYNC SYNC")),
        "-ERR wrong number of arguments for 'flushall' command\r\n"
    );
}

#[test]
fn quit_sets_closing() {
    let (mut db, mut ctx) = (Db::new(0), new_ctx());
    let reply = run(&mut db, &mut ctx, b"*1\r\n$4\r\nQUIT\r\n");
    assert_eq!(s(&reply), "+OK\r\n");
    assert!(ctx.closing);
}

#[test]
fn unknown_and_arity_errors() {
    let (mut db, mut ctx) = (Db::new(0), new_ctx());
    assert_eq!(
        s(&cmd(&mut db, &mut ctx, "GET")),
        "-ERR wrong number of arguments for 'get' command\r\n"
    );
    let reply = s(&cmd(&mut db, &mut ctx, "NOTACMD a b"));
    assert!(reply.starts_with("-ERR unknown command 'NOTACMD'"));
    assert!(reply.contains("with args beginning with: 'a' 'b' \r\n"));
}

#[test]
fn parse_int_matches_redis_string2ll() {
    assert_eq!(parse_int(b"0"), Some(0));
    assert_eq!(parse_int(b"-1"), Some(-1));
    assert_eq!(parse_int(b"9223372036854775807"), Some(i64::MAX));
    assert_eq!(parse_int(b"-9223372036854775808"), Some(i64::MIN));
    assert_eq!(parse_int(b"9223372036854775808"), None);
    // Redis rejects these forms
    assert_eq!(parse_int(b""), None);
    assert_eq!(parse_int(b"+1"), None);
    assert_eq!(parse_int(b"01"), None);
    assert_eq!(parse_int(b"-0"), None);
    assert_eq!(parse_int(b" 1"), None);
    assert_eq!(parse_int(b"1 "), None);
}

#[test]
fn fmt_i64_boundaries() {
    let mut buf = [0u8; 20];
    assert_eq!(fmt_i64(0, &mut buf), b"0");
    assert_eq!(fmt_i64(-1, &mut buf), b"-1");
    assert_eq!(fmt_i64(i64::MAX, &mut buf), b"9223372036854775807");
    assert_eq!(fmt_i64(i64::MIN, &mut buf), b"-9223372036854775808");
}

#[test]
fn oom_is_reported_when_budget_is_exhausted() {
    // The budget only accounts for entry bytes (table bucket overhead is covered
    // separately by maxmemory accounting), so trigger it with a value longer than
    // 64 bytes.
    let (mut db, mut ctx) = (Db::new(64), new_ctx());
    let value = "x".repeat(100);
    let input = format!(
        "*3\r\n$3\r\nSET\r\n$1\r\nk\r\n${}\r\n{}\r\n",
        value.len(),
        value
    );
    assert_eq!(
        s(&run(&mut db, &mut ctx, input.as_bytes())),
        "-OOM command not allowed when used memory > 'maxmemory'.\r\n"
    );
    // After the over-limit write fails, the key does not exist
    assert_eq!(s(&cmd(&mut db, &mut ctx, "GET k")), "$-1\r\n");
}

// ── Concurrency correctness of the shared data plane ──────────────────────────────────────

/// Multiple threads increment the same counter concurrently: the total must be
/// exact; a single lost update means the lock is not working.
#[test]
fn shared_db_incr_is_atomic_across_threads() {
    use std::sync::Arc;
    use std::thread;

    let db = Arc::new(Db::sharded(0, 8));
    let threads: Vec<_> = (0..8)
        .map(|_| {
            let db = Arc::clone(&db);
            thread::spawn(move || {
                for _ in 0..5_000 {
                    db.incr_by(b"ctr", 1).expect("incr");
                }
            })
        })
        .collect();
    for t in threads {
        t.join().unwrap();
    }
    let v = db.get(b"ctr").expect("counter exists");
    assert_eq!(v.value(), b"40000");
}

/// One writer repeatedly overwrites the same key; readers must see a complete
/// version, never half a value.
#[test]
fn shared_db_readers_never_see_partial_values() {
    use std::sync::Arc;
    use std::thread;

    let db = Arc::new(Db::sharded(0, 7));
    let writer = {
        let db = Arc::clone(&db);
        thread::spawn(move || {
            for i in 0..20_000u32 {
                let value: &[u8] = if i % 2 == 0 { &[b'a'; 64] } else { &[b'b'; 64] };
                db.set(b"k", value, 0).expect("set");
            }
        })
    };
    let readers: Vec<_> = (0..3)
        .map(|_| {
            let db = Arc::clone(&db);
            thread::spawn(move || {
                for _ in 0..20_000 {
                    let Some(v) = db.get(b"k") else { continue };
                    let bytes = v.value().to_vec();
                    assert_eq!(bytes.len(), 64, "read half a value");
                    let all_a = bytes.iter().all(|&c| c == b'a');
                    let all_b = bytes.iter().all(|&c| c == b'b');
                    assert!(all_a || all_b, "value was torn");
                }
            })
        })
        .collect();
    writer.join().unwrap();
    for r in readers {
        r.join().unwrap();
    }
}

/// With keys spread across all segments, `len`/`exists`/`flush` still see the
/// whole database.
#[test]
fn shared_db_spans_all_segments() {
    let db = Db::sharded(0, 16);
    for i in 0..2_000u32 {
        db.set(format!("k{i}").as_bytes(), b"v", 0).expect("set");
    }
    assert_eq!(db.len(), 2_000);
    for i in 0..2_000u32 {
        assert!(db.exists(format!("k{i}").as_bytes()), "k{i} is missing");
    }
    db.flush();
    assert_eq!(db.len(), 0);
}

/// In a sharded database, expired keys are deleted in place when read; if never
/// read, they do not linger.
#[test]
fn shared_db_expires_keys_lazily() {
    let db = Db::sharded(0, 4);
    db.set(b"k", b"v", 10).expect("set");
    assert!(db.exists(b"k"));
    db.advance_ms(20);
    assert!(!db.exists(b"k"));
    assert!(db.get(b"k").is_none());
    assert_eq!(db.len(), 0);
}

// ── Expiry, eviction, memory ─────────────────────────────────────────────────

#[test]
fn expire_family_and_ttl() {
    let (mut db, mut ctx) = (Db::new(0), new_ctx());
    assert_eq!(s(&cmd(&mut db, &mut ctx, "SET k v")), "+OK\r\n");
    assert_eq!(s(&cmd(&mut db, &mut ctx, "TTL k")), ":-1\r\n");
    assert_eq!(s(&cmd(&mut db, &mut ctx, "PTTL k")), ":-1\r\n");
    assert_eq!(s(&cmd(&mut db, &mut ctx, "TTL missing")), ":-2\r\n");

    assert_eq!(s(&cmd(&mut db, &mut ctx, "EXPIRE k 100")), ":1\r\n");
    assert_eq!(s(&cmd(&mut db, &mut ctx, "TTL k")), ":100\r\n");
    assert!(matches!(db.ttl_status(b"k"), TtlStatus::Millis(ms) if ms > 99_000));

    assert_eq!(s(&cmd(&mut db, &mut ctx, "PEXPIRE k 5000")), ":1\r\n");
    assert!(matches!(db.ttl_status(b"k"), TtlStatus::Millis(ms) if ms <= 5000));

    assert_eq!(s(&cmd(&mut db, &mut ctx, "PERSIST k")), ":1\r\n");
    assert_eq!(s(&cmd(&mut db, &mut ctx, "TTL k")), ":-1\r\n");
    assert_eq!(s(&cmd(&mut db, &mut ctx, "PERSIST k")), ":0\r\n");

    assert_eq!(s(&cmd(&mut db, &mut ctx, "EXPIRE missing 10")), ":0\r\n");

    // A negative TTL deletes immediately.
    assert_eq!(s(&cmd(&mut db, &mut ctx, "EXPIRE k -1")), ":1\r\n");
    assert_eq!(s(&cmd(&mut db, &mut ctx, "EXISTS k")), ":0\r\n");

    // The same applies to an absolute time in the past.
    assert_eq!(
        s(&cmd(&mut db, &mut ctx, "SET gone v PX 100000")),
        "+OK\r\n"
    );
    assert_eq!(s(&cmd(&mut db, &mut ctx, "EXPIREAT gone 1")), ":1\r\n");
    assert_eq!(s(&cmd(&mut db, &mut ctx, "GET gone")), "$-1\r\n");

    // A future absolute time is converted via the system clock.
    assert_eq!(s(&cmd(&mut db, &mut ctx, "SET at v")), "+OK\r\n");
    let when = crate::dispatch::wall_now_ms() + 60_000;
    assert_eq!(
        s(&cmd(&mut db, &mut ctx, &format!("PEXPIREAT at {when}"))),
        ":1\r\n"
    );
    assert!(matches!(db.ttl_status(b"at"), TtlStatus::Millis(ms) if ms > 50_000 && ms <= 60_000));
}

#[test]
fn past_absolute_expiry_deletes_immediately() {
    let (mut db, mut ctx) = (Db::new(0), new_ctx());

    // SET PXAT in the past: the key expires on write, and later reads must not see the old value.
    assert_eq!(s(&cmd(&mut db, &mut ctx, "SET k old PXAT 1")), "+OK\r\n");
    assert_eq!(s(&cmd(&mut db, &mut ctx, "EXISTS k")), ":0\r\n");
    assert_eq!(s(&cmd(&mut db, &mut ctx, "GETSET k new")), "$-1\r\n");
    assert_eq!(s(&cmd(&mut db, &mut ctx, "GET k")), "$3\r\nnew\r\n");

    // When SET ... GET overwrites an expired entry that has not been reclaimed, the old value counts as missing.
    assert_eq!(s(&cmd(&mut db, &mut ctx, "SET x old PXAT 1")), "+OK\r\n");
    assert_eq!(s(&cmd(&mut db, &mut ctx, "SET x new GET")), "$-1\r\n");
    assert_eq!(s(&cmd(&mut db, &mut ctx, "GET x")), "$3\r\nnew\r\n");

    // GETEX EXAT in the past: return the value and delete immediately.
    assert_eq!(s(&cmd(&mut db, &mut ctx, "SET y v")), "+OK\r\n");
    assert_eq!(s(&cmd(&mut db, &mut ctx, "GETEX y EXAT 1")), "$1\r\nv\r\n");
    assert_eq!(s(&cmd(&mut db, &mut ctx, "EXISTS y")), ":0\r\n");
}

#[test]
fn expire_condition_options() {
    let (mut db, mut ctx) = (Db::new(0), new_ctx());
    assert_eq!(s(&cmd(&mut db, &mut ctx, "SET k v")), "+OK\r\n");

    assert_eq!(s(&cmd(&mut db, &mut ctx, "EXPIRE k 100 NX")), ":1\r\n");
    assert_eq!(s(&cmd(&mut db, &mut ctx, "EXPIRE k 200 NX")), ":0\r\n");
    assert_eq!(s(&cmd(&mut db, &mut ctx, "EXPIRE k 200 XX")), ":1\r\n");
    assert_eq!(s(&cmd(&mut db, &mut ctx, "EXPIRE k 100 GT")), ":0\r\n");
    assert_eq!(s(&cmd(&mut db, &mut ctx, "EXPIRE k 300 GT")), ":1\r\n");
    assert_eq!(s(&cmd(&mut db, &mut ctx, "EXPIRE k 200 LT")), ":1\r\n");
    assert_eq!(s(&cmd(&mut db, &mut ctx, "EXPIRE k 400 LT")), ":0\r\n");

    assert_eq!(
        s(&cmd(&mut db, &mut ctx, "EXPIRE k 10 NX XX")),
        "-ERR NX and XX, GT or LT options at the same time are not compatible\r\n"
    );
    assert_eq!(
        s(&cmd(&mut db, &mut ctx, "EXPIRE k 10 GT LT")),
        "-ERR GT and LT options at the same time are not compatible\r\n"
    );
    assert_eq!(
        s(&cmd(&mut db, &mut ctx, "EXPIRE k 10 NX BOGUS")),
        "-ERR syntax error\r\n"
    );
    assert_eq!(
        s(&cmd(&mut db, &mut ctx, "EXPIREAT k 9223372036854775807")),
        "-ERR invalid expire time in 'expireat' command\r\n"
    );
}

#[test]
fn overwrite_and_delete_drop_timers() {
    let db = Db::new(0);
    assert_eq!(db.expires_count(), 0);
    db.set(b"k", b"v", 10_000).expect("set");
    assert_eq!(db.expires_count(), 1);
    db.set(b"k", b"v2", 0).expect("overwrite");
    assert_eq!(db.expires_count(), 0);
    db.set(b"k", b"v3", 10_000).expect("set again");
    assert_eq!(db.expires_count(), 1);
    assert!(db.persist(b"k"));
    assert_eq!(db.expires_count(), 0);

    db.set(b"k", b"v4", 10_000).expect("set once more");
    assert!(db.remove(b"k"));
    assert_eq!(db.expires_count(), 0);

    db.set(b"a", b"v", 10_000).expect("set a");
    db.set(b"b", b"v", 10_000).expect("set b");
    db.flush();
    assert_eq!(db.expires_count(), 0);
    assert_eq!(db.len(), 0);
}

#[test]
fn active_expiry_removes_due_keys() {
    let db = Db::sharded(0, 4);
    for i in 0..100u32 {
        db.set(format!("k{i}").as_bytes(), b"v", 100).expect("set");
    }
    assert_eq!(db.expires_count(), 100);

    db.advance_ms(50);
    assert_eq!(db.scan_expired_now(), 0);
    assert_eq!(db.expires_count(), 100);

    db.advance_ms(100);
    assert_eq!(db.scan_expired_now(), 100);
    assert_eq!(db.expires_count(), 0);
    assert_eq!(db.len(), 0);
    assert_eq!(db.stats().expired_keys, 100);
}

#[test]
fn disabled_active_expiry_keeps_lazy_semantics() {
    let db = Db::new(0);
    db.set(b"k", b"v", 10).expect("set");
    db.set_active_expire(false);
    db.advance_ms(100);
    assert_eq!(db.scan_expired_now(), 0);
    assert_eq!(db.len(), 1);
    assert!(db.get(b"k").is_none()); // lazy expiry still applies
    assert!(!db.active_expire_enabled());

    db.set(b"k2", b"v", 10).expect("set");
    db.set_active_expire(true);
    db.advance_ms(100);
    assert_eq!(db.scan_expired_now(), 1);
    assert!(!db.exists(b"k2"));
}

#[test]
fn eviction_keeps_library_under_budget() {
    let db = Db::new(2_000);
    db.set_policy(EvictionPolicy::AllKeysLru);
    let value = "x".repeat(100);
    for i in 0..200u32 {
        db.set(format!("k{i}").as_bytes(), value.as_bytes(), 0)
            .expect("eviction should make room");
    }
    assert!(db.len() < 200);
    assert!(db.memory_breakdown().entries >= 32 * db.len());
    let stats = db.stats();
    assert!(stats.evicted_keys > 0);
    assert_eq!(stats.expired_keys, 0);
}

#[test]
fn volatile_policy_only_evicts_ttl_keys() {
    let db = Db::new(600);
    db.set_policy(EvictionPolicy::VolatileLru);
    let value = "y".repeat(100);
    for i in 0..3u32 {
        db.set(format!("p{i}").as_bytes(), value.as_bytes(), 0)
            .expect("permanent key");
    }
    for i in 0..20u32 {
        db.set(format!("v{i}").as_bytes(), value.as_bytes(), 1_000_000)
            .expect("volatile key");
    }
    for i in 0..3u32 {
        assert!(
            db.exists(format!("p{i}").as_bytes()),
            "permanent key was evicted"
        );
    }
    assert!(db.stats().evicted_keys > 0);
    assert!(db.expires_count() < 20);
}

#[test]
fn memory_breakdown_counts_entries_slots_and_wheel() {
    let db = Db::new(0);
    let empty = db.memory_breakdown();
    assert_eq!(empty.entries, 0);
    assert_eq!(empty.slots, 0);
    assert!(empty.wheel > 0); // the wheel's bucket array is allocated at construction
    db.set(b"k", b"v", 10_000).expect("set");
    let b = db.memory_breakdown();
    assert_eq!(b.entries, 32 + 1 + 1);
    assert!(b.slots >= 1024 * 16);
    assert!(b.wheel >= empty.wheel);
}

#[test]
fn scan_keys_randomkey_and_rename() {
    let (mut db, mut ctx) = (Db::new(0), new_ctx());
    for i in 0..50u32 {
        assert_eq!(
            s(&cmd(&mut db, &mut ctx, &format!("SET user:{i} v"))),
            "+OK\r\n"
        );
    }
    assert_eq!(s(&cmd(&mut db, &mut ctx, "SET other v")), "+OK\r\n");

    let reply = s(&cmd(&mut db, &mut ctx, "KEYS user:*"));
    assert!(reply.starts_with("*50\r\n"), "KEYS returned {reply}");
    let reply = s(&cmd(&mut db, &mut ctx, "KEYS *"));
    assert!(reply.starts_with("*51\r\n"));

    let reply = s(&cmd(&mut db, &mut ctx, "SCAN 0 COUNT 5000"));
    assert!(
        reply.starts_with("*2\r\n$1\r\n0\r\n*51\r\n"),
        "SCAN returned {reply:?}"
    );
    let reply = s(&cmd(&mut db, &mut ctx, "SCAN 0 MATCH user:1? COUNT 5000"));
    assert!(reply.starts_with("*2\r\n$1\r\n0\r\n*10\r\n"));

    // Cursor iteration: a small COUNT returns batches, which still add up to all 50 keys.
    let mut cursor = 0;
    let mut seen = 0;
    let mut rounds = 0;
    loop {
        let (next, batch) = db.scan(cursor, 10);
        seen += batch.len();
        rounds += 1;
        if next == 0 {
            break;
        }
        cursor = next;
        assert!(rounds < 1_000, "cursor did not converge");
    }
    assert_eq!(seen, 51);
    assert!(rounds > 1);

    assert_eq!(
        s(&cmd(&mut db, &mut ctx, "SCAN abc")),
        "-ERR invalid cursor\r\n"
    );
    assert_eq!(
        s(&cmd(&mut db, &mut ctx, "SCAN 0 COUNT 0")),
        "-ERR syntax error\r\n"
    );

    let random = s(&cmd(&mut db, &mut ctx, "RANDOMKEY"));
    assert!(random.starts_with('$'));

    assert_eq!(s(&cmd(&mut db, &mut ctx, "SET a v")), "+OK\r\n");
    assert_eq!(s(&cmd(&mut db, &mut ctx, "SET b w")), "+OK\r\n");
    assert_eq!(s(&cmd(&mut db, &mut ctx, "RENAME a b")), "+OK\r\n");
    assert_eq!(s(&cmd(&mut db, &mut ctx, "GET b")), "$1\r\nv\r\n");
    assert_eq!(s(&cmd(&mut db, &mut ctx, "EXISTS a")), ":0\r\n");
    assert_eq!(
        s(&cmd(&mut db, &mut ctx, "RENAMENX a b")),
        "-ERR no such key\r\n"
    );
    assert_eq!(s(&cmd(&mut db, &mut ctx, "SET c v")), "+OK\r\n");
    assert_eq!(s(&cmd(&mut db, &mut ctx, "RENAMENX c b")), ":0\r\n");
    assert_eq!(s(&cmd(&mut db, &mut ctx, "RENAMENX c c2")), ":1\r\n");

    // Renaming to itself: Redis's RENAME returns OK, and RENAMENX treats the destination as existing and returns 0.
    assert_eq!(s(&cmd(&mut db, &mut ctx, "RENAME c2 c2")), "+OK\r\n");
    assert_eq!(s(&cmd(&mut db, &mut ctx, "RENAMENX c2 c2")), ":0\r\n");

    // RENAME preserves the TTL.
    assert_eq!(s(&cmd(&mut db, &mut ctx, "SET t v EX 100")), "+OK\r\n");
    assert_eq!(s(&cmd(&mut db, &mut ctx, "RENAME t moved")), "+OK\r\n");
    assert_eq!(s(&cmd(&mut db, &mut ctx, "TTL moved")), ":100\r\n");
}

#[test]
fn info_config_and_debug_hooks() {
    let (mut db, mut ctx) = (Db::new(0), new_ctx());
    let info = s(&cmd(&mut db, &mut ctx, "INFO"));
    assert!(info.contains("redis_version:"));
    assert!(info.contains("used_memory:"));
    assert!(info.contains("maxmemory_policy:noeviction"));
    let memory = s(&cmd(&mut db, &mut ctx, "INFO memory"));
    assert!(memory.starts_with("$"));
    assert!(memory.contains("# Memory"));
    assert!(!memory.contains("# Server"));

    assert_eq!(
        s(&cmd(&mut db, &mut ctx, "CONFIG GET maxmemory-policy")),
        "*2\r\n$16\r\nmaxmemory-policy\r\n$10\r\nnoeviction\r\n"
    );
    assert_eq!(
        s(&cmd(
            &mut db,
            &mut ctx,
            "CONFIG SET maxmemory-policy allkeys-lru"
        )),
        "+OK\r\n"
    );
    assert_eq!(db.policy(), EvictionPolicy::AllKeysLru);
    assert_eq!(
        s(&cmd(&mut db, &mut ctx, "CONFIG SET maxmemory 1mb")),
        "+OK\r\n"
    );
    assert_eq!(db.memory_limit(), 1_048_576);
    assert!(
        s(&cmd(&mut db, &mut ctx, "CONFIG SET maxmemory-policy nope"))
            .starts_with("-ERR Invalid argument 'nope'")
    );
    assert!(s(&cmd(&mut db, &mut ctx, "CONFIG SET nosuch 1")).starts_with("-ERR Unknown option"));

    let patterns = s(&cmd(&mut db, &mut ctx, "CONFIG GET maxmemory*"));
    assert!(patterns.starts_with("*6\r\n"), "{patterns}");

    assert_eq!(s(&cmd(&mut db, &mut ctx, "SET k v")), "+OK\r\n");
    let object = s(&cmd(&mut db, &mut ctx, "DEBUG OBJECT k"));
    assert!(object.starts_with('+'));
    assert!(object.contains("serializedlength:1"));
    assert_eq!(
        s(&cmd(&mut db, &mut ctx, "DEBUG OBJECT missing")),
        "-ERR no such key\r\n"
    );
    assert_eq!(s(&cmd(&mut db, &mut ctx, "DEBUG JMAP")), "+OK\r\n");
    assert_eq!(s(&cmd(&mut db, &mut ctx, "DEBUG SLEEP 0")), "+OK\r\n");
    assert_eq!(
        s(&cmd(&mut db, &mut ctx, "DEBUG SET-ACTIVE-EXPIRE 0")),
        "+OK\r\n"
    );
    assert!(!db.active_expire_enabled());
    assert_eq!(
        s(&cmd(&mut db, &mut ctx, "DEBUG SET-ACTIVE-EXPIRE 1")),
        "+OK\r\n"
    );
    assert!(db.active_expire_enabled());
}

#[test]
fn reset_restores_connection_state() {
    let (mut db, mut ctx) = (Db::new(0), new_ctx());
    let _ = cmd(&mut db, &mut ctx, "HELLO 3"); // switch to RESP3 first
    assert_eq!(ctx.version, RespVersion::V3);
    assert_eq!(s(&cmd(&mut db, &mut ctx, "CLIENT SETNAME app")), "+OK\r\n");
    assert_eq!(s(&cmd(&mut db, &mut ctx, "RESET")), "+RESET\r\n");
    assert_eq!(ctx.version, RespVersion::V2);
    assert!(ctx.name.is_empty());
}

#[test]
fn glob_matcher() {
    assert!(glob_match(b"*", b""));
    assert!(glob_match(b"*", b"anything"));
    assert!(glob_match(b"user:*", b"user:42"));
    assert!(!glob_match(b"user:*", b"admin:42"));
    assert!(glob_match(b"user:?", b"user:1"));
    assert!(!glob_match(b"user:?", b"user:12"));
    assert!(glob_match(b"[abc]x", b"bx"));
    assert!(!glob_match(b"[^abc]x", b"bx"));
    assert!(glob_match(b"[a-c]x", b"bx"));
    assert!(glob_match(b"a\\*b", b"a*b"));
    assert!(!glob_match(b"a\\*b", b"axb"));
    assert!(glob_match(b"a*b*c", b"aXXbYYc"));
}

#[test]
fn slowlog_records_lists_and_resets() {
    let (mut db, mut ctx) = (Db::new(0), new_ctx());
    assert_eq!(s(&cmd(&mut db, &mut ctx, "SLOWLOG LEN")), ":0\r\n");
    assert_eq!(s(&cmd(&mut db, &mut ctx, "SLOWLOG GET")), "*0\r\n");

    let input = b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$1\r\nv\r\n";
    let (parsed, _) = parse_command(input, 0).unwrap().unwrap();
    db.record_slow(12_345, &parsed, &ctx);
    assert_eq!(db.slowlog_len(), 1);

    let get = s(&cmd(&mut db, &mut ctx, "SLOWLOG GET 1"));
    assert!(get.starts_with("*1\r\n*6\r\n:0\r\n"), "{get}");
    assert!(get.contains(":12345\r\n"), "{get}");
    assert!(get.contains("$3\r\nSET\r\n"), "{get}");
    assert!(get.contains("127.0.0.1:50000"), "{get}");
    assert_eq!(
        s(&cmd(&mut db, &mut ctx, "SLOWLOG GET -1")).len(),
        get.len()
    );
    assert_eq!(s(&cmd(&mut db, &mut ctx, "SLOWLOG GET 0")), "*0\r\n");

    assert_eq!(s(&cmd(&mut db, &mut ctx, "SLOWLOG RESET")), "+OK\r\n");
    assert_eq!(s(&cmd(&mut db, &mut ctx, "SLOWLOG LEN")), ":0\r\n");
    assert!(s(&cmd(&mut db, &mut ctx, "SLOWLOG NOPE")).starts_with("-ERR"));
}

#[test]
fn config_slowlog_settings() {
    let (mut db, mut ctx) = (Db::new(0), new_ctx());
    assert_eq!(
        s(&cmd(
            &mut db,
            &mut ctx,
            "CONFIG SET slowlog-log-slower-than 0"
        )),
        "+OK\r\n"
    );
    assert_eq!(db.slowlog_threshold_us(), 0);
    assert_eq!(
        s(&cmd(
            &mut db,
            &mut ctx,
            "CONFIG GET slowlog-log-slower-than"
        )),
        "*2\r\n$23\r\nslowlog-log-slower-than\r\n$1\r\n0\r\n"
    );
    assert_eq!(
        s(&cmd(&mut db, &mut ctx, "CONFIG SET slowlog-max-len 5")),
        "+OK\r\n"
    );
    assert_eq!(db.slowlog_max_len(), 5);
    assert!(s(&cmd(&mut db, &mut ctx, "CONFIG SET slowlog-max-len -1")).starts_with("-ERR"));
}

#[test]
fn persistence_commands_report_missing_configuration() {
    let (mut db, mut ctx) = (Db::new(0), new_ctx());
    assert_eq!(
        s(&cmd(&mut db, &mut ctx, "SAVE")),
        "-ERR persistence is not configured\r\n"
    );
    assert_eq!(
        s(&cmd(&mut db, &mut ctx, "BGSAVE")),
        "-ERR persistence is not configured\r\n"
    );
    assert_eq!(s(&cmd(&mut db, &mut ctx, "LASTSAVE")), ":0\r\n");
    assert_eq!(
        s(&cmd(&mut db, &mut ctx, "PSYNC ? -1")),
        "-ERR replication is not configured\r\n"
    );
    assert_eq!(
        s(&cmd(&mut db, &mut ctx, "REPLICAOF no one")),
        "-ERR replication is not configured\r\n"
    );
}

#[test]
fn info_reports_persistence_and_replication_sections() {
    let (mut db, mut ctx) = (Db::new(0), new_ctx());
    let persistence = s(&cmd(&mut db, &mut ctx, "INFO persistence"));
    assert!(persistence.contains("aof_enabled:0"));
    assert!(persistence.contains("rdb_last_bgsave_status:ok"));
    let replication = s(&cmd(&mut db, &mut ctx, "INFO replication"));
    assert!(replication.contains("role:master"));
    assert!(replication.contains("connected_slaves:0"));
}
