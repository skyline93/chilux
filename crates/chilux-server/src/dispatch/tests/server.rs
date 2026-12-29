use super::*;

#[test]
fn hello_switches_protocol_version() {
    let (db, mut ctx) = (Db::new(0), new_ctx());
    let reply = cmd(&db, &mut ctx, "HELLO 3");
    let text = s(&reply);
    assert!(text.starts_with("%7\r\n"), "RESP3 map header: {text:?}");
    assert!(text.contains("proto"));
    assert_eq!(s(&cmd(&db, &mut ctx, "GET missing")), "_\r\n", "RESP3 null");
    assert_eq!(s(&cmd(&db, &mut ctx, "MGET missing")), "*1\r\n_\r\n");

    let reply = cmd(&db, &mut ctx, "HELLO 2");
    let text = s(&reply);
    assert!(text.starts_with("*14\r\n"), "RESP2 flat array: {text:?}");
    assert_eq!(s(&cmd(&db, &mut ctx, "GET missing")), "$-1\r\n");

    assert_eq!(
        s(&cmd(&db, &mut ctx, "HELLO 9")),
        "-NOPROTO unsupported protocol version\r\n"
    );
    // The version is unchanged by a failed HELLO
    assert_eq!(s(&cmd(&db, &mut ctx, "GET missing")), "$-1\r\n");
}

#[test]
fn hello_auth_without_password_errors() {
    let (db, mut ctx) = (Db::new(0), new_ctx());
    assert_eq!(
        s(&cmd(&db, &mut ctx, "HELLO 3 AUTH default x")),
        "-ERR Client sent AUTH, but no password is set. \
         Did you mean AUTH <username> <password>?\r\n"
    );
    assert_eq!(
        s(&cmd(&db, &mut ctx, "AUTH secret")),
        "-ERR Client sent AUTH, but no password is set. \
         Did you mean AUTH <username> <password>?\r\n"
    );
}

#[test]
fn client_and_config() {
    let (db, mut ctx) = (Db::new(0), new_ctx());
    assert_eq!(s(&cmd(&db, &mut ctx, "CLIENT ID")), ":1\r\n");
    assert_eq!(s(&cmd(&db, &mut ctx, "CLIENT SETNAME app")), "+OK\r\n");
    assert_eq!(s(&cmd(&db, &mut ctx, "CLIENT GETNAME")), "$3\r\napp\r\n");
    assert!(s(&cmd(&db, &mut ctx, "CLIENT INFO")).starts_with("$"));

    assert_eq!(
        s(&cmd(&db, &mut ctx, "CONFIG GET maxmemory")),
        "*2\r\n$9\r\nmaxmemory\r\n$1\r\n0\r\n"
    );
    assert_eq!(s(&cmd(&db, &mut ctx, "CONFIG GET nosuch")), "*0\r\n");
    assert_eq!(s(&cmd(&db, &mut ctx, "CONFIG SET maxmemory 0")), "+OK\r\n");
    assert_eq!(s(&cmd(&db, &mut ctx, "COMMAND COUNT")), ":56\r\n");
}

#[test]
fn select_dbsize_flush_time() {
    let (db, mut ctx) = (Db::new(0), new_ctx());
    assert_eq!(s(&cmd(&db, &mut ctx, "SELECT 0")), "+OK\r\n");
    assert_eq!(
        s(&cmd(&db, &mut ctx, "SELECT 1")),
        "-ERR DB index is out of range\r\n"
    );
    assert_eq!(
        s(&cmd(&db, &mut ctx, "SELECT abc")),
        "-ERR value is not an integer or out of range\r\n"
    );

    assert_eq!(s(&cmd(&db, &mut ctx, "SET a 1")), "+OK\r\n");
    assert_eq!(s(&cmd(&db, &mut ctx, "SET b 2")), "+OK\r\n");
    assert_eq!(s(&cmd(&db, &mut ctx, "DBSIZE")), ":2\r\n");
    assert_eq!(s(&cmd(&db, &mut ctx, "FLUSHDB")), "+OK\r\n");
    assert_eq!(s(&cmd(&db, &mut ctx, "DBSIZE")), ":0\r\n");

    let reply = cmd(&db, &mut ctx, "TIME");
    assert!(s(&reply).starts_with("*2\r\n$"));

    assert_eq!(
        s(&cmd(&db, &mut ctx, "FLUSHALL ASYNC SYNC")),
        "-ERR wrong number of arguments for 'flushall' command\r\n"
    );
}

#[test]
fn quit_sets_closing() {
    let (db, mut ctx) = (Db::new(0), new_ctx());
    let reply = run(&db, &mut ctx, b"*1\r\n$4\r\nQUIT\r\n");
    assert_eq!(s(&reply), "+OK\r\n");
    assert!(ctx.closing);
}

#[test]
fn unknown_and_arity_errors() {
    let (db, mut ctx) = (Db::new(0), new_ctx());
    assert_eq!(
        s(&cmd(&db, &mut ctx, "GET")),
        "-ERR wrong number of arguments for 'get' command\r\n"
    );
    let reply = s(&cmd(&db, &mut ctx, "NOTACMD a b"));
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
