use super::*;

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
fn mset_is_all_or_nothing_and_deduplicates_keys() {
    // Three new keys fit in the initial slot array; four do not.
    let db = Db::new(21_000);
    let value = [b'x'; 100];
    assert!(
        db.mset(&[(b"a", &value[..]), (b"b", &value[..]), (b"c", &value[..])])
            .is_ok()
    );
    assert!(db.get(b"a").is_some());
    assert!(db.get(b"c").is_some());

    let db = Db::new(21_000);
    let failed = db.mset(&[
        (b"a", &value[..]),
        (b"b", &value[..]),
        (b"c", &value[..]),
        (b"d", &value[..]),
    ]);
    assert!(failed.is_err());
    assert!(
        db.get(b"a").is_none(),
        "a partial MSET wrote the first pair"
    );
    assert!(db.get(b"d").is_none());

    // Duplicate keys cost one entry and keep the last value.
    let db = Db::new(0);
    db.mset(&[(b"k", b"first"), (b"k", b"second")])
        .expect("mset");
    assert_eq!(db.get(b"k").expect("value").value(), b"second");
}

#[test]
fn mset_shrink_releases_accounted_memory() {
    let db = Db::new(0);
    db.set(b"k", &[b'x'; 1000], 0).expect("set");
    let before = db.memory_breakdown().total();
    db.mset(&[(b"k", b"y")]).expect("mset");
    assert_eq!(db.get(b"k").expect("value").value(), b"y");
    assert!(
        db.memory_breakdown().total() < before,
        "shrinking MSET must release the old entry bytes"
    );
}
