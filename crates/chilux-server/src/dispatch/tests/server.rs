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

#[test]
fn info_config_and_debug_hooks() {
    let (db, mut ctx) = (Db::new(0), new_ctx());
    let info = s(&cmd(&db, &mut ctx, "INFO"));
    assert!(info.contains("redis_version:"));
    assert!(info.contains("used_memory:"));
    assert!(info.contains("maxmemory_policy:noeviction"));
    let memory = s(&cmd(&db, &mut ctx, "INFO memory"));
    assert!(memory.starts_with("$"));
    assert!(memory.contains("# Memory"));
    assert!(!memory.contains("# Server"));

    assert_eq!(
        s(&cmd(&db, &mut ctx, "CONFIG GET maxmemory-policy")),
        "*2\r\n$16\r\nmaxmemory-policy\r\n$10\r\nnoeviction\r\n"
    );
    assert_eq!(
        s(&cmd(
            &db,
            &mut ctx,
            "CONFIG SET maxmemory-policy allkeys-lru"
        )),
        "+OK\r\n"
    );
    assert_eq!(db.policy(), EvictionPolicy::AllKeysLru);
    assert_eq!(
        s(&cmd(&db, &mut ctx, "CONFIG SET maxmemory 1mb")),
        "+OK\r\n"
    );
    assert_eq!(db.memory_limit(), 1_048_576);
    assert!(
        s(&cmd(&db, &mut ctx, "CONFIG SET maxmemory-policy nope"))
            .starts_with("-ERR Invalid argument 'nope'")
    );
    assert!(s(&cmd(&db, &mut ctx, "CONFIG SET nosuch 1")).starts_with("-ERR Unknown option"));

    let patterns = s(&cmd(&db, &mut ctx, "CONFIG GET maxmemory*"));
    assert!(patterns.starts_with("*6\r\n"), "{patterns}");

    assert_eq!(s(&cmd(&db, &mut ctx, "SET k v")), "+OK\r\n");
    let object = s(&cmd(&db, &mut ctx, "DEBUG OBJECT k"));
    assert!(object.starts_with('+'));
    assert!(object.contains("serializedlength:1"));
    assert_eq!(
        s(&cmd(&db, &mut ctx, "DEBUG OBJECT missing")),
        "-ERR no such key\r\n"
    );
    assert_eq!(s(&cmd(&db, &mut ctx, "DEBUG JMAP")), "+OK\r\n");
    assert_eq!(s(&cmd(&db, &mut ctx, "DEBUG SLEEP 0")), "+OK\r\n");
    assert_eq!(
        s(&cmd(&db, &mut ctx, "DEBUG SET-ACTIVE-EXPIRE 0")),
        "+OK\r\n"
    );
    assert!(!db.active_expire_enabled());
    assert_eq!(
        s(&cmd(&db, &mut ctx, "DEBUG SET-ACTIVE-EXPIRE 1")),
        "+OK\r\n"
    );
    assert!(db.active_expire_enabled());
}

#[test]
fn reset_restores_connection_state() {
    let (db, mut ctx) = (Db::new(0), new_ctx());
    let _ = cmd(&db, &mut ctx, "HELLO 3"); // switch to RESP3 first
    assert_eq!(ctx.version, RespVersion::V3);
    assert_eq!(s(&cmd(&db, &mut ctx, "CLIENT SETNAME app")), "+OK\r\n");
    assert_eq!(s(&cmd(&db, &mut ctx, "RESET")), "+RESET\r\n");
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
    let (db, mut ctx) = (Db::new(0), new_ctx());
    assert_eq!(s(&cmd(&db, &mut ctx, "SLOWLOG LEN")), ":0\r\n");
    assert_eq!(s(&cmd(&db, &mut ctx, "SLOWLOG GET")), "*0\r\n");

    let input = b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$1\r\nv\r\n";
    let (parsed, _) = parse_command(input, 0).unwrap().unwrap();
    db.record_slow(12_345, &parsed, &ctx);
    assert_eq!(db.slowlog_len(), 1);

    let get = s(&cmd(&db, &mut ctx, "SLOWLOG GET 1"));
    assert!(get.starts_with("*1\r\n*6\r\n:0\r\n"), "{get}");
    assert!(get.contains(":12345\r\n"), "{get}");
    assert!(get.contains("$3\r\nSET\r\n"), "{get}");
    assert!(get.contains("127.0.0.1:50000"), "{get}");
    assert_eq!(s(&cmd(&db, &mut ctx, "SLOWLOG GET -1")).len(), get.len());
    assert_eq!(s(&cmd(&db, &mut ctx, "SLOWLOG GET 0")), "*0\r\n");

    assert_eq!(s(&cmd(&db, &mut ctx, "SLOWLOG RESET")), "+OK\r\n");
    assert_eq!(s(&cmd(&db, &mut ctx, "SLOWLOG LEN")), ":0\r\n");
    assert!(s(&cmd(&db, &mut ctx, "SLOWLOG NOPE")).starts_with("-ERR"));
}

#[test]
fn config_slowlog_settings() {
    let (db, mut ctx) = (Db::new(0), new_ctx());
    assert_eq!(
        s(&cmd(&db, &mut ctx, "CONFIG SET slowlog-log-slower-than 0")),
        "+OK\r\n"
    );
    assert_eq!(db.slowlog_threshold_us(), 0);
    assert_eq!(
        s(&cmd(&db, &mut ctx, "CONFIG GET slowlog-log-slower-than")),
        "*2\r\n$23\r\nslowlog-log-slower-than\r\n$1\r\n0\r\n"
    );
    assert_eq!(
        s(&cmd(&db, &mut ctx, "CONFIG SET slowlog-max-len 5")),
        "+OK\r\n"
    );
    assert_eq!(db.slowlog_max_len(), 5);
    assert!(s(&cmd(&db, &mut ctx, "CONFIG SET slowlog-max-len -1")).starts_with("-ERR"));
}

#[test]
fn persistence_commands_report_missing_configuration() {
    let (db, mut ctx) = (Db::new(0), new_ctx());
    assert_eq!(
        s(&cmd(&db, &mut ctx, "SAVE")),
        "-ERR persistence is not configured\r\n"
    );
    assert_eq!(
        s(&cmd(&db, &mut ctx, "BGSAVE")),
        "-ERR persistence is not configured\r\n"
    );
    assert_eq!(s(&cmd(&db, &mut ctx, "LASTSAVE")), ":0\r\n");
    assert_eq!(
        s(&cmd(&db, &mut ctx, "PSYNC ? -1")),
        "-ERR replication is not configured\r\n"
    );
    assert_eq!(
        s(&cmd(&db, &mut ctx, "REPLICAOF no one")),
        "-ERR replication is not configured\r\n"
    );
}

#[test]
fn info_reports_persistence_and_replication_sections() {
    let (db, mut ctx) = (Db::new(0), new_ctx());
    let persistence = s(&cmd(&db, &mut ctx, "INFO persistence"));
    assert!(persistence.contains("aof_enabled:0"));
    assert!(persistence.contains("rdb_last_bgsave_status:ok"));
    let replication = s(&cmd(&db, &mut ctx, "INFO replication"));
    assert!(replication.contains("role:master"));
    assert!(replication.contains("connected_slaves:0"));
}

#[test]
fn requirepass_gates_commands_and_auth_unlocks() {
    let (db, mut ctx) = (Db::new(0), new_ctx());
    db.set(b"k", b"v", 0).expect("set");

    db.set_requirepass(b"s3cret");
    assert_eq!(
        s(&cmd(&db, &mut ctx, "GET k")),
        "-NOAUTH Authentication required.\r\n"
    );
    assert_eq!(
        s(&cmd(&db, &mut ctx, "AUTH wrong")),
        "-WRONGPASS invalid username-password pair or user is disabled.\r\n"
    );
    assert_eq!(s(&cmd(&db, &mut ctx, "AUTH s3cret")), "+OK\r\n");
    assert_eq!(s(&cmd(&db, &mut ctx, "GET k")), "$1\r\nv\r\n");

    // A new connection can authenticate through HELLO.
    let mut fresh = new_ctx();
    assert!(s(&cmd(&db, &mut fresh, "HELLO 3 AUTH default s3cret")).starts_with("%7\r\n"));
    assert_eq!(s(&cmd(&db, &mut fresh, "GET k")), "$1\r\nv\r\n");

    // Clearing the password restores the no-password AUTH error.
    db.set_requirepass(b"");
    assert_eq!(
        s(&cmd(&db, &mut ctx, "AUTH anything")),
        "-ERR Client sent AUTH, but no password is set. Did you mean AUTH <username> <password>?\r\n"
    );
}

#[test]
fn config_reports_effective_values_and_rejects_runtime_only_params() {
    let (db, mut ctx) = (Db::new(0), new_ctx());
    db.set_bind("127.0.0.1");
    db.set_maxclients(123);
    db.set_timeout_secs(42);
    db.set_proto_max_bulk_len(32 * 1024 * 1024);

    assert_eq!(
        s(&cmd(&db, &mut ctx, "CONFIG GET bind")),
        "*2\r\n$4\r\nbind\r\n$9\r\n127.0.0.1\r\n"
    );
    assert_eq!(
        s(&cmd(&db, &mut ctx, "CONFIG GET maxclients")),
        "*2\r\n$10\r\nmaxclients\r\n$3\r\n123\r\n"
    );
    assert_eq!(s(&cmd(&db, &mut ctx, "CONFIG SET timeout 7")), "+OK\r\n");
    assert_eq!(db.timeout_secs(), 7);
    assert!(
        s(&cmd(&db, &mut ctx, "CONFIG SET proto-max-bulk-len 1mb")).contains("requires a restart")
    );
    assert!(s(&cmd(&db, &mut ctx, "CONFIG SET bind 0.0.0.0")).contains("requires a restart"));
}

#[test]
fn total_error_replies_is_counted() {
    let (db, mut ctx) = (Db::new(0), new_ctx());
    let reply = cmd(&db, &mut ctx, "GET");
    assert!(s(&reply).starts_with("-ERR"));
    // `cmd` uses the dispatch helper directly, which does not go through the
    // pipeline's counter; record one explicitly to keep the accessor covered.
    db.add_error_replies(1);
    assert_eq!(db.error_replies(), 1);
}

#[test]
fn requirepass_rotation_invalidates_old_sessions() {
    let (db, mut ctx) = (Db::new(0), new_ctx());
    db.set_requirepass(b"first");
    assert_eq!(s(&cmd(&db, &mut ctx, "AUTH first")), "+OK\r\n");
    assert_eq!(s(&cmd(&db, &mut ctx, "GET missing")), "$-1\r\n");

    db.set_requirepass(b"second");
    assert_eq!(
        s(&cmd(&db, &mut ctx, "GET missing")),
        "-NOAUTH Authentication required.\r\n"
    );
    assert_eq!(
        s(&cmd(&db, &mut ctx, "AUTH first")),
        "-WRONGPASS invalid username-password pair or user is disabled.\r\n"
    );
    assert_eq!(s(&cmd(&db, &mut ctx, "AUTH second")), "+OK\r\n");
    assert_eq!(s(&cmd(&db, &mut ctx, "GET missing")), "$-1\r\n");
    // The configured password is never echoed back.
    assert_eq!(
        s(&cmd(&db, &mut ctx, "CONFIG GET requirepass")),
        "*2\r\n$11\r\nrequirepass\r\n$6\r\n******\r\n"
    );
}

#[test]
fn flush_rejects_unknown_arguments() {
    let (db, mut ctx) = (Db::new(0), new_ctx());
    assert_eq!(s(&cmd(&db, &mut ctx, "SET k v")), "+OK\r\n");
    assert_eq!(
        s(&cmd(&db, &mut ctx, "FLUSHDB foo")),
        "-ERR syntax error\r\n"
    );
    assert_eq!(s(&cmd(&db, &mut ctx, "GET k")), "$1\r\nv\r\n");
    assert_eq!(s(&cmd(&db, &mut ctx, "FLUSHDB ASYNC")), "+OK\r\n");
    assert_eq!(s(&cmd(&db, &mut ctx, "GET k")), "$-1\r\n");
}

#[test]
fn client_setname_rejects_control_characters() {
    let (db, mut ctx) = (Db::new(0), new_ctx());
    assert!(s(&cmd(&db, &mut ctx, "CLIENT SETNAME good-name_1")).starts_with("+OK"));
    // A space can only reach SETNAME as one RESP argument, which the test
    // helper's space-separated syntax cannot express.
    let request = b"*3\r\n$6\r\nCLIENT\r\n$7\r\nSETNAME\r\n$8\r\nbad name\r\n";
    assert_eq!(
        s(&run(&db, &mut ctx, request)),
        "-ERR Client names cannot contain spaces, newlines or special characters.\r\n"
    );
}

#[test]
fn command_info_describes_known_commands() {
    let (db, mut ctx) = (Db::new(0), new_ctx());
    let reply = s(&cmd(&db, &mut ctx, "COMMAND INFO get nosuch"));
    assert!(reply.starts_with("*2\r\n*6\r\n$3\r\nget\r\n"), "{reply:?}");
    assert!(reply.contains("$-1\r\n"), "unknown command should be nil");
}

#[test]
fn config_set_is_all_or_nothing() {
    let (db, mut ctx) = (Db::new(0), new_ctx());
    let before = db.memory_limit();
    let reply = s(&cmd(
        &db,
        &mut ctx,
        "CONFIG SET maxmemory 100mb maxclients -1",
    ));
    assert!(reply.starts_with("-ERR"), "{reply:?}");
    assert_eq!(db.memory_limit(), before);
    assert_eq!(db.maxclients(), 10_000);
}

#[test]
fn reset_discards_authentication() {
    let (db, mut ctx) = (Db::new(0), new_ctx());
    db.set_requirepass(b"pw");
    assert_eq!(s(&cmd(&db, &mut ctx, "AUTH pw")), "+OK\r\n");
    assert_eq!(s(&cmd(&db, &mut ctx, "RESET")), "+RESET\r\n");
    assert_eq!(
        s(&cmd(&db, &mut ctx, "GET missing")),
        "-NOAUTH Authentication required.\r\n"
    );
}

#[test]
fn set_xx_reclaims_an_expired_entry() {
    let db = Db::new(0);
    db.set(b"k", b"v", 10).expect("set");
    db.advance_ms(100);
    let before = db.stats().expired_keys;
    let outcome = db
        .set_conditional(b"k", b"new", None, false, false, true, false)
        .expect("conditional set");
    assert!(!outcome.stored);
    assert_eq!(db.stats().expired_keys, before + 1);
    assert!(db.get(b"k").is_none());
}

#[test]
fn debug_sleep_requires_opt_in() {
    let (db, mut ctx) = (Db::new(0), new_ctx());
    assert_eq!(s(&cmd(&db, &mut ctx, "DEBUG SLEEP 0")), "+OK\r\n");
    assert_eq!(
        s(&cmd(&db, &mut ctx, "DEBUG SLEEP 1")),
        "-ERR DEBUG SLEEP is disabled; start with --enable-debug-command\r\n"
    );
    db.set_debug_command(true);
    assert_eq!(s(&cmd(&db, &mut ctx, "DEBUG SLEEP 0")), "+OK\r\n");
}

#[test]
fn protocol_errors_are_counted() {
    let db = Db::new(0);
    let mut ctx = new_ctx();
    let mut out = Vec::new();
    let (_, ok) = crate::pipeline::process_buffer(&db, &mut ctx, b"*x\r\n", &mut out, 0, 0);
    assert!(!ok);
    assert!(db.error_replies() >= 1);
}

#[test]
fn a_replica_rejects_writes_and_keeps_serving_reads() {
    let db = std::sync::Arc::new(Db::new(0));
    let cfg = crate::persist::PersistConfig {
        dir: std::path::PathBuf::from("."),
        dbfilename: "dump.chlx".to_owned(),
        appendfilename: "appendonly.aof".to_owned(),
        appendonly: false,
        appendfsync: crate::persist::FsyncPolicy::EverySec,
    };
    let persistence = crate::persist::start(&db, cfg).expect("persistence");
    db.set_persistence(std::sync::Arc::clone(&persistence));
    persistence.repl.force_replica();
    db.set_replica_read_only(true);

    let mut ctx = new_ctx();
    // A write on a replica is refused.
    assert_eq!(
        s(&cmd(&db, &mut ctx, "SET k v")),
        "-READONLY You can't write against a read only replica.\r\n"
    );
    // Reads still work.
    assert_eq!(s(&cmd(&db, &mut ctx, "GET k")), "$-1\r\n");
    // The gate can be lifted at runtime.
    db.set_replica_read_only(false);
    assert_eq!(s(&cmd(&db, &mut ctx, "SET k v")), "+OK\r\n");
    assert_eq!(s(&cmd(&db, &mut ctx, "GET k")), "$1\r\nv\r\n");
    // A master is never gated.
    persistence.repl.force_replica();
    db.set_replica_read_only(true);
    persistence.repl.clear_replica();
    assert_eq!(s(&cmd(&db, &mut ctx, "SET k v2")), "+OK\r\n");
}
