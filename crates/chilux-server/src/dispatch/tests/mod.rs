use chilux_proto::{Writer, parse_command};

use super::*;

fn new_ctx() -> ConnCtx {
    ConnCtx::new(1, "127.0.0.1:50000".to_owned(), "127.0.0.1:6379".to_owned())
}

/// Run every command in the input and return the concatenated replies.
fn run(db: &Db, ctx: &mut ConnCtx, input: &[u8]) -> Vec<u8> {
    let mut out = Vec::new();
    let mut off = 0;
    while let Ok(Some((cmd, used))) = parse_command(input, off) {
        let mut w = Writer::new(&mut out, ctx.version);
        let hash = if cmd.len() >= 2 {
            db.hash(cmd.get(1).expect("len >= 2"))
        } else {
            0
        };
        dispatch(db, &cmd, &mut w, ctx, hash);
        off += used;
        if ctx.closing {
            break;
        }
    }
    assert_eq!(off, input.len(), "input was not fully parsed");
    out
}

/// Encode a space-separated command like `"SET k v"` as a RESP array and run it.
fn cmd(db: &Db, ctx: &mut ConnCtx, line: &str) -> Vec<u8> {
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

mod concurrency;
mod keys;
mod replication_gate;
mod server;
mod server_config;
mod strings;
