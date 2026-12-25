//! Connection commands.

use super::super::*;

pub(crate) fn cmd_ping(cmd: &Command<'_>, w: &mut Writer<'_>) {
    match cmd.len() {
        1 => w.simple(b"PONG"),
        2 => w.bulk(cmd.get(1).expect("arity checked")),
        _ => arity(w, "ping"),
    }
}

pub(crate) fn cmd_echo(cmd: &Command<'_>, w: &mut Writer<'_>) {
    if cmd.len() != 2 {
        return arity(w, "echo");
    }
    w.bulk(cmd.get(1).expect("arity checked"));
}

pub(crate) fn cmd_quit(cmd: &Command<'_>, w: &mut Writer<'_>, ctx: &mut ConnCtx) {
    if cmd.len() != 1 {
        return arity(w, "quit");
    }
    w.ok();
    ctx.closing = true;
}

pub(crate) fn cmd_select(cmd: &Command<'_>, w: &mut Writer<'_>) {
    if cmd.len() != 2 {
        return arity(w, "select");
    }
    let Some(idx) = parse_int(cmd.get(1).expect("arity checked")) else {
        return not_an_integer(w);
    };
    if idx == 0 {
        w.ok();
    } else {
        w.error(b"ERR DB index is out of range");
    }
}
