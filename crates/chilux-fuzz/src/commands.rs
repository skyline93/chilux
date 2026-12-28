//! Random command generator and the invariants it is checked against.

use chilux_store::EvictionPolicy;

use super::{Rng, pick_int, pick_key, take_arg};

pub(super) fn build_command(
    data: &[u8],
    cursor: &mut usize,
    rng: &mut Rng,
    policies: &[EvictionPolicy],
) -> Vec<Vec<u8>> {
    let choice = rng.below(48);
    let mut args: Vec<Vec<u8>> = Vec::new();
    let name: &[u8] = match choice {
        0 => b"get",
        1 => b"set",
        2 => b"set",
        3 => b"set",
        4 => b"setnx",
        5 => b"setex",
        6 => b"psetex",
        7 => b"getset",
        8 => b"getdel",
        9 => b"getex",
        10 => b"mget",
        11 => b"mset",
        12 => b"append",
        13 => b"strlen",
        14 => b"incr",
        15 => b"decr",
        16 => b"incrby",
        17 => b"decrby",
        18 => b"del",
        19 => b"unlink",
        20 => b"exists",
        21 => b"type",
        22 => b"expire",
        23 => b"pexpire",
        24 => b"expireat",
        25 => b"pexpireat",
        26 => b"ttl",
        27 => b"pttl",
        28 => b"persist",
        29 => b"scan",
        30 => b"randomkey",
        31 => b"rename",
        32 => b"renamenx",
        33 => b"dbsize",
        34 => b"keys",
        35 => b"flushdb",
        36 => b"flushall",
        37 => b"info",
        38 => b"config",
        39 => b"slowlog",
        40 => b"time",
        41 => b"hello",
        42 => b"client",
        43 => b"command",
        44 => b"reset",
        45 => b"ping",
        46 => b"echo",
        _ => b"select",
    };
    args.push(name.to_vec());

    match name {
        b"get" | b"strlen" | b"incr" | b"decr" | b"type" | b"ttl" | b"pttl" | b"persist"
        | b"getdel" => {
            args.push(pick_key(data, cursor));
        }
        b"set" => {
            args.push(pick_key(data, cursor));
            args.push(take_arg(data, cursor, 96));
            if rng.below(2) == 0 {
                let opt: &[u8] = match rng.below(6) {
                    0 => b"ex",
                    1 => b"px",
                    2 => b"exat",
                    3 => b"pxat",
                    4 => b"keepttl",
                    _ => b"nx",
                };
                args.push(opt.to_vec());
                if opt != b"keepttl" && opt != b"nx" {
                    args.push(pick_int(data, cursor));
                }
                if rng.below(3) == 0 {
                    args.push(b"get".to_vec());
                }
            }
        }
        b"setnx" | b"append" | b"getset" => {
            args.push(pick_key(data, cursor));
            args.push(take_arg(data, cursor, 96));
        }
        b"setex" | b"psetex" => {
            args.push(pick_key(data, cursor));
            args.push(pick_int(data, cursor));
            args.push(take_arg(data, cursor, 64));
        }
        b"incrby" | b"decrby" => {
            args.push(pick_key(data, cursor));
            args.push(pick_int(data, cursor));
        }
        b"del" | b"unlink" | b"exists" | b"mget" => {
            for _ in 0..(rng.below(4) + 1) {
                args.push(pick_key(data, cursor));
            }
        }
        b"mset" => {
            for _ in 0..(rng.below(3) + 1) {
                args.push(pick_key(data, cursor));
                args.push(take_arg(data, cursor, 32));
            }
        }
        b"getex" => {
            args.push(pick_key(data, cursor));
            if rng.below(2) == 0 {
                args.push(if rng.below(2) == 0 {
                    b"px".to_vec()
                } else {
                    b"persist".to_vec()
                });
                if rng.below(2) == 0 {
                    args.push(pick_int(data, cursor));
                }
            }
        }
        b"expire" | b"pexpire" | b"expireat" | b"pexpireat" => {
            args.push(pick_key(data, cursor));
            args.push(pick_int(data, cursor));
            if rng.below(2) == 0 {
                let opt: &[u8] = match rng.below(4) {
                    0 => b"nx",
                    1 => b"xx",
                    2 => b"gt",
                    _ => b"lt",
                };
                args.push(opt.to_vec());
            }
        }
        b"scan" => {
            args.push(if rng.below(2) == 0 {
                b"0".to_vec()
            } else {
                pick_int(data, cursor)
            });
            if rng.below(2) == 0 {
                args.push(b"match".to_vec());
                args.push(if rng.below(2) == 0 {
                    b"k*".to_vec()
                } else {
                    take_arg(data, cursor, 8)
                });
            }
            if rng.below(2) == 0 {
                args.push(b"count".to_vec());
                args.push(pick_int(data, cursor));
            }
        }
        b"rename" | b"renamenx" => {
            args.push(pick_key(data, cursor));
            args.push(pick_key(data, cursor));
        }
        b"keys" => args.push(if rng.below(2) == 0 {
            b"k*".to_vec()
        } else {
            take_arg(data, cursor, 8)
        }),
        b"info" => {
            if rng.below(2) == 0 {
                let section: &[u8] = match rng.below(4) {
                    0 => b"server",
                    1 => b"memory",
                    2 => b"stats",
                    _ => b"bogus",
                };
                args.push(section.to_vec());
            }
        }
        b"config" => {
            let sub: &[u8] = if rng.below(2) == 0 { b"get" } else { b"set" };
            args.push(sub.to_vec());
            if sub == b"get" {
                args.push(if rng.below(2) == 0 {
                    b"*".to_vec()
                } else {
                    b"slowlog-*".to_vec()
                });
            } else {
                let (param, value): (&[u8], Vec<u8>) = match rng.below(5) {
                    0 => (
                        b"maxmemory",
                        (rng.below(256) * 1024).to_string().into_bytes(),
                    ),
                    1 => (
                        b"maxmemory-policy",
                        policies[rng.below(policies.len())]
                            .as_str()
                            .as_bytes()
                            .to_vec(),
                    ),
                    2 => (
                        b"slowlog-log-slower-than",
                        rng.below(50_000).to_string().into_bytes(),
                    ),
                    3 => (b"slowlog-max-len", rng.below(64).to_string().into_bytes()),
                    _ => (b"save", b"".to_vec()),
                };
                args.push(param.to_vec());
                args.push(value);
            }
        }
        b"slowlog" => {
            let sub: &[u8] = match rng.below(3) {
                0 => b"get",
                1 => b"len",
                _ => b"reset",
            };
            args.push(sub.to_vec());
            if sub == b"get" && rng.below(2) == 0 {
                args.push(pick_int(data, cursor));
            }
        }
        b"hello" => {
            args.push(if rng.below(2) == 0 {
                b"2".to_vec()
            } else {
                b"3".to_vec()
            });
            if rng.below(3) == 0 {
                args.push(b"setname".to_vec());
                args.push(take_arg(data, cursor, 16));
            }
        }
        b"client" => {
            let sub: &[u8] = match rng.below(4) {
                0 => b"setname",
                1 => b"getname",
                2 => b"id",
                _ => b"info",
            };
            args.push(sub.to_vec());
            if sub == b"setname" {
                args.push(take_arg(data, cursor, 16));
            }
        }
        b"echo" => args.push(take_arg(data, cursor, 64)),
        b"select" => args.push(if rng.below(2) == 0 {
            b"0".to_vec()
        } else {
            b"1".to_vec()
        }),
        _ => {}
    }

    // Occasionally mutate the tail to exercise error paths and malformed arities.
    if rng.below(8) == 0 && args.len() > 1 {
        args.truncate(args.len() - 1);
    }
    args
}
