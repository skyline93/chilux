//! Reply matrix for the Python SDK's differential parser test.
//!
//! Every line is `name<TAB>version<TAB>hex<TAB>expect`. `hex` is what [`Writer`]
//! produced and `expect` describes the reply those bytes carry, in a compact
//! grammar the Python side turns back into a value: `s:text`, `e:text`,
//! `i:number`, `b:hex`, `n`, `a:[item,item]`, `m:{key=value}`, `t` and `f`.

use chilux_proto::{RespVersion, Writer};

/// One reply: it writes itself and describes the value it wrote.
type Case = fn(&mut Writer<'_>, RespVersion) -> String;

fn hex(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        out.push_str(&format!("{byte:02x}"));
    }
    out
}

fn bulk(value: &[u8]) -> String {
    format!("b:{}", hex(value))
}

fn simple(w: &mut Writer<'_>, _version: RespVersion) -> String {
    w.simple(b"OK");
    "s:OK".to_owned()
}

fn error(w: &mut Writer<'_>, _version: RespVersion) -> String {
    w.error(b"ERR bad");
    "e:ERR bad".to_owned()
}

fn integer(w: &mut Writer<'_>, _version: RespVersion) -> String {
    w.integer(-42);
    "i:-42".to_owned()
}

fn integer_min(w: &mut Writer<'_>, _version: RespVersion) -> String {
    w.integer(i64::MIN);
    format!("i:{}", i64::MIN)
}

fn integer_max(w: &mut Writer<'_>, _version: RespVersion) -> String {
    w.integer(i64::MAX);
    format!("i:{}", i64::MAX)
}

fn bulk_empty(w: &mut Writer<'_>, _version: RespVersion) -> String {
    w.bulk(b"");
    bulk(b"")
}

fn bulk_binary(w: &mut Writer<'_>, _version: RespVersion) -> String {
    w.bulk(b"a\r\nb");
    bulk(b"a\r\nb")
}

fn null(w: &mut Writer<'_>, _version: RespVersion) -> String {
    w.null();
    "n".to_owned()
}

fn null_array(w: &mut Writer<'_>, _version: RespVersion) -> String {
    w.null_array();
    "n".to_owned()
}

fn empty_array(w: &mut Writer<'_>, _version: RespVersion) -> String {
    w.array(0);
    "a:[]".to_owned()
}

fn array(w: &mut Writer<'_>, _version: RespVersion) -> String {
    w.array(3);
    w.bulk(b"k");
    w.integer(7);
    w.null();
    format!("a:[{},i:7,n]", bulk(b"k"))
}

fn nested_array(w: &mut Writer<'_>, _version: RespVersion) -> String {
    w.array(2);
    w.array(1);
    w.bulk(b"inner");
    w.array(0);
    format!("a:[a:[{}],a:[]]", bulk(b"inner"))
}

fn empty_map(w: &mut Writer<'_>, version: RespVersion) -> String {
    w.map(0);
    match version {
        RespVersion::V2 => "a:[]".to_owned(),
        RespVersion::V3 => "m:{}".to_owned(),
    }
}

fn map(w: &mut Writer<'_>, version: RespVersion) -> String {
    w.map(2);
    w.bulk(b"k");
    w.bulk(b"v");
    w.bulk(b"n");
    w.integer(1);
    let key = bulk(b"k");
    let value = bulk(b"v");
    let other = bulk(b"n");
    match version {
        RespVersion::V2 => format!("a:[{key},{value},{other},i:1]"),
        RespVersion::V3 => format!("m:{{{key}={value},{other}=i:1}}"),
    }
}

fn hello(w: &mut Writer<'_>, version: RespVersion) -> String {
    w.map(7);
    w.bulk(b"server");
    w.bulk(b"chilux");
    w.bulk(b"version");
    w.bulk(b"0.2.0");
    w.bulk(b"proto");
    w.integer(3);
    w.bulk(b"id");
    w.integer(7);
    w.bulk(b"mode");
    w.bulk(b"standalone");
    w.bulk(b"role");
    w.bulk(b"master");
    w.bulk(b"modules");
    w.array(0);
    let pairs = [
        (bulk(b"server"), bulk(b"chilux")),
        (bulk(b"version"), bulk(b"0.2.0")),
        (bulk(b"proto"), "i:3".to_owned()),
        (bulk(b"id"), "i:7".to_owned()),
        (bulk(b"mode"), bulk(b"standalone")),
        (bulk(b"role"), bulk(b"master")),
        (bulk(b"modules"), "a:[]".to_owned()),
    ];
    match version {
        RespVersion::V2 => {
            let items: Vec<String> = pairs
                .iter()
                .flat_map(|(key, value)| [key.clone(), value.clone()])
                .collect();
            format!("a:[{}]", items.join(","))
        }
        RespVersion::V3 => {
            let items: Vec<String> = pairs
                .iter()
                .map(|(key, value)| format!("{key}={value}"))
                .collect();
            format!("m:{{{}}}", items.join(","))
        }
    }
}

fn boolean_true(w: &mut Writer<'_>, version: RespVersion) -> String {
    w.boolean(true);
    match version {
        RespVersion::V2 => "i:1".to_owned(),
        RespVersion::V3 => "t".to_owned(),
    }
}

fn boolean_false(w: &mut Writer<'_>, version: RespVersion) -> String {
    w.boolean(false);
    match version {
        RespVersion::V2 => "i:0".to_owned(),
        RespVersion::V3 => "f".to_owned(),
    }
}

fn main() {
    let cases: &[(&str, Case)] = &[
        ("simple", simple),
        ("error", error),
        ("integer", integer),
        ("integer_min", integer_min),
        ("integer_max", integer_max),
        ("bulk_empty", bulk_empty),
        ("bulk_binary", bulk_binary),
        ("null", null),
        ("null_array", null_array),
        ("empty_array", empty_array),
        ("array", array),
        ("nested_array", nested_array),
        ("empty_map", empty_map),
        ("map", map),
        ("hello", hello),
        ("boolean_true", boolean_true),
        ("boolean_false", boolean_false),
    ];
    for version in [RespVersion::V2, RespVersion::V3] {
        let label = match version {
            RespVersion::V2 => "2",
            RespVersion::V3 => "3",
        };
        for (name, case) in cases {
            let mut buf = Vec::new();
            let expect = {
                let mut writer = Writer::new(&mut buf, version);
                case(&mut writer, version)
            };
            println!("{name}\t{label}\t{}\t{expect}", hex(&buf));
        }
    }
}
