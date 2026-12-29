//! RESP2 / RESP3 reply encoding.
//!
//! [`Writer`] only appends bytes to a caller-provided `Vec<u8>` and performs no
//! allocation itself; the connection layer reuses one write buffer per connection, so
//! in steady state every reply is a pure `memcpy`.
//!
//! RESP3 differs from RESP2 only in null (`_\r\n` vs `$-1\r\n`) and map (`%N` vs a flat
//! array).

use crate::RespVersion;

/// Reply encoder.
pub struct Writer<'a> {
    buf: &'a mut Vec<u8>,
    version: RespVersion,
    errors: usize,
}

const CRLF: &[u8] = b"\r\n";

impl<'a> Writer<'a> {
    /// Bind to a connection write buffer and protocol version.
    pub fn new(buf: &'a mut Vec<u8>, version: RespVersion) -> Self {
        Self {
            buf,
            version,
            errors: 0,
        }
    }

    /// Current protocol version.
    pub const fn version(&self) -> RespVersion {
        self.version
    }

    /// Switch protocol version (called while handling `HELLO`; applies to subsequent
    /// replies).
    pub fn set_version(&mut self, version: RespVersion) {
        self.version = version;
    }

    /// Number of bytes written.
    pub fn len(&self) -> usize {
        self.buf.len()
    }

    /// Whether nothing has been written yet.
    pub fn is_empty(&self) -> bool {
        self.buf.is_empty()
    }

    /// Number of error replies written through this writer.
    pub fn errors(&self) -> usize {
        self.errors
    }

    /// Drop everything written after `len` bytes.
    ///
    /// Used to replace a reply that turned out to be wrong once the command
    /// finished, for example a write that could not be journaled.
    pub fn truncate(&mut self, len: usize) {
        if len < self.buf.len() {
            self.buf.truncate(len);
        }
    }

    /// `+OK`
    pub fn ok(&mut self) {
        self.simple(b"OK");
    }

    /// An error in the `-ERR ...` style; `msg` carries no prefix.
    pub fn error(&mut self, msg: &[u8]) {
        self.errors += 1;
        self.buf.push(b'-');
        self.buf.extend_from_slice(msg);
        self.buf.extend_from_slice(CRLF);
    }

    /// Simple string.
    pub fn simple(&mut self, s: &[u8]) {
        self.buf.push(b'+');
        self.buf.extend_from_slice(s);
        self.buf.extend_from_slice(CRLF);
    }

    /// Integer.
    pub fn integer(&mut self, v: i64) {
        self.buf.push(b':');
        push_i64(self.buf, v);
        self.buf.extend_from_slice(CRLF);
    }

    /// Bulk string (binary safe).
    pub fn bulk(&mut self, s: &[u8]) {
        self.buf.push(b'$');
        push_i64(self.buf, s.len() as i64);
        self.buf.extend_from_slice(CRLF);
        self.buf.extend_from_slice(s);
        self.buf.extend_from_slice(CRLF);
    }

    /// null: `$-1` in RESP2, `_` in RESP3.
    pub fn null(&mut self) {
        match self.version {
            RespVersion::V2 => self.buf.extend_from_slice(b"$-1\r\n"),
            RespVersion::V3 => self.buf.extend_from_slice(b"_\r\n"),
        }
    }

    /// null array: `*-1` in RESP2, `_` in RESP3.
    pub fn null_array(&mut self) {
        match self.version {
            RespVersion::V2 => self.buf.extend_from_slice(b"*-1\r\n"),
            RespVersion::V3 => self.buf.extend_from_slice(b"_\r\n"),
        }
    }

    /// Array header; the caller then writes `n` elements.
    pub fn array(&mut self, n: usize) {
        self.buf.push(b'*');
        push_i64(self.buf, n as i64);
        self.buf.extend_from_slice(CRLF);
    }

    /// Map header; the caller then writes `n` key-value pairs. Degrades to an array of
    /// 2n elements in RESP2.
    pub fn map(&mut self, n: usize) {
        match self.version {
            RespVersion::V2 => self.array(n * 2),
            RespVersion::V3 => {
                self.buf.push(b'%');
                push_i64(self.buf, n as i64);
                self.buf.extend_from_slice(CRLF);
            }
        }
    }

    /// Boolean (`#t` / `#f` in RESP3; degrades to an integer in RESP2).
    pub fn boolean(&mut self, v: bool) {
        match self.version {
            RespVersion::V2 => self.integer(i64::from(v)),
            RespVersion::V3 => self
                .buf
                .extend_from_slice(if v { b"#t\r\n" } else { b"#f\r\n" }),
        }
    }
}

/// Write `i64` in decimal without allocating an intermediate string.
fn push_i64(buf: &mut Vec<u8>, v: i64) {
    let mut tmp = [0u8; 20];
    let mut i = tmp.len();
    let neg = v < 0;
    // Use u64 for the absolute value so that i64::MIN is also represented correctly.
    let mut n = v.unsigned_abs();
    loop {
        i -= 1;
        tmp[i] = b'0' + (n % 10) as u8;
        n /= 10;
        if n == 0 {
            break;
        }
    }
    if neg {
        i -= 1;
        tmp[i] = b'-';
    }
    buf.extend_from_slice(&tmp[i..]);
}

#[cfg(test)]
mod tests {
    use super::*;

    fn enc(version: RespVersion, f: impl FnOnce(&mut Writer<'_>)) -> Vec<u8> {
        let mut buf = Vec::new();
        let mut w = Writer::new(&mut buf, version);
        f(&mut w);
        buf
    }

    #[test]
    fn scalars() {
        assert_eq!(enc(RespVersion::V2, |w| w.ok()), b"+OK\r\n");
        assert_eq!(
            enc(RespVersion::V2, |w| w.error(b"ERR bad")),
            b"-ERR bad\r\n"
        );
        assert_eq!(enc(RespVersion::V2, |w| w.integer(0)), b":0\r\n");
        assert_eq!(enc(RespVersion::V2, |w| w.integer(-42)), b":-42\r\n");
        assert_eq!(
            enc(RespVersion::V2, |w| w.integer(i64::MIN)),
            b":-9223372036854775808\r\n"
        );
        assert_eq!(
            enc(RespVersion::V2, |w| w.integer(i64::MAX)),
            b":9223372036854775807\r\n"
        );
    }

    #[test]
    fn bulk_is_binary_safe() {
        assert_eq!(enc(RespVersion::V2, |w| w.bulk(b"")), b"$0\r\n\r\n");
        assert_eq!(
            enc(RespVersion::V2, |w| w.bulk(b"a\r\nb")),
            b"$4\r\na\r\nb\r\n"
        );
    }

    #[test]
    fn null_differs_by_version() {
        assert_eq!(enc(RespVersion::V2, |w| w.null()), b"$-1\r\n");
        assert_eq!(enc(RespVersion::V3, |w| w.null()), b"_\r\n");
        assert_eq!(enc(RespVersion::V2, |w| w.null_array()), b"*-1\r\n");
        assert_eq!(enc(RespVersion::V3, |w| w.null_array()), b"_\r\n");
    }

    #[test]
    fn map_degrades_to_flat_array_in_v2() {
        let v2 = enc(RespVersion::V2, |w| {
            w.map(1);
            w.bulk(b"k");
            w.bulk(b"v");
        });
        assert_eq!(v2, b"*2\r\n$1\r\nk\r\n$1\r\nv\r\n");

        let v3 = enc(RespVersion::V3, |w| {
            w.map(1);
            w.bulk(b"k");
            w.bulk(b"v");
        });
        assert_eq!(v3, b"%1\r\n$1\r\nk\r\n$1\r\nv\r\n");
    }

    #[test]
    fn boolean_degrades_in_v2() {
        assert_eq!(enc(RespVersion::V2, |w| w.boolean(true)), b":1\r\n");
        assert_eq!(enc(RespVersion::V3, |w| w.boolean(true)), b"#t\r\n");
        assert_eq!(enc(RespVersion::V3, |w| w.boolean(false)), b"#f\r\n");
    }
}
