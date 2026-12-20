use memchr::memchr;
use smallvec::SmallVec;

use crate::ParseError;

/// Maximum number of arguments in a single command; guards against malformed input
/// such as `*999999999`.
pub const MAX_ARGS: usize = 1024 * 1024;

/// Maximum size of a single bulk string: 512 MiB, matching Redis's default
/// `proto-max-bulk-len`.
pub const MAX_BULK_LEN: usize = 512 * 1024 * 1024;

/// Maximum length of a single inline command line, matching Redis's
/// `PROTO_INLINE_MAX_SIZE`.
const INLINE_MAX: usize = 64 * 1024;

/// A complete parsed command.
///
/// Arguments are **borrowed slices** into the input buffer and are not copied; no heap
/// allocation occurs for up to 8 arguments.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Command<'a> {
    args: SmallVec<[&'a [u8]; 8]>,
}

impl<'a> Command<'a> {
    /// Construct from a list of arguments (used by tests and differential testing).
    pub fn from_parts(args: SmallVec<[&'a [u8]; 8]>) -> Self {
        Self { args }
    }

    /// Number of arguments (including the command name).
    pub fn len(&self) -> usize {
        self.args.len()
    }

    /// Whether there are no arguments at all.
    pub fn is_empty(&self) -> bool {
        self.args.is_empty()
    }

    /// Command name, returned verbatim (the caller is responsible for
    /// case-insensitive comparison).
    pub fn name(&self) -> &'a [u8] {
        self.args.first().copied().unwrap_or_default()
    }

    /// All arguments; the first is the command name.
    pub fn args(&self) -> &[&'a [u8]] {
        &self.args
    }

    /// Get the `i`-th argument.
    pub fn get(&self, i: usize) -> Option<&'a [u8]> {
        self.args.get(i).copied()
    }
}

/// Parse one command from `buf[offset..]`.
///
/// - `Ok(Some((cmd, consumed)))`: parsed successfully; `consumed` is the number of bytes
///   used.
/// - `Ok(None)`: incomplete data; the caller should keep `offset` and retry with a
///   larger slice once more bytes arrive.
/// - `Err(_)`: protocol error.
///
/// Accepts two input forms: standard multibulk (`*N\r\n$len\r\n...`) and inline text
/// (space-separated, supporting double-quoted arguments). The latter is only for manual
/// debugging with `telnet`/`nc`; client libraries always use the former.
pub fn parse_command<'a>(
    buf: &'a [u8],
    offset: usize,
) -> Result<Option<(Command<'a>, usize)>, ParseError> {
    debug_assert!(offset <= buf.len());
    if offset >= buf.len() {
        return Ok(None);
    }
    if buf[offset] == b'*' {
        parse_multibulk(buf, offset)
    } else {
        parse_inline(buf, offset)
    }
}

type Step<'a, T> = Result<Option<(T, usize)>, ParseError>;

/// Parse a single line of decimal integer (e.g. the `3` in `*3` or the `12` in `$12`),
/// requiring a trailing CRLF.
///
/// Scans byte by byte directly instead of using `memchr` plus a second pass: both the
/// multibulk header and every bulk length go through here, making it the core of the
/// parse hot path.
fn parse_line_int(buf: &[u8], start: usize) -> Step<'_, i64> {
    let (neg, digits_at) = match buf.get(start) {
        Some(b'-') => (true, start + 1),
        Some(_) => (false, start),
        None => return Ok(None),
    };

    let mut pos = digits_at;
    let mut v: u64 = 0;
    while let Some(&b) = buf.get(pos) {
        if !b.is_ascii_digit() {
            break;
        }
        v = match v
            .checked_mul(10)
            .and_then(|x| x.checked_add(u64::from(b - b'0')))
        {
            Some(x) => x,
            None => return Err(ParseError::Protocol("invalid integer".into())),
        };
        pos += 1;
    }

    if pos >= buf.len() {
        return Ok(None); // line not fully received yet
    }
    if buf[pos] != b'\r' {
        return Err(ParseError::Protocol("invalid integer".into()));
    }
    let Some(&nl) = buf.get(pos + 1) else {
        return Ok(None); // only '\r' so far; waiting for '\n'
    };
    if nl != b'\n' {
        return Err(ParseError::Protocol("expected '\\n' after '\\r'".into()));
    }
    if pos == digits_at {
        return Err(ParseError::Protocol("invalid integer".into()));
    }
    // Matches Redis's string2ll: a lone "0" is allowed; "01" and "-0" are rejected.
    let digits = &buf[digits_at..pos];
    if digits.len() > 1 && digits[0] == b'0' {
        return Err(ParseError::Protocol("invalid integer".into()));
    }
    if neg && digits[0] == b'0' {
        return Err(ParseError::Protocol("invalid integer".into()));
    }

    let value = if neg {
        if v > (i64::MIN.unsigned_abs()) {
            return Err(ParseError::Protocol("invalid integer".into()));
        }
        (v as i64).wrapping_neg()
    } else {
        match i64::try_from(v) {
            Ok(x) => x,
            Err(_) => return Err(ParseError::Protocol("invalid integer".into())),
        }
    };
    Ok(Some((value, pos + 2)))
}

/// Parse the unsigned length in `$len` (sign not allowed), requiring a trailing CRLF.
fn parse_bulk_len(buf: &[u8], start: usize) -> Step<'_, usize> {
    let mut pos = start;
    let mut len: usize = 0;
    while let Some(&b) = buf.get(pos) {
        if !b.is_ascii_digit() {
            break;
        }
        len = match len
            .checked_mul(10)
            .and_then(|x| x.checked_add((b - b'0') as usize))
        {
            Some(x) if x <= MAX_BULK_LEN => x,
            _ => return Err(ParseError::Protocol("invalid bulk length".into())),
        };
        pos += 1;
    }

    if pos >= buf.len() {
        return Ok(None);
    }
    if pos == start || buf[pos] != b'\r' {
        return Err(ParseError::Protocol("invalid bulk length".into()));
    }
    let Some(&nl) = buf.get(pos + 1) else {
        return Ok(None);
    };
    if nl != b'\n' {
        return Err(ParseError::Protocol("expected '\\n' after '\\r'".into()));
    }
    Ok(Some((len, pos + 2)))
}

fn parse_multibulk<'a>(
    buf: &'a [u8],
    start: usize,
) -> Result<Option<(Command<'a>, usize)>, ParseError> {
    let Some((count, mut pos)) = parse_line_int(buf, start + 1)? else {
        return Ok(None);
    };
    if count < 0 {
        return Err(ParseError::Protocol("invalid multibulk length".into()));
    }
    let count = usize::try_from(count)
        .map_err(|_| ParseError::Protocol("invalid multibulk length".into()))?;
    if count > MAX_ARGS {
        return Err(ParseError::Protocol("invalid multibulk length".into()));
    }

    let mut args: SmallVec<[&'a [u8]; 8]> = SmallVec::with_capacity(count.min(8));
    for _ in 0..count {
        if pos >= buf.len() {
            return Ok(None);
        }
        if buf[pos] != b'$' {
            return Err(ParseError::Protocol(
                "expected '$', got something else".into(),
            ));
        }
        let Some((len, next)) = parse_bulk_len(buf, pos + 1)? else {
            return Ok(None);
        };
        pos = next;
        let Some(end) = pos.checked_add(len) else {
            return Err(ParseError::Protocol("invalid bulk length".into()));
        };
        if end + 2 > buf.len() {
            return Ok(None);
        }
        if &buf[end..end + 2] != b"\r\n" {
            return Err(ParseError::Protocol("invalid bulk terminator".into()));
        }
        args.push(&buf[pos..end]);
        pos = end + 2;
    }

    Ok(Some((Command::from_parts(args), pos - start)))
}

/// Inline command: one line of space-separated arguments, supporting `"..."` and
/// `\xHH` escapes (the minimal subset shared with Redis).
fn parse_inline<'a>(
    buf: &'a [u8],
    start: usize,
) -> Result<Option<(Command<'a>, usize)>, ParseError> {
    let area = &buf[start..];
    let Some(i) = memchr(b'\n', area) else {
        if area.len() > INLINE_MAX {
            return Err(ParseError::Protocol("too big inline request".into()));
        }
        return Ok(None);
    };
    let mut end = start + i;
    if end > start && buf[end - 1] == b'\r' {
        end -= 1;
    }
    let line = &buf[start..end];
    let next = start + i + 1;

    // Empty lines are ignored by Redis; represent them as an empty command.
    let mut args: SmallVec<[&'a [u8]; 8]> = SmallVec::new();
    let mut i = 0;
    while i < line.len() {
        while i < line.len() && line[i].is_ascii_whitespace() {
            i += 1;
        }
        if i >= line.len() {
            break;
        }
        if line[i] == b'"' {
            // Quoted argument: find the closing quote (no escape handling; enough for
            // manual debugging).
            let body = i + 1;
            let Some(close_rel) = memchr(b'"', &line[body..]) else {
                return Err(ParseError::Protocol("unbalanced quotes in request".into()));
            };
            args.push(&line[body..body + close_rel]);
            i = body + close_rel + 1;
        } else {
            let body = i;
            while i < line.len() && !line[i].is_ascii_whitespace() {
                i += 1;
            }
            args.push(&line[body..i]);
        }
        if args.len() > MAX_ARGS {
            return Err(ParseError::Protocol("too many arguments".into()));
        }
    }

    Ok(Some((Command::from_parts(args), next - start)))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn one(buf: &[u8]) -> (Command<'_>, usize) {
        parse_command(buf, 0).unwrap().expect("complete command")
    }

    #[test]
    fn empty_input_needs_more_bytes() {
        assert_eq!(parse_command(b"", 0), Ok(None));
    }

    #[test]
    fn offset_at_end_needs_more_bytes() {
        assert_eq!(parse_command(b"*1\r\n", 4), Ok(None));
    }

    #[test]
    fn accessors_work() {
        let cmd = Command::from_parts(smallvec::smallvec![&b"get"[..], &b"k"[..]]);
        assert_eq!(cmd.len(), 2);
        assert!(!cmd.is_empty());
        assert_eq!(cmd.name(), b"get");
        assert_eq!(cmd.get(1), Some(&b"k"[..]));
        assert_eq!(cmd.get(9), None);
    }

    #[test]
    fn empty_command_has_no_name() {
        let cmd = Command::from_parts(SmallVec::new());
        assert!(cmd.is_empty());
        assert_eq!(cmd.name(), b"");
    }

    #[test]
    fn parses_get_and_set() {
        let (cmd, n) = one(b"*2\r\n$3\r\nGET\r\n$3\r\nfoo\r\n");
        assert_eq!(n, 22);
        assert_eq!(cmd.args(), &[&b"GET"[..], &b"foo"[..]]);

        let (cmd, n) = one(b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$5\r\nhello\r\n");
        assert_eq!(n, 31);
        assert_eq!(cmd.args(), &[&b"SET"[..], &b"k"[..], &b"hello"[..]]);
    }

    #[test]
    fn handles_empty_bulk_and_binary() {
        let (cmd, _) = one(b"*2\r\n$3\r\nGET\r\n$0\r\n\r\n");
        assert_eq!(cmd.get(1), Some(&b""[..]));

        let (cmd, _) = one(b"*2\r\n$3\r\nDEL\r\n$4\r\na\r\nb\r\n");
        assert_eq!(cmd.get(1), Some(&b"a\r\nb"[..]));
    }

    #[test]
    fn parses_two_commands_in_one_buffer() {
        let buf = b"*1\r\n$4\r\nPING\r\n*1\r\n$4\r\nPING\r\n";
        let (cmd, n) = one(buf);
        assert_eq!(cmd.name(), b"PING");
        let (cmd2, n2) = parse_command(buf, n).unwrap().unwrap();
        assert_eq!(cmd2.name(), b"PING");
        assert_eq!(n + n2, buf.len());
    }

    #[test]
    fn incomplete_bulk_needs_more_bytes() {
        // declares 5 bytes but only 2 have arrived
        assert_eq!(parse_command(b"*1\r\n$5\r\nhe", 0), Ok(None));
        // missing trailing CRLF
        assert_eq!(parse_command(b"*1\r\n$5\r\nhello", 0), Ok(None));
        assert_eq!(parse_command(b"*1\r\n$5\r\nhello\r", 0), Ok(None));
        // the length line itself is incomplete
        assert_eq!(parse_command(b"*1\r\n$5", 0), Ok(None));
    }

    #[test]
    fn rejects_bad_multibulk() {
        assert!(parse_command(b"*-1\r\n", 0).is_err());
        assert!(parse_command(b"*x\r\n", 0).is_err());
        assert!(parse_command(b"*1\r\n:5\r\n", 0).is_err());
        assert!(parse_command(b"*1\r\n$2\r\nabXX", 0).is_err());
    }

    #[test]
    fn parses_inline() {
        let (cmd, n) = one(b"PING\r\n");
        assert_eq!(cmd.args(), &[&b"PING"[..]]);
        assert_eq!(n, 6);

        let (cmd, _) = one(b"SET k \"hello world\"\n");
        assert_eq!(cmd.args(), &[&b"SET"[..], &b"k"[..], &b"hello world"[..]]);

        // empty line -> empty command; the connection layer ignores it
        let (cmd, n) = one(b"\r\n");
        assert!(cmd.is_empty());
        assert_eq!(n, 2);
    }

    #[test]
    fn inline_needs_newline() {
        assert_eq!(parse_command(b"PING", 0), Ok(None));
        let too_long = vec![b'x'; INLINE_MAX + 1];
        assert!(parse_command(&too_long, 0).is_err());
    }

    /// Exercises the real `parse_line_int` hot path: input is integer bytes followed by
    /// CRLF.
    fn int(line: &[u8]) -> Option<i64> {
        let mut buf = line.to_vec();
        buf.extend_from_slice(b"\r\n");
        match parse_line_int(&buf, 0) {
            Ok(Some((v, used))) => {
                assert_eq!(used, buf.len());
                Some(v)
            }
            _ => None,
        }
    }

    #[test]
    fn int_parsing_matches_redis_rules() {
        assert_eq!(int(b"0"), Some(0));
        assert_eq!(int(b"-1"), Some(-1));
        assert_eq!(int(b"01"), None);
        assert_eq!(int(b"+1"), None);
        assert_eq!(int(b"-"), None);
        assert_eq!(int(b""), None);
        assert_eq!(int(b"9223372036854775807"), Some(i64::MAX));
        assert_eq!(int(b"-9223372036854775808"), Some(i64::MIN));
        assert_eq!(int(b"9223372036854775808"), None);
        assert_eq!(int(b"-9223372036854775809"), None);
        // the line must end with CRLF
        assert!(parse_line_int(b"12\n", 0).is_err());
        assert!(parse_line_int(b"12", 0).unwrap().is_none());
    }
}
