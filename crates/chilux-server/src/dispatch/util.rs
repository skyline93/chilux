//! Reply helpers, argument parsing and key-pattern matching.

use super::*;

pub(super) fn arity(w: &mut Writer<'_>, name: &str) {
    let mut msg = Vec::with_capacity(48);
    msg.extend_from_slice(b"ERR wrong number of arguments for '");
    msg.extend_from_slice(name.as_bytes());
    msg.extend_from_slice(b"' command");
    w.error(&msg);
}

pub(super) fn syntax_error(w: &mut Writer<'_>) {
    w.error(b"ERR syntax error");
}

pub(super) fn not_an_integer(w: &mut Writer<'_>) {
    w.error(b"ERR value is not an integer or out of range");
}

pub(super) fn oom(w: &mut Writer<'_>) {
    w.error(OOM_REPLY);
}

pub(super) fn expire_error(w: &mut Writer<'_>, name: &str) {
    let msg = format!("ERR invalid expire time in '{name}' command");
    w.error(msg.as_bytes());
}

/// Redis's unknown-command reply.
///
/// The argument list is rendered as `'a' 'b' ` (space-separated, not commas) and
/// stops once it reaches 128 bytes — matching the `sdscatprintf` loop in
/// `server.c`. `%.*s` truncates at a NUL, and the same is done here.
pub(super) fn unknown_command(cmd: &Command<'_>, w: &mut Writer<'_>) {
    let mut msg = Vec::with_capacity(160);
    msg.extend_from_slice(b"ERR unknown command '");
    msg.extend_from_slice(cmd.name());
    msg.extend_from_slice(b"', with args beginning with: ");

    let mut rendered = Vec::new();
    for arg in &cmd.args()[1..] {
        if rendered.len() >= 128 {
            break;
        }
        rendered.push(b'\'');
        let room = 128 - rendered.len();
        let mut take = arg.len().min(room);
        if let Some(nul) = arg[..take].iter().position(|&b| b == 0) {
            take = nul;
        }
        rendered.extend_from_slice(&arg[..take]);
        rendered.extend_from_slice(b"' ");
    }
    msg.extend_from_slice(&rendered);
    w.error(&msg);
}

// ── Helpers ──────────────────────────────────────────────────────────────

pub(super) fn eq(a: &[u8], b: &[u8]) -> bool {
    a.eq_ignore_ascii_case(b)
}

/// Equivalent of Redis `stringmatchlen`: `*`, `?`, `[...]`, `[^...]`, and backslash escapes.
pub(super) fn glob_match(pattern: &[u8], text: &[u8]) -> bool {
    let (mut pi, mut ti) = (0usize, 0usize);
    let mut star: Option<(usize, usize)> = None;

    while ti < text.len() {
        if pi < pattern.len() {
            match pattern[pi] {
                b'*' => {
                    star = Some((pi, ti));
                    pi += 1;
                    continue;
                }
                b'?' => {
                    pi += 1;
                    ti += 1;
                    continue;
                }
                b'[' => {
                    if let Some((true, next)) = match_class(pattern, pi, text[ti]) {
                        pi = next;
                        ti += 1;
                        continue;
                    }
                }
                b'\\' if pi + 1 < pattern.len() => {
                    if pattern[pi + 1] == text[ti] {
                        pi += 2;
                        ti += 1;
                        continue;
                    }
                }
                c if c == text[ti] => {
                    pi += 1;
                    ti += 1;
                    continue;
                }
                _ => {}
            }
        }
        if let Some((sp, st)) = star {
            pi = sp + 1;
            ti = st + 1;
            star = Some((sp, st + 1));
        } else {
            return false;
        }
    }

    while pi < pattern.len() && pattern[pi] == b'*' {
        pi += 1;
    }
    pi == pattern.len()
}

/// Parse `[...]`. Returns `(matched, index after the closing bracket)`; an unclosed class is treated as a literal `[`.
pub(super) fn match_class(pattern: &[u8], start: usize, c: u8) -> Option<(bool, usize)> {
    let mut i = start + 1;
    let negate = matches!(pattern.get(i), Some(b'^') | Some(b'!'));
    if negate {
        i += 1;
    }
    // `]` is a literal when it is the first character.
    let mut first = true;
    let mut hit = false;
    loop {
        let ch = *pattern.get(i)?;
        if ch == b']' && !first {
            return Some((hit != negate, i + 1));
        }
        first = false;
        let lo = if ch == b'\\' {
            i += 1;
            *pattern.get(i)?
        } else {
            ch
        };
        if pattern.get(i + 1) == Some(&b'-') && pattern.get(i + 2).is_some_and(|&end| end != b']') {
            let end = pattern[i + 2];
            if lo <= c && c <= end {
                hit = true;
            }
            i += 3;
        } else {
            if lo == c {
                hit = true;
            }
            i += 1;
        }
    }
}

/// Parse an unsigned cursor (decimal digits only).
pub(super) fn parse_u64(bytes: &[u8]) -> Option<u64> {
    if bytes.is_empty() {
        return None;
    }
    let mut v: u64 = 0;
    for &b in bytes {
        if !b.is_ascii_digit() {
            return None;
        }
        v = v.checked_mul(10)?.checked_add(u64::from(b - b'0'))?;
    }
    Some(v)
}

pub(super) fn fmt_u64(mut v: u64, buf: &mut [u8; 20]) -> &[u8] {
    let mut i = buf.len();
    loop {
        i -= 1;
        buf[i] = b'0' + (v % 10) as u8;
        v /= 10;
        if v == 0 {
            break;
        }
    }
    &buf[i..]
}

pub(super) fn parse_float(bytes: &[u8]) -> Option<f64> {
    std::str::from_utf8(bytes).ok()?.parse::<f64>().ok()
}

/// Parse a `CONFIG SET maxmemory` value; supports b/k/kb/m/mb/g/gb suffixes.
pub(super) fn parse_memory(bytes: &[u8]) -> Option<usize> {
    let s = std::str::from_utf8(bytes).ok()?;
    let split = s.find(|c: char| !c.is_ascii_digit()).unwrap_or(s.len());
    if split == 0 {
        return None;
    }
    let base: u64 = s[..split].parse().ok()?;
    let unit = s[split..].to_ascii_lowercase();
    let mult: u64 = match unit.as_str() {
        "" | "b" => 1,
        "k" => 1_000,
        "kb" => 1 << 10,
        "m" => 1_000_000,
        "mb" => 1 << 20,
        "g" => 1_000_000_000,
        "gb" => 1 << 30,
        _ => return None,
    };
    usize::try_from(base.checked_mul(mult)?).ok()
}

/// Integer parsing matching Redis `string2ll`: rejects `+1`, `01`, `-0`, and overflow.
pub fn parse_int(bytes: &[u8]) -> Option<i64> {
    if bytes.is_empty() {
        return None;
    }
    let (neg, digits) = match bytes[0] {
        b'-' => (true, &bytes[1..]),
        b'+' => return None,
        _ => (false, bytes),
    };
    if digits.is_empty() {
        return None;
    }
    if digits.len() > 1 && digits[0] == b'0' {
        return None;
    }
    if neg && digits[0] == b'0' {
        return None;
    }
    let mut v: u64 = 0;
    for &b in digits {
        if !b.is_ascii_digit() {
            return None;
        }
        v = v.checked_mul(10)?.checked_add(u64::from(b - b'0'))?;
    }
    if neg {
        if v > i64::MIN.unsigned_abs() {
            return None;
        }
        Some((v as i64).wrapping_neg())
    } else {
        i64::try_from(v).ok()
    }
}

/// Format an `i64` as decimal and return a borrowed slice (no allocation).
pub fn fmt_i64(v: i64, buf: &mut [u8; 20]) -> &[u8] {
    let mut i = buf.len();
    let neg = v < 0;
    let mut n = v.unsigned_abs();
    loop {
        i -= 1;
        buf[i] = b'0' + (n % 10) as u8;
        n /= 10;
        if n == 0 {
            break;
        }
    }
    if neg {
        i -= 1;
        buf[i] = b'-';
    }
    &buf[i..]
}

pub(super) fn wall_now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

/// Next slot index in reverse-binary order over `mask` (a power-of-two minus
/// one). Returns 0 after the last position of a full pass.
pub(super) fn reverse_binary_increment(v: usize, mask: usize) -> usize {
    let mask = mask as u64;
    let mut x = (v as u64) | !mask;
    x = x.reverse_bits();
    x = x.wrapping_add(1);
    x = x.reverse_bits();
    x as usize
}
