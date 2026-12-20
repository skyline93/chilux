//! Differential testing against a real `redis-server`.
//!
//! The same command sequence is sent to Redis and to chilux, and the replies are
//! compared byte for byte. This crate currently provides only the comparison
//! primitive and the mismatch type; the driver (which needs mio to connect to
//! both servers) is not implemented yet.

#![deny(unsafe_op_in_unsafe_fn)]
#![warn(missing_docs)]

/// Description of a mismatch between two replies.
///
/// Only the snippet around the mismatch is kept, so a 10 MB reply does not end up
/// in the log in full.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Mismatch {
    /// Index of the first differing byte; when lengths differ but the prefix
    /// matches, this is the length of the shorter side.
    pub offset: usize,
    /// Snippet from the expected value around that position.
    pub expected: Vec<u8>,
    /// Snippet from the actual value around that position.
    pub actual: Vec<u8>,
}

/// Maximum length of the snippet kept for a mismatch.
const SNIPPET: usize = 64;

/// Compare two byte replies.
///
/// Returns `None` when they are completely identical (length included).
pub fn compare(expected: &[u8], actual: &[u8]) -> Option<Mismatch> {
    if expected == actual {
        return None;
    }

    let offset = expected
        .iter()
        .zip(actual.iter())
        .position(|(a, b)| a != b)
        .unwrap_or_else(|| expected.len().min(actual.len()));

    let end = |len: usize| (offset + SNIPPET).min(len);
    Some(Mismatch {
        offset,
        expected: expected[offset.min(expected.len())..end(expected.len())].to_vec(),
        actual: actual[offset.min(actual.len())..end(actual.len())].to_vec(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn identical_replies_match() {
        assert_eq!(compare(b"+OK\r\n", b"+OK\r\n"), None);
    }

    #[test]
    fn first_difference_is_reported() {
        let m = compare(b"+OK\r\n", b"+NO\r\n").unwrap();
        assert_eq!(m.offset, 1);
        assert_eq!(m.expected, b"OK\r\n");
        assert_eq!(m.actual, b"NO\r\n");
    }

    #[test]
    fn length_difference_reports_the_shorter_end() {
        let m = compare(b"$5\r\nhello\r\n", b"$5\r\nhell\r\n").unwrap();
        assert_eq!(m.offset, 8);
    }

    #[test]
    fn snippets_are_bounded() {
        let long_a = vec![b'a'; 4096];
        let long_b = vec![b'b'; 4096];
        let m = compare(&long_a, &long_b).unwrap();
        assert_eq!(m.offset, 0);
        assert_eq!(m.expected.len(), SNIPPET);
        assert_eq!(m.actual.len(), SNIPPET);
    }
}
