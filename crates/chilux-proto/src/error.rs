use core::fmt;

/// Errors from the parsing stage.
///
/// The connection layer decides the consequence of every protocol error (usually
/// writing an `-ERR` reply and then disconnecting); this crate never panics.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ParseError {
    /// The input is not valid RESP: unknown type byte, missing CRLF, non-numeric
    /// length field, and so on.
    Protocol(String),
    /// A single element exceeded its limit; guards against memory-amplification attacks.
    TooLarge {
        /// The offending object, e.g. `"bulk"` / `"array"`.
        what: &'static str,
        /// The allowed limit.
        limit: usize,
    },
    /// Nesting depth exceeded its limit (RESP does not theoretically allow nesting;
    /// retained for defensive checks).
    TooDeep {
        /// The maximum allowed depth.
        limit: usize,
    },
    /// This path is not implemented yet.
    Unimplemented,
}

impl fmt::Display for ParseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Protocol(msg) => write!(f, "protocol error: {msg}"),
            Self::TooLarge { what, limit } => write!(f, "{what} exceeds limit of {limit}"),
            Self::TooDeep { limit } => write!(f, "nesting exceeds limit of {limit}"),
            Self::Unimplemented => write!(f, "parser not implemented yet"),
        }
    }
}

impl core::error::Error for ParseError {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn display_is_stable() {
        assert_eq!(
            ParseError::Protocol("bad type byte".into()).to_string(),
            "protocol error: bad type byte"
        );
        assert_eq!(
            ParseError::TooLarge {
                what: "bulk",
                limit: 512
            }
            .to_string(),
            "bulk exceeds limit of 512"
        );
    }
}
