use core::fmt;
use core::str::FromStr;

/// Memory eviction policy; names match Redis's `maxmemory-policy`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum EvictionPolicy {
    /// No eviction; return an OOM error once full.
    #[default]
    NoEviction,
    /// Evict among all keys using sampled LRU.
    AllKeysLru,
    /// Evict randomly among all keys.
    AllKeysRandom,
    /// Evict among keys with an expiry using sampled LRU.
    VolatileLru,
    /// Evict randomly among keys with an expiry.
    VolatileRandom,
    /// Evict among keys with an expiry, preferring the earliest expiry.
    VolatileTtl,
}

impl EvictionPolicy {
    /// The name used in Redis configuration.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::NoEviction => "noeviction",
            Self::AllKeysLru => "allkeys-lru",
            Self::AllKeysRandom => "allkeys-random",
            Self::VolatileLru => "volatile-lru",
            Self::VolatileRandom => "volatile-random",
            Self::VolatileTtl => "volatile-ttl",
        }
    }

    /// Whether only keys with a TTL are considered.
    pub const fn is_volatile(self) -> bool {
        matches!(
            self,
            Self::VolatileLru | Self::VolatileRandom | Self::VolatileTtl
        )
    }

    /// Compact encoding for atomic config fields.
    pub const fn as_u8(self) -> u8 {
        match self {
            Self::NoEviction => 0,
            Self::AllKeysLru => 1,
            Self::AllKeysRandom => 2,
            Self::VolatileLru => 3,
            Self::VolatileRandom => 4,
            Self::VolatileTtl => 5,
        }
    }

    /// Decode a value produced by [`EvictionPolicy::as_u8`].
    pub const fn from_u8(value: u8) -> Option<Self> {
        match value {
            0 => Some(Self::NoEviction),
            1 => Some(Self::AllKeysLru),
            2 => Some(Self::AllKeysRandom),
            3 => Some(Self::VolatileLru),
            4 => Some(Self::VolatileRandom),
            5 => Some(Self::VolatileTtl),
            _ => None,
        }
    }
}

impl fmt::Display for EvictionPolicy {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Failed to parse a policy name.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnknownPolicy(pub String);

impl fmt::Display for UnknownPolicy {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "unknown maxmemory-policy: {}", self.0)
    }
}

impl core::error::Error for UnknownPolicy {}

impl FromStr for EvictionPolicy {
    type Err = UnknownPolicy;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_ascii_lowercase().as_str() {
            "noeviction" => Ok(Self::NoEviction),
            "allkeys-lru" => Ok(Self::AllKeysLru),
            "allkeys-random" => Ok(Self::AllKeysRandom),
            "volatile-lru" => Ok(Self::VolatileLru),
            "volatile-random" => Ok(Self::VolatileRandom),
            "volatile-ttl" => Ok(Self::VolatileTtl),
            other => Err(UnknownPolicy(other.to_owned())),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trips_through_str() {
        for p in [
            EvictionPolicy::NoEviction,
            EvictionPolicy::AllKeysLru,
            EvictionPolicy::AllKeysRandom,
            EvictionPolicy::VolatileLru,
            EvictionPolicy::VolatileRandom,
            EvictionPolicy::VolatileTtl,
        ] {
            assert_eq!(EvictionPolicy::from_str(p.as_str()), Ok(p));
        }
    }

    #[test]
    fn unknown_policy_is_rejected() {
        assert!(EvictionPolicy::from_str("allkeys-fifo").is_err());
    }

    #[test]
    fn volatile_set_is_correct() {
        assert!(EvictionPolicy::VolatileLru.is_volatile());
        assert!(EvictionPolicy::VolatileTtl.is_volatile());
        assert!(!EvictionPolicy::AllKeysLru.is_volatile());
        assert!(!EvictionPolicy::NoEviction.is_volatile());
    }
}
