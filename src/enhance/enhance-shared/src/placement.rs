//! Pure worker placement policy and memory constants. Publication planning and
//! durable ledger state belong to the publisher.
use serde::{Deserialize, Serialize};

pub const MIB: u64 = 1024 * 1024;
pub const RESIDENT_LIMIT: u64 = 7 * 1024 * MIB - 512 * MIB;
pub const OVERHEAD: u64 = 728 * MIB;

/// Versioned deployment policy. Six or seven sealed shards match the 7 GiB
/// reference worker profile; larger values up to `MAX_QUERY_SHARDS` are
/// permitted for higher-memory hosts and scale the resident budget accordingly.
#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct PlacementPolicy {
    pub sealed_shards: usize,
}
impl Default for PlacementPolicy {
    fn default() -> Self {
        Self { sealed_shards: 6 }
    }
}
impl PlacementPolicy {
    pub fn validate(self) -> Result<(), String> {
        let max = crate::protocol::MAX_QUERY_SHARDS as usize;
        if !(6..=max).contains(&self.sealed_shards) {
            return Err(format!("sealed shard limit must be between 6 and {max}"));
        }
        Ok(())
    }
    pub fn limit(self, active: bool) -> usize {
        if self.sealed_shards <= 7 {
            if active {
                5
            } else {
                self.sealed_shards
            }
        } else {
            self.sealed_shards
        }
    }
    /// Resident memory budget for this placement policy. Preserves the
    /// reference [`RESIDENT_LIMIT`] for six or seven sealed shards and scales
    /// proportionally for larger hosts.
    pub fn resident_limit(self) -> u64 {
        if self.sealed_shards <= 7 {
            RESIDENT_LIMIT
        } else {
            (self.sealed_shards as u64) * 1024 * MIB + 2 * 1024 * MIB
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn placement_policy_preserves_reference_and_scales_above_seven() {
        assert!(PlacementPolicy { sealed_shards: 5 }.validate().is_err());
        assert!(PlacementPolicy { sealed_shards: 6 }.validate().is_ok());
        assert_eq!(PlacementPolicy { sealed_shards: 6 }.limit(true), 5);
        assert_eq!(
            PlacementPolicy { sealed_shards: 6 }.resident_limit(),
            RESIDENT_LIMIT
        );
        assert!(PlacementPolicy { sealed_shards: 16 }.validate().is_ok());
        assert_eq!(PlacementPolicy { sealed_shards: 16 }.limit(true), 16);
        assert!(PlacementPolicy { sealed_shards: 16 }.resident_limit() > RESIDENT_LIMIT);
        assert!(PlacementPolicy { sealed_shards: 25 }.validate().is_err());
    }
}
