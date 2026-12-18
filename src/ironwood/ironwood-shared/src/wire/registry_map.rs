//! Canonical `/registry/v1/map` document, per-table descriptors, structural invariant checks,
//! compact JSON canonicalization, and 3-inclusive-confirmation freshness validation.

use serde::{Deserialize, Serialize};

use super::common::{is_publish_tick, TableState};
use crate::error::ProtocolError;
use crate::protocol::{
    hex32, running_hash_initial, sha256_bytes, SessionId, CONFIRMATION_DEPTH_BLOCKS,
    DATA_TABLE_ENTRIES_COUNT_MAX, PROFILE_ID, PROTOCOL_ID, PUBLISH_INTERVAL_BLOCKS,
};

/// Per-table entry in `/registry/v1/map`.
#[derive(Clone, Eq, PartialEq, Debug, Serialize, Deserialize)]
pub struct TableDescriptor {
    /// Zero-based contiguous table index.
    pub table_index: u32,
    /// Number of occupied PKI entries in this table (`1..=20,480`).
    pub entries_count: u32,
    /// Table lifecycle state (`open`, `closed`, or `final`).
    pub state: TableState,
    /// SHA-256 digest of the raw 32 MiB table bytes.
    #[serde(with = "hex32")]
    pub rows_sha256: [u8; 32],
    /// SHA-256 digest of the `45,056`-byte native P8 public setup blob.
    #[serde(with = "hex32")]
    pub public_sha256: [u8; 32],
    /// Content-addressed session identifier committing `(genesis_hash, table_index, rows_sha256,
    /// public_sha256)`.
    pub session_id: SessionId,
}

impl TableDescriptor {
    /// Constructs a validated [`TableDescriptor`] and computes its content-addressed
    /// [`SessionId`].
    ///
    /// Rejects `entries_count == 0`, `entries_count > 20,480`, full tables marked `Open`, and
    /// partial tables marked `Closed`/`Final`.
    pub fn new(
        genesis_hash: &[u8; 32],
        table_index: u32,
        entries_count: u32,
        state: TableState,
        rows_sha256: [u8; 32],
        public_sha256: [u8; 32],
    ) -> Result<Self, ProtocolError> {
        if entries_count == 0 || entries_count > DATA_TABLE_ENTRIES_COUNT_MAX {
            return Err(ProtocolError::InvalidTableEntriesCount { entries_count });
        }
        let is_full = entries_count == DATA_TABLE_ENTRIES_COUNT_MAX;
        if is_full && state == TableState::Open {
            return Err(ProtocolError::InvalidMapInvariant {
                reason: "full table cannot remain in open state",
            });
        }
        if !is_full && state != TableState::Open {
            return Err(ProtocolError::InvalidMapInvariant {
                reason: "partial table must be in open state",
            });
        }
        let session_id =
            SessionId::compute(genesis_hash, table_index, &rows_sha256, &public_sha256);
        Ok(Self {
            table_index,
            entries_count,
            state,
            rows_sha256,
            public_sha256,
            session_id,
        })
    }
}

/// Parameters for constructing a validated canonical [`RegistryMapDocument`].
#[derive(Clone, Eq, PartialEq, Debug)]
pub struct RegistryMapDocumentParams {
    /// Network label (e.g. `"mainnet"`, `"testnet"`, `"regtest"`).
    pub network: String,
    /// 32-byte genesis block hash scoping this registry.
    pub genesis_hash: [u8; 32],
    /// Protocol activation block height.
    pub activation_height: u32,
    /// Anchored block height aligned to `PUBLISH_INTERVAL_BLOCKS`.
    pub anchor_height: u32,
    /// Canonical block hash at `anchor_height`.
    pub anchor_hash: [u8; 32],
    /// Cumulative number of distinct registered keys across all tables.
    pub total_entries_count: u32,
    /// Sequential SHA-256 commitment across all registered key digests.
    pub running_hash: [u8; 32],
    /// Contiguous list of table descriptors ordered by `table_index`.
    pub tables: Vec<TableDescriptor>,
}

/// Alias matching the reference implementation naming.
pub type MapDocumentParams = RegistryMapDocumentParams;

/// Canonical `/registry/v1/map` document published unconditionally every 4 blocks.
#[derive(Clone, Eq, PartialEq, Debug, Serialize, Deserialize)]
pub struct RegistryMapDocument {
    /// Canonical protocol identifier (`"ironwood-registry-pir-v1"`).
    pub protocol: String,
    /// Canonical native P8 PIR profile identifier.
    pub profile: String,
    /// Active network identifier.
    pub network: String,
    /// 32-byte genesis block hash of the active Zcash network.
    #[serde(with = "hex32")]
    pub genesis_hash: [u8; 32],
    /// Registry activation height.
    pub activation_height: u32,
    /// Anchored height aligned to the 4-block publication tick.
    pub anchor_height: u32,
    /// Canonical block hash at `anchor_height`.
    #[serde(with = "hex32")]
    pub anchor_hash: [u8; 32],
    /// Total distinct keys indexed through `anchor_height`.
    pub total_entries_count: u32,
    /// Sequential running hash over all accepted key digests.
    #[serde(with = "hex32")]
    pub running_hash: [u8; 32],
    /// Contiguous table descriptors covering ranks `0..total_entries_count`.
    pub tables: Vec<TableDescriptor>,
}

/// Alias matching the reference implementation naming.
pub type MapDocument = RegistryMapDocument;

impl RegistryMapDocument {
    /// Builds a [`RegistryMapDocument`] with canonical `protocol`/`profile` identifiers and
    /// validates all structural invariants before returning.
    pub fn new(params: RegistryMapDocumentParams) -> Result<Self, ProtocolError> {
        let doc = Self {
            protocol: PROTOCOL_ID.to_owned(),
            profile: PROFILE_ID.to_owned(),
            network: params.network,
            genesis_hash: params.genesis_hash,
            activation_height: params.activation_height,
            anchor_height: params.anchor_height,
            anchor_hash: params.anchor_hash,
            total_entries_count: params.total_entries_count,
            running_hash: params.running_hash,
            tables: params.tables,
        };
        doc.validate_invariants()?;
        Ok(doc)
    }

    /// Returns the descriptor for `table_index` if present.
    pub fn table(&self, table_index: u32) -> Option<&TableDescriptor> {
        self.tables
            .get(table_index as usize)
            .filter(|desc| desc.table_index == table_index)
    }

    /// Validates all structural invariants: protocol/profile IDs, non-empty network, 4-block tick
    /// alignment, contiguous table ordering, entry count sum == `total_entries_count`, finality
    /// monotonicity, and content-addressed `session_id` commitments.
    pub fn validate_invariants(&self) -> Result<(), ProtocolError> {
        if self.protocol != PROTOCOL_ID {
            return Err(ProtocolError::InvalidMapInvariant {
                reason: "protocol identifier mismatch",
            });
        }
        if self.profile != PROFILE_ID {
            return Err(ProtocolError::InvalidMapInvariant {
                reason: "PIR profile identifier mismatch",
            });
        }
        if self.network.is_empty() {
            return Err(ProtocolError::InvalidMapInvariant {
                reason: "network identifier must not be empty",
            });
        }
        if !is_publish_tick(self.anchor_height, self.activation_height) {
            return Err(ProtocolError::InvalidMapInvariant {
                reason: "anchor_height is not aligned to PUBLISH_INTERVAL_BLOCKS",
            });
        }

        if self.total_entries_count == 0 {
            if !self.tables.is_empty() {
                return Err(ProtocolError::InvalidMapInvariant {
                    reason: "empty registry must publish zero tables",
                });
            }
            if self.running_hash != running_hash_initial() {
                return Err(ProtocolError::InvalidMapInvariant {
                    reason: "empty registry must have all-zero running_hash",
                });
            }
            return Ok(());
        }

        let expected_tables = self
            .total_entries_count
            .div_ceil(DATA_TABLE_ENTRIES_COUNT_MAX);
        if self.tables.len() != expected_tables as usize {
            return Err(ProtocolError::InvalidMapInvariant {
                reason: "table count does not match total_entries_count geometry",
            });
        }

        let mut summed_entries: u32 = 0;
        let mut saw_non_final = false;
        for (idx_usize, table) in self.tables.iter().enumerate() {
            let idx = idx_usize as u32;
            let is_last = idx + 1 == expected_tables;
            self.validate_single_table(table, idx, is_last, saw_non_final)?;
            if !table.state.is_final() {
                saw_non_final = true;
            }
            summed_entries = summed_entries.checked_add(table.entries_count).ok_or(
                ProtocolError::InvalidMapInvariant {
                    reason: "sum of table entries_count overflowed u32",
                },
            )?;
        }

        if summed_entries != self.total_entries_count {
            return Err(ProtocolError::InvalidMapInvariant {
                reason: "sum of table entries_count does not equal total_entries_count",
            });
        }
        Ok(())
    }

    fn validate_single_table(
        &self,
        table: &TableDescriptor,
        expected_index: u32,
        is_last: bool,
        saw_non_final: bool,
    ) -> Result<(), ProtocolError> {
        if table.table_index != expected_index {
            return Err(ProtocolError::InvalidMapInvariant {
                reason: "tables must be strictly ordered by contiguous table_index",
            });
        }
        if table.entries_count == 0 || table.entries_count > DATA_TABLE_ENTRIES_COUNT_MAX {
            return Err(ProtocolError::InvalidMapInvariant {
                reason: "table entries_count out of valid range 1..=20480",
            });
        }
        if !is_last && table.entries_count != DATA_TABLE_ENTRIES_COUNT_MAX {
            return Err(ProtocolError::InvalidMapInvariant {
                reason: "non-trailing table must be completely full",
            });
        }
        let is_full = table.entries_count == DATA_TABLE_ENTRIES_COUNT_MAX;
        if is_full && table.state == TableState::Open {
            return Err(ProtocolError::InvalidMapInvariant {
                reason: "full table cannot remain in open state",
            });
        }
        if !is_full && table.state != TableState::Open {
            return Err(ProtocolError::InvalidMapInvariant {
                reason: "partial table must be in open state",
            });
        }
        if saw_non_final && table.state.is_final() {
            return Err(ProtocolError::InvalidMapInvariant {
                reason: "final table cannot follow a non-final earlier table",
            });
        }
        let expected_session = SessionId::compute(
            &self.genesis_hash,
            table.table_index,
            &table.rows_sha256,
            &table.public_sha256,
        );
        if table.session_id != expected_session {
            return Err(ProtocolError::InvalidMapInvariant {
                reason: "table session_id does not match content-addressed hash",
            });
        }
        Ok(())
    }

    /// Verifies `genesis_hash`, `anchor_hash`, and 3-inclusive-confirmation (`tip - 2`) 4-block
    /// tick freshness against an independently trusted chain view.
    pub fn validate_freshness(
        &self,
        tip_height: u32,
        expected_genesis_hash: &[u8; 32],
        expected_anchor_hash: &[u8; 32],
    ) -> Result<(), ProtocolError> {
        self.validate_invariants()?;
        if self.genesis_hash != *expected_genesis_hash {
            return Err(ProtocolError::MapFreshnessError {
                reason: "genesis_hash does not match expected network",
            });
        }
        if self.anchor_hash != *expected_anchor_hash {
            return Err(ProtocolError::MapFreshnessError {
                reason: "anchor_hash does not match independent chain view",
            });
        }
        let raw_anchor = tip_height.checked_sub(CONFIRMATION_DEPTH_BLOCKS).ok_or(
            ProtocolError::MapFreshnessError {
                reason: "chain tip_height is below CONFIRMATION_DEPTH_BLOCKS",
            },
        )?;
        if self.anchor_height > raw_anchor {
            return Err(ProtocolError::MapFreshnessError {
                reason: "map anchor_height exceeds tip - CONFIRMATION_DEPTH_BLOCKS (3 inclusive confirmations required)",
            });
        }
        let lag_blocks = raw_anchor - self.anchor_height;
        if lag_blocks > PUBLISH_INTERVAL_BLOCKS {
            return Err(ProtocolError::MapFreshnessError {
                reason: "map anchor_height is stale by more than one PUBLISH_INTERVAL_BLOCKS tick",
            });
        }
        Ok(())
    }

    /// Serializes this map into compact canonical JSON (no whitespace) after verifying invariants.
    pub fn to_canonical_json(&self) -> Result<Vec<u8>, ProtocolError> {
        self.validate_invariants()?;
        serde_json::to_vec(self).map_err(|err| ProtocolError::InvalidMapJson {
            reason: err.to_string(),
        })
    }

    /// Serializes this map into compact canonical JSON and computes its `X-Map-Sha256` digest.
    pub fn to_canonical_json_with_sha256(&self) -> Result<(Vec<u8>, [u8; 32]), ProtocolError> {
        let bytes = self.to_canonical_json()?;
        let sha256 = sha256_bytes(&bytes);
        Ok((bytes, sha256))
    }

    /// Parses canonical JSON, optionally verifies `X-Map-Sha256`, checks canonical round-trip
    /// byte identity, and validates all map invariants.
    pub fn from_canonical_json(
        bytes: &[u8],
        expected_sha256: Option<&[u8; 32]>,
    ) -> Result<Self, ProtocolError> {
        if let Some(expected) = expected_sha256 {
            if sha256_bytes(bytes) != *expected {
                return Err(ProtocolError::InvalidMapJson {
                    reason: "X-Map-Sha256 header mismatch".to_owned(),
                });
            }
        }
        let parsed: Self =
            serde_json::from_slice(bytes).map_err(|err| ProtocolError::InvalidMapJson {
                reason: err.to_string(),
            })?;
        parsed.validate_invariants()?;
        let reencoded = parsed.to_canonical_json()?;
        if reencoded != bytes {
            return Err(ProtocolError::InvalidMapJson {
                reason: "map JSON is not in compact canonical form".to_owned(),
            });
        }
        Ok(parsed)
    }
}
