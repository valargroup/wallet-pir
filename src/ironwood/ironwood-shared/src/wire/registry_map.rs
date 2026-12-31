//! Canonical `/registry/v1/map` Head + Chunks documents, per-table descriptors,
//! `GET /registry/v1/rank/:digest` response, sorted 36-byte rank-index helpers,
//! structural invariant checks, and tick-aligned freshness validation.

use serde::{Deserialize, Serialize};

use super::common::{is_publish_tick, latest_publish_anchor, vec_hex32, TableState};
use crate::error::ProtocolError;
use crate::protocol::{
    hex32, running_hash_initial, sha256_bytes, KeyDigest, SessionId, DATA_TABLE_ENTRIES_COUNT_MAX,
    DIGEST_BYTES, MAP_CHUNK_DESCRIPTORS_MAX, MAP_DOCUMENT_BYTES_MAX, PROFILE_ID, PROTOCOL_ID,
    PUBLISH_INTERVAL_BLOCKS, REGISTRY_RANK_INDEX_RECORD_BYTES,
};

/// Maximum total PKI registry capacity (`2^32` distinct keys = `209,716` tables).
pub const REGISTRY_MAX_TOTAL_ENTRIES: u64 = 1u64 << 32;

/// Response body returned by `GET /registry/v1/rank/:digest` (Option 7A).
///
/// Wallets MUST follow this lookup with a private PIR query for the returned `rank_index`
/// and verify `entry.ek == own_ek` before advertising the short receiver.
#[derive(Clone, Eq, PartialEq, Debug, Serialize, Deserialize)]
pub struct RankLookupResponse {
    /// Queried 32-byte network-separated key digest.
    #[serde(with = "hex32")]
    pub digest: [u8; 32],
    /// Canonical zero-based registration rank (`table_index * 20,480 + local_rank`).
    pub rank_index: u32,
    /// Table index holding `rank_index` (`rank_index / 20,480`).
    pub table_index: u32,
    /// Active map anchor block height at which this rank is confirmed.
    pub anchor_height: u32,
    /// Active map anchor block hash at `anchor_height`.
    #[serde(with = "hex32")]
    pub anchor_hash: [u8; 32],
}

/// Encodes sorted `(digest(32) || rank_index(u32 LE))` 36-byte records for binary search.
pub fn encode_rank_index(entries: &[(KeyDigest, u32)]) -> Vec<u8> {
    let mut sorted: Vec<([u8; 32], u32)> = entries
        .iter()
        .map(|(digest, rank)| (*digest.as_bytes(), *rank))
        .collect();
    sorted.sort_unstable_by_key(|(digest, _)| *digest);
    let rec_len = REGISTRY_RANK_INDEX_RECORD_BYTES as usize;
    let mut out = Vec::with_capacity(sorted.len() * rec_len);
    for (digest, rank) in sorted {
        out.extend_from_slice(&digest);
        out.extend_from_slice(&rank.to_le_bytes());
    }
    out
}

/// Binary-searches a canonical sorted 36-byte rank index buffer for `digest`.
pub fn lookup_rank_in_index(index_bytes: &[u8], digest: &[u8; 32]) -> Option<u32> {
    let rec_len = REGISTRY_RANK_INDEX_RECORD_BYTES as usize;
    if !index_bytes.len().is_multiple_of(rec_len) {
        return None;
    }
    let count = index_bytes.len() / rec_len;
    let mut lo = 0usize;
    let mut hi = count;
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        let start = mid * rec_len;
        let key = &index_bytes[start..start + DIGEST_BYTES as usize];
        match key.cmp(digest.as_slice()) {
            std::cmp::Ordering::Equal => {
                let rank_bytes: [u8; 4] = index_bytes
                    [start + DIGEST_BYTES as usize..start + rec_len]
                    .try_into()
                    .expect("4-byte rank");
                return Some(u32::from_le_bytes(rank_bytes));
            }
            std::cmp::Ordering::Less => lo = mid + 1,
            std::cmp::Ordering::Greater => hi = mid,
        }
    }
    None
}

/// Per-table entry in `/registry/v1/map` and `/registry/v1/map/chunks/:chunk_id`.
///
/// Field declaration order defines the canonical JSON key order:
/// `table_index`, `entries_count`, `state`, `rows_sha256`, `public_sha256`, `session_id`.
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
    /// Content-addressed session identifier committing `(PROTOCOL_ID, genesis_hash, table_index,
    /// rows_sha256, public_sha256)`.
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

/// Immutable numbered chunk served at `GET /registry/v1/map/chunks/:chunk_id`.
///
/// Field declaration order defines the canonical JSON key order:
/// `protocol`, `genesis_hash`, `chunk_id`, `chunk_size`, `tables`.
#[derive(Clone, Eq, PartialEq, Debug, Serialize, Deserialize)]
pub struct RegistryMapChunkDocument {
    /// Canonical protocol identifier (`"ironwood-registry-pir-v1"`).
    pub protocol: String,
    /// 32-byte genesis block hash of the active Zcash network.
    #[serde(with = "hex32")]
    pub genesis_hash: [u8; 32],
    /// Zero-based chunk index (`chunk_id * chunk_size` = first `table_index`).
    pub chunk_id: u32,
    /// Maximum table descriptors per chunk (`MAP_CHUNK_DESCRIPTORS_MAX = 256`).
    pub chunk_size: u32,
    /// Contiguous slice of table descriptors in this chunk.
    pub tables: Vec<TableDescriptor>,
}

impl RegistryMapChunkDocument {
    /// Serializes this chunk to compact canonical JSON and returns `(bytes, sha256)`.
    pub fn to_canonical_json_with_sha256(&self) -> Result<(Vec<u8>, [u8; 32]), ProtocolError> {
        let bytes = serde_json::to_vec(self).map_err(|err| ProtocolError::InvalidMapJson {
            reason: err.to_string(),
        })?;
        let digest = sha256_bytes(&bytes);
        Ok((bytes, digest))
    }

    /// Parses and validates a chunk JSON document against an expected SHA-256 digest from the map head.
    pub fn from_canonical_json(
        bytes: &[u8],
        expected_sha256: &[u8; 32],
        expected_genesis_hash: &[u8; 32],
        expected_chunk_id: u32,
        total_entries_count: u64,
    ) -> Result<Self, ProtocolError> {
        if bytes.len() > MAP_DOCUMENT_BYTES_MAX as usize {
            return Err(ProtocolError::InvalidMapJson {
                reason: "registry map chunk exceeds MAP_DOCUMENT_BYTES_MAX".to_owned(),
            });
        }
        if sha256_bytes(bytes) != *expected_sha256 {
            return Err(ProtocolError::InvalidMapJson {
                reason: "registry map chunk sha256 mismatch".to_owned(),
            });
        }
        let doc: Self =
            serde_json::from_slice(bytes).map_err(|err| ProtocolError::InvalidMapJson {
                reason: err.to_string(),
            })?;
        if doc.protocol != PROTOCOL_ID {
            return Err(ProtocolError::InvalidMapInvariant {
                reason: "registry chunk protocol identifier mismatch",
            });
        }
        if doc.genesis_hash != *expected_genesis_hash {
            return Err(ProtocolError::InvalidMapInvariant {
                reason: "registry chunk genesis_hash mismatch",
            });
        }
        if doc.chunk_id != expected_chunk_id || doc.chunk_size != MAP_CHUNK_DESCRIPTORS_MAX {
            return Err(ProtocolError::InvalidMapInvariant {
                reason: "registry chunk id or size mismatch",
            });
        }
        if doc.tables.is_empty() || doc.tables.len() > MAP_CHUNK_DESCRIPTORS_MAX as usize {
            return Err(ProtocolError::InvalidMapInvariant {
                reason: "registry chunk tables count out of range",
            });
        }
        let expected_total_tables =
            total_entries_count.div_ceil(u64::from(DATA_TABLE_ENTRIES_COUNT_MAX));
        let base_idx = u64::from(expected_chunk_id) * u64::from(MAP_CHUNK_DESCRIPTORS_MAX);
        let mut saw_non_final = false;
        for (i, table) in doc.tables.iter().enumerate() {
            let expected_index = base_idx + i as u64;
            let is_last = expected_index + 1 == expected_total_tables;
            validate_single_table(
                expected_genesis_hash,
                table,
                expected_index as u32,
                is_last,
                saw_non_final,
            )?;
            if !table.state.is_final() {
                saw_non_final = true;
            }
        }
        let (reencoded, _) = doc.to_canonical_json_with_sha256()?;
        if reencoded != bytes {
            return Err(ProtocolError::InvalidMapJson {
                reason: "registry map chunk JSON is not in compact canonical form".to_owned(),
            });
        }
        Ok(doc)
    }
}

/// Parameters for constructing a validated canonical [`RegistryMapDocument`] (and optional chunks).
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
    /// Cumulative number of distinct registered keys across all tables (`u64`, up to `2^32`).
    pub total_entries_count: u64,
    /// Sequential SHA-256 commitment across all registered key digests.
    pub running_hash: [u8; 32],
    /// Contiguous list of table descriptors ordered by `table_index`.
    pub tables: Vec<TableDescriptor>,
}

/// Alias matching the reference implementation naming.
pub type MapDocumentParams = RegistryMapDocumentParams;

/// Canonical `/registry/v1/map` Head JSON document published unconditionally every 4 blocks.
///
/// Field declaration order defines the canonical JSON key order:
/// `protocol`, `profile`, `network`, `genesis_hash`, `activation_height`, `anchor_height`,
/// `anchor_hash`, `total_entries_count`, `running_hash`, `chunk_size`, `chunks_count`,
/// `chunk_sha256s`, `tail_chunk_id`, `tables`.
#[derive(Clone, Eq, PartialEq, Debug, Serialize, Deserialize)]
pub struct RegistryMapDocument {
    /// Canonical protocol identifier (`"ironwood-registry-pir-v1"`).
    pub protocol: String,
    /// PIR profile identifier (`PROFILE_ID` for native P8, `MOCK_PROFILE_ID` for mock).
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
    /// Total distinct keys indexed through `anchor_height` (`u64`, up to `2^32`).
    pub total_entries_count: u64,
    /// Sequential running hash over all accepted key digests.
    #[serde(with = "hex32")]
    pub running_hash: [u8; 32],
    /// Number of table descriptors per map chunk (`MAP_CHUNK_DESCRIPTORS_MAX = 256`).
    pub chunk_size: u32,
    /// Total number of chunks covering ranks `0..total_entries_count`.
    pub chunks_count: u32,
    /// Ordered SHA-256 digests of every canonical chunk JSON (`chunk_id = 0..chunks_count`).
    #[serde(with = "vec_hex32")]
    pub chunk_sha256s: Vec<[u8; 32]>,
    /// Index of the tail chunk embedded inline in `tables` (`None` iff `chunks_count == 0`).
    pub tail_chunk_id: Option<u32>,
    /// Inline tail chunk table descriptors (at most `256`, empty iff `chunks_count == 0`).
    pub tables: Vec<TableDescriptor>,
}

/// Alias matching the reference implementation naming.
pub type MapDocument = RegistryMapDocument;

/// Serialized Registry map chunk paired with its canonical JSON bytes and SHA-256 digest.
pub type SerializedRegistryMapChunk = (RegistryMapChunkDocument, Vec<u8>, [u8; 32]);

/// Builds a canonical [`RegistryMapDocument`] head plus all serialized chunk documents.
pub fn build_registry_map_and_chunks(
    params: RegistryMapDocumentParams,
    profile: &str,
) -> Result<(RegistryMapDocument, Vec<SerializedRegistryMapChunk>), ProtocolError> {
    let chunk_size = MAP_CHUNK_DESCRIPTORS_MAX;
    let mut chunks = Vec::new();
    let mut chunk_sha256s = Vec::new();

    if !params.tables.is_empty() {
        for (chunk_idx, slice) in params.tables.chunks(chunk_size as usize).enumerate() {
            let chunk = RegistryMapChunkDocument {
                protocol: PROTOCOL_ID.to_owned(),
                genesis_hash: params.genesis_hash,
                chunk_id: chunk_idx as u32,
                chunk_size,
                tables: slice.to_vec(),
            };
            let (bytes, sha) = chunk.to_canonical_json_with_sha256()?;
            chunk_sha256s.push(sha);
            chunks.push((chunk, bytes, sha));
        }
    }

    let chunks_count = chunks.len() as u32;
    let tail_chunk_id = chunks_count.checked_sub(1);
    let tail_tables = chunks
        .last()
        .map(|(chunk, _, _)| chunk.tables.clone())
        .unwrap_or_default();

    let doc = RegistryMapDocument {
        protocol: PROTOCOL_ID.to_owned(),
        profile: profile.to_owned(),
        network: params.network,
        genesis_hash: params.genesis_hash,
        activation_height: params.activation_height,
        anchor_height: params.anchor_height,
        anchor_hash: params.anchor_hash,
        total_entries_count: params.total_entries_count,
        running_hash: params.running_hash,
        chunk_size,
        chunks_count,
        chunk_sha256s,
        tail_chunk_id,
        tables: tail_tables,
    };
    doc.validate_invariants_for_profile(profile)?;

    if chunks_count > 1 {
        validate_registry_table_sequence(
            &params.genesis_hash,
            params.total_entries_count,
            &params.tables,
        )?;
    }

    Ok((doc, chunks))
}

/// Validates full-history Registry table contiguity, fullness, finality monotonicity,
/// and aggregate entry count across all map chunks.
pub(crate) fn validate_registry_table_sequence(
    genesis_hash: &[u8; 32],
    total_entries_count: u64,
    tables: &[TableDescriptor],
) -> Result<(), ProtocolError> {
    let mut saw_non_final = false;
    let mut sum = 0u64;
    for (idx, table) in tables.iter().enumerate() {
        let is_last = idx + 1 == tables.len();
        validate_single_table(genesis_hash, table, idx as u32, is_last, saw_non_final)?;
        if !table.state.is_final() {
            saw_non_final = true;
        }
        sum += u64::from(table.entries_count);
    }
    if sum != total_entries_count {
        return Err(ProtocolError::InvalidMapInvariant {
            reason: "sum of registry tables entries_count != total_entries_count",
        });
    }
    Ok(())
}

fn validate_single_table(
    genesis_hash: &[u8; 32],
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
        genesis_hash,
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

impl RegistryMapDocument {
    /// Builds a canonical production [`RegistryMapDocument`] (`PROFILE_ID`).
    pub fn new(params: RegistryMapDocumentParams) -> Result<Self, ProtocolError> {
        Self::new_with_profile(params, PROFILE_ID)
    }

    /// Builds a canonical [`RegistryMapDocument`] tagged with an explicit `profile` identifier.
    pub fn new_with_profile(
        params: RegistryMapDocumentParams,
        profile: &str,
    ) -> Result<Self, ProtocolError> {
        let (doc, _) = build_registry_map_and_chunks(params, profile)?;
        Ok(doc)
    }

    /// Returns the descriptor for `table_index` if present in the inline tail chunk.
    pub fn table(&self, table_index: u32) -> Option<&TableDescriptor> {
        self.tables
            .iter()
            .find(|desc| desc.table_index == table_index)
    }

    /// Validates all structural invariants enforcing the production native P8 [`PROFILE_ID`].
    pub fn validate_invariants(&self) -> Result<(), ProtocolError> {
        self.validate_invariants_for_profile(PROFILE_ID)
    }

    /// Validates all structural invariants enforcing `expected_profile`.
    pub fn validate_invariants_for_profile(
        &self,
        expected_profile: &str,
    ) -> Result<(), ProtocolError> {
        if self.protocol != PROTOCOL_ID {
            return Err(ProtocolError::InvalidMapInvariant {
                reason: "protocol identifier mismatch",
            });
        }
        if self.profile != expected_profile {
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
        if self.total_entries_count > REGISTRY_MAX_TOTAL_ENTRIES {
            return Err(ProtocolError::InvalidMapInvariant {
                reason: "total_entries_count exceeds 2^32",
            });
        }
        if self.chunk_size != MAP_CHUNK_DESCRIPTORS_MAX {
            return Err(ProtocolError::InvalidMapInvariant {
                reason: "registry chunk_size mismatch",
            });
        }
        if self.chunk_sha256s.len() != self.chunks_count as usize {
            return Err(ProtocolError::InvalidMapInvariant {
                reason: "registry chunk_sha256s length != chunks_count",
            });
        }

        if self.total_entries_count == 0 {
            if self.chunks_count != 0 || self.tail_chunk_id.is_some() || !self.tables.is_empty() {
                return Err(ProtocolError::InvalidMapInvariant {
                    reason: "empty registry must publish zero chunks and tables",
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
            .div_ceil(u64::from(DATA_TABLE_ENTRIES_COUNT_MAX));
        let expected_chunks = expected_tables.div_ceil(u64::from(MAP_CHUNK_DESCRIPTORS_MAX)) as u32;
        if self.chunks_count != expected_chunks {
            return Err(ProtocolError::InvalidMapInvariant {
                reason: "registry chunks_count does not match total_entries_count geometry",
            });
        }
        let tail_id = expected_chunks - 1;
        if self.tail_chunk_id != Some(tail_id) {
            return Err(ProtocolError::InvalidMapInvariant {
                reason: "registry tail_chunk_id must equal chunks_count - 1",
            });
        }
        let base_table = u64::from(tail_id) * u64::from(MAP_CHUNK_DESCRIPTORS_MAX);
        let expected_tail_len = (expected_tables - base_table) as usize;
        if self.tables.len() != expected_tail_len {
            return Err(ProtocolError::InvalidMapInvariant {
                reason: "registry tail tables count does not match total_entries_count geometry",
            });
        }

        let mut tail_sum: u64 = 0;
        let mut saw_non_final = false;
        for (idx_usize, table) in self.tables.iter().enumerate() {
            let expected_index = (base_table + idx_usize as u64) as u32;
            let is_last = base_table + idx_usize as u64 + 1 == expected_tables;
            validate_single_table(
                &self.genesis_hash,
                table,
                expected_index,
                is_last,
                saw_non_final,
            )?;
            if !table.state.is_final() {
                saw_non_final = true;
            }
            tail_sum += u64::from(table.entries_count);
        }

        let full_prior_entries = base_table * u64::from(DATA_TABLE_ENTRIES_COUNT_MAX);
        if full_prior_entries + tail_sum != self.total_entries_count {
            return Err(ProtocolError::InvalidMapInvariant {
                reason: "sum of registry entries_count does not equal total_entries_count",
            });
        }

        let tail_chunk = RegistryMapChunkDocument {
            protocol: PROTOCOL_ID.to_owned(),
            genesis_hash: self.genesis_hash,
            chunk_id: tail_id,
            chunk_size: self.chunk_size,
            tables: self.tables.clone(),
        };
        let (_, tail_sha) = tail_chunk.to_canonical_json_with_sha256()?;
        if tail_sha != self.chunk_sha256s[tail_id as usize] {
            return Err(ProtocolError::InvalidMapInvariant {
                reason: "registry tail chunk digest does not match chunk_sha256s",
            });
        }
        Ok(())
    }

    /// Verifies `genesis_hash`, `anchor_hash`, and tick-aligned 3-inclusive-confirmation
    /// freshness against an independently trusted chain view (allows 0 or 1 tick behind
    /// `latest_publish_anchor(tip_height, activation_height)`).
    pub fn validate_freshness(
        &self,
        tip_height: u32,
        expected_genesis_hash: &[u8; 32],
        expected_anchor_hash: &[u8; 32],
    ) -> Result<(), ProtocolError> {
        self.validate_freshness_for_profile(
            tip_height,
            expected_genesis_hash,
            expected_anchor_hash,
            PROFILE_ID,
        )
    }

    /// Verifies freshness and invariants enforcing `expected_profile`.
    pub fn validate_freshness_for_profile(
        &self,
        tip_height: u32,
        expected_genesis_hash: &[u8; 32],
        expected_anchor_hash: &[u8; 32],
        expected_profile: &str,
    ) -> Result<(), ProtocolError> {
        self.validate_invariants_for_profile(expected_profile)?;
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
        let expected_tick = latest_publish_anchor(tip_height, self.activation_height).ok_or(
            ProtocolError::MapFreshnessError {
                reason: "tip_height has not reached activation_height + CONFIRMATION_DEPTH_BLOCKS",
            },
        )?;
        if self.anchor_height > expected_tick {
            return Err(ProtocolError::MapFreshnessError {
                reason: "map anchor_height exceeds latest confirmed publication tick",
            });
        }
        if expected_tick - self.anchor_height > PUBLISH_INTERVAL_BLOCKS {
            return Err(ProtocolError::MapFreshnessError {
                reason: "map anchor_height is stale by more than one PUBLISH_INTERVAL_BLOCKS tick",
            });
        }
        Ok(())
    }

    /// Serializes this map head into compact canonical JSON (no whitespace) after verifying
    /// invariants against its declared `profile`.
    pub fn to_canonical_json(&self) -> Result<Vec<u8>, ProtocolError> {
        self.validate_invariants_for_profile(&self.profile)?;
        serde_json::to_vec(self).map_err(|err| ProtocolError::InvalidMapJson {
            reason: err.to_string(),
        })
    }

    /// Serializes this map head into compact canonical JSON and computes its `X-Map-Sha256` digest.
    pub fn to_canonical_json_with_sha256(&self) -> Result<(Vec<u8>, [u8; 32]), ProtocolError> {
        let bytes = self.to_canonical_json()?;
        let sha256 = sha256_bytes(&bytes);
        Ok((bytes, sha256))
    }

    /// Parses canonical JSON enforcing production [`PROFILE_ID`], optionally verifies
    /// `X-Map-Sha256`, checks canonical round-trip byte identity, and validates all invariants.
    pub fn from_canonical_json(
        bytes: &[u8],
        expected_sha256: Option<&[u8; 32]>,
    ) -> Result<Self, ProtocolError> {
        Self::from_canonical_json_for_profile(bytes, expected_sha256, PROFILE_ID)
    }

    /// Parses canonical JSON enforcing `expected_profile`, optionally verifies `X-Map-Sha256`,
    /// checks canonical round-trip byte identity, and validates all invariants.
    pub fn from_canonical_json_for_profile(
        bytes: &[u8],
        expected_sha256: Option<&[u8; 32]>,
        expected_profile: &str,
    ) -> Result<Self, ProtocolError> {
        if bytes.len() > MAP_DOCUMENT_BYTES_MAX as usize {
            return Err(ProtocolError::InvalidMapJson {
                reason: "registry map exceeds MAP_DOCUMENT_BYTES_MAX".to_owned(),
            });
        }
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
        parsed.validate_invariants_for_profile(expected_profile)?;
        let reencoded = parsed.to_canonical_json()?;
        if reencoded != bytes {
            return Err(ProtocolError::InvalidMapJson {
                reason: "map JSON is not in compact canonical form".to_owned(),
            });
        }
        Ok(parsed)
    }
}
