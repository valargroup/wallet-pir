//! Fast deterministic mock PIR backend preserving exact native P8 wire sizes (`45,056 B`
//! setup, `28,160 B` query, `10,240 B` reply) and strict `0x00` padding checks without lattice
//! preprocessing overhead. Provides zero cryptographic privacy; for tests only.

use std::sync::Arc;

use sha2::{Digest, Sha256};

use super::backend::{
    validate_discovery_table_bytes, validate_registry_table_bytes, PirBackend, PirDomain,
    PreparedPirTable,
};
use crate::error::PirError;
use crate::protocol::{
    sha256_bytes, P8_PUBLIC_SETUP_BYTES, P8_RAW_QUERY_PAYLOAD_BYTES, P8_RAW_REPLY_PAYLOAD_BYTES,
    ROW_BYTES, TABLE_ROWS_COUNT,
};

const MOCK_PUBLIC_MAGIC: &[u8; 8] = b"MOCKP8V1";
const MOCK_QUERY_MAGIC: &[u8; 4] = b"MQRY";

/// Fast deterministic mock PIR backend for unit and integration tests when `native-reinspiring`
/// is disabled or sub-millisecond table preparation is needed.
///
/// Preserves exact native P8 wire sizes and strict `0x00` padding checks. Provides ZERO
/// cryptographic privacy — never use in production.
#[derive(Clone, Debug)]
pub struct MockPirBackend {
    domain: PirDomain,
    genesis_hash: [u8; 32],
}

impl MockPirBackend {
    /// Creates a deterministic mock PIR backend bound to `(domain, genesis_hash)`.
    pub const fn new(domain: PirDomain, genesis_hash: [u8; 32]) -> Self {
        Self {
            domain,
            genesis_hash,
        }
    }

    /// Convenience constructor for the PKI Registry mock domain.
    pub const fn registry(genesis_hash: [u8; 32]) -> Self {
        Self::new(PirDomain::Registry, genesis_hash)
    }

    /// Convenience constructor for the Payment Discovery mock domain.
    pub const fn discovery(genesis_hash: [u8; 32]) -> Self {
        Self::new(PirDomain::Discovery, genesis_hash)
    }

    /// Returns the protocol domain of this mock backend.
    #[inline]
    pub const fn domain(&self) -> PirDomain {
        self.domain
    }

    /// Returns the 32-byte `genesis_hash` bound to this mock backend.
    #[inline]
    pub const fn genesis_hash(&self) -> &[u8; 32] {
        &self.genesis_hash
    }

    fn prepare_validated_rows(
        &self,
        rows: &[u8],
        rows_sha256: [u8; 32],
    ) -> PreparedPirTable<MockTableData> {
        let mut public = vec![0u8; P8_PUBLIC_SETUP_BYTES as usize];
        public[0..8].copy_from_slice(MOCK_PUBLIC_MAGIC);
        public[8..40].copy_from_slice(&rows_sha256);
        public[40..72].copy_from_slice(&self.genesis_hash);
        public[72] = match self.domain {
            PirDomain::Registry => 1,
            PirDomain::Discovery => 2,
        };
        let public_sha256 = sha256_bytes(&public);
        PreparedPirTable {
            data: Arc::new(MockTableData {
                rows: rows.to_vec().into_boxed_slice(),
            }),
            public_setup: Arc::new(public),
            public_sha256,
            rows_sha256,
        }
    }
}

/// Server-side raw 32 MiB table bytes held by [`MockPirBackend`].
#[derive(Debug)]
pub struct MockTableData {
    rows: Box<[u8]>,
}

/// Ephemeral client secret used by [`MockPirBackend`] to unmask a row reply.
#[derive(Copy, Clone, Eq, PartialEq)]
pub struct MockClientSecret {
    /// Queried row index (`0..4,096`).
    pub row_index: u32,
    /// Per-query 16-byte XOR mask seed.
    pub mask_seed: [u8; 16],
}

impl std::fmt::Debug for MockClientSecret {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MockClientSecret")
            .field("row_index", &self.row_index)
            .field("mask_seed", &"[REDACTED]")
            .finish()
    }
}

fn apply_mock_mask(buf: &mut [u8], mask_seed: &[u8; 16], genesis_hash: &[u8; 32]) {
    for (counter, chunk) in (0_u32..).zip(buf.chunks_exact_mut(32)) {
        let mut hasher = Sha256::new();
        hasher.update(b"mock-pir-mask\0");
        hasher.update(genesis_hash);
        hasher.update(mask_seed);
        hasher.update(counter.to_le_bytes());
        let block: [u8; 32] = hasher.finalize().into();
        for (dst, src) in chunk.iter_mut().zip(block.iter()) {
            *dst ^= *src;
        }
    }
}

impl PirBackend for MockPirBackend {
    type PreparedTableData = MockTableData;
    type ClientSecret = MockClientSecret;

    fn prepare_registry_table(
        &self,
        rows: &[u8],
        entries_count: u32,
    ) -> Result<PreparedPirTable<Self::PreparedTableData>, PirError> {
        let rows_sha256 = validate_registry_table_bytes(rows, entries_count)?;
        Ok(self.prepare_validated_rows(rows, rows_sha256))
    }

    fn prepare_discovery_table(
        &self,
        rows: &[u8],
        row_counts: &[u8; TABLE_ROWS_COUNT as usize],
    ) -> Result<PreparedPirTable<Self::PreparedTableData>, PirError> {
        let rows_sha256 = validate_discovery_table_bytes(rows, row_counts)?;
        Ok(self.prepare_validated_rows(rows, rows_sha256))
    }

    fn evaluate_query(
        &self,
        table: &Self::PreparedTableData,
        query_payload: &[u8],
        scratch: &mut [u64],
    ) -> Result<Vec<u8>, PirError> {
        if scratch.len() < ROW_BYTES as usize {
            return Err(PirError::InvalidConfig {
                reason: "scratch buffer shorter than ROW_BYTES words",
            });
        }
        if query_payload.len() != P8_RAW_QUERY_PAYLOAD_BYTES as usize {
            return Err(PirError::InvalidQueryFrame {
                reason: "mock query payload length mismatch",
            });
        }
        if &query_payload[0..4] != MOCK_QUERY_MAGIC {
            return Err(PirError::InvalidQueryFrame {
                reason: "mock query magic mismatch",
            });
        }
        let row_index = u32::from_le_bytes(query_payload[4..8].try_into().expect("4 B row_index"));
        if row_index >= TABLE_ROWS_COUNT {
            return Err(PirError::RowIndexOutOfBounds { row_index });
        }
        let mask_seed: [u8; 16] = query_payload[8..24].try_into().expect("16 B mask_seed");
        let row_len = ROW_BYTES as usize;
        let start = (row_index as usize) * row_len;
        let mut reply = vec![0u8; P8_RAW_REPLY_PAYLOAD_BYTES as usize];
        reply[..row_len].copy_from_slice(&table.rows[start..(start + row_len)]);
        apply_mock_mask(&mut reply[..row_len], &mask_seed, &self.genesis_hash);
        Ok(reply)
    }

    fn prepare_client_query(
        &self,
        row_index: u32,
    ) -> Result<(Self::ClientSecret, Vec<u8>), PirError> {
        if row_index >= TABLE_ROWS_COUNT {
            return Err(PirError::RowIndexOutOfBounds { row_index });
        }
        let mut mask_seed = [0u8; 16];
        getrandom::getrandom(&mut mask_seed).map_err(|err| PirError::Engine {
            reason: err.to_string(),
        })?;
        let mut payload = vec![0u8; P8_RAW_QUERY_PAYLOAD_BYTES as usize];
        payload[0..4].copy_from_slice(MOCK_QUERY_MAGIC);
        payload[4..8].copy_from_slice(&row_index.to_le_bytes());
        payload[8..24].copy_from_slice(&mask_seed);
        Ok((
            MockClientSecret {
                row_index,
                mask_seed,
            },
            payload,
        ))
    }

    fn decode_client_reply(
        &self,
        secret: &Self::ClientSecret,
        public_setup: &[u8],
        reply_payload: &[u8],
    ) -> Result<[u8; ROW_BYTES as usize], PirError> {
        if public_setup.len() != P8_PUBLIC_SETUP_BYTES as usize {
            return Err(PirError::InvalidPublicSetupLength {
                expected_bytes: P8_PUBLIC_SETUP_BYTES,
                actual_bytes: public_setup.len() as u64,
            });
        }
        if reply_payload.len() != P8_RAW_REPLY_PAYLOAD_BYTES as usize {
            return Err(PirError::InvalidQueryFrame {
                reason: "mock reply payload length mismatch",
            });
        }
        if secret.row_index >= TABLE_ROWS_COUNT {
            return Err(PirError::RowIndexOutOfBounds {
                row_index: secret.row_index,
            });
        }
        let mut row = [0u8; ROW_BYTES as usize];
        row.copy_from_slice(&reply_payload[..ROW_BYTES as usize]);
        apply_mock_mask(&mut row, &secret.mask_seed, &self.genesis_hash);
        Ok(row)
    }
}
