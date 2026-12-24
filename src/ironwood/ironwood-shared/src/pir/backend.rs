//! Core [`PirBackend`] trait, domain separation selector ([`PirDomain`]), prepared table
//! container ([`PreparedPirTable`]), and raw table validation helpers.

use std::sync::Arc;

use crate::error::PirError;
use crate::protocol::{sha256_bytes, ROW_BYTES, TABLE_BYTES, TABLE_ROWS_COUNT};
use crate::table::{verify_discovery_table_zero_padding, verify_table_zero_padding};

/// Selects deterministic native P8 parameter domain separation between PKI Registry and
/// Payment Discovery tables.
#[derive(Copy, Clone, Eq, PartialEq, Hash, Debug)]
pub enum PirDomain {
    /// PKI Registry domain (`/registry/v1`, `ZKP1` framing).
    Registry,
    /// Payment Discovery domain (`/discovery/v1`, `ZDQ1` framing).
    Discovery,
}

/// Prepared table artifact produced by a [`PirBackend`] after verifying exact 32 MiB length and
/// strict `0x00` negative-space padding.
pub struct PreparedPirTable<T> {
    /// Backend-specific server-side table data shared across concurrent query evaluations.
    pub data: Arc<T>,
    /// Immutable `45,056`-byte public setup blob served to clients.
    pub public_setup: Arc<Vec<u8>>,
    /// SHA-256 commitment over `public_setup`.
    pub public_sha256: [u8; 32],
    /// SHA-256 commitment over the validated raw 32 MiB table bytes.
    pub rows_sha256: [u8; 32],
}

impl<T> Clone for PreparedPirTable<T> {
    fn clone(&self) -> Self {
        Self {
            data: Arc::clone(&self.data),
            public_setup: Arc::clone(&self.public_setup),
            public_sha256: self.public_sha256,
            rows_sha256: self.rows_sha256,
        }
    }
}

/// Cryptographic PIR backend abstraction shared across PKI Registry and Payment Discovery
/// tables (`4,096 × 8,192 B` raw, `45,056 B` setup, `28,160 B` raw query, `10,240 B` raw reply).
pub trait PirBackend: Send + Sync + 'static {
    /// Prepared server-side table representation shared across concurrent evaluations.
    type PreparedTableData: Send + Sync + 'static;

    /// Client-side ephemeral secret state held while awaiting a single query reply.
    type ClientSecret: Send + Sync + 'static;

    /// Prepares one 32 MiB PKI registry table after verifying length and strict `0x00` padding.
    fn prepare_registry_table(
        &self,
        rows: &[u8],
        entries_count: u32,
    ) -> Result<PreparedPirTable<Self::PreparedTableData>, PirError>;

    /// Prepares one 32 MiB Payment Discovery table after verifying length and strict `0x00`
    /// padding across all 4,096 rows.
    fn prepare_discovery_table(
        &self,
        rows: &[u8],
        row_counts: &[u8; TABLE_ROWS_COUNT as usize],
    ) -> Result<PreparedPirTable<Self::PreparedTableData>, PirError>;

    /// Evaluates one `28,160 B` raw query payload against `table` using caller-provided
    /// `scratch` (`>= ROW_BYTES` `u64` words), returning the `10,240 B` raw reply payload.
    fn evaluate_query(
        &self,
        table: &Self::PreparedTableData,
        query_payload: &[u8],
        scratch: &mut [u64],
    ) -> Result<Vec<u8>, PirError>;

    /// Generates an ephemeral client secret and `28,160 B` raw encrypted query for `row_index`
    /// (`0..4,096`).
    fn prepare_client_query(
        &self,
        row_index: u32,
    ) -> Result<(Self::ClientSecret, Vec<u8>), PirError>;

    /// Decrypts a `10,240 B` raw reply payload using `secret` and `public_setup` (`45,056 B`),
    /// returning the exact `8,192 B` target row.
    fn decode_client_reply(
        &self,
        secret: &Self::ClientSecret,
        public_setup: &[u8],
        reply_payload: &[u8],
    ) -> Result<[u8; ROW_BYTES as usize], PirError>;
}

pub(super) fn validate_registry_table_bytes(
    rows: &[u8],
    entries_count: u32,
) -> Result<[u8; 32], PirError> {
    if rows.len() != TABLE_BYTES as usize {
        return Err(PirError::InvalidRowsLength {
            expected_bytes: TABLE_BYTES,
            actual_bytes: rows.len() as u64,
        });
    }
    verify_table_zero_padding(rows, entries_count)?;
    Ok(sha256_bytes(rows))
}

pub(super) fn validate_discovery_table_bytes(
    rows: &[u8],
    row_counts: &[u8; TABLE_ROWS_COUNT as usize],
) -> Result<[u8; 32], PirError> {
    if rows.len() != TABLE_BYTES as usize {
        return Err(PirError::InvalidRowsLength {
            expected_bytes: TABLE_BYTES,
            actual_bytes: rows.len() as u64,
        });
    }
    verify_discovery_table_zero_padding(rows, row_counts)?;
    Ok(sha256_bytes(rows))
}
