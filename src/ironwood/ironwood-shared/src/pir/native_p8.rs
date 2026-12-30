//! Production native P8 `reinspiring` PIR backend (`4,096 × 8,192 B` = 32 MiB raw table,
//! `45,056 B` public setup, `28,160 B` raw query, `10,240 B` raw reply).

use std::fmt;
use std::sync::Arc;

use rayon::prelude::*;
use reinspiring::native_kernel::PreparedU16Query;
use sha2::{Digest, Sha256};
use zakura_pir_client::native::{NativeSecret, ProfileClientExt as _};
use zakura_pir_protocol::native::{NativeSetup, D, P8, PREPARED_HEADER_BYTES, Q};
use zakura_pir_query_server::native::ProfileQueryExt as _;
use zakura_pir_server_core::native::{
    hint, preprocess, NativePreprocessed, ProfilePublicationExt as _,
};

use super::backend::{
    validate_discovery_table_bytes, validate_registry_table_bytes, PirBackend, PirDomain,
    PreparedPirTable,
};
use crate::error::PirError;
use crate::protocol::{
    sha256_bytes, DISCOVERY_PROTOCOL_ID, P8_PUBLIC_SETUP_BYTES, P8_RAW_QUERY_PAYLOAD_BYTES,
    P8_RAW_REPLY_PAYLOAD_BYTES, ROW_BYTES, TABLE_BYTES, TABLE_ROWS_COUNT,
};

const BAND_COLUMNS: usize = 16;

const NATIVE_P8_REGISTRY_MASKS_DOMAIN: &[u8] =
    b"zcash/ironwood/registry/v1/native-p8/query-masks\0";
const NATIVE_P8_REGISTRY_SETUP_DOMAIN: &[u8] =
    b"zcash/ironwood/registry/v1/native-p8/packing-setup\0";
const NATIVE_P8_DISCOVERY_SEED_DOMAIN: &[u8] = b"zcash/ironwood/discovery/v1/native-p8\0";

fn derive_native_p8_seeds(domain: PirDomain, genesis_hash: &[u8; 32]) -> ([u8; 32], [u8; 32]) {
    match domain {
        PirDomain::Registry => {
            let mut h_masks = Sha256::new();
            h_masks.update(NATIVE_P8_REGISTRY_MASKS_DOMAIN);
            h_masks.update(genesis_hash);
            let mut h_setup = Sha256::new();
            h_setup.update(NATIVE_P8_REGISTRY_SETUP_DOMAIN);
            h_setup.update(genesis_hash);
            (h_masks.finalize().into(), h_setup.finalize().into())
        }
        PirDomain::Discovery => {
            let derive = |purpose: &str| -> [u8; 32] {
                let mut hasher = Sha256::new();
                hasher.update(NATIVE_P8_DISCOVERY_SEED_DOMAIN);
                hasher.update(DISCOVERY_PROTOCOL_ID.as_bytes());
                hasher.update([0u8]);
                hasher.update(genesis_hash);
                hasher.update(purpose.as_bytes());
                hasher.finalize().into()
            };
            (derive("query-masks"), derive("packing-setup"))
        }
    }
}

/// Prepared server-side native P8 table (`4,096 × 8,192 B` -> ~160.17 MiB resident).
pub struct NativeP8TableData {
    preprocessed: Vec<NativePreprocessed>,
    db_interleaved: Vec<u8>,
}

impl NativeP8TableData {
    /// Returns approximate resident memory footprint in bytes of this prepared native P8 table.
    pub fn held_bytes(&self) -> u64 {
        const BLOCK_HEADER_BYTES: u64 = 40;
        let coeff_bytes: u64 = self
            .preprocessed
            .iter()
            .map(|block| BLOCK_HEADER_BYTES + block.coefficient_bytes() as u64)
            .sum();
        self.db_interleaved.len() as u64
            + u64::from(P8_PUBLIC_SETUP_BYTES)
            + PREPARED_HEADER_BYTES
            + coeff_bytes
    }
}

impl fmt::Debug for NativeP8TableData {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("NativeP8TableData")
            .field("blocks", &self.preprocessed.len())
            .field("held_bytes", &self.held_bytes())
            .finish()
    }
}

/// Production native P8 `reinspiring` PIR backend (`4,096 × 8,192 B`).
///
/// Derives deterministic, data-independent query masks and packing setup scoped to
/// `(domain, genesis_hash)`.
pub struct NativeP8Backend {
    domain: PirDomain,
    genesis_hash: [u8; 32],
    masks: Vec<Vec<u64>>,
    setup: NativeSetup,
}

impl NativeP8Backend {
    /// Derives deterministic data-independent native P8 parameters for `(domain, genesis_hash)`.
    pub fn new(domain: PirDomain, genesis_hash: [u8; 32]) -> Self {
        let rows = TABLE_ROWS_COUNT as usize;
        let cols = ROW_BYTES as usize;
        let (masks_seed, setup_seed) = derive_native_p8_seeds(domain, &genesis_hash);
        let masks = P8
            .public_query_masks(masks_seed, rows, cols)
            .expect("4096 x 8192 is a valid native P8 geometry");
        let setup = NativeSetup::new(P8.params(), setup_seed);
        Self {
            domain,
            genesis_hash,
            masks,
            setup,
        }
    }

    /// Convenience constructor for the PKI Registry native P8 domain.
    pub fn registry(genesis_hash: [u8; 32]) -> Self {
        Self::new(PirDomain::Registry, genesis_hash)
    }

    /// Convenience constructor for the Payment Discovery native P8 domain.
    pub fn discovery(genesis_hash: [u8; 32]) -> Self {
        Self::new(PirDomain::Discovery, genesis_hash)
    }

    /// Returns the protocol domain of this backend.
    #[inline]
    pub const fn domain(&self) -> PirDomain {
        self.domain
    }

    /// Returns the 32-byte `genesis_hash` scoping these native P8 parameters.
    #[inline]
    pub const fn genesis_hash(&self) -> &[u8; 32] {
        &self.genesis_hash
    }

    fn prepare_validated_rows(
        &self,
        rows: &[u8],
        rows_sha256: [u8; 32],
    ) -> Result<PreparedPirTable<NativeP8TableData>, PirError> {
        let rows_count = TABLE_ROWS_COUNT as usize;
        let cols_count = ROW_BYTES as usize;

        let mut db = vec![0u8; TABLE_BYTES as usize];
        db.par_chunks_mut(rows_count)
            .enumerate()
            .for_each(|(col, column)| {
                for (row, cell) in column.iter_mut().enumerate() {
                    *cell = rows[row * cols_count + col];
                }
            });

        let raw_hint = hint(&self.masks, rows_count, cols_count, |col| {
            &db[col * rows_count..(col + 1) * rows_count]
        })
        .map_err(|reason| PirError::Engine { reason })?;
        let preprocessed =
            preprocess(&self.setup, &raw_hint).map_err(|reason| PirError::Engine { reason })?;
        drop(raw_hint);

        db.par_chunks_mut(rows_count * BAND_COLUMNS)
            .for_each(|band| PreparedU16Query::interleave_u8_columns(band, rows_count));
        let public = P8
            .publish(&preprocessed)
            .map_err(|reason| PirError::Engine { reason })?;
        if public.len() != P8_PUBLIC_SETUP_BYTES as usize {
            return Err(PirError::InvalidPublicSetupLength {
                expected_bytes: P8_PUBLIC_SETUP_BYTES,
                actual_bytes: public.len() as u64,
            });
        }
        let public_sha256 = sha256_bytes(&public);
        Ok(PreparedPirTable {
            data: Arc::new(NativeP8TableData {
                preprocessed,
                db_interleaved: db,
            }),
            public_setup: Arc::new(public),
            public_sha256,
            rows_sha256,
        })
    }
}

impl PirBackend for NativeP8Backend {
    type PreparedTableData = NativeP8TableData;
    type ClientSecret = NativeSecret;

    fn prepare_registry_table(
        &self,
        rows: &[u8],
        entries_count: u32,
    ) -> Result<PreparedPirTable<Self::PreparedTableData>, PirError> {
        let rows_sha256 = validate_registry_table_bytes(rows, entries_count)?;
        self.prepare_validated_rows(rows, rows_sha256)
    }

    fn prepare_discovery_table(
        &self,
        rows: &[u8],
        row_counts: &[u8; TABLE_ROWS_COUNT as usize],
    ) -> Result<PreparedPirTable<Self::PreparedTableData>, PirError> {
        let rows_sha256 = validate_discovery_table_bytes(rows, row_counts)?;
        self.prepare_validated_rows(rows, rows_sha256)
    }

    fn evaluate_query(
        &self,
        table: &Self::PreparedTableData,
        query_payload: &[u8],
        scratch: &mut [u64],
    ) -> Result<Vec<u8>, PirError> {
        let rows_count = TABLE_ROWS_COUNT as usize;
        let cols_count = ROW_BYTES as usize;
        if scratch.len() < cols_count {
            return Err(PirError::InvalidConfig {
                reason: "scratch buffer shorter than ROW_BYTES words",
            });
        }
        if query_payload.len() != P8_RAW_QUERY_PAYLOAD_BYTES as usize {
            return Err(PirError::InvalidQueryFrame {
                reason: "native P8 query payload length mismatch",
            });
        }
        let (keys, query) = P8
            .parse_accepted(&self.setup, query_payload, rows_count)
            .map_err(|reason| PirError::Engine { reason })?;
        let prepared = PreparedU16Query::new(&query, Q).map_err(|err| PirError::Engine {
            reason: err.to_string(),
        })?;
        let acc = &mut scratch[..cols_count];
        acc.fill(0u64);
        acc.par_chunks_mut(BAND_COLUMNS)
            .zip(table.db_interleaved.par_chunks(rows_count * BAND_COLUMNS))
            .for_each(|(out, band)| prepared.multiply_interleaved_u8(band, out));
        let reply = P8
            .pack(&table.preprocessed, &keys, acc)
            .map_err(|reason| PirError::Engine { reason })?;
        if reply.len() != P8_RAW_REPLY_PAYLOAD_BYTES as usize {
            return Err(PirError::Engine {
                reason: format!("unexpected native P8 reply length: {}", reply.len()),
            });
        }
        if table.preprocessed.len() * D != cols_count {
            return Err(PirError::Engine {
                reason: "native P8 preprocessed block count mismatch".to_owned(),
            });
        }
        Ok(reply)
    }

    fn prepare_client_query(
        &self,
        row_index: u32,
    ) -> Result<(Self::ClientSecret, Vec<u8>), PirError> {
        if row_index >= TABLE_ROWS_COUNT {
            return Err(PirError::RowIndexOutOfBounds { row_index });
        }
        P8.prepare(
            &self.setup,
            &self.masks,
            TABLE_ROWS_COUNT as usize,
            row_index as usize,
        )
        .map_err(|reason| PirError::Engine { reason })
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
                reason: "native P8 reply payload length mismatch",
            });
        }
        let decoded = P8
            .decode_cols(secret, public_setup, reply_payload, ROW_BYTES as usize)
            .map_err(|reason| PirError::Engine { reason })?;
        decoded.try_into().map_err(|_| PirError::Engine {
            reason: "decoded row length mismatch".to_owned(),
        })
    }
}
