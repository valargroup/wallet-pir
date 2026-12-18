//! Fail-closed client verification helpers for PKI Registry lookups, Payment Discovery
//! row + overflow scanning, and P6 outgoing `outCiphertext` recovery.
//!
//! Pure protocol/verification layer with zero HTTP client or node dependencies; callers
//! supply wire bytes obtained over any transport (HTTP, Tor, in-process Router, or test).

use crate::crypto::{derive_outgoing_cipher_key, open_outgoing_note_key, OUT_CIPHERTEXT_BYTES};
use crate::error::{ClientError, PirError};
use crate::pir::PirBackend;
use crate::protocol::{
    hex32, sha256_bytes, EncapsulationKey, SessionId, ShortReceiver, P8_PUBLIC_SETUP_BYTES,
    PK_D_BYTES,
};
use crate::table::{
    decode_discovery_overflow, decode_discovery_row, decode_row_entry, discovery_row_index,
    DiscoveryEntry, DiscoveryTag, SlotAddress,
};
use crate::wire::{
    encode_discovery_query_frame, encode_query_request, parse_discovery_reply_frame,
    parse_query_response, DiscoveryEpochDescriptor, DiscoveryMapDocument, DiscoveryQueryHeader,
    QueryHeader, RegistryMapDocument, TableDescriptor, QUERY_NONCE_BYTES,
};

/// Verifies a raw `/registry/v1/map` JSON body and its `X-Map-Sha256` header against an
/// independently trusted chain view `(genesis_hash, tip_height, expected_anchor_hash)`.
pub fn verify_registry_map_response(
    body: &[u8],
    map_sha256_header_hex: &str,
    genesis_hash: &[u8; 32],
    tip_height: u32,
    expected_anchor_hash: &[u8; 32],
) -> Result<RegistryMapDocument, ClientError> {
    let expected_sha = hex32::decode_hex32(map_sha256_header_hex, "X-Map-Sha256")?;
    let map = RegistryMapDocument::from_canonical_json(body, Some(&expected_sha))?;
    map.validate_freshness(tip_height, genesis_hash, expected_anchor_hash)?;
    Ok(map)
}

/// Verifies a raw `/discovery/v1/map` JSON body and its `X-Map-Sha256` header against an
/// independently trusted chain view `(genesis_hash, tip_height, expected_anchor_hash)`.
pub fn verify_discovery_map_response(
    body: &[u8],
    map_sha256_header_hex: &str,
    genesis_hash: &[u8; 32],
    tip_height: u32,
    expected_anchor_hash: &[u8; 32],
) -> Result<DiscoveryMapDocument, ClientError> {
    let expected_sha = hex32::decode_hex32(map_sha256_header_hex, "X-Map-Sha256")?;
    let map = DiscoveryMapDocument::from_canonical_json(body, Some(&expected_sha))?;
    map.validate_freshness(tip_height, genesis_hash, expected_anchor_hash)?;
    Ok(map)
}

/// Verifies an untrusted `45,056`-byte native P8 public setup payload against the
/// `public_sha256` committed in a verified map descriptor.
pub fn verify_public_setup(
    public_setup: &[u8],
    expected_public_sha256: &[u8; 32],
) -> Result<(), ClientError> {
    if public_setup.len() != P8_PUBLIC_SETUP_BYTES as usize {
        return Err(PirError::InvalidPublicSetupLength {
            expected_bytes: P8_PUBLIC_SETUP_BYTES,
            actual_bytes: public_setup.len() as u64,
        }
        .into());
    }
    if sha256_bytes(public_setup) != *expected_public_sha256 {
        return Err(ClientError::PublicSetupDigestMismatch);
    }
    Ok(())
}

/// Verifies and decodes a span's lossless public overflow payload against `desc.overflow_sha256`,
/// `desc.overflow_count`, `[desc.start_height, desc.end_height]`, and canonical chain ordering.
pub fn verify_discovery_overflow_payload(
    overflow_bytes: &[u8],
    desc: &DiscoveryEpochDescriptor,
) -> Result<Vec<DiscoveryEntry>, ClientError> {
    if sha256_bytes(overflow_bytes) != desc.overflow_sha256 {
        return Err(ClientError::OverflowDigestMismatch);
    }
    let decoded = decode_discovery_overflow(
        overflow_bytes,
        desc.overflow_count,
        desc.start_height,
        desc.end_height,
    )?;
    Ok(decoded)
}

// ---------------------------------------------------------------------------
// Stateful fail-closed PKI lookup verifier
// ---------------------------------------------------------------------------

/// Ephemeral client state for one in-flight O(1) PKI PIR lookup.
pub struct PendingPkiLookup<S> {
    /// Target short PQ receiver being resolved.
    pub receiver: ShortReceiver,
    /// Direct-addressed physical `(table_index, row_index, slot_index)` derived from `rank_index`.
    pub address: SlotAddress,
    /// Verified map descriptor of the target 32 MiB PKI table.
    pub table: TableDescriptor,
    /// 52-byte `ZKP1` query header that must be echoed verbatim in the server's reply.
    pub header: QueryHeader,
    /// Framed `28,212`-byte `ZKP1` request payload ready for `POST /registry/v1/query`.
    pub request_frame: Vec<u8>,
    /// Backend-specific ephemeral client secret used to decrypt the reply row.
    pub secret: S,
}

/// Pure, transport-agnostic fail-closed PKI key lookup verifier.
pub struct PkiLookupVerifier<B: PirBackend> {
    genesis_hash: [u8; 32],
    backend: B,
}

impl<B: PirBackend> PkiLookupVerifier<B> {
    /// Creates a new PKI lookup verifier bound to `genesis_hash` and `backend`.
    pub const fn new(genesis_hash: [u8; 32], backend: B) -> Self {
        Self {
            genesis_hash,
            backend,
        }
    }

    /// Returns the underlying PIR backend.
    pub const fn backend(&self) -> &B {
        &self.backend
    }

    /// Prepares a framed `28,212 B` `ZKP1` PIR query for `receiver` against a verified `map`.
    pub fn prepare_lookup(
        &self,
        map: &RegistryMapDocument,
        receiver: &ShortReceiver,
    ) -> Result<PendingPkiLookup<B::ClientSecret>, ClientError> {
        if receiver.rank_index >= map.total_entries_count {
            return Err(ClientError::RankNotConfirmed {
                rank_index: receiver.rank_index,
                total_entries_count: map.total_entries_count,
            });
        }
        let address = receiver.slot_address();
        let table = map
            .table(address.table_index)
            .ok_or(ClientError::TableNotFound {
                table_index: address.table_index,
            })?
            .clone();

        let (secret, raw_query) = self.backend.prepare_client_query(address.row_index)?;
        let mut nonce = [0u8; QUERY_NONCE_BYTES as usize];
        getrandom::getrandom(&mut nonce).map_err(|err| PirError::Engine {
            reason: err.to_string(),
        })?;
        let header = QueryHeader::new(table.session_id, nonce);
        let request_frame = encode_query_request(&header, &raw_query)?;

        Ok(PendingPkiLookup {
            receiver: *receiver,
            address,
            table,
            header,
            request_frame,
            secret,
        })
    }

    /// Verifies `public_setup` digest, echoed 52-byte header, decrypted row padding, `rank_index`,
    /// FIPS 203 §7.2 modulus check, and `KeyDigest` commitment, returning the authenticated
    /// `EncapsulationKey`.
    pub fn complete_lookup(
        &self,
        pending: &PendingPkiLookup<B::ClientSecret>,
        public_setup: &[u8],
        response_frame: &[u8],
    ) -> Result<EncapsulationKey, ClientError> {
        verify_public_setup(public_setup, &pending.table.public_sha256)?;
        let reply_payload = parse_query_response(&pending.header, response_frame)?;
        let row = self
            .backend
            .decode_client_reply(&pending.secret, public_setup, reply_payload)?;
        let entry = decode_row_entry(
            &row,
            &self.genesis_hash,
            pending.table.entries_count,
            pending.address,
            &pending.receiver.digest,
        )?;
        Ok(entry.ek)
    }
}

// ---------------------------------------------------------------------------
// Stateful fail-closed Payment Discovery scan verifier
// ---------------------------------------------------------------------------

/// Ephemeral client state for one in-flight Payment Discovery PIR span scan.
pub struct PendingDiscoveryScan<S> {
    /// Target 16-byte discovery tag being scanned.
    pub tag: DiscoveryTag,
    /// Deterministic PIR row index (`0..4,096`) derived from `(genesis_hash, epoch_id, tag)`.
    pub row_index: u32,
    /// Verified map descriptor of the target adaptive discovery span.
    pub epoch: DiscoveryEpochDescriptor,
    /// 52-byte `ZDQ1` query header that must be echoed verbatim in the server's reply.
    pub header: DiscoveryQueryHeader,
    /// Framed `28,212`-byte `ZDQ1` request payload ready for `POST /discovery/v1/query/{session_id}`.
    pub request_frame: Vec<u8>,
    /// Backend-specific ephemeral client secret used to decrypt the reply row.
    pub secret: S,
}

impl<S> PendingDiscoveryScan<S> {
    /// Returns the target `SessionId` for the `/discovery/v1/{setup,overflow,query}/{session_id}`
    /// endpoints.
    #[inline]
    pub const fn session_id(&self) -> SessionId {
        self.epoch.session_id
    }
}

/// Pure, transport-agnostic fail-closed Payment Discovery scan & overflow verifier.
pub struct DiscoveryScanVerifier<B: PirBackend> {
    genesis_hash: [u8; 32],
    backend: B,
}

impl<B: PirBackend> DiscoveryScanVerifier<B> {
    /// Creates a new Discovery scan verifier bound to `genesis_hash` and `backend`.
    pub const fn new(genesis_hash: [u8; 32], backend: B) -> Self {
        Self {
            genesis_hash,
            backend,
        }
    }

    /// Returns the underlying PIR backend.
    pub const fn backend(&self) -> &B {
        &self.backend
    }

    /// Prepares a framed `28,212 B` `ZDQ1` PIR query for `(epoch_id, tag)` against a verified `map`.
    pub fn prepare_scan(
        &self,
        map: &DiscoveryMapDocument,
        epoch_id: u32,
        tag: DiscoveryTag,
    ) -> Result<PendingDiscoveryScan<B::ClientSecret>, ClientError> {
        let epoch = map
            .epoch(epoch_id)
            .ok_or(ClientError::EpochNotFound { epoch_id })?
            .clone();
        let row_index = discovery_row_index(&self.genesis_hash, epoch_id, tag);
        let (secret, raw_query) = self.backend.prepare_client_query(row_index)?;
        let mut nonce = [0u8; QUERY_NONCE_BYTES as usize];
        getrandom::getrandom(&mut nonce).map_err(|err| PirError::Engine {
            reason: err.to_string(),
        })?;
        let header = DiscoveryQueryHeader::new(epoch.session_id, nonce);
        let request_frame = encode_discovery_query_frame(&header, &raw_query)?;

        Ok(PendingDiscoveryScan {
            tag,
            row_index,
            epoch,
            header,
            request_frame,
            secret,
        })
    }

    /// Verifies `public_setup`, echoed `ZDQ1` header, decrypted discovery row strict `0x00`
    /// padding, entry height bounds `[start_height, end_height]`, and merges any matching
    /// entries from the lossless overflow payload (required when `epoch.overflow_count > 0`).
    pub fn complete_scan(
        &self,
        pending: &PendingDiscoveryScan<B::ClientSecret>,
        public_setup: &[u8],
        response_frame: &[u8],
        overflow_bytes: Option<&[u8]>,
    ) -> Result<Vec<DiscoveryEntry>, ClientError> {
        verify_public_setup(public_setup, &pending.epoch.public_sha256)?;
        let raw_reply = parse_discovery_reply_frame(response_frame, &pending.header)?;
        let row_bytes =
            self.backend
                .decode_client_reply(&pending.secret, public_setup, raw_reply)?;
        let decoded_row = decode_discovery_row(&row_bytes)?;

        let mut matches = Vec::new();
        for entry in decoded_row.matching_entries(pending.tag) {
            if entry.height < pending.epoch.start_height || entry.height > pending.epoch.end_height
            {
                return Err(ClientError::EntryHeightOutOfSpan {
                    height: entry.height,
                    start_height: pending.epoch.start_height,
                    end_height: pending.epoch.end_height,
                });
            }
            matches.push(entry.clone());
        }

        if pending.epoch.overflow_count > 0 {
            let bytes = overflow_bytes.ok_or(ClientError::OverflowDigestMismatch)?;
            let overflow_entries = verify_discovery_overflow_payload(bytes, &pending.epoch)?;
            for entry in overflow_entries {
                if entry.tag == pending.tag {
                    matches.push(entry);
                }
            }
        } else if let Some(bytes) = overflow_bytes {
            verify_discovery_overflow_payload(bytes, &pending.epoch)?;
        }

        Ok(matches)
    }
}

/// P6 sender outgoing recovery helper: recomputes `ock'` from
/// `(ock, vOpaquePayloads[i], genesis_hash)` and decrypts `(pk_d, note_key)` from the 80-byte
/// `outCiphertext` without decapsulating `kem_ct`.
pub fn recover_outgoing_note_key(
    ock: &[u8; 32],
    opaque_payload: &[u8],
    genesis_hash: &[u8; 32],
    out_ciphertext: &[u8; OUT_CIPHERTEXT_BYTES],
) -> Result<([u8; PK_D_BYTES as usize], [u8; 32]), ClientError> {
    let ock_prime = derive_outgoing_cipher_key(ock, opaque_payload, genesis_hash)?;
    Ok(open_outgoing_note_key(&ock_prime, out_ciphertext)?)
}
