//! Fail-closed client verification helpers for PKI Registry lookups, Payment
//! Discovery `4k8` bucket-row segment scanning (identical hit/miss
//! transcripts), and canonical `common-hybrid-mlkem` outgoing `outCiphertext` recovery.

use crate::crypto::{derive_outgoing_cipher_key, open_outgoing_note_key, OUT_CIPHERTEXT_BYTES};
use crate::error::{ClientError, PirError};
use crate::pir::PirBackend;
use crate::protocol::{
    hex32, sha256_bytes, EncapsulationKey, SessionId, ShortReceiver, P8_PUBLIC_SETUP_BYTES,
    PK_D_BYTES, PROFILE_ID, TABLE_ROWS_COUNT,
};
use crate::table::{
    decode_discovery_row, decode_row_entry, decode_spill_file, discovery_bucket_index,
    discovery_row_index, DiscoveryEntry, DiscoveryLookup, SlotAddress,
};
use crate::wire::{
    encode_discovery_query_frame, encode_query_request, parse_discovery_reply_frame,
    parse_query_response, DiscoveryEpochDescriptor, DiscoveryMapChunkDocument,
    DiscoveryMapDocument, DiscoveryQueryHeader, DiscoverySegmentDescriptor, QueryHeader,
    RegistryMapChunkDocument, RegistryMapDocument, TableDescriptor, QUERY_NONCE_BYTES,
};

/// Verifies a raw `/registry/v1/map` JSON body and its `X-Map-Sha256` header against an
/// independently trusted chain view enforcing production [`PROFILE_ID`].
pub fn verify_registry_map_response(
    body: &[u8],
    map_sha256_header_hex: &str,
    genesis_hash: &[u8; 32],
    tip_height: u32,
    expected_anchor_hash: &[u8; 32],
) -> Result<RegistryMapDocument, ClientError> {
    verify_registry_map_response_for_profile(
        body,
        map_sha256_header_hex,
        genesis_hash,
        tip_height,
        expected_anchor_hash,
        PROFILE_ID,
    )
}

/// Verifies a raw `/registry/v1/map` JSON body enforcing `expected_profile`.
pub fn verify_registry_map_response_for_profile(
    body: &[u8],
    map_sha256_header_hex: &str,
    genesis_hash: &[u8; 32],
    tip_height: u32,
    expected_anchor_hash: &[u8; 32],
    expected_profile: &str,
) -> Result<RegistryMapDocument, ClientError> {
    let expected_sha = hex32::decode_hex32(map_sha256_header_hex, "X-Map-Sha256")?;
    let map = RegistryMapDocument::from_canonical_json_for_profile(
        body,
        Some(&expected_sha),
        expected_profile,
    )?;
    map.validate_freshness_for_profile(
        tip_height,
        genesis_hash,
        expected_anchor_hash,
        expected_profile,
    )?;
    Ok(map)
}

/// Verifies a fetched `/registry/v1/map/chunks/:chunk_id` body against the verified map head.
pub fn verify_registry_chunk_response(
    map: &RegistryMapDocument,
    chunk_id: u32,
    body: &[u8],
) -> Result<RegistryMapChunkDocument, ClientError> {
    let expected_sha = map
        .chunk_sha256s
        .get(chunk_id as usize)
        .ok_or(ClientError::ChunkDigestMismatch { chunk_id })?;
    Ok(RegistryMapChunkDocument::from_canonical_json(
        body,
        expected_sha,
        &map.genesis_hash,
        chunk_id,
        map.total_entries_count,
    )?)
}

/// Verifies a raw `/discovery/v1/map` JSON body and its `X-Map-Sha256` header against an
/// independently trusted chain view enforcing production [`PROFILE_ID`].
pub fn verify_discovery_map_response(
    body: &[u8],
    map_sha256_header_hex: &str,
    genesis_hash: &[u8; 32],
    tip_height: u32,
    expected_anchor_hash: &[u8; 32],
) -> Result<DiscoveryMapDocument, ClientError> {
    verify_discovery_map_response_for_profile(
        body,
        map_sha256_header_hex,
        genesis_hash,
        tip_height,
        expected_anchor_hash,
        PROFILE_ID,
    )
}

/// Verifies a raw `/discovery/v1/map` JSON body enforcing `expected_profile`.
pub fn verify_discovery_map_response_for_profile(
    body: &[u8],
    map_sha256_header_hex: &str,
    genesis_hash: &[u8; 32],
    tip_height: u32,
    expected_anchor_hash: &[u8; 32],
    expected_profile: &str,
) -> Result<DiscoveryMapDocument, ClientError> {
    let expected_sha = hex32::decode_hex32(map_sha256_header_hex, "X-Map-Sha256")?;
    let map = DiscoveryMapDocument::from_canonical_json_for_profile(
        body,
        Some(&expected_sha),
        expected_profile,
    )?;
    map.validate_freshness_for_profile(
        tip_height,
        genesis_hash,
        expected_anchor_hash,
        expected_profile,
    )?;
    Ok(map)
}

/// Verifies a fetched `/discovery/v1/map/chunks/:chunk_id` body against the verified map head.
pub fn verify_discovery_chunk_response(
    map: &DiscoveryMapDocument,
    chunk_id: u32,
    body: &[u8],
) -> Result<DiscoveryMapChunkDocument, ClientError> {
    let expected_sha = map
        .chunk_sha256s
        .get(chunk_id as usize)
        .ok_or(ClientError::ChunkDigestMismatch { chunk_id })?;
    Ok(DiscoveryMapChunkDocument::from_canonical_json(
        body,
        expected_sha,
        &map.genesis_hash,
        chunk_id,
        map.anchor_height,
    )?)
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

    /// Prepares a framed `28,212 B` `ZKP1` PIR query for `receiver` against a verified `map`
    /// (for tables located in the inline tail chunk).
    pub fn prepare_lookup(
        &self,
        map: &RegistryMapDocument,
        receiver: &ShortReceiver,
    ) -> Result<PendingPkiLookup<B::ClientSecret>, ClientError> {
        if u64::from(receiver.rank_index) >= map.total_entries_count {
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
            })?;
        self.prepare_lookup_with_descriptor(map.total_entries_count, table, receiver)
    }

    /// Prepares a framed `28,212 B` `ZKP1` PIR query using a verified [`TableDescriptor`]
    /// obtained either from the map head or from a verified map chunk.
    pub fn prepare_lookup_with_descriptor(
        &self,
        total_entries_count: u64,
        table: &TableDescriptor,
        receiver: &ShortReceiver,
    ) -> Result<PendingPkiLookup<B::ClientSecret>, ClientError> {
        if u64::from(receiver.rank_index) >= total_entries_count {
            return Err(ClientError::RankNotConfirmed {
                rank_index: receiver.rank_index,
                total_entries_count,
            });
        }
        let address = receiver.slot_address();
        if table.table_index != address.table_index {
            return Err(ClientError::TableNotFound {
                table_index: address.table_index,
            });
        }
        let table = table.clone();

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
// Stateful fail-closed Payment Discovery bucket-row scan verifier
// ---------------------------------------------------------------------------

/// Ephemeral client state for one segment query belonging to a bucket lookup.
pub struct PendingDiscoverySegmentLookup<S> {
    /// Target span bounds (`[start_height, end_height]`).
    pub start_height: u32,
    /// Inclusive end height of the queried span.
    pub end_height: u32,
    /// Verified descriptor of this `(bucket, segment)` table.
    pub segment: DiscoverySegmentDescriptor,
    /// Deterministic PIR row index (`0..4,096`) queried in this segment.
    pub row_index: u32,
    /// 52-byte `ZDQ1` query header that must be echoed verbatim in the server's reply.
    pub header: DiscoveryQueryHeader,
    /// Framed `28,212`-byte `ZDQ1` request payload ready for `POST /discovery/v1/query/{session_id}`.
    pub request_frame: Vec<u8>,
    /// Backend-specific ephemeral client secret used to decrypt the reply row.
    pub secret: S,
}

impl<S> PendingDiscoverySegmentLookup<S> {
    /// Returns the target `SessionId` for `/discovery/v1/{setup,query}/{session_id}`.
    #[inline]
    pub const fn session_id(&self) -> SessionId {
        self.segment.session_id
    }
}

/// Pure, transport-agnostic fail-closed Payment Discovery bucket-row verifier.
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

    /// Prepares one `ZDQ1` query for every segment of `lookup`'s bucket in `epoch_id` (tail chunk).
    pub fn prepare_bucket_lookups(
        &self,
        map: &DiscoveryMapDocument,
        epoch_id: u32,
        lookup: DiscoveryLookup,
    ) -> Result<Vec<PendingDiscoverySegmentLookup<B::ClientSecret>>, ClientError> {
        let epoch = map
            .epoch(epoch_id)
            .ok_or(ClientError::EpochNotFound { epoch_id })?;
        self.prepare_bucket_lookups_for_epoch(epoch, lookup)
    }

    /// Prepares one `ZDQ1` query for every segment of `lookup`'s bucket for a verified
    /// [`DiscoveryEpochDescriptor`] (from either the map head or a verified chunk).
    pub fn prepare_bucket_lookups_for_epoch(
        &self,
        epoch: &DiscoveryEpochDescriptor,
        lookup: DiscoveryLookup,
    ) -> Result<Vec<PendingDiscoverySegmentLookup<B::ClientSecret>>, ClientError> {
        if epoch.tables.is_empty() {
            return Ok(Vec::new());
        }
        let bucket = discovery_bucket_index(
            &self.genesis_hash,
            epoch.epoch_id,
            epoch.scope_seed,
            epoch.n_buckets,
            lookup,
        );
        self.prepare_queries_for_bucket(epoch, bucket, |seg| {
            discovery_row_index(&self.genesis_hash, epoch.epoch_id, seg.seed, lookup)
        })
    }

    /// Prepares a padding/dummy bucket lookup for `epoch_id` (tail chunk).
    pub fn prepare_dummy_bucket_lookups(
        &self,
        map: &DiscoveryMapDocument,
        epoch_id: u32,
    ) -> Result<Vec<PendingDiscoverySegmentLookup<B::ClientSecret>>, ClientError> {
        let epoch = map
            .epoch(epoch_id)
            .ok_or(ClientError::EpochNotFound { epoch_id })?;
        self.prepare_dummy_bucket_lookups_for_epoch(epoch)
    }

    /// Prepares a padding/dummy bucket lookup for a verified [`DiscoveryEpochDescriptor`].
    pub fn prepare_dummy_bucket_lookups_for_epoch(
        &self,
        epoch: &DiscoveryEpochDescriptor,
    ) -> Result<Vec<PendingDiscoverySegmentLookup<B::ClientSecret>>, ClientError> {
        if epoch.tables.is_empty() {
            return Ok(Vec::new());
        }
        let mut rand_bytes = [0u8; 4];
        getrandom::getrandom(&mut rand_bytes).map_err(|err| PirError::Engine {
            reason: err.to_string(),
        })?;
        let bucket = u32::from_le_bytes(rand_bytes) % epoch.n_buckets;
        self.prepare_queries_for_bucket(epoch, bucket, |_seg| {
            let mut r = [0u8; 4];
            let _ = getrandom::getrandom(&mut r);
            u32::from_le_bytes(r) % TABLE_ROWS_COUNT
        })
    }

    /// Verifies a span's canonical public spill file (`GET /discovery/v1/spill/:sha256`) and
    /// returns every spilled entry whose 16-byte lookup prefix matches `lookup` and whose full
    /// 32-byte tag matches `expected_tag_for_cmx(&entry.cmx)` in constant time.
    pub fn verify_and_scan_spill_file(
        &self,
        epoch: &DiscoveryEpochDescriptor,
        spill_bytes: &[u8],
        lookup: DiscoveryLookup,
        mut expected_tag_for_cmx: impl FnMut(&[u8; 32]) -> crate::crypto::delivery_tags::Tag,
    ) -> Result<Vec<DiscoveryEntry>, ClientError> {
        let entries = decode_spill_file(
            spill_bytes,
            epoch.spill_entries_count,
            &epoch.spill_sha256,
            epoch.start_height,
            epoch.end_height,
        )?;
        Ok(entries
            .into_iter()
            .filter(|e| {
                e.tag.matches_lookup(lookup) && e.matches_full_tag(&expected_tag_for_cmx(&e.cmx))
            })
            .collect())
    }

    fn prepare_queries_for_bucket<F>(
        &self,
        epoch: &DiscoveryEpochDescriptor,
        bucket: u32,
        mut pick_row: F,
    ) -> Result<Vec<PendingDiscoverySegmentLookup<B::ClientSecret>>, ClientError>
    where
        F: FnMut(&DiscoverySegmentDescriptor) -> u32,
    {
        let mut pending = Vec::new();
        for seg in epoch.bucket_segments(bucket) {
            let row_index = pick_row(seg);
            let (secret, raw_query) = self.backend.prepare_client_query(row_index)?;
            let mut nonce = [0u8; QUERY_NONCE_BYTES as usize];
            getrandom::getrandom(&mut nonce).map_err(|err| PirError::Engine {
                reason: err.to_string(),
            })?;
            let header = DiscoveryQueryHeader::new(seg.session_id, nonce);
            let request_frame = encode_discovery_query_frame(&header, &raw_query)?;
            pending.push(PendingDiscoverySegmentLookup {
                start_height: epoch.start_height,
                end_height: epoch.end_height,
                segment: seg.clone(),
                row_index,
                header,
                request_frame,
                secret,
            });
        }
        Ok(pending)
    }

    /// Decrypts and verifies every segment reply in `pending` (`(public_setup, response_frame)`),
    /// enforcing strict zero padding, sorted canonical `(tag, height, tx_index, action_index)`
    /// order, and height bounds `[start_height, end_height]`.
    ///
    /// Returns all entries matching `lookup` whose full 32-byte tag also matches
    /// `expected_tag_for_cmx(&entry.cmx)` in constant time.
    pub fn complete_bucket_lookups(
        &self,
        pending: &[PendingDiscoverySegmentLookup<B::ClientSecret>],
        replies: &[(&[u8], &[u8])],
        lookup: DiscoveryLookup,
        mut expected_tag_for_cmx: impl FnMut(&[u8; 32]) -> crate::crypto::delivery_tags::Tag,
    ) -> Result<Vec<DiscoveryEntry>, ClientError> {
        if pending.len() != replies.len() {
            return Err(ClientError::SegmentReplyCountMismatch {
                expected: pending.len(),
                actual: replies.len(),
            });
        }
        let mut matches = Vec::new();
        for (req, &(public_setup, response_frame)) in pending.iter().zip(replies.iter()) {
            verify_public_setup(public_setup, &req.segment.public_sha256)?;
            let raw_reply = parse_discovery_reply_frame(response_frame, &req.header)?;
            let row_bytes =
                self.backend
                    .decode_client_reply(&req.secret, public_setup, raw_reply)?;
            let decoded_row = decode_discovery_row(&row_bytes)?;
            for entry in decoded_row.matching_entries(lookup) {
                if entry.height < req.start_height || entry.height > req.end_height {
                    return Err(ClientError::EntryHeightOutOfSpan {
                        height: entry.height,
                        start_height: req.start_height,
                        end_height: req.end_height,
                    });
                }
                if entry.matches_full_tag(&expected_tag_for_cmx(&entry.cmx)) {
                    matches.push(entry.clone());
                }
            }
        }
        Ok(matches)
    }
}

/// Canonical sender outgoing recovery helper matching `common-hybrid-mlkem`: recomputes `ock'`
/// from `(ock, opaque_payload, context)` and decrypts `(pk_d, note_key)` from `outCiphertext`.
pub fn recover_outgoing_note_key(
    ock: &[u8; 32],
    opaque_payload: &[u8],
    context: &[u8],
    out_ciphertext: &[u8; OUT_CIPHERTEXT_BYTES],
) -> Result<([u8; PK_D_BYTES as usize], [u8; 32]), ClientError> {
    let ock_prime = derive_outgoing_cipher_key(ock, opaque_payload, context)?;
    Ok(open_outgoing_note_key(&ock_prime, out_ciphertext)?)
}
