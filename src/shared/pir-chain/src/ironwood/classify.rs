//! Typed classification of raw NU9 Ironwood opaque action payloads into `ZKR1` PKI
//! registrations and prefix-free Payment Discovery payloads.

use super::fips203::validate_fips203_ek;
use super::{
    DISCOVERY_KEM_CIPHERTEXT_BYTES, DISCOVERY_PAYLOAD_LEN, DISCOVERY_TAG_BYTES, DiscoveryPayload,
    MalformedRegistrationReason, REGISTRATION_KEY_BYTES, REGISTRATION_MAGIC,
    REGISTRATION_PAYLOAD_LEN, RawOpaquePayloadAction, RegistrationParseOutcome,
    RegistrationPayload,
};

/// Classifies one raw opaque action payload as a `ZKR1` PKI key registration payload.
///
/// Classification rules:
/// - Entries shorter than 4 bytes or not starting with ASCII `"ZKR1"` return
///   [`RegistrationParseOutcome::Ignored`] (e.g., 1,088-byte base ML-KEM payloads,
///   1,120-byte discovery entries, or future version tags).
/// - `"ZKR1"` entries whose length differs from 1,188 bytes return
///   [`RegistrationParseOutcome::Malformed`] with [`MalformedRegistrationReason::InvalidLength`].
/// - 1,188-byte `"ZKR1"` entries are checked under FIPS 203 § 7.2 via [`validate_fips203_ek`],
///   returning [`RegistrationParseOutcome::Valid`] on success or
///   [`RegistrationParseOutcome::Malformed`] with
///   [`MalformedRegistrationReason::InvalidFips203Modulus`] on failure.
pub fn parse_registration_payload(opaque_payload: &[u8]) -> RegistrationParseOutcome<'_> {
    if opaque_payload.len() < REGISTRATION_MAGIC.len()
        || opaque_payload[..REGISTRATION_MAGIC.len()] != REGISTRATION_MAGIC
    {
        return RegistrationParseOutcome::Ignored;
    }
    if opaque_payload.len() != REGISTRATION_PAYLOAD_LEN {
        return RegistrationParseOutcome::Malformed(MalformedRegistrationReason::InvalidLength {
            actual_bytes: opaque_payload.len(),
        });
    }
    let encapsulation_key: &[u8; REGISTRATION_KEY_BYTES] = opaque_payload
        [REGISTRATION_MAGIC.len()..]
        .try_into()
        .expect("ZKR1 payload after magic is 1,184 bytes");
    match validate_fips203_ek(encapsulation_key) {
        Ok(()) => RegistrationParseOutcome::Valid(encapsulation_key),
        Err(reason) => RegistrationParseOutcome::Malformed(reason),
    }
}

/// Extracts all valid `ZKR1` PKI registrations from canonical raw opaque payload actions.
///
/// Preserves input order and returns `(registrations, malformed_count)`. Malformed `ZKR1`
/// entries (wrong length or FIPS 203 modulus `>= 3329`) are skipped per-entry and counted
/// without aborting extraction of the remaining entries in the block.
pub fn extract_registrations(actions: &[RawOpaquePayloadAction]) -> (Vec<RegistrationPayload>, u32) {
    let mut registrations = Vec::new();
    let mut malformed_count = 0u32;
    for action in actions {
        match parse_registration_payload(&action.opaque_payload) {
            RegistrationParseOutcome::Ignored => {}
            RegistrationParseOutcome::Malformed(_) => {
                malformed_count = malformed_count.saturating_add(1);
            }
            RegistrationParseOutcome::Valid(encapsulation_key) => {
                registrations.push(RegistrationPayload {
                    height: action.height,
                    tx_index: action.tx_index,
                    action_index: action.action_index,
                    encapsulation_key: *encapsulation_key,
                });
            }
        }
    }
    (registrations, malformed_count)
}

/// Parses one prefix-free Payment Discovery payload (`opaquePayloadLen == 1120`:
/// `kem_ct(1,088) || tag(16) || hint(16)`) and stamps it with canonical coordinates
/// `(height, tx_index, action_index)`.
///
/// Returns `None` for any payload whose length is not exactly 1,120 bytes.
pub fn parse_discovery_payload(
    height: u32,
    tx_index: u32,
    action_index: u32,
    opaque_payload: &[u8],
) -> Option<DiscoveryPayload> {
    if opaque_payload.len() != DISCOVERY_PAYLOAD_LEN {
        return None;
    }
    let ciphertext_end = DISCOVERY_KEM_CIPHERTEXT_BYTES;
    let tag_end = ciphertext_end + DISCOVERY_TAG_BYTES;
    Some(DiscoveryPayload {
        height,
        tx_index,
        action_index,
        kem_ciphertext: opaque_payload[..ciphertext_end]
            .try_into()
            .expect("discovery kem_ct is 1,088 bytes"),
        tag: opaque_payload[ciphertext_end..tag_end]
            .try_into()
            .expect("discovery tag is 16 bytes"),
        hint: opaque_payload[tag_end..]
            .try_into()
            .expect("discovery hint is 16 bytes"),
    })
}

/// Extracts all prefix-free 1,120-byte Payment Discovery entries from canonical raw
/// opaque payload actions, preserving input order and ignoring all other payload lengths.
pub fn extract_discoveries(actions: &[RawOpaquePayloadAction]) -> Vec<DiscoveryPayload> {
    actions
        .iter()
        .filter_map(|action| {
            parse_discovery_payload(
                action.height,
                action.tx_index,
                action.action_index,
                &action.opaque_payload,
            )
        })
        .collect()
}
