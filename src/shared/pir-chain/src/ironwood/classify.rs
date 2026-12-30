//! Typed classification of fixed `1,952`-byte NU9 Ironwood opaque action payloads into
//! `ZKR1` PKI registrations and non-`"ZKR1"` Payment Discovery payloads (`1,920 B` Kemeleon
//! ML-KEM-1024 ciphertext + `32 B` `tag_0` discovery key).

use super::fips203::validate_fips203_ek;
use super::{
    COMPACT_CIPHERTEXT_PREFIX_BYTES, DISCOVERY_KEM_CIPHERTEXT_BYTES, DISCOVERY_PAYLOAD_LEN,
    DiscoveryPayload, MalformedRegistrationReason, REGISTRATION_KEY_BYTES, REGISTRATION_MAGIC,
    REGISTRATION_PAYLOAD_LEN, RawOpaquePayloadAction, RegistrationParseOutcome,
    RegistrationPayload,
};

/// Classifies one raw opaque action payload as a `ZKR1` PKI key registration payload.
///
/// Classification rules:
/// - Entries shorter than 4 bytes or not starting with ASCII `"ZKR1"` return
///   [`RegistrationParseOutcome::Ignored`].
/// - `"ZKR1"` entries whose length differs from 1,600 bytes return
///   [`RegistrationParseOutcome::Malformed`] with [`MalformedRegistrationReason::InvalidLength`].
/// - 1,600-byte `"ZKR1"` entries whose trailing 28 bytes are not all `0x00` return
///   [`RegistrationParseOutcome::Malformed`] with [`MalformedRegistrationReason::NonZeroPadding`].
/// - 1,600-byte zero-padded `"ZKR1"` entries are checked under FIPS 203 § 7.2 via
///   [`validate_fips203_ek`], returning [`RegistrationParseOutcome::Valid`] on success or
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
    let key_end = REGISTRATION_MAGIC.len() + REGISTRATION_KEY_BYTES;
    if opaque_payload[key_end..].iter().any(|&byte| byte != 0) {
        return RegistrationParseOutcome::Malformed(MalformedRegistrationReason::NonZeroPadding);
    }
    let encapsulation_key: &[u8; REGISTRATION_KEY_BYTES] = opaque_payload
        [REGISTRATION_MAGIC.len()..key_end]
        .try_into()
        .expect("ZKR1 key slice is 1,568 bytes");
    match validate_fips203_ek(encapsulation_key) {
        Ok(()) => RegistrationParseOutcome::Valid(encapsulation_key),
        Err(reason) => RegistrationParseOutcome::Malformed(reason),
    }
}

/// Extracts all valid `ZKR1` PKI registrations from canonical raw opaque payload actions.
///
/// Preserves input order and returns `(registrations, malformed_count)`. Malformed `ZKR1`
/// entries (wrong length, non-zero trailing padding, or FIPS 203 modulus `>= 3329`) are
/// skipped per-entry and counted without aborting extraction of the remaining entries in
/// the block.
pub fn extract_registrations(
    actions: &[RawOpaquePayloadAction],
) -> (Vec<RegistrationPayload>, u32) {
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

/// Parses one fixed Payment Discovery payload (`1,600` bytes: `kem_ct(1,568) || tag(32)`,
/// not prefixed with `"ZKR1"`) and stamps it with canonical coordinates, global
/// commitment-tree `action_pos`, and 148-byte compact action fields.
///
/// Returns `None` for any payload whose length is not exactly 1,600 bytes or that begins
/// with `"ZKR1"` (ensuring valid and malformed `"ZKR1"` entries are never indexed as
/// discovery).
#[allow(clippy::too_many_arguments)]
pub fn parse_discovery_payload(
    height: u32,
    tx_index: u32,
    action_index: u32,
    action_pos: u64,
    nullifier: [u8; 32],
    cmx: [u8; 32],
    ephemeral_key: [u8; 32],
    enc_ciphertext_prefix: [u8; COMPACT_CIPHERTEXT_PREFIX_BYTES],
    opaque_payload: &[u8],
) -> Option<DiscoveryPayload> {
    if opaque_payload.len() != DISCOVERY_PAYLOAD_LEN
        || opaque_payload.starts_with(&REGISTRATION_MAGIC)
    {
        return None;
    }
    let ciphertext_end = DISCOVERY_KEM_CIPHERTEXT_BYTES;
    Some(DiscoveryPayload {
        height,
        tx_index,
        action_index,
        action_pos,
        nullifier,
        cmx,
        ephemeral_key,
        enc_ciphertext_prefix,
        kem_ciphertext: opaque_payload[..ciphertext_end]
            .try_into()
            .expect("discovery kem_ct is 1,920 bytes"),
        tag: opaque_payload[ciphertext_end..]
            .try_into()
            .expect("discovery tag is 32 bytes"),
    })
}

/// Extracts all fixed 1,600-byte non-`"ZKR1"` Payment Discovery entries from canonical raw
/// opaque payload actions, preserving input order and excluding all `"ZKR1"`-prefixed
/// entries (both valid and malformed).
pub fn extract_discoveries(actions: &[RawOpaquePayloadAction]) -> Vec<DiscoveryPayload> {
    actions
        .iter()
        .filter_map(|action| {
            parse_discovery_payload(
                action.height,
                action.tx_index,
                action.action_index,
                action.action_pos,
                action.nullifier,
                action.cmx,
                action.ephemeral_key,
                action.enc_ciphertext_prefix,
                &action.opaque_payload,
            )
        })
        .collect()
}
