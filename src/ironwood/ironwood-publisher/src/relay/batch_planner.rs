//! Canonical sorted `1..=8` `ZKR1` NU9 registration bundle planning and
//! strict anti-mixing validation (zero payment outputs, zero discovery actions).

use ironwood_shared::{
    encode_registration_action, parse_discovery_action, parse_registration_action,
    sorted_distinct_registration_order, zip317_registration_bundle_fee_zat, DiscoveryActionOutcome,
    EncapsulationKey, KeyDigest, RegistrationActionOutcome, BUNDLE_REGISTRATION_ACTIONS_MAX,
    REGISTRATION_ACTION_BYTES,
};

use crate::error::RelayError;

/// Deterministic NU9 multi-action registration bundle plan (`1..=8` sorted distinct `ZKR1` actions).
///
/// Carries strictly ascending `KeyDigest`-ordered `ZKR1` payloads with zero payment outputs
/// and zero Payment Discovery actions.
#[derive(Clone, Eq, PartialEq, Debug)]
pub struct RegistrationBundlePlan {
    keys: Vec<EncapsulationKey>,
    actions: Vec<[u8; REGISTRATION_ACTION_BYTES as usize]>,
    digests: Vec<KeyDigest>,
    total_opaque_bytes: u32,
    required_fee_zat: u64,
    flushed_at_unix: u64,
}

impl RegistrationBundlePlan {
    /// Returns the `1..=8` validated encapsulation keys in ascending `KeyDigest` order.
    #[inline]
    pub fn keys(&self) -> &[EncapsulationKey] {
        &self.keys
    }

    /// Returns the `1..=8` encoded `1,188 B` `ZKR1` opaque action payloads matching [`Self::keys`].
    #[inline]
    pub fn actions(&self) -> &[[u8; REGISTRATION_ACTION_BYTES as usize]] {
        &self.actions
    }

    /// Returns the strictly ascending [`KeyDigest`]s matching [`Self::actions`].
    #[inline]
    pub fn digests(&self) -> &[KeyDigest] {
        &self.digests
    }

    /// Returns the number of `ZKR1` registration actions in this bundle (`1..=8`).
    #[inline]
    pub fn actions_count(&self) -> u32 {
        self.actions.len() as u32
    }

    /// Returns total opaque payload bytes across all actions (`actions_count * 1,188`).
    #[inline]
    pub fn total_opaque_bytes(&self) -> u32 {
        self.total_opaque_bytes
    }

    /// Returns the ZIP 317 conventional fee required for this bundle in zatoshis
    /// (`1 + ceil(1,188 / 500) = 4` logical actions per key).
    #[inline]
    pub fn required_fee_zat(&self) -> u64 {
        self.required_fee_zat
    }

    /// Returns the Unix timestamp at which this batch was flushed from the queue.
    #[inline]
    pub fn flushed_at_unix(&self) -> u64 {
        self.flushed_at_unix
    }
}

/// Builds a canonical NU9 multi-action registration bundle from `1..=8` distinct keys
/// sorted strictly ascending by network-scoped [`KeyDigest`].
///
/// Fails with [`RelayError::Protocol`] if `keys` is empty, exceeds 8 keys, or contains
/// duplicate key digests.
pub fn plan_registration_bundle(
    keys: &[EncapsulationKey],
    genesis_hash: &[u8; 32],
    flushed_at_unix: u64,
) -> Result<RegistrationBundlePlan, RelayError> {
    let order = sorted_distinct_registration_order(keys, genesis_hash)?;
    let actions_count = order.len() as u32;
    let mut sorted_keys = Vec::with_capacity(order.len());
    let mut actions = Vec::with_capacity(order.len());
    let mut digests = Vec::with_capacity(order.len());

    for idx in order {
        let key = keys[idx].clone();
        let digest = key.digest(genesis_hash);
        let action = encode_registration_action(&key);
        sorted_keys.push(key);
        actions.push(action);
        digests.push(digest);
    }

    let total_opaque_bytes = actions_count * REGISTRATION_ACTION_BYTES;
    let required_fee_zat = zip317_registration_bundle_fee_zat(actions_count)?;

    Ok(RegistrationBundlePlan {
        keys: sorted_keys,
        actions,
        digests,
        total_opaque_bytes,
        required_fee_zat,
        flushed_at_unix,
    })
}

/// Enforces the hard prohibition against mixing `ZKR1` registration actions with payment
/// outputs or `1,120 B` Payment Discovery actions inside a single NU9 bundle.
///
/// Rejects bundles with `has_payment_outputs == true`, action count outside `1..=8`,
/// any non-`ZKR1` or malformed payload, or non-ascending / duplicate `KeyDigest`s.
/// Returns the validated action count on success.
pub fn validate_registration_bundle_actions(
    actions_opaque_bytes: &[&[u8]],
    genesis_hash: &[u8; 32],
    has_payment_outputs: bool,
) -> Result<u32, RelayError> {
    if has_payment_outputs {
        return Err(RelayError::MixedRegistrationAndPayment {
            reason: "registration bundle MUST NOT carry payment outputs",
        });
    }
    let actions_count = u32::try_from(actions_opaque_bytes.len()).unwrap_or(u32::MAX);
    if actions_count == 0 || actions_count > BUNDLE_REGISTRATION_ACTIONS_MAX {
        return Err(RelayError::MixedRegistrationAndPayment {
            reason: "registration bundle must contain 1..=8 ZKR1 actions",
        });
    }

    let mut previous_digest: Option<KeyDigest> = None;
    for action_bytes in actions_opaque_bytes {
        if !matches!(
            parse_discovery_action(action_bytes),
            DiscoveryActionOutcome::Ignored
        ) {
            return Err(RelayError::MixedRegistrationAndPayment {
                reason: "registration bundle MUST NOT mix payment discovery actions",
            });
        }
        let ek_ref = match parse_registration_action(action_bytes) {
            RegistrationActionOutcome::Valid(ek_ref) => ek_ref,
            RegistrationActionOutcome::Ignored => {
                return Err(RelayError::MixedRegistrationAndPayment {
                    reason: "registration bundle MUST contain only ZKR1 actions",
                });
            }
            RegistrationActionOutcome::Malformed(_) => {
                return Err(RelayError::MixedRegistrationAndPayment {
                    reason: "malformed ZKR1 action in registration bundle",
                });
            }
        };
        let digest = ek_ref.digest(genesis_hash);
        if let Some(prev) = previous_digest {
            if digest <= prev {
                return Err(RelayError::MixedRegistrationAndPayment {
                    reason: "bundle ZKR1 actions must be distinct and sorted ascending by digest",
                });
            }
        }
        previous_digest = Some(digest);
    }
    Ok(actions_count)
}
