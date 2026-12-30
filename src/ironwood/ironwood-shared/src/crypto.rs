//! Canonical `common-hybrid-mlkem` KDF (`ironwood-joinsplit-hybrid-mlkem1024-kemeleon-poc1`), discovery tag
//! derivation, direct ML-KEM trial decryption, outgoing `outCiphertext` (`ock'`) recovery,
//! and [`EnhancePirHandoff`] for zero-`GetTransaction` Enhance PIR retrieval.

use std::fmt;

use blake2b_simd::Params as Blake2bParams;
use chacha20poly1305::aead::{Aead, KeyInit};
use chacha20poly1305::{ChaCha20Poly1305, Key, Nonce};
use sha2::{Digest, Sha256};

use crate::error::ProtocolError;
use crate::protocol::{
    opaque_payload_entry_hash, KeyDigest, CHANGE_TAG_DOMAIN, CHANNEL_TAG_DOMAIN,
    COMPACT_CIPHERTEXT_PREFIX_BYTES, DISCOVERY_ACTION_BYTES, DIVERSIFIER_BYTES,
    FIRST_CONTACT_TAG_DOMAIN, HYBRID_CONTEXT, KEM_CIPHERTEXT_BYTES, KEM_SHARED_SECRET_BYTES,
    PERSONAL_CHANGE_TAG_KEY, PERSONAL_CONTEXT_HASH, PERSONAL_DIVERSIFIED_KEM_SEED,
    PERSONAL_KEM_SEED, PERSONAL_NOTE_KEY, PERSONAL_OCK, PERSONAL_OVK_HYBRID, PK_D_BYTES,
};
use crate::table::DiscoveryTag;

/// Length of a FIPS 203 ML-KEM-1024 decapsulation seed (`d || z`) in bytes.
pub const ML_KEM_SEED_BYTES: u32 = 64;

/// Plaintext byte length encrypted inside `outCiphertext` (`pk_d(32) || note_key(32)`).
pub const OUT_PLAINTEXT_BYTES: usize = 64;

/// Authenticated `outCiphertext` byte length (`pk_d(32) || note_key(32) || poly1305_tag(16)`).
pub const OUT_CIPHERTEXT_BYTES: usize = 80;

/// ZIP 32 / ZIP 333 address scope for deterministic per-address ML-KEM-1024 keypair derivation.
#[repr(u8)]
#[derive(Copy, Clone, Eq, PartialEq, Hash, Debug)]
pub enum KemDerivationScope {
    /// External receiving addresses shared with counterparties.
    External = 0,
    /// Internal change / wallet-private addresses.
    Internal = 1,
}

/// Complete Discovery PIR -> Enhance PIR handoff extracted from one matched
/// `DiscoveryEntry`.
///
/// Allows a wallet to run compact `52 B` hybrid trial decryption locally (zero compact-block
/// download) and fetch the `653 B` memo / `outCiphertext` suffix privately from `wallet-pir`
/// Enhance PIR (`/enhance/v1/query`) using `action_pos` — with **zero `GetTransaction` calls**.
#[derive(Clone, Eq, PartialEq, Debug)]
pub struct EnhancePirHandoff {
    /// Global Ironwood note commitment-tree position (key for `/enhance/v1/query`).
    pub action_pos: u64,
    /// Action input nullifier (32 bytes).
    pub nullifier: [u8; 32],
    /// Extracted note commitment `cmx` (32 bytes).
    pub cmx: [u8; 32],
    /// Ephemeral public key `ephemeralKey` (32 bytes).
    pub ephemeral_key: [u8; 32],
    /// Compact `encCiphertext[0..52]` prefix (52 bytes).
    pub enc_ciphertext_prefix: [u8; COMPACT_CIPHERTEXT_PREFIX_BYTES as usize],
    /// Verbatim `1,690 B` opaque payload (`compact_kemeleon_ct(1,658) || tag(32)`).
    pub opaque_payload: [u8; DISCOVERY_ACTION_BYTES as usize],
    /// `BLAKE2b-256("ZTxIdIrnPaylLeaf", opaque_payload)`.
    pub payload_leaf_hash: [u8; 32],
}

/// Action-scoped cryptographic inputs for hybrid note-key derivation and direct trial
/// decryption under `ironwood-joinsplit-hybrid-mlkem1024-kemeleon-poc1`.
#[derive(Copy, Clone, Debug)]
pub struct HybridNoteActionContext<'a> {
    /// 32-byte classical note key derived from `(ivk, ephemeralKey)`.
    pub native_key: &'a [u8; 32],
    /// 32-byte classical action `ephemeralKey`.
    pub ephemeral_key: &'a [u8; 32],
    /// 32-byte action note commitment `cmx`.
    pub cmx: &'a [u8; 32],
    /// Hybrid scheme context bytes (defaults to [`HYBRID_CONTEXT`]).
    pub context: &'a [u8],
}

/// Authenticated result returned when direct ML-KEM trial decryption succeeds on a fixed
/// `1,690`-byte opaque output payload.
#[derive(Clone, Eq, PartialEq)]
pub struct DirectTrialDecryption {
    /// 32-byte ML-KEM-1024 shared secret from decoding and decapsulating `opaque_payload[0..1658]`.
    pub kem_shared_secret: [u8; KEM_SHARED_SECRET_BYTES as usize],
    /// 32-byte hybrid note key `K = BLAKE2b-256("ZcashIwDlvHybKDF", ...)`.
    pub note_key: [u8; 32],
    /// Authenticated plaintext decrypted from `encCiphertext`.
    pub note_plaintext: Vec<u8>,
}

impl fmt::Debug for DirectTrialDecryption {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DirectTrialDecryption")
            .field("kem_shared_secret", &"[REDACTED]")
            .field("note_key", &"[REDACTED]")
            .field("note_plaintext", &"[REDACTED]")
            .field("note_plaintext_len", &self.note_plaintext.len())
            .finish()
    }
}

fn blake2b_hash<const N: usize>(personal: &[u8; 16], parts: &[&[u8]]) -> [u8; N] {
    let mut state = Blake2bParams::new()
        .hash_length(N)
        .personal(personal)
        .to_state();
    for part in parts {
        state.update(part);
    }
    let mut out = [0u8; N];
    out.copy_from_slice(state.finalize().as_bytes());
    out
}

/// Computes `context_hash = BLAKE2b-256("ZcashIwDlvHybCtx", context)`.
pub fn derive_context_hash(context: &[u8]) -> [u8; 32] {
    blake2b_hash(&PERSONAL_CONTEXT_HASH, &[context])
}

/// Computes the canonical `context_hash` for `ironwood-joinsplit-hybrid-mlkem1024-kemeleon-poc1`.
pub fn default_context_hash() -> [u8; 32] {
    derive_context_hash(HYBRID_CONTEXT)
}

/// Deterministically derives the canonical account-level 64-byte FIPS 203 `(d || z)`
/// ML-KEM-1024 seed from `sk_hybrid`: `BLAKE2b-512("ZakuraIwHybKemSd", sk_hybrid)`.
pub fn derive_account_kem_seed(sk_hybrid: &[u8; 32]) -> [u8; 64] {
    blake2b_hash(&PERSONAL_KEM_SEED, &[sk_hybrid])
}

/// Deterministically derives a per-diversifier 64-byte FIPS 203 `(d || z)` ML-KEM-1024 seed
/// from `sk_hybrid`: `BLAKE2b-512("ZakuraIwDivKemSd", sk_hybrid || scope || diversifier_index_le)`.
pub fn derive_diversified_kem_seed(
    sk_hybrid: &[u8; 32],
    scope: KemDerivationScope,
    diversifier_index: u32,
) -> [u8; 64] {
    blake2b_hash(
        &PERSONAL_DIVERSIFIED_KEM_SEED,
        &[sk_hybrid, &[scope as u8], &diversifier_index.to_le_bytes()],
    )
}

/// Derives `ovk_hybrid = BLAKE2b-256("ZakuraIwHybOvk__", sk_hybrid)`.
pub fn derive_ovk_hybrid(sk_hybrid: &[u8; 32]) -> [u8; 32] {
    blake2b_hash(&PERSONAL_OVK_HYBRID, &[sk_hybrid])
}

/// Derives `change_tag_key = BLAKE2b-256("ZakuraIwChgTagKy", sk_hybrid)` for private
/// self-change Discovery PIR tags (Option 5A).
pub fn derive_change_tag_key(sk_hybrid: &[u8; 32]) -> [u8; 32] {
    blake2b_hash(&PERSONAL_CHANGE_TAG_KEY, &[sk_hybrid])
}

/// Derives the 32-byte (`256`-bit) private self-change discovery tag for counter `k`:
/// `SHA-256("zcash/ironwood/discovery/v1/change\0" || genesis_hash || change_tag_key || k_le)`.
pub fn self_change_tag(
    genesis_hash: &[u8; 32],
    change_tag_key: &[u8; 32],
    counter: u64,
) -> DiscoveryTag {
    let mut hasher = Sha256::new();
    hasher.update(CHANGE_TAG_DOMAIN);
    hasher.update(genesis_hash);
    hasher.update(change_tag_key);
    hasher.update(counter.to_le_bytes());
    let hash: [u8; 32] = hasher.finalize().into();

    DiscoveryTag::from_bytes(hash)
}

/// Derives the 32-byte (`256`-bit) SHA-256 first-contact payment discovery tag binding off-chain
/// Ironwood receiver `(diversifier, pk_d)` together with `genesis_hash` and `ek_digest`.
pub fn first_contact_tag(
    genesis_hash: &[u8; 32],
    diversifier: &[u8; DIVERSIFIER_BYTES as usize],
    pk_d: &[u8; PK_D_BYTES as usize],
    ek_digest: &KeyDigest,
) -> DiscoveryTag {
    let mut hasher = Sha256::new();
    hasher.update(FIRST_CONTACT_TAG_DOMAIN);
    hasher.update(genesis_hash);
    hasher.update(diversifier);
    hasher.update(pk_d);
    hasher.update(ek_digest.as_bytes());
    let hash: [u8; 32] = hasher.finalize().into();

    DiscoveryTag::from_bytes(hash)
}

/// Derives a subsequent 32-byte (`256`-bit) SHA-256 bilateral channel discovery tag from an
/// established ML-KEM shared secret and monotonic per-channel `counter`.
pub fn channel_tag(
    genesis_hash: &[u8; 32],
    shared_secret: &[u8; KEM_SHARED_SECRET_BYTES as usize],
    counter: u64,
) -> DiscoveryTag {
    let mut hasher = Sha256::new();
    hasher.update(CHANNEL_TAG_DOMAIN);
    hasher.update(genesis_hash);
    hasher.update(shared_secret);
    hasher.update(counter.to_le_bytes());
    let hash: [u8; 32] = hasher.finalize().into();

    DiscoveryTag::from_bytes(hash)
}

/// Computes the canonical hybrid note key `K` matching `common-hybrid-mlkem`:
/// `K = BLAKE2b-256("ZcashIwDlvHybKDF", native_key || ephemeral_key || ss || cmx || leaf_hash || context_hash)`.
pub fn derive_hybrid_note_key(
    native_key: &[u8; 32],
    ephemeral_key: &[u8; 32],
    kem_shared_secret: &[u8; KEM_SHARED_SECRET_BYTES as usize],
    cmx: &[u8; 32],
    payload_leaf_hash: &[u8; 32],
    context_hash: &[u8; 32],
) -> [u8; 32] {
    blake2b_hash(
        &PERSONAL_NOTE_KEY,
        &[
            native_key,
            ephemeral_key,
            kem_shared_secret,
            cmx,
            payload_leaf_hash,
            context_hash,
        ],
    )
}

/// Computes the action-bound hybrid note key directly from raw `opaque_payload` bytes.
pub fn derive_bound_hybrid_note_key(
    native_key: &[u8; 32],
    ephemeral_key: &[u8; 32],
    kem_shared_secret: &[u8; KEM_SHARED_SECRET_BYTES as usize],
    cmx: &[u8; 32],
    opaque_payload: &[u8],
    context: &[u8],
) -> Result<[u8; 32], ProtocolError> {
    let leaf_hash = opaque_payload_entry_hash(opaque_payload)?;
    let context_hash = derive_context_hash(context);
    Ok(derive_hybrid_note_key(
        native_key,
        ephemeral_key,
        kem_shared_secret,
        cmx,
        &leaf_hash,
        &context_hash,
    ))
}

// ---------------------------------------------------------------------------
// Direct ML-KEM trial decryption
// ---------------------------------------------------------------------------

/// Extracts the leading 1,658-byte compact Kemeleon-encoded ML-KEM-1024 ciphertext
/// (`opaque_payload[0..1658]`) from a fixed `1,690`-byte opaque payload without copying.
///
/// Recipients decode this compact Kemeleon ciphertext (`common` `kemeleon::decode_compact`)
/// to a raw 1,568-byte ML-KEM-1024 ciphertext before decapsulation.
pub fn extract_trial_kem_ciphertext(
    opaque_payload: &[u8],
) -> Option<&[u8; KEM_CIPHERTEXT_BYTES as usize]> {
    if opaque_payload.len() != DISCOVERY_ACTION_BYTES as usize {
        return None;
    }
    opaque_payload[..KEM_CIPHERTEXT_BYTES as usize]
        .try_into()
        .ok()
}

/// Derives `(kem_shared_secret, note_key)` for direct ML-KEM trial decryption of any fixed
/// `1,690`-byte `opaque_payload` (`compact_kemeleon_ct(1,658) || aux(32)`).
pub fn derive_trial_hybrid_note_key<F>(
    context: &HybridNoteActionContext<'_>,
    opaque_payload: &[u8],
    decapsulate: F,
) -> Option<([u8; KEM_SHARED_SECRET_BYTES as usize], [u8; 32])>
where
    F: FnOnce(&[u8; KEM_CIPHERTEXT_BYTES as usize]) -> [u8; KEM_SHARED_SECRET_BYTES as usize],
{
    let kem_ciphertext = extract_trial_kem_ciphertext(opaque_payload)?;
    let kem_shared_secret = decapsulate(kem_ciphertext);
    let note_key = derive_bound_hybrid_note_key(
        context.native_key,
        context.ephemeral_key,
        &kem_shared_secret,
        context.cmx,
        opaque_payload,
        context.context,
    )
    .ok()?;
    Some((kem_shared_secret, note_key))
}

/// Encrypts and authenticates `note_plaintext` under a hybrid `note_key` using
/// ChaCha20-Poly1305 with the canonical zero nonce (`[0u8; 12]`).
pub fn seal_hybrid_note_ciphertext(note_key: &[u8; 32], note_plaintext: &[u8]) -> Vec<u8> {
    let cipher = ChaCha20Poly1305::new(&Key::from(*note_key));
    let nonce = Nonce::from([0u8; 12]);
    cipher
        .encrypt(&nonce, note_plaintext)
        .expect("ChaCha20Poly1305 encryption of note plaintext cannot fail")
}

/// Attempts direct ML-KEM trial decryption of an Ironwood action's `enc_ciphertext`.
pub fn try_trial_decrypt_opaque_payload<F>(
    context: &HybridNoteActionContext<'_>,
    opaque_payload: &[u8],
    enc_ciphertext: &[u8],
    decapsulate: F,
) -> Option<DirectTrialDecryption>
where
    F: FnOnce(&[u8; KEM_CIPHERTEXT_BYTES as usize]) -> [u8; KEM_SHARED_SECRET_BYTES as usize],
{
    let (kem_shared_secret, note_key) =
        derive_trial_hybrid_note_key(context, opaque_payload, decapsulate)?;
    let cipher = ChaCha20Poly1305::new(&Key::from(note_key));
    let nonce = Nonce::from([0u8; 12]);
    let note_plaintext = cipher.decrypt(&nonce, enc_ciphertext).ok()?;
    Some(DirectTrialDecryption {
        kem_shared_secret,
        note_key,
        note_plaintext,
    })
}

// ---------------------------------------------------------------------------
// Canonical sender outgoing recovery (`outCiphertext` / `ock'`)
// ---------------------------------------------------------------------------

/// Derives the canonical hybrid outgoing cipher key `ock'` matching `common-hybrid-mlkem`:
/// `ock' = BLAKE2b-256("ZcashIwDlvHybOck", ock || payload_leaf_hash || context_hash)`.
pub fn derive_outgoing_cipher_key_from_entry_hash(
    ock: &[u8; 32],
    payload_leaf_hash: &[u8; 32],
    context_hash: &[u8; 32],
) -> [u8; 32] {
    blake2b_hash(&PERSONAL_OCK, &[ock, payload_leaf_hash, context_hash])
}

/// Derives `ock'` directly from `ock`, raw `opaque_payload` bytes, and `context`.
pub fn derive_outgoing_cipher_key(
    ock: &[u8; 32],
    opaque_payload: &[u8],
    context: &[u8],
) -> Result<[u8; 32], ProtocolError> {
    let leaf_hash = opaque_payload_entry_hash(opaque_payload)?;
    let context_hash = derive_context_hash(context);
    Ok(derive_outgoing_cipher_key_from_entry_hash(
        ock,
        &leaf_hash,
        &context_hash,
    ))
}

/// Encrypts `(pk_d || note_key)` under `ock'` using ChaCha20-Poly1305 with the canonical
/// zero nonce, returning the 80-byte authenticated `outCiphertext`.
pub fn seal_outgoing_note_key(
    ock_prime: &[u8; 32],
    pk_d: &[u8; PK_D_BYTES as usize],
    note_key: &[u8; 32],
) -> [u8; OUT_CIPHERTEXT_BYTES] {
    let mut plaintext = [0u8; OUT_PLAINTEXT_BYTES];
    plaintext[0..32].copy_from_slice(pk_d);
    plaintext[32..64].copy_from_slice(note_key);

    let cipher = ChaCha20Poly1305::new(&Key::from(*ock_prime));
    let nonce = Nonce::from([0u8; 12]);
    let sealed = cipher
        .encrypt(&nonce, plaintext.as_slice())
        .expect("ChaCha20Poly1305 encryption of 64-byte outgoing plaintext cannot fail");

    let mut out = [0u8; OUT_CIPHERTEXT_BYTES];
    out.copy_from_slice(&sealed);
    out
}

/// Decrypts and authenticates an 80-byte `outCiphertext` under `ock'`, returning
/// `(pk_d, note_key)` without decapsulating `kem_ct`.
pub fn open_outgoing_note_key(
    ock_prime: &[u8; 32],
    out_ciphertext: &[u8; OUT_CIPHERTEXT_BYTES],
) -> Result<([u8; PK_D_BYTES as usize], [u8; 32]), ProtocolError> {
    let cipher = ChaCha20Poly1305::new(&Key::from(*ock_prime));
    let nonce = Nonce::from([0u8; 12]);
    let plaintext = cipher
        .decrypt(&nonce, out_ciphertext.as_slice())
        .map_err(|_| ProtocolError::OutgoingDecryptionFailed)?;
    if plaintext.len() != OUT_PLAINTEXT_BYTES {
        return Err(ProtocolError::OutgoingDecryptionFailed);
    }

    let mut pk_d = [0u8; PK_D_BYTES as usize];
    let mut note_key = [0u8; 32];
    pk_d.copy_from_slice(&plaintext[0..32]);
    note_key.copy_from_slice(&plaintext[32..64]);
    Ok((pk_d, note_key))
}
