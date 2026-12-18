//! Deterministic BLAKE2b ML-KEM-768 key derivation, discovery tag derivation,
//! action-bound hybrid note KDF, direct ML-KEM trial decryption at outset, and
//! P6 outgoing `outCiphertext` (`ock'`) recovery.

use blake2b_simd::Params as Blake2bParams;
use chacha20poly1305::aead::{Aead, KeyInit};
use chacha20poly1305::{ChaCha20Poly1305, Key, Nonce};
use sha2::{Digest, Sha256};

use crate::error::ProtocolError;
use crate::protocol::{
    opaque_payload_entry_hash, KeyDigest, BASE_ML_KEM_ACTION_BYTES, CHANNEL_TAG_DOMAIN,
    DISCOVERY_ACTION_BYTES, DISCOVERY_TAG_BYTES, DIVERSIFIER_BYTES, FIRST_CONTACT_TAG_DOMAIN,
    KEM_CIPHERTEXT_BYTES, KEM_KEY_DERIVATION_PERSONALIZATION, KEM_ROOT_DERIVATION_PERSONALIZATION,
    KEM_SHARED_SECRET_BYTES, PK_D_BYTES,
};
use crate::table::DiscoveryTag;

/// Length of a FIPS 203 ML-KEM-768 decapsulation seed (`d || z`) in bytes.
pub const ML_KEM_SEED_BYTES: u32 = 64;

/// Domain separator for deriving a hybrid Ironwood PQ note key binding off-chain `(d, pk_d)`,
/// `ek_digest`, and the ML-KEM-768 shared secret.
pub const HYBRID_NOTE_KEY_DOMAIN: &[u8] = b"zcash/ironwood/discovery/v1/hybrid-note-key\0";

/// Domain separator for action-bound hybrid note keys binding full `vOpaquePayloads[i]`,
/// `ephemeralKey`, `cmx`, ECDH shared secret, and ML-KEM-768 shared secret.
pub const HYBRID_BOUND_NOTE_KEY_DOMAIN: &[u8] =
    b"zcash/ironwood/discovery/v1/bound-hybrid-note-key\0";

/// BLAKE2b-256 16-byte personalization for deriving the entry-bound outgoing cipher key `ock'`
/// used to encrypt `(pk_d || note_key)` in `outCiphertext` (P6 outgoing recovery).
///
/// Matches the 16-byte `Zcash_Irn_*` personalization family (`Zcash_Irn_KEMRot`,
/// `Zcash_Irn_KEMKey`) as BLAKE2b personalization strings are strictly bounded to 16 bytes.
pub const OUTGOING_CIPHER_KEY_PERSONALIZATION: [u8; 16] = *b"Zcash_Irn_HybOck";

/// Plaintext byte length encrypted inside `outCiphertext` (`pk_d(32) || note_key(32)`).
pub const OUT_PLAINTEXT_BYTES: usize = 64;

/// Authenticated `outCiphertext` byte length (`pk_d(32) || note_key(32) || poly1305_tag(16)`).
pub const OUT_CIPHERTEXT_BYTES: usize = 80;

/// ZIP 32 / ZIP 333 address scope for deterministic per-address ML-KEM-768 keypair derivation.
#[repr(u8)]
#[derive(Copy, Clone, Eq, PartialEq, Hash, Debug)]
pub enum KemDerivationScope {
    /// External receiving addresses shared with counterparties.
    External = 0,
    /// Internal change / wallet-private addresses.
    Internal = 1,
}

/// Action-scoped cryptographic inputs required to derive an action-bound hybrid note key
/// and attempt direct ML-KEM trial decryption without Discovery PIR.
#[derive(Copy, Clone, Debug)]
pub struct HybridNoteActionContext<'a> {
    /// 32-byte genesis block hash in protocol byte order.
    pub genesis_hash: &'a [u8; 32],
    /// 11-byte Ironwood receiver diversifier `d`.
    pub diversifier: &'a [u8; DIVERSIFIER_BYTES as usize],
    /// 32-byte Ironwood diversified transmission key `pk_d`.
    pub pk_d: &'a [u8; PK_D_BYTES as usize],
    /// Network-separated 32-byte ML-KEM-768 encapsulation key digest `D`.
    pub ek_digest: &'a KeyDigest,
    /// 32-byte classical action `ephemeralKey`.
    pub ephemeral_key: &'a [u8; 32],
    /// 32-byte action note commitment `cmx`.
    pub cmx: &'a [u8; 32],
    /// 32-byte classical ECDH shared secret derived from `(ivk, ephemeralKey)`.
    pub ecdh_shared_secret: &'a [u8; 32],
}

/// Authenticated result returned when direct ML-KEM trial decryption succeeds on a `1,088`-
/// or `1,120`-byte opaque action payload.
#[derive(Clone, Eq, PartialEq, Debug)]
pub struct DirectTrialDecryption {
    /// 32-byte ML-KEM-768 shared secret from decapsulating `vOpaquePayloads[i][0..1088]`.
    pub kem_shared_secret: [u8; KEM_SHARED_SECRET_BYTES as usize],
    /// 32-byte action-bound hybrid note key binding the full `vOpaquePayloads[i]` slice.
    pub note_key: [u8; 32],
    /// Authenticated plaintext decrypted from `encCiphertext`.
    pub note_plaintext: Vec<u8>,
}

/// Derives a network-scoped 32-byte account ML-KEM root key from an account's 32-byte Ironwood
/// root secret and `genesis_hash`, ensuring mainnet and testnet never share ML-KEM keypairs.
pub fn derive_account_kem_root(account_secret: &[u8; 32], genesis_hash: &[u8; 32]) -> [u8; 32] {
    let mut state = Blake2bParams::new()
        .hash_length(32)
        .personal(&KEM_ROOT_DERIVATION_PERSONALIZATION)
        .to_state();
    state.update(account_secret);
    state.update(genesis_hash);
    let mut out = [0u8; 32];
    out.copy_from_slice(state.finalize().as_bytes());
    out
}

/// Deterministically derives the 64-byte FIPS 203 `(d || z)` ML-KEM-768 seed for
/// `(account_kem_root, scope, diversifier_index)` so 24-word seed restoration regenerates
/// every diversified ML-KEM keypair and `first_contact_tag` identically.
pub fn derive_diversified_kem_seed(
    account_kem_root: &[u8; 32],
    scope: KemDerivationScope,
    diversifier_index: u32,
) -> [u8; 64] {
    let mut state = Blake2bParams::new()
        .hash_length(64)
        .personal(&KEM_KEY_DERIVATION_PERSONALIZATION)
        .to_state();
    state.update(account_kem_root);
    state.update(&[scope as u8]);
    state.update(&diversifier_index.to_le_bytes());
    let mut out = [0u8; 64];
    out.copy_from_slice(state.finalize().as_bytes());
    out
}

/// Derives the first-contact payment discovery tag binding off-chain Ironwood receiver
/// `(diversifier, pk_d)` together with `genesis_hash` and `ek_digest`.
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

    let mut tag = [0u8; DISCOVERY_TAG_BYTES as usize];
    tag.copy_from_slice(&hash[0..DISCOVERY_TAG_BYTES as usize]);
    DiscoveryTag::from_bytes(tag)
}

/// Derives a subsequent bilateral channel discovery tag from an established ML-KEM shared secret
/// and monotonic per-channel `counter`.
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

    let mut tag = [0u8; DISCOVERY_TAG_BYTES as usize];
    tag.copy_from_slice(&hash[0..DISCOVERY_TAG_BYTES as usize]);
    DiscoveryTag::from_bytes(tag)
}

/// Derives a hybrid PQ Ironwood note key binding `(genesis_hash, d, pk_d, ek_digest, ss)`.
pub fn derive_hybrid_note_key(
    genesis_hash: &[u8; 32],
    diversifier: &[u8; DIVERSIFIER_BYTES as usize],
    pk_d: &[u8; PK_D_BYTES as usize],
    ek_digest: &KeyDigest,
    kem_shared_secret: &[u8; KEM_SHARED_SECRET_BYTES as usize],
) -> [u8; 32] {
    let mut hasher = Sha256::new();
    hasher.update(HYBRID_NOTE_KEY_DOMAIN);
    hasher.update(genesis_hash);
    hasher.update(diversifier);
    hasher.update(pk_d);
    hasher.update(ek_digest.as_bytes());
    hasher.update(kem_shared_secret);
    hasher.finalize().into()
}

/// Derives an action-bound hybrid Ironwood note key binding the full `vOpaquePayloads[i]`
/// bytes, `ephemeral_key`, `cmx`, ECDH shared secret, and ML-KEM-768 shared secret so a
/// copied, misdelivered, or trailing-byte-tampered payload fails decryption.
#[allow(clippy::too_many_arguments)]
pub fn derive_bound_hybrid_note_key(
    genesis_hash: &[u8; 32],
    diversifier: &[u8; DIVERSIFIER_BYTES as usize],
    pk_d: &[u8; PK_D_BYTES as usize],
    ek_digest: &KeyDigest,
    opaque_payload: &[u8],
    ephemeral_key: &[u8; 32],
    cmx: &[u8; 32],
    ecdh_shared_secret: &[u8; 32],
    kem_shared_secret: &[u8; KEM_SHARED_SECRET_BYTES as usize],
) -> Result<[u8; 32], ProtocolError> {
    if opaque_payload.is_empty() {
        return Err(ProtocolError::InvalidOpaquePayloadLength { payload_len: 0 });
    }
    let payload_len_le = (opaque_payload.len() as u64).to_le_bytes();
    let mut hasher = Sha256::new();
    hasher.update(HYBRID_BOUND_NOTE_KEY_DOMAIN);
    hasher.update(genesis_hash);
    hasher.update(diversifier);
    hasher.update(pk_d);
    hasher.update(ek_digest.as_bytes());
    hasher.update(payload_len_le);
    hasher.update(opaque_payload);
    hasher.update(ephemeral_key);
    hasher.update(cmx);
    hasher.update(ecdh_shared_secret);
    hasher.update(kem_shared_secret);
    Ok(hasher.finalize().into())
}

// ---------------------------------------------------------------------------
// Direct ML-KEM trial decryption at outset (base wallets without Discovery PIR)
// ---------------------------------------------------------------------------

/// Extracts the leading 1,088-byte ML-KEM-768 ciphertext (`vOpaquePayloads[i][0..1088]`)
/// from a base ML-KEM (`opaquePayloadLen == 1,088`) or discovery/mixed-bundle
/// (`opaquePayloadLen == 1,120`) opaque action payload without copying.
///
/// Base ML-KEM-768 wallets that do not implement Discovery PIR use this helper to ignore any
/// trailing 32-byte discovery metadata (`tag || hint`) or random filler while still passing
/// the complete `opaque_payload` slice to [`derive_bound_hybrid_note_key`]. Returns `None` for
/// any other payload length (such as `1,188`-byte `ZKR1` PKI registrations).
pub fn extract_trial_kem_ciphertext(
    opaque_payload: &[u8],
) -> Option<&[u8; KEM_CIPHERTEXT_BYTES as usize]> {
    if opaque_payload.len() != BASE_ML_KEM_ACTION_BYTES as usize
        && opaque_payload.len() != DISCOVERY_ACTION_BYTES as usize
    {
        return None;
    }
    opaque_payload[..KEM_CIPHERTEXT_BYTES as usize]
        .try_into()
        .ok()
}

/// Derives `(kem_shared_secret, note_key)` for direct ML-KEM trial decryption of any
/// `1,088`-byte base or `1,120`-byte discovery/mixed-bundle `opaque_payload`.
///
/// Extracts `kem_ct` from `opaque_payload[0..1088]`, invokes `decapsulate(kem_ct)` (which
/// performs FIPS 203 implicit rejection for non-matching ciphertexts), and binds the complete
/// `opaque_payload` bytes (including any trailing 32-byte discovery metadata or random filler)
/// into the action-bound hybrid note key. Returns `None` without calling `decapsulate` when
/// `opaque_payload.len()` is neither `1,088` nor `1,120`.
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
        context.genesis_hash,
        context.diversifier,
        context.pk_d,
        context.ek_digest,
        opaque_payload,
        context.ephemeral_key,
        context.cmx,
        context.ecdh_shared_secret,
        &kem_shared_secret,
    )
    .ok()?;
    Some((kem_shared_secret, note_key))
}

/// Encrypts and authenticates `note_plaintext` under an action-bound hybrid `note_key` using
/// ChaCha20-Poly1305 with the canonical zero nonce (`[0u8; 12]`).
pub fn seal_hybrid_note_ciphertext(note_key: &[u8; 32], note_plaintext: &[u8]) -> Vec<u8> {
    let cipher = ChaCha20Poly1305::new(&Key::from(*note_key));
    let nonce = Nonce::from([0u8; 12]);
    cipher
        .encrypt(&nonce, note_plaintext)
        .expect("ChaCha20Poly1305 encryption of note plaintext cannot fail")
}

/// Attempts direct ML-KEM trial decryption of an Ironwood action's `enc_ciphertext` for base
/// ML-KEM-768 wallets operating without Discovery PIR.
///
/// Steps performed:
/// 1. Extracts `kem_ct` from `opaque_payload[0..1088]` for `1,088`-byte base payloads or
///    `1,120`-byte discovery / random-filler payloads (returning `None` immediately for any
///    other length without invoking `decapsulate`).
/// 2. Calls `decapsulate(kem_ct)` to obtain the 32-byte FIPS 203 ML-KEM-768 shared secret
///    (implicit rejection yields a pseudorandom secret on non-matching ciphertexts).
/// 3. Binds the full `opaque_payload` bytes (including all trailing 32 bytes when length is
///    `1,120`) and `context` fields in [`derive_bound_hybrid_note_key`].
/// 4. Decrypts and authenticates `enc_ciphertext` under `note_key` with ChaCha20-Poly1305 and
///    canonical zero nonce, returning `Some(DirectTrialDecryption)` on match or `None` cleanly
///    on key mismatch, wrong action context, or tampered trailing bytes.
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
// P6 sender outgoing recovery (`outCiphertext` / `ock'`)
// ---------------------------------------------------------------------------

/// Derives the P6 entry-bound outgoing cipher key `ock'` from a classical outgoing cipher key
/// `ock`, the action's `payload_hash = BLAKE2b-256("ZTxIdIrnDlvEHash", vOpaquePayloads[i])`,
/// and `genesis_hash`:
///
/// `ock' = BLAKE2b-256("Zcash_Irn_HybOck", ock || payload_hash || genesis_hash)`.
pub fn derive_outgoing_cipher_key_from_entry_hash(
    ock: &[u8; 32],
    entry_hash: &[u8; 32],
    genesis_hash: &[u8; 32],
) -> [u8; 32] {
    let mut state = Blake2bParams::new()
        .hash_length(32)
        .personal(&OUTGOING_CIPHER_KEY_PERSONALIZATION)
        .to_state();
    state.update(ock);
    state.update(entry_hash);
    state.update(genesis_hash);
    let mut out = [0u8; 32];
    out.copy_from_slice(state.finalize().as_bytes());
    out
}

/// Derives the P6 entry-bound outgoing cipher key `ock'` directly from `ock`, the raw
/// `vOpaquePayloads[i]` bytes, and `genesis_hash`.
pub fn derive_outgoing_cipher_key(
    ock: &[u8; 32],
    opaque_payload: &[u8],
    genesis_hash: &[u8; 32],
) -> Result<[u8; 32], ProtocolError> {
    let entry_hash = opaque_payload_entry_hash(opaque_payload)?;
    Ok(derive_outgoing_cipher_key_from_entry_hash(
        ock,
        &entry_hash,
        genesis_hash,
    ))
}

/// Encrypts `(pk_d || note_key)` under `ock'` using ChaCha20-Poly1305 with the canonical
/// zero nonce (matching Zcash `outCiphertext`), returning the 80-byte authenticated ciphertext.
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
/// `(pk_d, note_key)` so a sender restoring from seed can recover `note_key` without
/// decapsulating `kem_ct`.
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
