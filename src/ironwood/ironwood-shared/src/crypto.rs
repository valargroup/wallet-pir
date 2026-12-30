//! Canonical `common-hybrid-mlkem` KDF (`ironwood-joinsplit-hybrid-mlkem1024-kemeleon-poc1`), discovery tag
//! derivation, direct ML-KEM trial decryption, outgoing `outCiphertext` (`ock'`) recovery,
//! and [`EnhancePirHandoff`] for zero-`GetTransaction` Enhance PIR retrieval.

use std::fmt;

use blake2b_simd::Params as Blake2bParams;
use chacha20poly1305::aead::{Aead, KeyInit};
use chacha20poly1305::{ChaCha20Poly1305, Key, Nonce};

use crate::error::ProtocolError;
use crate::protocol::{
    opaque_payload_entry_hash, COMPACT_CIPHERTEXT_PREFIX_BYTES, DISCOVERY_ACTION_BYTES,
    HYBRID_CONTEXT, KEM_CIPHERTEXT_BYTES, KEM_SHARED_SECRET_BYTES, PERSONAL_CONTEXT_HASH,
    PERSONAL_NOTE_KEY, PERSONAL_OCK, PK_D_BYTES,
};

/// Hybrid delivery tags, channel secret, and ML-KEM key digest matching `zcash_keys::hybrid::delivery::tags`.
pub mod delivery_tags {
    use super::blake2b_hash;
    use crate::protocol::KEY_BYTES;

    const PERSONAL_DISCOVERY_TAG: [u8; 16] = *b"ZakuraIwDiscTag1";
    const PERSONAL_CHANNEL_SECRET: [u8; 16] = *b"ZakuraIwChanSec1";

    /// Full discovery tag length in bytes.
    pub const TAG_LEN: usize = 32;
    /// Leading lookup prefix length in bytes.
    pub const LOOKUP_LEN: usize = 16;

    /// Full 32-byte discovery tag at the end of a hybrid opaque payload.
    pub type Tag = [u8; TAG_LEN];
    /// Predictable leading 16-byte lookup prefix used for PIR placement and matching.
    pub type Lookup = [u8; LOOKUP_LEN];

    fn discovery_hash(parts: &[&[u8]]) -> [u8; 32] {
        blake2b_hash(&PERSONAL_DISCOVERY_TAG, parts)
    }

    /// Extracts the leading 16-byte lookup prefix from a 32-byte tag.
    #[inline]
    pub fn lookup(tag: &Tag) -> Lookup {
        *tag.first_chunk().expect("tag is 32 bytes")
    }

    /// Computes the network-separated BLAKE2b-256 digest of a 1,568-byte ML-KEM-1024 public key.
    pub fn key_digest(genesis: &[u8; 32], ek: &[u8; KEY_BYTES as usize]) -> [u8; 32] {
        discovery_hash(&[b"zcash/ironwood/registry/v1/ek\0", genesis, ek])
    }

    /// Computes the first-contact tag from raw 43-byte Ironwood address bytes and ML-KEM public key.
    pub fn first_tag_from_raw(
        genesis: &[u8; 32],
        ironwood_raw: &[u8; 43],
        ek: &[u8; KEY_BYTES as usize],
    ) -> Tag {
        discovery_hash(&[
            b"zcash/ironwood/discovery/v1/first-contact\0",
            genesis,
            ironwood_raw,
            &key_digest(genesis, ek),
        ])
    }

    /// Derives the 32-byte channel secret from a first-contact output's hybrid `note_key`.
    pub fn channel_secret(note_key: &[u8; 32]) -> [u8; 32] {
        blake2b_hash(&PERSONAL_CHANNEL_SECRET, &[note_key])
    }

    /// Counter-indexed discovery tag sequence (`Channel` starts at 1; `Change` starts at 0).
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    pub enum Sequence {
        /// Subsequent payments on a sender-to-recipient channel.
        Channel,
        /// Self-change outputs of an account.
        Change,
    }

    impl Sequence {
        /// First counter index of this sequence.
        pub const fn start(self) -> u64 {
            match self {
                Self::Channel => 1,
                Self::Change => 0,
            }
        }

        const fn domains(self) -> [&'static [u8]; 2] {
            match self {
                Self::Channel => [
                    b"zcash/ironwood/discovery/v1/channel\0",
                    b"zcash/ironwood/discovery/v1/channel-bind\0",
                ],
                Self::Change => [
                    b"zcash/ironwood/discovery/v1/change\0",
                    b"zcash/ironwood/discovery/v1/change-bind\0",
                ],
            }
        }

        /// Computes the predictable 16-byte lookup prefix for `counter`.
        pub fn lookup(self, genesis: &[u8; 32], secret: &[u8; 32], counter: u64) -> Lookup {
            let [domain, _] = self.domains();
            lookup(&discovery_hash(&[
                domain,
                genesis,
                secret,
                &counter.to_le_bytes(),
            ]))
        }

        /// Computes the full 32-byte `cmx`-bound tag for `counter`.
        pub fn tag(
            self,
            genesis: &[u8; 32],
            secret: &[u8; 32],
            counter: u64,
            cmx: &[u8; 32],
        ) -> Tag {
            let [_, domain] = self.domains();
            let count = counter.to_le_bytes();
            let bind = discovery_hash(&[domain, genesis, secret, &count, cmx]);
            let mut tag = [0u8; TAG_LEN];
            tag[..LOOKUP_LEN].copy_from_slice(&self.lookup(genesis, secret, counter));
            tag[LOOKUP_LEN..].copy_from_slice(&bind[..TAG_LEN - LOOKUP_LEN]);
            tag
        }
    }
}

/// Length of a FIPS 203 ML-KEM-1024 decapsulation seed (`d || z`) in bytes.
pub const ML_KEM_SEED_BYTES: u32 = 64;

/// Plaintext byte length encrypted inside `outCiphertext` (`pk_d(32) || note_key(32)`).
pub const OUT_PLAINTEXT_BYTES: usize = 64;

/// Authenticated `outCiphertext` byte length (`pk_d(32) || note_key(32) || poly1305_tag(16)`).
pub const OUT_CIPHERTEXT_BYTES: usize = 80;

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
