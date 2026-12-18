//! FIPS 203 § 7.2 ML-KEM-1024 encapsulation key modulus validation.
//!
//! Implemented directly inside `zakura-server-chain` rather than imported from
//! `ironwood-shared` to preserve the one-way dependency boundary between
//! `src/shared/` chain readers and product crates (`tools/ci/chain_graph.py`).

use super::{
    ML_KEM_1024_POLY_BYTES, ML_KEM_MODULUS_Q, MalformedRegistrationReason, REGISTRATION_KEY_BYTES,
};

/// Validates an ML-KEM-1024 encapsulation key against FIPS 203 § 7.2.
///
/// Checks all 1,024 little-endian 12-bit polynomial coefficients packed into the first
/// 1,536 bytes (`ByteEncode_12(t_hat)`, two coefficients per 3 bytes) and requires every
/// coefficient to be strictly less than `q = 3,329`. The trailing 32-byte public seed
/// `rho` is unconstrained.
///
/// Returns the index and value of the first out-of-range coefficient on failure.
///
/// This check lives independently in `zakura-server-chain` so the shared chain layer can
/// reject non-canonical keys without depending on `ironwood-shared`.
pub fn validate_fips203_ek(
    encapsulation_key: &[u8; REGISTRATION_KEY_BYTES],
) -> Result<(), MalformedRegistrationReason> {
    let encoded_polynomials = &encapsulation_key[..ML_KEM_1024_POLY_BYTES];
    for (chunk_index, packed_pair) in encoded_polynomials.chunks_exact(3).enumerate() {
        let even_coeff = u16::from(packed_pair[0]) | (u16::from(packed_pair[1] & 0x0f) << 8);
        if even_coeff >= ML_KEM_MODULUS_Q {
            return Err(MalformedRegistrationReason::InvalidFips203Modulus {
                coeff_index: chunk_index * 2,
                coeff_value: even_coeff,
            });
        }

        let odd_coeff = u16::from(packed_pair[1] >> 4) | (u16::from(packed_pair[2]) << 4);
        if odd_coeff >= ML_KEM_MODULUS_Q {
            return Err(MalformedRegistrationReason::InvalidFips203Modulus {
                coeff_index: chunk_index * 2 + 1,
                coeff_value: odd_coeff,
            });
        }
    }
    Ok(())
}
