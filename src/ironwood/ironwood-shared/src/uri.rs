//! ZIP 321 `req-pqek` full-key post-quantum payment request URI codec and P2 animated-UR helpers.
//!
//! Encodes and decodes `zcash:<addr>?req-pqek=<2,091 unpadded Base64url chars>` plus optional
//! `amount` and `memo` parameters. Decoders fail closed on malformed Base64url, wrong byte
//! length, invalid FIPS 203 §7.2 modulus coefficients, duplicate parameters, or unknown `req-*`
//! parameters.

use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine;
use bech32::Bech32m;

use crate::error::UriError;
use crate::protocol::{
    EncapsulationKey, SHORT_RECEIVER_HRP_MAINNET, SHORT_RECEIVER_HRP_REGTEST,
    SHORT_RECEIVER_HRP_TESTNET,
};

const ALLOWED_ADDRESS_HRPS: [&str; 9] = [
    "u",
    "utest",
    "uregtest",
    "zu",
    "zutest",
    "zuregtest",
    SHORT_RECEIVER_HRP_MAINNET,
    SHORT_RECEIVER_HRP_TESTNET,
    SHORT_RECEIVER_HRP_REGTEST,
];

/// ZIP 321 required query parameter name for full-key PQ payment requests.
pub const REQ_PQEK_PARAM_NAME: &str = "req-pqek";
/// Exact unpadded Base64url character length for a 1,568-byte ML-KEM-1024 encapsulation key.
pub const REQ_PQEK_BASE64URL_CHARS: u32 = 2_091;
/// Maximum decoded memo byte length per ZIP 321 (512-byte Zcash memo field).
pub const ZIP321_MEMO_BYTES_MAX: u32 = 512;
/// Maximum total byte length of a ZIP 321 `req-pqek` URI accepted for decoding.
pub const ZIP321_URI_BYTES_MAX: u32 = 4_096;
/// Maximum address string length in a ZIP 321 URI.
pub const ZIP321_ADDRESS_BYTES_MAX: u32 = 512;
/// Maximum number of query parameters accepted in a ZIP 321 URI.
pub const ZIP321_QUERY_PARAMS_MAX: u32 = 16;
/// Recommended single-QR byte ceiling above which wallets render multi-part animated UR (`ur:bytes`).
pub const SINGLE_QR_URI_BYTES_MAX: usize = 512;

const ZCASH_URI_SCHEME: &str = "zcash:";
const ZEC_SUPPLY_MAX: u64 = 21_000_000;
const ZEC_FRACTIONAL_DIGITS_MAX: usize = 8;

/// Decoded or constructible ZIP 321 full-key post-quantum payment request (`req-pqek`).
#[derive(Clone, Eq, PartialEq, Debug)]
pub struct PqPaymentRequest {
    /// Recipient Zcash address segment immediately following the `zcash:` scheme.
    pub address: String,
    /// Validated 1,568-byte FIPS 203 ML-KEM-1024 encapsulation key carried in `req-pqek`.
    pub ek: EncapsulationKey,
    /// Optional validated ZIP 321 decimal ZEC payment amount (e.g. `"1.25"`).
    pub amount: Option<String>,
    /// Optional raw memo payload (`<= 512` bytes per ZIP 321).
    pub memo: Option<Vec<u8>>,
}

impl PqPaymentRequest {
    /// Creates a minimal `req-pqek` payment request with validated `address` and `ek`.
    pub fn new(address: impl Into<String>, ek: EncapsulationKey) -> Result<Self, UriError> {
        let address = address.into();
        validate_address(&address)?;
        Ok(Self {
            address,
            ek,
            amount: None,
            memo: None,
        })
    }

    /// Attaches a validated ZIP 321 decimal ZEC `amount` (e.g. `"1.25"`).
    pub fn with_amount(mut self, amount: impl Into<String>) -> Result<Self, UriError> {
        let amount = amount.into();
        validate_amount(&amount)?;
        self.amount = Some(amount);
        Ok(self)
    }

    /// Attaches a validated raw `memo` payload (up to 512 bytes per ZIP 321).
    pub fn with_memo_bytes(mut self, memo: Vec<u8>) -> Result<Self, UriError> {
        validate_memo_len(&memo)?;
        self.memo = Some(memo);
        Ok(self)
    }

    /// Attaches a validated UTF-8 text `memo` (up to 512 bytes per ZIP 321).
    pub fn with_memo_text(self, memo: &str) -> Result<Self, UriError> {
        self.with_memo_bytes(memo.as_bytes().to_vec())
    }

    /// Encodes this payment request into its canonical ZIP 321 `zcash:` URI.
    pub fn encode_uri(&self) -> Result<String, UriError> {
        encode_req_pqek_uri(self)
    }

    /// Decodes a canonical ZIP 321 `req-pqek` URI, failing closed on any violation.
    pub fn decode_uri(uri: &str) -> Result<Self, UriError> {
        decode_req_pqek_uri(uri)
    }

    /// Returns `true` when the encoded UTF-8 URI exceeds [`SINGLE_QR_URI_BYTES_MAX`] and
    /// should be rendered as a multi-part animated UR (e.g. `ur:bytes`) for camera scanning.
    pub fn requires_animated_ur(&self) -> Result<bool, UriError> {
        Ok(self.encode_uri()?.len() > SINGLE_QR_URI_BYTES_MAX)
    }
}

/// Encodes a validated 1,568-byte ML-KEM-1024 encapsulation key as 2,091 unpadded Base64url chars.
pub fn encode_ek_base64url(ek: &EncapsulationKey) -> String {
    URL_SAFE_NO_PAD.encode(ek.as_bytes())
}

/// Decodes and validates a 2,091-char unpadded Base64url ML-KEM-1024 encapsulation key.
///
/// Fails closed on wrong character length, non-Base64url bytes, padding `=`, non-canonical
/// trailing bits, wrong byte length, or invalid FIPS 203 §7.2 modulus coefficients (`>= 3,329`).
pub fn decode_ek_base64url(encoded: &str) -> Result<EncapsulationKey, UriError> {
    if encoded.len() != REQ_PQEK_BASE64URL_CHARS as usize {
        return Err(UriError::InvalidReqPqekLength {
            expected_chars: REQ_PQEK_BASE64URL_CHARS,
            actual_chars: encoded.len() as u64,
        });
    }
    if !is_unpadded_base64url_ascii(encoded) {
        return Err(UriError::InvalidBase64Url {
            param: REQ_PQEK_PARAM_NAME,
        });
    }

    let decoded =
        URL_SAFE_NO_PAD
            .decode(encoded.as_bytes())
            .map_err(|_| UriError::InvalidBase64Url {
                param: REQ_PQEK_PARAM_NAME,
            })?;
    let ek = EncapsulationKey::from_slice(&decoded)?;
    if encode_ek_base64url(&ek) != encoded {
        return Err(UriError::InvalidBase64Url {
            param: REQ_PQEK_PARAM_NAME,
        });
    }
    Ok(ek)
}

/// Encodes a `PqPaymentRequest` into `zcash:<addr>?req-pqek=<2091 chars>[&amount=...][&memo=...]`.
pub fn encode_req_pqek_uri(request: &PqPaymentRequest) -> Result<String, UriError> {
    validate_address(&request.address)?;
    if let Some(amount) = &request.amount {
        validate_amount(amount)?;
    }
    if let Some(memo) = &request.memo {
        validate_memo_len(memo)?;
    }

    let ek_b64 = encode_ek_base64url(&request.ek);
    let mut uri = String::with_capacity(
        ZCASH_URI_SCHEME.len()
            + request.address.len()
            + 1
            + REQ_PQEK_PARAM_NAME.len()
            + 1
            + ek_b64.len()
            + 64,
    );
    uri.push_str(ZCASH_URI_SCHEME);
    uri.push_str(&request.address);
    uri.push('?');
    uri.push_str(REQ_PQEK_PARAM_NAME);
    uri.push('=');
    uri.push_str(&ek_b64);

    if let Some(amount) = &request.amount {
        uri.push_str("&amount=");
        uri.push_str(amount);
    }
    if let Some(memo) = &request.memo {
        let memo_b64 = URL_SAFE_NO_PAD.encode(memo);
        uri.push_str("&memo=");
        uri.push_str(&memo_b64);
    }

    if uri.len() > ZIP321_URI_BYTES_MAX as usize {
        return Err(UriError::UriTooLong {
            actual_bytes: uri.len() as u64,
            max_bytes: ZIP321_URI_BYTES_MAX,
        });
    }
    Ok(uri)
}

/// Decodes a ZIP 321 `req-pqek` URI, failing closed on any syntax, Base64url, or FIPS 203 error.
pub fn decode_req_pqek_uri(uri: &str) -> Result<PqPaymentRequest, UriError> {
    if uri.len() > ZIP321_URI_BYTES_MAX as usize {
        return Err(UriError::UriTooLong {
            actual_bytes: uri.len() as u64,
            max_bytes: ZIP321_URI_BYTES_MAX,
        });
    }
    validate_uri_characters(uri)?;

    let body = uri
        .strip_prefix(ZCASH_URI_SCHEME)
        .ok_or(UriError::InvalidScheme)?;
    let (address, query) = body.split_once('?').ok_or(UriError::MissingReqPqek)?;
    validate_address(address)?;
    if query.is_empty() || query.contains('?') {
        return Err(UriError::MalformedQueryParam);
    }

    let parsed = parse_query_params(query)?;
    let ek = parsed.ek.ok_or(UriError::MissingReqPqek)?;

    Ok(PqPaymentRequest {
        address: address.to_owned(),
        ek,
        amount: parsed.amount,
        memo: parsed.memo,
    })
}

struct ParsedQueryParams {
    ek: Option<EncapsulationKey>,
    amount: Option<String>,
    memo: Option<Vec<u8>>,
}

fn parse_query_params(query: &str) -> Result<ParsedQueryParams, UriError> {
    let mut seen_names: Vec<&str> = Vec::new();
    let mut ek: Option<EncapsulationKey> = None;
    let mut amount: Option<String> = None;
    let mut memo: Option<Vec<u8>> = None;

    for pair in query.split('&') {
        if seen_names.len() >= ZIP321_QUERY_PARAMS_MAX as usize {
            return Err(UriError::TooManyQueryParams {
                max_params: ZIP321_QUERY_PARAMS_MAX,
            });
        }
        let (name, value) = pair.split_once('=').ok_or(UriError::MalformedQueryParam)?;
        validate_param_name(name)?;
        if name == "address" || name.contains('.') {
            return Err(UriError::MalformedQueryParam);
        }
        if seen_names.contains(&name) {
            return Err(UriError::DuplicateQueryParam {
                name: name.to_owned(),
            });
        }
        seen_names.push(name);

        if name == REQ_PQEK_PARAM_NAME {
            ek = Some(decode_ek_base64url(value)?);
        } else if name == "amount" {
            validate_amount(value)?;
            amount = Some(value.to_owned());
        } else if name == "memo" {
            memo = Some(decode_memo_base64url(value)?);
        } else if name.starts_with("req-") {
            return Err(UriError::UnsupportedRequiredParam {
                name: name.to_owned(),
            });
        }
    }

    Ok(ParsedQueryParams { ek, amount, memo })
}

fn validate_uri_characters(uri: &str) -> Result<(), UriError> {
    for byte in uri.bytes() {
        if !(0x21..=0x7e).contains(&byte) || byte == b'#' {
            return Err(UriError::ForbiddenCharacter);
        }
    }
    Ok(())
}

fn validate_address(address: &str) -> Result<(), UriError> {
    if address.is_empty()
        || address.len() > ZIP321_ADDRESS_BYTES_MAX as usize
        || !address
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit())
    {
        return Err(UriError::InvalidAddress);
    }
    let checked = bech32::primitives::decode::CheckedHrpstring::new::<Bech32m>(address)
        .map_err(|_| UriError::InvalidAddress)?;
    if !ALLOWED_ADDRESS_HRPS.contains(&checked.hrp().as_str()) {
        return Err(UriError::InvalidAddress);
    }
    if checked.byte_iter().next().is_none() {
        return Err(UriError::InvalidAddress);
    }
    Ok(())
}

fn validate_param_name(name: &str) -> Result<(), UriError> {
    if name.is_empty()
        || !name.bytes().all(|byte| {
            byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'+' || byte == b'.'
        })
    {
        return Err(UriError::MalformedQueryParam);
    }
    Ok(())
}

fn validate_amount(amount: &str) -> Result<(), UriError> {
    if amount.is_empty() {
        return Err(UriError::InvalidAmount {
            value: amount.to_owned(),
        });
    }
    let (whole_str, frac_str) = match amount.split_once('.') {
        Some((whole, frac)) => (whole, Some(frac)),
        None => (amount, None),
    };
    if whole_str.is_empty() || !whole_str.bytes().all(|b| b.is_ascii_digit()) {
        return Err(UriError::InvalidAmount {
            value: amount.to_owned(),
        });
    }

    let whole_zec: u64 = whole_str.parse().map_err(|_| UriError::InvalidAmount {
        value: amount.to_owned(),
    })?;
    let mut has_nonzero_frac = false;
    if let Some(frac) = frac_str {
        if frac.is_empty()
            || frac.len() > ZEC_FRACTIONAL_DIGITS_MAX
            || !frac.bytes().all(|b| b.is_ascii_digit())
        {
            return Err(UriError::InvalidAmount {
                value: amount.to_owned(),
            });
        }
        has_nonzero_frac = frac.bytes().any(|b| b != b'0');
    }

    if whole_zec > ZEC_SUPPLY_MAX || (whole_zec == ZEC_SUPPLY_MAX && has_nonzero_frac) {
        return Err(UriError::InvalidAmount {
            value: amount.to_owned(),
        });
    }
    Ok(())
}

fn validate_memo_len(memo: &[u8]) -> Result<(), UriError> {
    if memo.len() > ZIP321_MEMO_BYTES_MAX as usize {
        return Err(UriError::MemoTooLong {
            actual_bytes: memo.len() as u64,
            max_bytes: ZIP321_MEMO_BYTES_MAX,
        });
    }
    Ok(())
}

fn decode_memo_base64url(encoded: &str) -> Result<Vec<u8>, UriError> {
    if !is_unpadded_base64url_ascii(encoded) {
        return Err(UriError::InvalidBase64Url { param: "memo" });
    }
    let decoded = URL_SAFE_NO_PAD
        .decode(encoded.as_bytes())
        .map_err(|_| UriError::InvalidBase64Url { param: "memo" })?;
    validate_memo_len(&decoded)?;
    if URL_SAFE_NO_PAD.encode(&decoded) != encoded {
        return Err(UriError::InvalidBase64Url { param: "memo" });
    }
    Ok(decoded)
}

fn is_unpadded_base64url_ascii(value: &str) -> bool {
    value
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
}
