//! Keyed signatures that make prepared tokens tamper-evident while they pass through game code.
//!
//! Prepared tokens travel to Python or JavaScript validation hooks and back. The signature binds
//! every field, so a token can only be committed exactly as the engine issued it.

use crate::error::{EconomyError, Result};
use crate::prepare::{
    PreparedAuctionBuyoutToken, PreparedCraftToken, PreparedTradeCommitToken, PreparedTransferToken,
};
use hmac::{Hmac, Mac};
use serde::Serialize;
use serde_json::{Number, Value};
use sha2::Sha256;
use std::fmt;

/// Length in bytes of a token signing key.
pub const TOKEN_KEY_LEN: usize = 32;

/// Largest integer magnitude a JSON double represents exactly (2^53).
const MAX_EXACT_F64_INT: f64 = 9_007_199_254_740_992.0;

/// A prepared token carrying a signature over all of its other fields.
pub trait SignedToken: Serialize {
    /// Domain-separation tag: a signature for one token type never verifies for another.
    const TOKEN_TYPE: &'static str;

    /// Hex-encoded signature; empty when the token was never signed.
    fn signature(&self) -> &str;

    /// Stores the hex-encoded signature.
    fn set_signature(&mut self, signature: String);
}

macro_rules! impl_signed_token {
    ($($token:ty => $tag:literal),+ $(,)?) => {$(
        impl SignedToken for $token {
            const TOKEN_TYPE: &'static str = $tag;

            fn signature(&self) -> &str {
                &self.signature
            }

            fn set_signature(&mut self, signature: String) {
                self.signature = signature;
            }
        }
    )+};
}

impl_signed_token!(
    PreparedTransferToken => "trademaster.token.transfer.v1",
    PreparedTradeCommitToken => "trademaster.token.trade_commit.v1",
    PreparedCraftToken => "trademaster.token.craft.v1",
    PreparedAuctionBuyoutToken => "trademaster.token.auction_buyout.v1",
);

/// Signs and verifies prepared tokens with HMAC-SHA256.
#[derive(Clone)]
pub struct TokenSigner {
    key: [u8; TOKEN_KEY_LEN],
}

impl fmt::Debug for TokenSigner {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("TokenSigner(<redacted>)")
    }
}

impl TokenSigner {
    /// Creates a signer from a secret key, which must come from a cryptographic random source.
    pub const fn new(key: [u8; TOKEN_KEY_LEN]) -> Self {
        Self { key }
    }

    /// Creates a signer from stored key bytes, which must be exactly [`TOKEN_KEY_LEN`] long.
    pub fn from_slice(key: &[u8]) -> Result<Self> {
        key.try_into()
            .map(Self::new)
            .map_err(|_| EconomyError::Internal {
                message: format!("token signing key must be {TOKEN_KEY_LEN} bytes"),
            })
    }

    /// Signs `token` in place, replacing any previous signature.
    pub fn sign<T: SignedToken>(&self, token: &mut T) -> Result<()> {
        let mac = self.mac(token)?;
        token.set_signature(hex::encode(mac.finalize().into_bytes()));
        Ok(())
    }

    /// Verifies in constant time that this key signed exactly this token.
    pub fn verify<T: SignedToken>(&self, token: &T) -> Result<()> {
        let mac = self.mac(token)?;
        hex::decode(token.signature())
            .ok()
            .and_then(|signature| mac.verify_slice(&signature).ok())
            .ok_or_else(|| EconomyError::InvalidInput {
                field: "token".to_string(),
                reason: "prepared token was altered or not issued by this engine".to_string(),
            })
    }

    fn mac<T: SignedToken>(&self, token: &T) -> Result<Hmac<Sha256>> {
        let internal = |e: &dyn fmt::Display| EconomyError::Internal {
            message: format!("failed to encode prepared token: {e}"),
        };
        let mut content = serde_json::to_value(token).map_err(|e| internal(&e))?;
        if let Some(fields) = content.as_object_mut() {
            fields.remove("signature");
        }
        let encoded = serde_json::to_vec(&normalize(content)).map_err(|e| internal(&e))?;
        let mut mac = Hmac::<Sha256>::new_from_slice(&self.key).map_err(|e| internal(&e))?;
        mac.update(T::TOKEN_TYPE.as_bytes());
        mac.update(b"\0");
        mac.update(&encoded);
        Ok(mac)
    }
}

/// Sorts object keys and writes integral doubles as integers.
///
/// JavaScript turns `1.0` into `1` on a round trip. That is the same JSON number, so it must not
/// invalidate the signature.
fn normalize(value: Value) -> Value {
    match value {
        Value::Object(map) => {
            let mut entries: Vec<(String, Value)> =
                map.into_iter().map(|(k, v)| (k, normalize(v))).collect();
            entries.sort_by(|a, b| a.0.cmp(&b.0));
            Value::Object(entries.into_iter().collect())
        }
        Value::Array(items) => Value::Array(items.into_iter().map(normalize).collect()),
        Value::Number(n) => Value::Number(normalize_number(n)),
        other => other,
    }
}

#[allow(clippy::cast_possible_truncation)]
fn normalize_number(number: Number) -> Number {
    match number.as_f64() {
        Some(f) if number.is_f64() && f.fract() == 0.0 && f.abs() <= MAX_EXACT_F64_INT => {
            Number::from(f as i64)
        }
        _ => number,
    }
}
