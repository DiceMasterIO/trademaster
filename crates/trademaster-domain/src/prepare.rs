//! Cross-FFI Prepare -> External Validate -> Commit tokens and canonical request hashing.

use crate::crafting::CraftRequest;
use crate::error::{EconomyError, Result};
use crate::ids::{
    AccountId, CharacterId, ContainerId, InstanceId, ListingId, PreparedTokenId, RealmId, TradeId,
};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

/// The error for committing a prepared token a second time under another idempotency key.
///
/// A token authorizes one commit. Repeating that commit with its own key replays the result.
pub fn token_already_used() -> EconomyError {
    EconomyError::InvalidInput {
        field: "token".to_string(),
        reason: "this prepared token has already been committed; prepare a new one".to_string(),
    }
}

/// Optimistic token returned by `prepare_transfer_item` (holds zero DB locks across FFI).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PreparedTransferToken {
    /// Unique token ID.
    pub token_id: PreparedTokenId,
    /// Realm scope.
    pub realm_id: RealmId,
    /// Target item instance.
    pub instance_id: InstanceId,
    /// Expected item optimistic version at commit time.
    pub expected_version: i64,
    /// Expected owning account at commit time.
    pub expected_from_account: AccountId,
    /// Destination account.
    pub to_account: AccountId,
    /// Destination character.
    pub to_character: Option<CharacterId>,
    /// Destination container.
    pub to_container: ContainerId,
    /// Token issuance timestamp.
    pub issued_at: DateTime<Utc>,
    /// Token expiration deadline.
    pub expires_at: DateTime<Utc>,
    /// Hex HMAC-SHA256 over every other field, set by the issuing engine. Pass it back unchanged.
    #[serde(default)]
    pub signature: String,
}

impl PreparedTransferToken {
    /// Ensures the token has not expired at `now`.
    pub fn ensure_valid_at(&self, now: DateTime<Utc>) -> Result<()> {
        if now >= self.expires_at {
            return Err(EconomyError::PreparedTokenExpired {
                token_id: self.token_id.to_string(),
            });
        }
        Ok(())
    }
}

/// Optimistic token returned by `prepare_trade_commit` for Python/JS validation hooks.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PreparedTradeCommitToken {
    /// Unique token ID.
    pub token_id: PreparedTokenId,
    /// Realm scope.
    pub realm_id: RealmId,
    /// Target trade session.
    pub trade_id: TradeId,
    /// Trade revision verified during prepare and re-verified on commit.
    pub expected_revision: i64,
    /// Snapshot of every offered item's expected version at prepare time.
    pub item_versions: BTreeMap<InstanceId, i64>,
    /// Token issuance timestamp.
    pub issued_at: DateTime<Utc>,
    /// Token expiration deadline.
    pub expires_at: DateTime<Utc>,
    /// Hex HMAC-SHA256 over every other field, set by the issuing engine. Pass it back unchanged.
    #[serde(default)]
    pub signature: String,
}

impl PreparedTradeCommitToken {
    /// Ensures the token has not expired at `now`.
    pub fn ensure_valid_at(&self, now: DateTime<Utc>) -> Result<()> {
        if now >= self.expires_at {
            return Err(EconomyError::PreparedTokenExpired {
                token_id: self.token_id.to_string(),
            });
        }
        Ok(())
    }
}

/// Optimistic token returned by `prepare_craft` for Python/JS pre-commit recipe validation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PreparedCraftToken {
    /// Unique token ID.
    pub token_id: PreparedTokenId,
    /// Complete craft request (including deterministic `rng_seed` and pre-resolved outputs).
    pub request: CraftRequest,
    /// Snapshot of every input & catalyst item's expected optimistic version at prepare time.
    pub item_versions: BTreeMap<InstanceId, i64>,
    /// Token issuance timestamp.
    pub issued_at: DateTime<Utc>,
    /// Token expiration deadline.
    pub expires_at: DateTime<Utc>,
    /// Hex HMAC-SHA256 over every other field, set by the issuing engine. Pass it back unchanged.
    #[serde(default)]
    pub signature: String,
}

impl PreparedCraftToken {
    /// Ensures the token has not expired at `now`.
    pub fn ensure_valid_at(&self, now: DateTime<Utc>) -> Result<()> {
        if now >= self.expires_at {
            return Err(EconomyError::PreparedTokenExpired {
                token_id: self.token_id.to_string(),
            });
        }
        Ok(())
    }
}

/// Optimistic token returned by `prepare_auction_buyout` for cross-FFI validation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PreparedAuctionBuyoutToken {
    /// Unique token ID.
    pub token_id: PreparedTokenId,
    /// Realm scope.
    pub realm_id: RealmId,
    /// Target auction listing.
    pub listing_id: ListingId,
    /// Expected optimistic version of the listing.
    pub expected_listing_version: i64,
    /// Expected optimistic version of the escrowed item.
    pub expected_item_version: i64,
    /// Expected buyout price captured at prepare time.
    pub expected_buyout_price: i64,
    /// Buyer account.
    pub buyer_account_id: AccountId,
    /// Optional buyer character.
    pub buyer_character_id: Option<CharacterId>,
    /// Destination container for the purchased item.
    pub receive_container: ContainerId,
    /// Token issuance timestamp.
    pub issued_at: DateTime<Utc>,
    /// Token expiration deadline.
    pub expires_at: DateTime<Utc>,
    /// Hex HMAC-SHA256 over every other field, set by the issuing engine. Pass it back unchanged.
    #[serde(default)]
    pub signature: String,
}

impl PreparedAuctionBuyoutToken {
    /// Ensures the token has not expired at `now`.
    pub fn ensure_valid_at(&self, now: DateTime<Utc>) -> Result<()> {
        if now >= self.expires_at {
            return Err(EconomyError::PreparedTokenExpired {
                token_id: self.token_id.to_string(),
            });
        }
        Ok(())
    }
}

/// Recursively sorts JSON object keys so hashing is invariant to field order.
pub fn canonicalize_json(value: &Value) -> Value {
    match value {
        Value::Object(map) => {
            let mut sorted = BTreeMap::new();
            for (k, v) in map {
                sorted.insert(k.clone(), canonicalize_json(v));
            }
            let mut out = serde_json::Map::with_capacity(sorted.len());
            for (k, v) in sorted {
                out.insert(k, v);
            }
            Value::Object(out)
        }
        Value::Array(items) => Value::Array(items.iter().map(canonicalize_json).collect()),
        other => other.clone(),
    }
}

/// Computes a deterministic hex SHA-256 fingerprint for idempotency conflict detection.
pub fn canonical_request_hash<T: Serialize>(op: &str, payload: &T) -> Result<String> {
    let raw = serde_json::to_value(payload).map_err(|e| EconomyError::Internal {
        message: format!("failed to serialize request for hashing: {e}"),
    })?;
    let canonical = canonicalize_json(&raw);
    let encoded = serde_json::to_vec(&canonical).map_err(|e| EconomyError::Internal {
        message: format!("failed to encode canonical JSON: {e}"),
    })?;
    let mut hasher = Sha256::new();
    hasher.update(op.as_bytes());
    hasher.update(b"\0");
    hasher.update(&encoded);
    Ok(hex::encode(hasher.finalize()))
}
