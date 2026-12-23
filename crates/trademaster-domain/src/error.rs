//! Strict, machine-readable economy error taxonomy.

use crate::auction::AuctionStatus;
use crate::ids::{InstanceId, ListingId, TradeId, TxId};
use crate::trade::TradeStatus;
use crate::types::{BindingPolicy, LockKind};
use serde::{Deserialize, Serialize};
use thiserror::Error;

/// Convenience result alias for domain and backend operations.
pub type Result<T> = std::result::Result<T, EconomyError>;

/// Machine-readable error taxonomy returned by every engine entrypoint.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Error)]
#[serde(tag = "code", rename_all = "snake_case")]
pub enum EconomyError {
    /// Caller provided an invalid argument or violated a basic invariant.
    #[error("invalid input for `{field}`: {reason}")]
    InvalidInput {
        /// Field name that failed validation.
        field: String,
        /// Human-readable validation explanation.
        reason: String,
    },

    /// Currency account lacks sufficient non-expired balance.
    #[error(
        "insufficient {currency_id} for account `{account_id}`: required {required}, available {available}"
    )]
    InsufficientFunds {
        /// Account lacking funds.
        account_id: String,
        /// Currency identifier.
        currency_id: String,
        /// Required positive minor-unit amount.
        required: i64,
        /// Available spendable balance.
        available: i64,
    },

    /// Caller reused an idempotency key with a different request payload.
    #[error("idempotency key `{key}` was already used with a different request payload")]
    IdempotencyConflict {
        /// Conflicting idempotency key.
        key: String,
    },

    /// Target entity does not exist (or does not belong to the requested realm).
    #[error("{entity_type} `{entity_id}` not found")]
    NotFound {
        /// Entity category (`item`, `trade`, `currency_account`, `subject`).
        entity_type: String,
        /// Entity identifier.
        entity_id: String,
    },

    /// Caller account does not own the targeted entity.
    #[error(
        "account `{actual_account}` is not authorized to mutate `{entity_id}` owned by `{expected_account}`"
    )]
    UnauthorizedOwner {
        /// Target entity ID.
        entity_id: String,
        /// Expected owning account.
        expected_account: String,
        /// Calling account.
        actual_account: String,
    },

    /// Optimistic concurrency version check failed.
    #[error("stale version on `{entity_id}`: expected {expected}, actual {actual}")]
    StaleVersion {
        /// Entity identifier.
        entity_id: String,
        /// Caller's expected version.
        expected: i64,
        /// Current stored version.
        actual: i64,
    },

    /// Trade confirmation or commit targeted an outdated trade revision.
    #[error("stale trade revision on `{trade_id}`: expected {expected}, actual {actual}")]
    StaleTradeRevision {
        /// Trade session identifier.
        trade_id: TradeId,
        /// Expected revision provided by caller.
        expected: i64,
        /// Current trade revision.
        actual: i64,
    },

    /// Trade session is not in a valid state for the requested transition.
    #[error("invalid trade state `{state:?}` on `{trade_id}` for action `{action}`")]
    InvalidTradeState {
        /// Trade session identifier.
        trade_id: TradeId,
        /// Current state of the trade.
        state: TradeStatus,
        /// Attempted action.
        action: String,
    },

    /// Item cannot cross the requested account/character ownership boundary.
    #[error("item `{instance_id}` is bound with policy `{policy:?}`")]
    ItemBound {
        /// Bound item instance.
        instance_id: InstanceId,
        /// Enforced binding policy.
        policy: BindingPolicy,
    },

    /// Item currently holds an active lock and cannot be mutated or re-locked.
    #[error("item `{instance_id}` is already locked ({lock_kind:?} / `{lock_ref}`)")]
    ItemAlreadyLocked {
        /// Locked item instance.
        instance_id: InstanceId,
        /// Active lock kind.
        lock_kind: LockKind,
        /// Active lock owner reference.
        lock_ref: String,
    },

    /// Unlock requested on an item with no active lock.
    #[error("item `{instance_id}` is not locked")]
    ItemNotLocked {
        /// Item instance identifier.
        instance_id: InstanceId,
    },

    /// Unlock attempted with a `lock_ref` that does not match the active lock.
    #[error(
        "lock owner mismatch on `{instance_id}`: expected `{expected_ref}`, got `{actual_ref}`"
    )]
    LockOwnerMismatch {
        /// Item instance identifier.
        instance_id: InstanceId,
        /// Stored lock reference.
        expected_ref: String,
        /// Caller-supplied lock reference.
        actual_ref: String,
    },

    /// Per-player, stack, or system cap exceeded.
    #[error("cap `{cap}` exceeded: limit {limit}, attempted {current}")]
    CapExceeded {
        /// Cap identifier (`max_open_trades`, `max_stack_size`, etc.).
        cap: String,
        /// Configured cap limit.
        limit: i64,
        /// Attempted value.
        current: i64,
    },

    /// Operation blocked by an active runtime circuit breaker.
    #[error("circuit breaker active for `{scope}`: {reason}")]
    CircuitBreakerActive {
        /// Paused subsystem or template scope.
        scope: String,
        /// Operator-supplied reason.
        reason: String,
    },

    /// Account is quarantined and blocked from outbound transfers/trades.
    #[error("account `{account_id}` is frozen/quarantined: {reason}")]
    AccountFrozen {
        /// Quarantined account.
        account_id: String,
        /// Reason for quarantine.
        reason: String,
    },

    /// Template is retired and cannot create or grow new stacks.
    #[error("template `{template_id}` is retired")]
    TemplateRetired {
        /// Retired template identifier.
        template_id: String,
    },

    /// Stack has fewer units than required for split/burn.
    #[error("insufficient quantity on `{instance_id}`: required {required}, available {available}")]
    InsufficientQuantity {
        /// Item instance identifier.
        instance_id: InstanceId,
        /// Requested quantity.
        required: i64,
        /// Available quantity.
        available: i64,
    },

    /// Two stacks cannot be merged due to mismatched realm/template/owner/binding/metadata.
    #[error("cannot merge item stacks: {reason}")]
    StackMergeMismatch {
        /// Specific mismatch reason.
        reason: String,
    },

    /// Checked integer arithmetic overflowed `i64`.
    #[error("integer overflow in `{context}`")]
    Overflow {
        /// Arithmetic operation context.
        context: String,
    },

    /// Prepared optimistic token expired before commit.
    #[error("prepared token `{token_id}` has expired")]
    PreparedTokenExpired {
        /// Token identifier.
        token_id: String,
    },

    /// Auction listing is not in a valid state for the requested transition.
    #[error("invalid auction state `{state:?}` on `{listing_id}` for action `{action}`")]
    InvalidAuctionState {
        /// Auction listing identifier.
        listing_id: ListingId,
        /// Current state of the auction.
        state: AuctionStatus,
        /// Attempted action.
        action: String,
    },

    /// Bid amount is below the required minimum bid or increment.
    #[error("bid {offered} on listing `{listing_id}` is below required minimum {min_required}")]
    BidTooLow {
        /// Auction listing identifier.
        listing_id: ListingId,
        /// Minimum acceptable bid amount.
        min_required: i64,
        /// Bid amount offered by caller.
        offered: i64,
    },

    /// Strict rollback aborted due to downstream asset movement or negative balance risk.
    #[error("strict rollback of transaction `{tx_id}` blocked: {reason}")]
    RollbackBlocked {
        /// Original transaction ID that could not be strictly reversed.
        tx_id: TxId,
        /// Summary of blocking contamination reasons.
        reason: String,
    },

    /// External IAP provider transaction was already clawed back.
    #[error("provider transaction `{provider_tx_id}` has already been clawed back")]
    AlreadyClawedBack {
        /// External provider transaction ID.
        provider_tx_id: String,
    },

    /// The operation lost a race for a lock, a connection, or time and was fully rolled back, or
    /// it lost contact with the database, which may or may not have completed it. Retrying it
    /// unchanged (with the same idempotency key) is safe in every case, takes effect once, and
    /// is expected to succeed.
    #[error("economy is busy, retry shortly: {message}")]
    Busy {
        /// Diagnostic message.
        message: String,
    },

    /// Storage or unexpected internal failure.
    #[error("internal economy error: {message}")]
    Internal {
        /// Diagnostic message.
        message: String,
    },
}

impl EconomyError {
    /// Stable, machine-readable error code string for FFI, HTTP, and telemetry.
    pub fn code(&self) -> &'static str {
        match self {
            Self::InvalidInput { .. } => "InvalidInput",
            Self::InsufficientFunds { .. } => "InsufficientFunds",
            Self::IdempotencyConflict { .. } => "IdempotencyConflict",
            Self::NotFound { .. } => "NotFound",
            Self::UnauthorizedOwner { .. } => "UnauthorizedOwner",
            Self::StaleVersion { .. } => "StaleVersion",
            Self::StaleTradeRevision { .. } => "StaleTradeRevision",
            Self::InvalidTradeState { .. } => "InvalidTradeState",
            Self::ItemBound { .. } => "ItemBound",
            Self::ItemAlreadyLocked { .. } => "ItemAlreadyLocked",
            Self::ItemNotLocked { .. } => "ItemNotLocked",
            Self::LockOwnerMismatch { .. } => "LockOwnerMismatch",
            Self::CapExceeded { .. } => "CapExceeded",
            Self::CircuitBreakerActive { .. } => "CircuitBreakerActive",
            Self::AccountFrozen { .. } => "AccountFrozen",
            Self::TemplateRetired { .. } => "TemplateRetired",
            Self::InsufficientQuantity { .. } => "InsufficientQuantity",
            Self::StackMergeMismatch { .. } => "StackMergeMismatch",
            Self::Overflow { .. } => "Overflow",
            Self::PreparedTokenExpired { .. } => "PreparedTokenExpired",
            Self::InvalidAuctionState { .. } => "InvalidAuctionState",
            Self::BidTooLow { .. } => "BidTooLow",
            Self::RollbackBlocked { .. } => "RollbackBlocked",
            Self::AlreadyClawedBack { .. } => "AlreadyClawedBack",
            Self::Busy { .. } => "Busy",
            Self::Internal { .. } => "Internal",
        }
    }

    /// Returns `true` when repeating the identical call later can succeed without the caller
    /// changing anything.
    pub fn is_retryable(&self) -> bool {
        matches!(self, Self::Busy { .. })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_busy_is_retryable() {
        let busy = EconomyError::Busy {
            message: "lock timeout".to_string(),
        };
        assert_eq!(busy.code(), "Busy");
        assert!(busy.is_retryable());
        let internal = EconomyError::Internal {
            message: "disk full".to_string(),
        };
        assert!(!internal.is_retryable());
    }
}
