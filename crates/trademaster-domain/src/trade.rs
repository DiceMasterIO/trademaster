//! Anti-scam revision-locked P2P trade session state machine.

use crate::error::{EconomyError, Result};
use crate::ids::{AccountId, CharacterId, ContainerId, CurrencyId, InstanceId, RealmId, TradeId};
use crate::types::{CurrencyBucket, PlannedSpendLeg, checked_add_i64, checked_sub_i64};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::str::FromStr;

/// Default maximum simultaneous open P2P trades per character.
pub const DEFAULT_MAX_OPEN_TRADES_PER_CHARACTER: i64 = 1;

/// Exact originating bucket provenance for escrowed currency on a trade side.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EscrowCurrencyLeg {
    /// Original player currency account key that funded this leg.
    pub source_account_key: String,
    /// Original bucket (`Paid`, `Free`, `PromoExpiring`).
    pub bucket: CurrencyBucket,
    /// Original expiration timestamp (`None` for non-expiring buckets).
    pub expires_at: Option<DateTime<Utc>>,
    /// Strictly positive escrowed minor-unit amount from this leg.
    pub amount: i64,
}

/// Lifecycle state of a P2P trade session.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TradeStatus {
    /// Active session accepting offer changes, confirmations, cancellation, or expiry.
    Open,
    /// Atomically settled; items and currencies swapped.
    Committed,
    /// Cancelled by a participant or admin; escrowed assets released.
    Cancelled,
    /// Expired by sweeper or deadline; escrowed assets released.
    Expired,
}

impl TradeStatus {
    /// Canonical database string representation.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Open => "open",
            Self::Committed => "committed",
            Self::Cancelled => "cancelled",
            Self::Expired => "expired",
        }
    }
}

impl fmt::Display for TradeStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for TradeStatus {
    type Err = EconomyError;

    fn from_str(s: &str) -> Result<Self> {
        match s {
            "open" => Ok(Self::Open),
            "committed" => Ok(Self::Committed),
            "cancelled" => Ok(Self::Cancelled),
            "expired" => Ok(Self::Expired),
            other => Err(EconomyError::InvalidInput {
                field: "trade_status".to_string(),
                reason: format!("unknown trade status `{other}`"),
            }),
        }
    }
}

/// One participant's offers and confirmation flag in a P2P trade.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TradeSide {
    /// Participant account identifier.
    pub account_id: AccountId,
    /// Optional participant character identifier.
    pub character_id: Option<CharacterId>,
    /// Container where items received by this participant are delivered on commit.
    pub receive_container: ContainerId,
    /// Whether this side has confirmed the current revision.
    pub confirmed: bool,
    /// Item instances currently locked into this trade by this side.
    pub item_offers: BTreeSet<InstanceId>,
    /// Escrowed currency totals (`currency_id -> positive minor units`).
    pub currency_offers: BTreeMap<CurrencyId, i64>,
    /// Exact originating bucket legs funding `currency_offers` (prevents promo/paid laundering).
    pub escrow_legs: BTreeMap<CurrencyId, Vec<EscrowCurrencyLeg>>,
}

impl TradeSide {
    /// Creates an empty, unconfirmed participant side with a target receive container.
    pub fn new(
        account_id: AccountId,
        character_id: Option<CharacterId>,
        receive_container: ContainerId,
    ) -> Self {
        Self {
            account_id,
            character_id,
            receive_container,
            confirmed: false,
            item_offers: BTreeSet::new(),
            currency_offers: BTreeMap::new(),
            escrow_legs: BTreeMap::new(),
        }
    }
}

/// Result of modifying an open trade's offers (used to emit revision/unconfirm events).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TradeMutation {
    /// Revision before the offer edit.
    pub old_revision: i64,
    /// Revision after the offer edit.
    pub new_revision: i64,
    /// True if at least one participant's confirmation flag was reset to `false`.
    pub confirmations_reset: bool,
}

/// Revision-locked two-party trade session (`ledger.trade_sessions`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TradeSession {
    /// Globally unique UUIDv7 trade ID.
    pub trade_id: TradeId,
    /// Realm scope.
    pub realm_id: RealmId,
    /// Monotonically increasing revision bumped on every offer mutation.
    pub revision: i64,
    /// Current lifecycle state.
    pub status: TradeStatus,
    /// Authoritative expiration deadline.
    pub expires_at: DateTime<Utc>,
    /// Timestamp when trade opened.
    pub created_at: DateTime<Utc>,
    /// Initiating side.
    pub initiator: TradeSide,
    /// Counterparty side.
    pub counterparty: TradeSide,
}

impl TradeSession {
    /// Opens a new trade session at revision `1`.
    #[allow(clippy::too_many_arguments)]
    pub fn open(
        trade_id: TradeId,
        realm_id: RealmId,
        initiator_account: AccountId,
        initiator_character: Option<CharacterId>,
        initiator_receive_container: ContainerId,
        counterparty_account: AccountId,
        counterparty_character: Option<CharacterId>,
        counterparty_receive_container: ContainerId,
        now: DateTime<Utc>,
        expires_at: DateTime<Utc>,
    ) -> Result<Self> {
        if initiator_account == counterparty_account
            && initiator_character == counterparty_character
        {
            return Err(EconomyError::InvalidInput {
                field: "counterparty".to_string(),
                reason: "cannot open a P2P trade with the exact same account and character"
                    .to_string(),
            });
        }
        if expires_at <= now {
            return Err(EconomyError::InvalidInput {
                field: "expires_at".to_string(),
                reason: "trade expiration must be strictly in the future".to_string(),
            });
        }
        Ok(Self {
            trade_id,
            realm_id,
            revision: 1,
            status: TradeStatus::Open,
            expires_at,
            created_at: now,
            initiator: TradeSide::new(
                initiator_account,
                initiator_character,
                initiator_receive_container,
            ),
            counterparty: TradeSide::new(
                counterparty_account,
                counterparty_character,
                counterparty_receive_container,
            ),
        })
    }

    /// Ensures the trade is `Open` and has not passed `expires_at` at `now`.
    pub fn ensure_open_and_live(&self, now: DateTime<Utc>, action: &'static str) -> Result<()> {
        if self.status != TradeStatus::Open {
            return Err(EconomyError::InvalidTradeState {
                trade_id: self.trade_id,
                state: self.status,
                action: action.to_string(),
            });
        }
        if now >= self.expires_at {
            return Err(EconomyError::InvalidTradeState {
                trade_id: self.trade_id,
                state: TradeStatus::Expired,
                action: action.to_string(),
            });
        }
        Ok(())
    }

    /// Resolves whether `account_id` is the initiator (`true`) or counterparty (`false`).
    pub fn side_index(&self, account_id: &AccountId) -> Result<bool> {
        if &self.initiator.account_id == account_id {
            Ok(true)
        } else if &self.counterparty.account_id == account_id {
            Ok(false)
        } else {
            Err(EconomyError::UnauthorizedOwner {
                entity_id: self.trade_id.to_string(),
                expected_account: format!(
                    "{} or {}",
                    self.initiator.account_id, self.counterparty.account_id
                ),
                actual_account: account_id.to_string(),
            })
        }
    }

    /// Returns the counterparty side for the given participating `account_id`.
    pub fn other_side(&self, account_id: &AccountId) -> Result<&TradeSide> {
        if self.side_index(account_id)? {
            Ok(&self.counterparty)
        } else {
            Ok(&self.initiator)
        }
    }

    /// Bumps revision and resets both sides' confirmations.
    pub fn bump_revision(&mut self) -> TradeMutation {
        let old_revision = self.revision;
        let confirmations_reset = self.initiator.confirmed || self.counterparty.confirmed;
        self.revision += 1;
        self.initiator.confirmed = false;
        self.counterparty.confirmed = false;
        TradeMutation {
            old_revision,
            new_revision: self.revision,
            confirmations_reset,
        }
    }

    /// Adds an item offer to `account_id`'s side, bumping revision & resetting confirmations.
    pub fn add_item(
        &mut self,
        account_id: &AccountId,
        instance_id: InstanceId,
        now: DateTime<Utc>,
    ) -> Result<TradeMutation> {
        self.ensure_open_and_live(now, "add_item")?;
        let is_init = self.side_index(account_id)?;
        let side = if is_init {
            &mut self.initiator
        } else {
            &mut self.counterparty
        };
        if !side.item_offers.insert(instance_id) {
            return Err(EconomyError::InvalidInput {
                field: "instance_id".to_string(),
                reason: "item is already offered in this trade".to_string(),
            });
        }
        Ok(self.bump_revision())
    }

    /// Removes an item offer from `account_id`'s side, bumping revision & resetting confirmations.
    pub fn remove_item(
        &mut self,
        account_id: &AccountId,
        instance_id: InstanceId,
        now: DateTime<Utc>,
    ) -> Result<TradeMutation> {
        self.ensure_open_and_live(now, "remove_item")?;
        let is_init = self.side_index(account_id)?;
        let side = if is_init {
            &mut self.initiator
        } else {
            &mut self.counterparty
        };
        if !side.item_offers.remove(&instance_id) {
            return Err(EconomyError::NotFound {
                entity_type: "trade_item_offer".to_string(),
                entity_id: instance_id.to_string(),
            });
        }
        Ok(self.bump_revision())
    }

    /// Sets `account_id`'s offered currency amount (`0` removes the currency offer),
    /// returning `(previous_amount, TradeMutation)`.
    pub fn set_currency(
        &mut self,
        account_id: &AccountId,
        currency_id: CurrencyId,
        amount: i64,
        now: DateTime<Utc>,
    ) -> Result<(i64, TradeMutation)> {
        self.ensure_open_and_live(now, "set_currency")?;
        if amount < 0 {
            return Err(EconomyError::InvalidInput {
                field: "amount".to_string(),
                reason: "trade currency offer cannot be negative".to_string(),
            });
        }
        let is_init = self.side_index(account_id)?;
        let side = if is_init {
            &mut self.initiator
        } else {
            &mut self.counterparty
        };
        let prev = side.currency_offers.get(&currency_id).copied().unwrap_or(0);
        if amount == 0 {
            side.currency_offers.remove(&currency_id);
        } else {
            side.currency_offers.insert(currency_id, amount);
        }
        let mutation = self.bump_revision();
        Ok((prev, mutation))
    }

    /// Marks `account_id` as confirmed for `expected_revision`.
    pub fn confirm(
        &mut self,
        account_id: &AccountId,
        expected_revision: i64,
        now: DateTime<Utc>,
    ) -> Result<bool> {
        self.ensure_open_and_live(now, "confirm")?;
        if self.revision != expected_revision {
            return Err(EconomyError::StaleTradeRevision {
                trade_id: self.trade_id,
                expected: expected_revision,
                actual: self.revision,
            });
        }
        let is_init = self.side_index(account_id)?;
        let side = if is_init {
            &mut self.initiator
        } else {
            &mut self.counterparty
        };
        side.confirmed = true;
        Ok(self.initiator.confirmed && self.counterparty.confirmed)
    }

    /// Validates that the trade can atomically commit right now at `expected_revision`.
    pub fn validate_commit(&self, expected_revision: i64, now: DateTime<Utc>) -> Result<()> {
        self.ensure_open_and_live(now, "commit")?;
        if self.revision != expected_revision {
            return Err(EconomyError::StaleTradeRevision {
                trade_id: self.trade_id,
                expected: expected_revision,
                actual: self.revision,
            });
        }
        if !self.initiator.confirmed || !self.counterparty.confirmed {
            return Err(EconomyError::InvalidTradeState {
                trade_id: self.trade_id,
                state: self.status,
                action: "commit requires both participants to confirm".to_string(),
            });
        }
        Ok(())
    }
}

/// Merges newly escrowed spend legs into `existing`, preserving source bucket & expiry metadata.
pub fn add_escrow_legs(
    existing: &mut Vec<EscrowCurrencyLeg>,
    added: &[PlannedSpendLeg],
) -> Result<()> {
    for leg in added {
        if let Some(slot) = existing
            .iter_mut()
            .find(|e| e.source_account_key == leg.source_account_key)
        {
            slot.amount = checked_add_i64(slot.amount, leg.amount, "add_escrow_legs")?;
        } else {
            existing.push(EscrowCurrencyLeg {
                source_account_key: leg.source_account_key.clone(),
                bucket: leg.bucket,
                expires_at: leg.expires_at,
                amount: leg.amount,
            });
        }
    }
    Ok(())
}

/// Peels `refund_amount` LIFO from `existing` escrow legs back to exact originating buckets.
pub fn take_refund_legs(
    existing: &mut Vec<EscrowCurrencyLeg>,
    refund_amount: i64,
) -> Result<Vec<EscrowCurrencyLeg>> {
    let mut remaining = refund_amount;
    let mut refunded = Vec::new();
    while remaining > 0 {
        let Some(last) = existing.last_mut() else {
            return Err(EconomyError::Internal {
                message: format!(
                    "escrow leg underflow: {remaining} minor units unaccounted for during refund"
                ),
            });
        };
        let take = last.amount.min(remaining);
        refunded.push(EscrowCurrencyLeg {
            source_account_key: last.source_account_key.clone(),
            bucket: last.bucket,
            expires_at: last.expires_at,
            amount: take,
        });
        last.amount = checked_sub_i64(last.amount, take, "take_refund_legs")?;
        remaining = checked_sub_i64(remaining, take, "take_refund_legs")?;
        if last.amount == 0 {
            existing.pop();
        }
    }
    Ok(refunded)
}
