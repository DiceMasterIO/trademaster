//! Anti-scam revision-locked P2P trade session state machine.

use crate::clock::{checked_deadline, saturating_deadline};
use crate::error::{EconomyError, Result};
use crate::ids::{AccountId, CharacterId, ContainerId, CurrencyId, InstanceId, RealmId, TradeId};
use crate::types::{
    CurrencyBucket, PlannedSpendLeg, SettlementTimes, SpendPriority, account_key_with_expiry,
    checked_add_i64, checked_sub_i64, spend_order,
};
use chrono::{DateTime, Duration, SubsecRound, Utc};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::str::FromStr;

/// Default maximum simultaneous open P2P trades per character.
pub const DEFAULT_MAX_OPEN_TRADES_PER_CHARACTER: i64 = 1;

/// Default maximum lifetime of a P2P trade session, in seconds (24 hours).
pub const DEFAULT_MAX_TRADE_TTL_SECS: i64 = 86_400;

/// Validates a requested trade lifetime against `max_ttl` and returns the resulting deadline.
pub fn trade_deadline(
    now: DateTime<Utc>,
    ttl: Duration,
    max_ttl: Duration,
) -> Result<DateTime<Utc>> {
    if ttl > max_ttl {
        return Err(EconomyError::InvalidInput {
            field: "ttl".to_string(),
            reason: format!(
                "trade ttl exceeds the maximum of {} seconds",
                max_ttl.num_seconds()
            ),
        });
    }
    checked_deadline(now, ttl, "ttl")
}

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

impl EscrowCurrencyLeg {
    /// Extends the life of this money by `held`, a time during which the engine kept its owner
    /// from getting it back. It then belongs to the bucket with the later expiry, and
    /// `source_account_key` names that one. Returns the previous key if anything changed.
    pub fn stop_clock(&mut self, held: Duration) -> Option<String> {
        // Account keys carry milliseconds.
        let extended = saturating_deadline(self.expires_at?, held).trunc_subsecs(3);
        let key = account_key_with_expiry(&self.source_account_key, extended);
        if key == self.source_account_key {
            return None;
        }
        self.expires_at = Some(extended);
        Some(std::mem::replace(&mut self.source_account_key, key))
    }
}

/// Joins legs that name the same account. Extending two expiries that are less than a
/// millisecond apart can make their buckets one and the same.
pub fn merge_escrow_legs(legs: &mut Vec<EscrowCurrencyLeg>) {
    let mut merged: Vec<EscrowCurrencyLeg> = Vec::with_capacity(legs.len());
    for leg in legs.drain(..) {
        match merged
            .iter_mut()
            .find(|m| m.source_account_key == leg.source_account_key)
        {
            // Together the legs are one bid or deposit, whose amount fits.
            Some(m) => m.amount = m.amount.saturating_add(leg.amount),
            None => merged.push(leg),
        }
    }
    *legs = merged;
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
    /// Whether this participant has taken part: always for the initiator, and from the first
    /// offer or confirmation for the counterparty. Read it through [`Self::is_engaged`].
    #[serde(default)]
    pub engaged: bool,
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
            engaged: false,
        }
    }

    /// Returns `true` once this participant counts toward their open-trade cap.
    ///
    /// Current offers and confirmations count as well, which covers sessions stored before the
    /// `engaged` flag existed.
    pub fn is_engaged(&self) -> bool {
        self.engaged
            || self.confirmed
            || !self.item_offers.is_empty()
            || !self.currency_offers.is_empty()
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
        if initiator_account == counterparty_account {
            return Err(EconomyError::InvalidInput {
                field: "counterparty".to_string(),
                reason: "cannot open a P2P trade within one account; use transfer_item or \
                         transfer_currency to move assets between its characters"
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
            initiator: TradeSide {
                engaged: true,
                ..TradeSide::new(
                    initiator_account,
                    initiator_character,
                    initiator_receive_container,
                )
            },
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

    /// Returns `true` if this session occupies a slot of the open-trade cap of
    /// `(account_id, character_id)` at `now`.
    ///
    /// A pending invitation does not count for its counterparty until they engage, so strangers
    /// cannot block a player by opening trades with them.
    pub fn counts_toward_cap(
        &self,
        account_id: &AccountId,
        character_id: Option<&CharacterId>,
        now: DateTime<Utc>,
    ) -> bool {
        let matches =
            |s: &TradeSide| &s.account_id == account_id && s.character_id.as_ref() == character_id;
        self.status == TradeStatus::Open
            && self.expires_at > now
            && (matches(&self.initiator)
                || (matches(&self.counterparty) && self.counterparty.is_engaged()))
    }

    /// Returns the side `account_id` acts for if its next offer or confirmation is its first, in
    /// which case the open-trade cap must be checked before applying it.
    pub fn side_to_engage(&self, account_id: &AccountId) -> Result<Option<&TradeSide>> {
        let is_initiator = self.side_index(account_id)?;
        Ok((!is_initiator && !self.counterparty.is_engaged()).then_some(&self.counterparty))
    }

    /// Times that decide the expiry of exchanged currency when the trade commits at `now`.
    pub fn settlement_times(&self, now: DateTime<Utc>) -> SettlementTimes {
        SettlementTimes {
            deadline: self.expires_at,
            settled_at: now,
            credited_at: now,
        }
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
        side.engaged = true;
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
            side.engaged = true;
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
        side.engaged = true;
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

/// Returns `refund_amount` from `existing` escrow legs in the reverse of the order in which
/// `priority` spends buckets, whatever order the legs were stored in.
///
/// Lowering an offer therefore undoes the most recent part of raising it with the same priority.
/// Fails without touching `existing` when the legs do not cover the refund.
pub fn take_refund_legs_by_priority(
    existing: &mut Vec<EscrowCurrencyLeg>,
    refund_amount: i64,
    priority: SpendPriority,
) -> Result<Vec<EscrowCurrencyLeg>> {
    let held: i128 = existing.iter().map(|l| i128::from(l.amount)).sum();
    if held < i128::from(refund_amount) {
        return Err(EconomyError::Internal {
            message: format!(
                "escrow leg underflow: refund of {refund_amount} exceeds escrowed {held}"
            ),
        });
    }
    existing.sort_by(|a, b| {
        spend_order(
            priority,
            (a.bucket, a.expires_at, &a.source_account_key),
            (b.bucket, b.expires_at, &b.source_account_key),
        )
    });
    take_refund_legs(existing, refund_amount)
}

/// Peels `refund_amount` LIFO from `existing` escrow legs back to exact originating buckets.
///
/// Depends on storage order; prefer [`take_refund_legs_by_priority`].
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
