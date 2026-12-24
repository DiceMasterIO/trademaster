//! Pure Sans-I/O LiveOps rollback (3 explicit modes) and IAP chargeback clawback types.

use crate::auction::PayoutStatus;
use crate::error::{EconomyError, Result};
use crate::events::{
    CraftConsumedItem, CraftEventSnapshot, EconomyEvent, EventType, ItemSnapshot, RollbackSupport,
};
use crate::ids::{
    AccountId, CharacterId, ContainerId, CurrencyId, InstanceId, ListingId, ProviderTxId, RealmId,
    SubjectId, TxId,
};
use crate::prepare::canonicalize_json;
use crate::promo::PromoBuckets;
use crate::types::{
    BindingPolicy, CurrencyAccount, CurrencyBucket, CurrencyPosting, ItemInstance, SettlementTimes,
    account_key_expiry, account_key_with_expiry, is_escrow_account_key, is_player_account_key,
    proceeds_expiry,
};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::str::FromStr;

/// Explicit execution mode for audited LiveOps transaction rollbacks (`AdminOps::rollback_tx`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RollbackMode {
    /// Read-only blast-radius and downstream-contamination analysis; mutates nothing.
    DryRun,
    /// Aborts if any affected item moved downstream, is locked, or if any player balance would
    /// end below zero.
    Strict,
    /// Reverses currency (allowing negative debt on exploiters) and flags moved downstream items as `tainted`.
    Compensating,
}

impl RollbackMode {
    /// Canonical string representation.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::DryRun => "dry_run",
            Self::Strict => "strict",
            Self::Compensating => "compensating",
        }
    }
}

impl fmt::Display for RollbackMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for RollbackMode {
    type Err = EconomyError;

    fn from_str(s: &str) -> Result<Self> {
        match s {
            "dry_run" | "dry-run" => Ok(Self::DryRun),
            "strict" => Ok(Self::Strict),
            "compensating" => Ok(Self::Compensating),
            other => Err(EconomyError::InvalidInput {
                field: "rollback_mode".to_string(),
                reason: format!("unknown rollback mode `{other}`"),
            }),
        }
    }
}

/// Downstream contamination assessment for a single item touched by a target transaction.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RollbackItemStatus {
    /// Item still sits unlocked with the expected post-tx owner and quantity; cleanly returnable.
    CleanReturnable,
    /// Item was subsequently transferred, traded or sold, even if it came back, unless that was
    /// itself rolled back.
    MovedDownstream,
    /// Item is currently locked (trade, auction, or custom lock).
    Locked,
    /// Item stack quantity was subsequently split or merged.
    QuantityModified,
    /// A minted or crafted item changed since (container, binding, metadata, or contents), so it
    /// can no longer be removed as if it had never existed.
    StateModified,
    /// Item was subsequently burned or merged away.
    BurnedOrMissing,
}

/// Explains to an operator why an item in this state blocks a rollback.
pub fn describe_rollback_obstacle(id: InstanceId, status: RollbackItemStatus) -> String {
    let problem = match status {
        RollbackItemStatus::BurnedOrMissing => "was burned or merged away",
        RollbackItemStatus::Locked => "is currently locked",
        RollbackItemStatus::MovedDownstream => "moved downstream to a third party",
        RollbackItemStatus::QuantityModified => "stack quantity changed downstream",
        RollbackItemStatus::StateModified => "was changed after it was created",
        RollbackItemStatus::CleanReturnable => "can be reversed",
    };
    format!("item {id} {problem}")
}

/// Per-item blast-radius finding inside a [`RollbackReport`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RollbackItemAssessment {
    /// Affected item instance identifier.
    pub instance_id: InstanceId,
    /// Original pre-transaction owner subject ID (GDPR opaque).
    pub original_owner_subject: Option<SubjectId>,
    /// Current post-transaction owner subject ID (if item still exists).
    pub current_owner_subject: Option<SubjectId>,
    /// Downstream contamination status.
    pub status: RollbackItemStatus,
}

/// Per-account currency reversal entry inside a [`RollbackReport`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RollbackCurrencyDelta {
    /// Currency account key being reversed.
    pub account_key: String,
    /// Currency identifier.
    pub currency_id: CurrencyId,
    /// Reversal delta (`-original_delta`).
    pub reversal_delta: i64,
    /// Whether the account belongs to a player and ends below zero after the rollback.
    pub would_go_negative: bool,
}

/// Complete dry-run or executed rollback report returned by `AdminOps::rollback_tx`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RollbackReport {
    /// Original transaction ID targeted for rollback.
    pub target_tx_id: TxId,
    /// New compensating transaction ID written when `executed == true`.
    pub rollback_tx_id: Option<TxId>,
    /// Mode used (`dry_run`, `strict`, or `compensating`).
    pub mode: RollbackMode,
    /// True if compensating ledger/item mutations were committed.
    pub executed: bool,
    /// Blast-radius assessment for every item transferred in `target_tx_id`.
    pub items: Vec<RollbackItemAssessment>,
    /// Reversed double-entry currency legs.
    pub currency_reversals: Vec<RollbackCurrencyDelta>,
    /// Downstream items flagged with `{"tainted": true}` in `Compensating` mode.
    pub tainted_items: Vec<InstanceId>,
    /// Every issue that aborts `Strict` mode, including [`Self::hard_blocking_reasons`].
    pub blocking_reasons: Vec<String>,
    /// Issues that abort `Compensating` mode as well, because the transaction cannot be reversed
    /// at all. Empty on every executed rollback.
    #[serde(default)]
    pub hard_blocking_reasons: Vec<String>,
    /// Consequences an operator should know about that block no mode, such as money that goes
    /// back to a bucket that has expired since.
    #[serde(default)]
    pub warnings: Vec<String>,
    /// Minted or crafted items destroyed by the rollback.
    #[serde(default)]
    pub removed_items: Vec<InstanceId>,
    /// Consumed craft inputs given back, under their original instance IDs.
    #[serde(default)]
    pub restored_items: Vec<InstanceId>,
}

/// Recorded external IAP currency grant linked to `provider_tx_id` (`ledger.iap_currency_grants`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IapGrantRecord {
    /// External provider transaction ID (Steam, Apple, Stripe).
    pub provider_tx_id: ProviderTxId,
    /// Realm scope.
    pub realm_id: RealmId,
    /// Ledger transaction ID of the original grant.
    pub tx_id: TxId,
    /// Recipient GDPR pseudonymous subject ID.
    pub subject_id: SubjectId,
    /// Recipient external account ID (for quarantine actions if not anonymized).
    pub account_id: Option<AccountId>,
    /// Optional character scope.
    pub character_id: Option<CharacterId>,
    /// Granted currency identifier.
    pub currency_id: CurrencyId,
    /// Granted currency bucket.
    pub bucket: CurrencyBucket,
    /// Optional bucket expiration.
    pub expires_at: Option<DateTime<Utc>>,
    /// Granted amount in minor units.
    pub amount: i64,
    /// Grant timestamp.
    pub granted_at: DateTime<Utc>,
    /// Clawback timestamp once reversed.
    pub clawed_back_at: Option<DateTime<Utc>>,
}

/// Result of executing an audited IAP chargeback clawback (`AdminOps::execute_chargeback_clawback`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChargebackResult {
    /// External provider transaction ID clawed back.
    pub provider_tx_id: ProviderTxId,
    /// Atomic ledger transaction ID of the clawback.
    pub tx_id: TxId,
    /// Subject whose account was debited.
    pub subject_id: SubjectId,
    /// Currency debited.
    pub currency_id: CurrencyId,
    /// Amount clawed back (`> 0`).
    pub clawed_back_amount: i64,
    /// Resulting balance on the debited account (may be negative if funds were already spent).
    pub resulting_balance: i64,
    /// True if the account was automatically quarantined.
    pub account_quarantined: bool,
    /// Every account the amount was taken from, and the system account it went to. A
    /// promotional grant whose own bucket is short is taken from the player's other promotional
    /// buckets first, see [`PromoBuckets::collect`].
    #[serde(default)]
    pub postings: Vec<CurrencyPosting>,
}

/// The parts of a stored event that a rollback reads.
#[derive(Debug, Clone, Copy)]
pub struct RollbackSourceEvent<'a> {
    /// Event type.
    pub event_type: EventType,
    /// Pre-mutation snapshot.
    pub state_before: Option<&'a Value>,
    /// Post-mutation snapshot.
    pub state_after: Option<&'a Value>,
}

impl<'a> From<&'a EconomyEvent> for RollbackSourceEvent<'a> {
    fn from(event: &'a EconomyEvent) -> Self {
        Self {
            event_type: event.event_type,
            state_before: event.state_before.as_ref(),
            state_after: event.state_after.as_ref(),
        }
    }
}

/// What became of an item since the target transaction of a rollback.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum ItemFate {
    /// Its owner did not change.
    #[default]
    Kept,
    /// Later transactions that changed its owner or used it up were all rolled back, and each of
    /// those rollbacks gave this item back.
    Returned,
    /// Its owner changed, even if the item has come back since.
    MovedOn,
}

/// Event of another transaction that refers to an item of a [`RollbackPlan`].
#[derive(Debug, Clone, Copy)]
pub struct ItemHistoryEvent<'a> {
    /// The item referred to.
    pub instance_id: InstanceId,
    /// Transaction of the event.
    pub tx_id: TxId,
    /// The event.
    pub event: RollbackSourceEvent<'a>,
    /// Whether it was recorded after the events of the target transaction. Only consulted when
    /// one of the two did not record the item's version.
    pub recorded_later: bool,
}

impl ItemHistoryEvent<'_> {
    /// Returns the transaction that this event reversed for the item, if it is a rollback that
    /// gave the item back. Rollbacks refer to the items they returned, restored, removed or
    /// only tainted.
    fn undone_tx(&self) -> Option<TxId> {
        if self.event.event_type != EventType::RollbackExecuted {
            return None;
        }
        let after = self.event.state_after?;
        let lists = |name| {
            let ids: Option<Vec<InstanceId>> = field(after, name);
            ids.is_some_and(|ids| ids.contains(&self.instance_id))
        };
        if lists("tainted_items") || lists("removed_items") {
            return None;
        }
        field(after, "target_tx_id")
    }

    /// Returns `None` if the event left the owner of the item alone, else the version the item
    /// had before, if recorded.
    ///
    /// Events too old or damaged to tell count as a change of owner.
    fn owner_change(&self) -> Option<Option<i64>> {
        let after = self.event.state_after;
        if self.event.event_type == EventType::ItemMovedContainer {
            let before = self.event.state_before;
            let owner =
                |state: Option<&Value>| -> Option<SubjectId> { field(state?, "owner_subject_id") };
            let changed = match (owner(before), owner(after)) {
                (Some(from), Some(to)) => from != to,
                _ => true,
            };
            return changed.then(|| before.and_then(|b| field(b, "version")));
        }
        if !self.event.event_type.may_change_item_owner() {
            return None;
        }
        let Some(moves) = after.and_then(|a| field::<Vec<ItemMove>>(a, "item_moves")) else {
            let unsold = self.event.event_type == EventType::AuctionExpired
                && after.is_some_and(|a| {
                    a.get("item_moves").is_none() && a.get("buyer_payment_legs").is_none()
                });
            return (!unsold).then_some(None);
        };
        moves
            .iter()
            .find(|m| {
                m.instance_id == self.instance_id
                    && m.before_owner_subject_id != m.after_owner_subject_id
            })
            .map(|m| m.before_version)
    }
}

/// Item that goes back to the owner it had before the target transaction.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RollbackItemReturn {
    /// Item instance.
    pub instance_id: InstanceId,
    /// Owner to return the item to.
    pub previous_owner: SubjectId,
    /// Owner the target transaction gave the item to.
    pub owner_after: SubjectId,
    /// Character to return the item to.
    pub previous_character: Option<CharacterId>,
    /// Container to return the item to.
    pub previous_container: ContainerId,
    /// Binding policy before the transaction; `None` in events that did not record it.
    pub previous_binding: Option<BindingPolicy>,
    /// Stack quantity moved.
    pub quantity: i64,
    /// Item version before the transaction; `None` in events that did not record it.
    pub previous_version: Option<i64>,
}

/// Amount credited to or debited from one account, as recorded in sale payloads.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AccountAmount {
    /// Currency account key.
    pub account_key: String,
    /// Strictly positive minor-unit amount.
    pub amount: i64,
}

/// Seller side of an auction sale, whose reversal depends on where the proceeds are now.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RollbackSale {
    /// Listing that was sold.
    pub listing_id: ListingId,
    /// Settlement currency.
    pub currency_id: CurrencyId,
    /// Net proceeds owed to the seller.
    pub seller_net_payout: i64,
    /// Escrow account of a held payout.
    pub payout_escrow_key: Option<String>,
    /// Seller wallet credits planned at the time of the sale.
    pub seller_payout_legs: Vec<AccountAmount>,
    /// Buckets the buyer paid from.
    pub buyer_payment_legs: Vec<AccountAmount>,
    /// Deadline of the listing and time of the sale, if recorded.
    pub sold: Option<(DateTime<Utc>, DateTime<Utc>)>,
}

/// Where the proceeds of a [`RollbackSale`] are now.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SalePayoutState {
    /// Still held in payout escrow.
    Held,
    /// Credited to the seller during the sale.
    PaidAtSale,
    /// Held first and released later, crediting these legs (`seller_payout_legs` of the
    /// `AuctionPayoutSettled` event, which can differ from the plan when a bucket expired).
    ReleasedLater(Vec<AccountAmount>),
}

impl SalePayoutState {
    /// Derives the state from the live listing and its `AuctionPayoutSettled` payload, if any.
    ///
    /// Payouts released before legs were recorded always credited the legs planned at the sale,
    /// so a payload without them is read as [`Self::PaidAtSale`].
    pub fn resolve(payout_status: PayoutStatus, settled_payload: Option<&Value>) -> Self {
        if payout_status == PayoutStatus::Held {
            return Self::Held;
        }
        settled_payload
            .and_then(|p| field::<Vec<AccountAmount>>(p, "seller_payout_legs"))
            .map_or(Self::PaidAtSale, Self::ReleasedLater)
    }
}

/// One currency leg of a rollback: `posting.delta` is already the reversal to apply.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RollbackLeg {
    /// Currency.
    pub currency_id: CurrencyId,
    /// Reversal posting.
    pub posting: CurrencyPosting,
    /// Set when the account may have to be created first: another bucket of the same wallet,
    /// which it equals except for its expiry (see [`account_key_expiry`]).
    pub renews: Option<String>,
}

/// Everything `rollback_tx` must undo for one transaction, derived from its events alone.
///
/// Shared by every backend so they accept, refuse, and reverse exactly the same transactions.
/// Backends load the live rows it names, run the `assess_*` functions and
/// [`Self::currency_legs`], and then apply the result atomically.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RollbackPlan {
    /// Items to give back to their previous owners.
    pub returns: Vec<RollbackItemReturn>,
    /// Items minted by an admin, to destroy.
    pub minted: Vec<ItemSnapshot>,
    /// Items produced by a craft, to destroy.
    pub crafted: Vec<ItemSnapshot>,
    /// Craft inputs to give back.
    pub consumed: Vec<CraftConsumedItem>,
    /// Currency reversals that do not depend on live state.
    pub legs: Vec<RollbackLeg>,
    /// Auction sales whose seller side must be resolved against the live listing.
    pub sales: Vec<RollbackSale>,
    /// Reasons this transaction cannot be rolled back in any mode.
    pub unsupported: Vec<String>,
}

fn field<T: for<'de> Deserialize<'de>>(payload: &Value, name: &str) -> Option<T> {
    payload.get(name).and_then(|v| T::deserialize(v).ok())
}

impl RollbackPlan {
    /// Builds the plan for a transaction from all of its events.
    ///
    /// `ledger` holds the transaction's original ledger postings. It is only consulted for
    /// currency grants recorded before their events carried postings; pass an empty slice if it is
    /// not available, and such grants are refused.
    pub fn build<'a>(
        events: impl IntoIterator<Item = RollbackSourceEvent<'a>>,
        ledger: &[RollbackLeg],
    ) -> Self {
        let mut plan = Self::default();
        let mut reversible = 0usize;
        for event in events {
            match event.event_type.rollback_support() {
                RollbackSupport::Companion => {}
                RollbackSupport::Unsupported(reason) => {
                    plan.unsupported
                        .push(format!("{}: {reason}", event.event_type.as_str()));
                }
                RollbackSupport::Reversible => {
                    reversible += 1;
                    if let Err(reason) = plan.add(event, ledger) {
                        plan.unsupported
                            .push(format!("{}: {reason}", event.event_type.as_str()));
                    }
                }
            }
        }
        if reversible == 0 && plan.unsupported.is_empty() {
            plan.unsupported
                .push("transaction moved no assets that can be reversed".to_string());
        }
        let mut seen = BTreeSet::new();
        let items = plan.returns.iter().map(|r| r.instance_id);
        let created = plan.minted.iter().chain(&plan.crafted);
        let duplicate = items
            .chain(created.map(|i| i.instance_id))
            .chain(plan.consumed.iter().map(|c| c.item.instance_id))
            .find(|id| !seen.insert(*id));
        if let Some(id) = duplicate {
            plan.unsupported
                .push(format!("item {id} was changed more than once"));
        }
        plan
    }

    fn add(
        &mut self,
        event: RollbackSourceEvent<'_>,
        ledger: &[RollbackLeg],
    ) -> std::result::Result<(), &'static str> {
        const INCOMPLETE: &str = "event does not record enough to be reversed";
        let after = event.state_after.ok_or(INCOMPLETE)?;
        match event.event_type {
            EventType::ItemMovedContainer => {
                let before = event
                    .state_before
                    .and_then(|v| ItemSnapshot::deserialize(v).ok())
                    .ok_or(INCOMPLETE)?;
                self.returns.push(RollbackItemReturn {
                    instance_id: before.instance_id,
                    previous_owner: before.owner_subject_id,
                    owner_after: field(after, "owner_subject_id").ok_or(INCOMPLETE)?,
                    previous_character: before.character_id,
                    previous_container: before.container_id,
                    previous_binding: Some(before.binding_policy),
                    quantity: before.quantity,
                    previous_version: Some(before.version),
                });
            }
            EventType::TradeCommitted => {
                self.add_item_moves(after).ok_or(INCOMPLETE)?;
                let transfers: Vec<TradeTransfer> =
                    field(after, "currency_transfers").ok_or(INCOMPLETE)?;
                for t in transfers {
                    self.debit(&t.currency_id, t.to_account_key, t.amount)
                        .ok_or(INCOMPLETE)?;
                    self.credit(&t.currency_id, t.from_account_key, t.amount)
                        .ok_or(INCOMPLETE)?;
                }
            }
            EventType::AuctionBuyout | EventType::AuctionExpired => {
                if after.get("buyer_payment_legs").is_none() {
                    return Err("the listing ended without a sale");
                }
                self.add_sale(after).ok_or(INCOMPLETE)?;
            }
            EventType::CurrencyTransferred | EventType::CurrencyGranted => {
                let currency: CurrencyId = field(after, "currency_id").ok_or(INCOMPLETE)?;
                let recorded = field::<Vec<CurrencyPosting>>(after, "postings");
                if recorded.is_none() && event.event_type == EventType::CurrencyGranted {
                    if ledger.is_empty() {
                        return Err(INCOMPLETE);
                    }
                    for leg in ledger {
                        self.reverse(&leg.currency_id, &leg.posting)
                            .ok_or(INCOMPLETE)?;
                    }
                    return Ok(());
                }
                for posting in recorded.ok_or(INCOMPLETE)? {
                    self.reverse(&currency, &posting).ok_or(INCOMPLETE)?;
                }
            }
            EventType::ItemMinted => {
                let minted = ItemSnapshot::deserialize(after).map_err(|_| INCOMPLETE)?;
                self.minted.push(minted);
            }
            EventType::ItemCrafted => {
                let craft = CraftEventSnapshot::deserialize(after).map_err(|_| INCOMPLETE)?;
                let (Some(consumed), Some(fees)) = (craft.consumed_items, craft.currency_fees)
                else {
                    return Err("craft was recorded before its inputs were kept for reversal");
                };
                self.crafted.extend(craft.minted_outputs);
                self.consumed.extend(consumed);
                for fee in fees {
                    for posting in &fee.postings {
                        self.reverse(&fee.currency_id, posting).ok_or(INCOMPLETE)?;
                    }
                }
            }
            _ => return Err("no reversal is implemented"),
        }
        Ok(())
    }

    fn reverse(&mut self, currency_id: &CurrencyId, original: &CurrencyPosting) -> Option<()> {
        self.legs.push(RollbackLeg::new(
            currency_id,
            original.account_key.clone(),
            original.delta.checked_neg()?,
        ));
        Some(())
    }

    fn credit(&mut self, currency_id: &CurrencyId, account_key: String, amount: i64) -> Option<()> {
        (amount > 0).then_some(())?;
        self.legs
            .push(RollbackLeg::new(currency_id, account_key, amount));
        Some(())
    }

    fn debit(&mut self, currency_id: &CurrencyId, account_key: String, amount: i64) -> Option<()> {
        (amount > 0).then_some(())?;
        self.legs
            .push(RollbackLeg::new(currency_id, account_key, -amount));
        Some(())
    }

    fn add_item_moves(&mut self, after: &Value) -> Option<()> {
        for m in field::<Vec<ItemMove>>(after, "item_moves")? {
            self.returns.push(RollbackItemReturn {
                instance_id: m.instance_id,
                previous_owner: m.before_owner_subject_id,
                owner_after: m.after_owner_subject_id,
                previous_character: m.before_character_id,
                previous_container: m.before_container_id,
                previous_binding: m.before_binding_policy,
                quantity: m.quantity,
                previous_version: m.before_version,
            });
        }
        Some(())
    }

    fn add_sale(&mut self, after: &Value) -> Option<()> {
        self.add_item_moves(after)?;
        let currency_id: CurrencyId = field(after, "currency_id")?;
        let buyer_payment_legs = field::<Vec<AccountAmount>>(after, "buyer_payment_legs")?;
        if buyer_payment_legs.iter().any(|l| l.amount <= 0) {
            return None;
        }
        let listing = after.get("listing")?;
        let tax: i64 = field(after, "tax_burned")?;
        if tax > 0 {
            self.debit(&currency_id, field(after, "tax_sink_key")?, tax)?;
        }
        self.sales.push(RollbackSale {
            listing_id: field(listing, "listing_id")?,
            sold: field(listing, "escrow_due_at")
                .or_else(|| field(listing, "expires_at"))
                .zip(field(listing, "closed_at")),
            buyer_payment_legs,
            currency_id,
            seller_net_payout: field(after, "seller_net_payout")?,
            payout_escrow_key: field(after, "payout_escrow_key"),
            seller_payout_legs: field(after, "seller_payout_legs")?,
        });
        Some(())
    }

    /// Every item the plan reads or changes, with its version before the target transaction.
    fn versions_before(&self) -> BTreeMap<InstanceId, Option<i64>> {
        let returned = (self.returns.iter()).map(|r| (r.instance_id, r.previous_version));
        let created = (self.minted.iter().chain(&self.crafted))
            .map(|i| (i.instance_id, i.version.checked_sub(1)));
        let consumed = (self.consumed.iter()).map(|c| (c.item.instance_id, Some(c.item.version)));
        returned.chain(created).chain(consumed).collect()
    }

    /// Every item the plan reads or changes.
    pub fn item_ids(&self) -> Vec<InstanceId> {
        self.versions_before().into_keys().collect()
    }

    /// Finds out what became of the plan's items since the target transaction. Items without an
    /// entry were [`ItemFate::Kept`].
    ///
    /// An item that changed owner has moved on even if it came back: whoever returned it was
    /// given something for it that a rollback of the target would not take into account. The
    /// exception is a change that was itself rolled back, returning this very item, which
    /// leaves nothing behind. That lets a chain of transactions be unwound newest first.
    ///
    /// `history` must hold every event of other transactions that refers to one of
    /// [`Self::item_ids`], is of a type for which [`EventType::is_item_history`] holds, and may
    /// be later than the target. Extra events do no harm. Changes are ordered by item version,
    /// because a request that waited for the item carries the time it started.
    pub fn item_fates(&self, history: &[ItemHistoryEvent<'_>]) -> BTreeMap<InstanceId, ItemFate> {
        let versions = self.versions_before();
        let undone: BTreeSet<(InstanceId, TxId)> = history
            .iter()
            .filter_map(|e| Some((e.instance_id, e.undone_tx()?)))
            .collect();
        // Units merged in since may not be the original ones, whatever the quantity says.
        let merged: BTreeSet<InstanceId> = history
            .iter()
            .filter(|e| e.event.event_type == EventType::ItemMerged)
            .map(|e| e.instance_id)
            .collect();
        let mut fates: BTreeMap<InstanceId, ItemFate> = undone
            .iter()
            .filter(|(id, _)| !merged.contains(id))
            .map(|(id, _)| (*id, ItemFate::Returned))
            .collect();
        for entry in history {
            let id = entry.instance_id;
            let (Some(target), Some(change)) = (versions.get(&id), entry.owner_change()) else {
                continue;
            };
            let later = match (target, change) {
                (Some(target), Some(change)) => change > *target,
                _ => entry.recorded_later,
            };
            if later && !undone.contains(&(id, entry.tx_id)) {
                fates.insert(id, ItemFate::MovedOn);
            }
        }
        fates
    }

    /// Resolves both sides of every sale and returns all currency reversals.
    ///
    /// The buyer gets their money back in the buckets it came from. While the payout is still
    /// held nobody has had use of that money since the sale, so expiring currency then returns
    /// with the time it had left at the sale, counted from `now`.
    ///
    /// Fails with an operator-facing reason, blocking every mode, when the recorded legs do not
    /// balance per currency or touch any escrow account other than a held payout.
    pub fn currency_legs(
        &self,
        now: DateTime<Utc>,
        payout_state: impl Fn(&RollbackSale) -> SalePayoutState,
    ) -> std::result::Result<Vec<RollbackLeg>, String> {
        let mut legs = Vec::new();
        for sale in &self.sales {
            let held = sale.seller_net_payout > 0 && payout_state(sale) == SalePayoutState::Held;
            let times = sale.sold.filter(|_| held);
            legs.extend(
                (sale.buyer_payment_legs.iter())
                    .map(|leg| refund(&sale.currency_id, leg, times, now)),
            );
        }
        legs.extend(self.legs.iter().cloned());
        if let Some(leg) = legs
            .iter()
            .find(|l| is_escrow_account_key(&l.posting.account_key))
        {
            return Err(format!(
                "reversal would touch escrow account `{}`",
                leg.posting.account_key
            ));
        }
        for sale in self.sales.iter().filter(|s| s.seller_net_payout > 0) {
            let paid = match payout_state(sale) {
                SalePayoutState::Held => {
                    let key = sale.payout_escrow_key.clone().ok_or_else(|| {
                        format!(
                            "sale of listing {} records no payout escrow",
                            sale.listing_id
                        )
                    })?;
                    legs.push(RollbackLeg::new(
                        &sale.currency_id,
                        key,
                        -sale.seller_net_payout,
                    ));
                    continue;
                }
                SalePayoutState::PaidAtSale => sale.seller_payout_legs.clone(),
                SalePayoutState::ReleasedLater(released) => released,
            };
            for leg in paid {
                if leg.amount <= 0 || is_escrow_account_key(&leg.account_key) {
                    return Err(format!(
                        "sale of listing {} records an invalid seller payout",
                        sale.listing_id
                    ));
                }
                legs.push(RollbackLeg::new(
                    &sale.currency_id,
                    leg.account_key,
                    -leg.amount,
                ));
            }
        }
        let mut sums: BTreeMap<&CurrencyId, i128> = BTreeMap::new();
        for leg in &legs {
            *sums.entry(&leg.currency_id).or_default() += i128::from(leg.posting.delta);
        }
        if let Some((currency, sum)) = sums.into_iter().find(|(_, sum)| *sum != 0) {
            return Err(format!(
                "recorded {currency} postings do not balance (off by {sum})"
            ));
        }
        Ok(legs)
    }
}

impl RollbackLeg {
    fn new(currency_id: &CurrencyId, account_key: String, delta: i64) -> Self {
        Self {
            currency_id: currency_id.clone(),
            posting: CurrencyPosting { account_key, delta },
            renews: None,
        }
    }
}

/// Gives a buyer one payment leg back. `held` is the deadline and the time of the sale if its
/// proceeds have been held since.
fn refund(
    currency_id: &CurrencyId,
    paid: &AccountAmount,
    held: Option<(DateTime<Utc>, DateTime<Utc>)>,
    now: DateTime<Utc>,
) -> RollbackLeg {
    let mut leg = RollbackLeg::new(currency_id, paid.account_key.clone(), paid.amount);
    if let Some((deadline, settled_at)) = held
        && is_player_account_key(&paid.account_key)
        && let Some(expires_at) = proceeds_expiry(
            account_key_expiry(&paid.account_key),
            &SettlementTimes {
                deadline,
                settled_at,
                credited_at: now,
            },
        )
    {
        let key = account_key_with_expiry(&paid.account_key, expires_at);
        if key != paid.account_key {
            leg.renews = Some(std::mem::replace(&mut leg.posting.account_key, key));
        }
    }
    leg
}

/// Finds out which promotional buckets the reversals `legs` really take from and pay into, see
/// [`PromoBuckets`]. Credits come first, so money that returns counts as available.
pub fn redirect_promo_legs(
    legs: Vec<RollbackLeg>,
    buckets: &mut PromoBuckets,
    now: DateTime<Utc>,
) -> Vec<RollbackLeg> {
    let (credits, debits): (Vec<_>, Vec<_>) =
        legs.into_iter().partition(|leg| leg.posting.delta > 0);
    credits
        .into_iter()
        .chain(debits)
        .flat_map(|leg| {
            let RollbackLeg {
                currency_id,
                posting,
                renews,
            } = leg;
            let key = posting.account_key;
            let postings = if posting.delta > 0 {
                buckets.refund(&key, posting.delta)
            } else {
                buckets.collect(&key, posting.delta.saturating_neg(), now)
            };
            let redirected: Vec<_> = (postings.into_iter())
                .map(|posting| RollbackLeg {
                    currency_id: currency_id.clone(),
                    renews: renews.clone().filter(|_| posting.account_key == key),
                    posting,
                })
                .collect();
            redirected
        })
        .collect()
}

/// Names every player bucket that `legs` pay into although it has expired, so an operator knows
/// that the player gets nothing usable back. This never blocks a rollback.
pub fn expired_credit_warnings(legs: &[RollbackLeg], now: DateTime<Utc>) -> Vec<String> {
    let mut net: BTreeMap<&str, i128> = BTreeMap::new();
    for leg in legs {
        *net.entry(&leg.posting.account_key).or_default() += i128::from(leg.posting.delta);
    }
    net.into_iter()
        .filter(|(key, delta)| *delta > 0 && is_player_account_key(key))
        .filter_map(|(key, delta)| {
            let expired_at = account_key_expiry(key).filter(|t| *t <= now)?;
            Some(format!(
                "{delta} go back to `{key}`, which expired at {expired_at} and cannot be spent"
            ))
        })
        .collect()
}

#[derive(Deserialize)]
struct TradeTransfer {
    currency_id: CurrencyId,
    from_account_key: String,
    to_account_key: String,
    amount: i64,
}

#[derive(Deserialize)]
struct ItemMove {
    instance_id: InstanceId,
    before_owner_subject_id: SubjectId,
    after_owner_subject_id: SubjectId,
    before_character_id: Option<CharacterId>,
    before_container_id: ContainerId,
    #[serde(default)]
    before_binding_policy: Option<BindingPolicy>,
    #[serde(default)]
    before_version: Option<i64>,
    quantity: i64,
}

/// Compares a moved item with its live row. `live_owner` is the subject owning the live row and
/// `fate` the item's entry in [`RollbackPlan::item_fates`].
pub fn assess_returned_item(
    moved: &RollbackItemReturn,
    live: Option<&ItemInstance>,
    live_owner: Option<SubjectId>,
    fate: ItemFate,
    now: DateTime<Utc>,
) -> RollbackItemStatus {
    let owner = live_owner.filter(|_| fate != ItemFate::MovedOn);
    assess(moved.owner_after, moved.quantity, live, owner, now)
}

/// Compares a minted or crafted item with its live row. Only `CleanReturnable` items, unchanged
/// since they were created, may be destroyed by a rollback. An item that was given back by
/// rollbacks since has a newer version, so what counts is that it equals the created one.
pub fn assess_created_item(
    created: &ItemSnapshot,
    live: Option<&ItemInstance>,
    live_owner: Option<SubjectId>,
    fate: ItemFate,
    now: DateTime<Utc>,
) -> RollbackItemStatus {
    let (owner, quantity) = (created.owner_subject_id, created.quantity);
    let live_owner = live_owner.filter(|_| fate != ItemFate::MovedOn);
    let unchanged = |live: &ItemInstance| {
        live.version == created.version
            || fate == ItemFate::Returned
                && live.character_id == created.character_id
                && live.container_id == created.container_id
                && live.binding_policy == created.binding_policy
                && canonicalize_json(&live.metadata) == canonicalize_json(&created.metadata)
    };
    match assess(owner, quantity, live, live_owner, now) {
        RollbackItemStatus::CleanReturnable if !live.is_some_and(unchanged) => {
            RollbackItemStatus::StateModified
        }
        status => status,
    }
}

fn assess(
    expected_owner: SubjectId,
    expected_quantity: i64,
    live: Option<&ItemInstance>,
    live_owner: Option<SubjectId>,
    now: DateTime<Utc>,
) -> RollbackItemStatus {
    let Some(live) = live else {
        return RollbackItemStatus::BurnedOrMissing;
    };
    if live.active_lock_at(now).is_some() {
        RollbackItemStatus::Locked
    } else if live_owner != Some(expected_owner) {
        RollbackItemStatus::MovedDownstream
    } else if live.quantity != expected_quantity {
        RollbackItemStatus::QuantityModified
    } else {
        RollbackItemStatus::CleanReturnable
    }
}

/// How to give a consumed craft input back.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CraftInputRestore {
    /// Recreate the deleted stack from its snapshot, unlocked and with the next version.
    Recreate,
    /// Add the consumed units back to the surviving stack.
    AddUnits,
}

/// Decides how a consumed craft input can be given back, or explains why it cannot.
pub fn assess_consumed_item(
    consumed: &CraftConsumedItem,
    live: Option<&ItemInstance>,
    live_owner: Option<SubjectId>,
    fate: ItemFate,
    now: DateTime<Utc>,
) -> std::result::Result<CraftInputRestore, String> {
    let before = &consumed.item;
    let id = before.instance_id;
    match live {
        None if consumed.remaining_quantity == 0 => Ok(CraftInputRestore::Recreate),
        None => Err(format!("the rest of craft input {id} no longer exists")),
        Some(_) if consumed.remaining_quantity == 0 => {
            Err(format!("consumed craft input {id} exists again"))
        }
        Some(live) => {
            let same_stack = fate != ItemFate::MovedOn
                && live_owner == Some(before.owner_subject_id)
                && live.active_lock_at(now).is_none()
                && live.character_id == before.character_id
                && live.template_id == before.template_id
                && live.binding_policy == before.binding_policy
                && canonicalize_json(&live.metadata) == canonicalize_json(&before.metadata);
            if same_stack {
                Ok(CraftInputRestore::AddUnits)
            } else {
                Err(format!(
                    "the rest of craft input {id} was moved, locked, or changed"
                ))
            }
        }
    }
}

/// Result of checking currency reversals against live balances.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RollbackBalanceCheck {
    /// Report entries, one per leg.
    pub deltas: Vec<RollbackCurrencyDelta>,
    /// Player accounts ending below zero, each with the reason `Strict` mode is blocked.
    pub negative_accounts: BTreeMap<String, String>,
}

/// Checks which player balances `legs` would take below zero, regardless of whether the account
/// already allows debt. Paying money back to an indebted player only reduces the debt, so it
/// never blocks. `live` looks up the current account row.
pub fn check_rollback_balances<'a>(
    legs: &[RollbackLeg],
    live: impl Fn(&str) -> Option<&'a CurrencyAccount>,
) -> RollbackBalanceCheck {
    let mut net: BTreeMap<&str, i128> = BTreeMap::new();
    for leg in legs {
        *net.entry(&leg.posting.account_key).or_default() += i128::from(leg.posting.delta);
    }
    let negative_accounts: BTreeMap<String, String> = net
        .into_iter()
        .filter(|(key, _)| is_player_account_key(key))
        .filter_map(|(key, delta)| {
            let end = i128::from(live(key).map_or(0, |a| a.balance)) + delta;
            (delta < 0 && end < 0).then(|| {
                let reason =
                    format!("reversing {delta} on `{key}` would create negative balance {end}");
                (key.to_string(), reason)
            })
        })
        .collect();
    let deltas = legs
        .iter()
        .map(|leg| RollbackCurrencyDelta {
            account_key: leg.posting.account_key.clone(),
            currency_id: leg.currency_id.clone(),
            reversal_delta: leg.posting.delta,
            would_go_negative: negative_accounts.contains_key(&leg.posting.account_key),
        })
        .collect();
    RollbackBalanceCheck {
        deltas,
        negative_accounts,
    }
}
