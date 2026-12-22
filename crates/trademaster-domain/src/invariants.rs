//! Backend-agnostic global conservation-of-mass and lock/escrow invariant auditor.

use crate::auction::{AuctionListing, AuctionStatus, PayoutStatus};
use crate::ids::{CurrencyId, InstanceId, ListingId, RealmId, TradeId};
use crate::trade::{EscrowCurrencyLeg, TradeSession, TradeStatus};
use crate::types::{
    CurrencyAccount, ItemInstance, LockKind, escrow_auction_bid_account_key,
    escrow_auction_deposit_account_key, escrow_auction_payout_account_key,
    escrow_trade_account_key,
};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

/// Single ledger posting entry inspected during invariant verification.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LedgerEntryRecord {
    /// Realm scope.
    pub realm_id: RealmId,
    /// Currency identifier.
    pub currency_id: CurrencyId,
    /// Target account key.
    pub account_key: String,
    /// Signed integer delta.
    pub delta: i64,
}

/// Point-in-time snapshot of economy state (captured under `REPEATABLE READ` in Postgres).
#[derive(Debug, Clone, Default)]
pub struct LedgerSnapshot {
    /// All active item instances.
    pub items: Vec<ItemInstance>,
    /// All currency accounts (player, escrow, striped system mint/burn/tax accounts).
    pub currency_accounts: Vec<CurrencyAccount>,
    /// All double-entry ledger rows (or rows since last verified checkpoint).
    pub ledger_entries: Vec<LedgerEntryRecord>,
    /// All trade sessions.
    pub trades: Vec<TradeSession>,
    /// All auction listings.
    pub auctions: Vec<AuctionListing>,
}

/// Specific mathematical or structural invariant violation discovered during audit.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum InvariantViolation {
    /// Item stack had `quantity <= 0`.
    NonPositiveItemQuantity {
        /// Violating item instance.
        instance_id: InstanceId,
        /// Observed invalid quantity.
        quantity: i64,
    },
    /// Non-debt account dropped below zero.
    IllegalNegativeBalance {
        /// Violating currency account key.
        account_key: String,
        /// Observed negative balance.
        balance: i64,
    },
    /// Sum of all currency account balances for a `(realm, currency)` was non-zero.
    UnbalancedCurrencyAccounts {
        /// Realm scope.
        realm_id: RealmId,
        /// Currency identifier.
        currency_id: CurrencyId,
        /// Observed net sum across all player + escrow + system accounts.
        net_sum: i128,
    },
    /// Sum of double-entry ledger rows for a `(realm, currency)` was non-zero.
    UnbalancedLedgerEntries {
        /// Realm scope.
        realm_id: RealmId,
        /// Currency identifier.
        currency_id: CurrencyId,
        /// Observed net sum across all postings.
        net_sum: i128,
    },
    /// Item holds a `Trade` lock referencing a missing, non-open, or non-matching trade.
    OrphanedTradeItemLock {
        /// Locked item instance.
        instance_id: InstanceId,
        /// Referenced trade ID string.
        lock_ref: String,
    },
    /// Open trade lists an item that is missing or not locked by that exact trade.
    UnlockedTradeOfferItem {
        /// Trade session ID.
        trade_id: TradeId,
        /// Missing or unlocked item instance.
        instance_id: InstanceId,
    },
    /// Escrowed currency balance does not match open trade currency offers.
    EscrowBalanceMismatch {
        /// Trade session ID.
        trade_id: TradeId,
        /// Currency identifier.
        currency_id: CurrencyId,
        /// Sum of open trade offers for this currency.
        expected_escrow: i64,
        /// Actual balance in `escrow:<realm>:trade:<trade_id>:<currency>`.
        actual_escrow: i64,
    },
    /// Closed/cancelled/expired trade or auction still holds non-zero currency in escrow.
    OrphanedEscrowFunds {
        /// Escrowed account key.
        account_key: String,
        /// Non-zero stranded balance.
        balance: i64,
    },
    /// Item holds an `Auction` lock referencing a missing, non-active, or non-matching listing.
    OrphanedAuctionItemLock {
        /// Locked item instance.
        instance_id: InstanceId,
        /// Referenced listing ID string.
        lock_ref: String,
    },
    /// Active auction listing references an item that is missing or not locked by that listing.
    UnlockedAuctionItem {
        /// Auction listing ID.
        listing_id: ListingId,
        /// Missing or unlocked item instance.
        instance_id: InstanceId,
    },
    /// Auction bid, deposit, or payout-hold escrow balance does not match listing state.
    AuctionEscrowBalanceMismatch {
        /// Auction listing ID.
        listing_id: ListingId,
        /// Escrow category (`auction_bid`, `auction_deposit`, `auction_payout`).
        escrow_kind: String,
        /// Currency identifier.
        currency_id: CurrencyId,
        /// Expected escrowed amount.
        expected_escrow: i64,
        /// Actual balance in `currency_accounts`.
        actual_escrow: i64,
    },
    /// The recorded origin of escrowed money cannot be right, so returning it would fail.
    EscrowLegMismatch {
        /// Trade or listing ID.
        holder_id: String,
        /// Escrow category (`trade`, `auction_bid`, `auction_deposit`, `auction_payout`).
        escrow_kind: String,
        /// What is wrong.
        problem: EscrowLegProblem,
    },
    /// An account's balance is not what its ledger entries add up to.
    AccountLedgerMismatch {
        /// Realm scope.
        realm_id: RealmId,
        /// Currency identifier.
        currency_id: CurrencyId,
        /// Currency account key.
        account_key: String,
        /// Stored balance, or `0` when the account does not exist.
        balance: i64,
        /// Sum of all its ledger entries, archived ones included.
        ledger_total: i128,
        /// `true` when an old, ambiguous key of this account could also have belonged to another
        /// wallet, so its history may be a mix of two owners'.
        possibly_shared: bool,
    },
}

/// Details of [`InvariantViolation::EscrowLegMismatch`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "problem", rename_all = "snake_case")]
pub enum EscrowLegProblem {
    /// The bucket a leg goes back to does not exist, or differs from the leg in bucket or expiry.
    NoSuchBucket {
        /// Account key the leg names.
        account_key: String,
    },
    /// The legs do not add up to the escrowed amount.
    WrongTotal {
        /// Currency identifier.
        currency_id: CurrencyId,
        /// Escrowed amount.
        expected: i64,
        /// Sum of the legs.
        recorded: i64,
    },
}

/// Compares the legs of one escrowed amount with it, and with the buckets they go back to when
/// `returnable`.
fn check_escrow_legs(
    (holder_id, escrow_kind): (&str, &str),
    (currency_id, expected): (&CurrencyId, i64),
    legs: &[EscrowCurrencyLeg],
    returnable: bool,
    accounts: &BTreeMap<&str, &CurrencyAccount>,
    violations: &mut Vec<InvariantViolation>,
) {
    let mut found = |problem| {
        violations.push(InvariantViolation::EscrowLegMismatch {
            holder_id: holder_id.to_string(),
            escrow_kind: escrow_kind.to_string(),
            problem,
        });
    };
    let recorded: i64 = legs.iter().map(|l| l.amount).fold(0, i64::saturating_add);
    if recorded != expected {
        found(EscrowLegProblem::WrongTotal {
            currency_id: currency_id.clone(),
            expected,
            recorded,
        });
    }
    let millis = |t: Option<DateTime<Utc>>| t.map(|t| t.timestamp_millis());
    for leg in legs.iter().filter(|_| returnable) {
        let bucket = accounts.get(leg.source_account_key.as_str());
        let matches = bucket.is_some_and(|a| {
            a.bucket == leg.bucket && millis(a.expires_at) == millis(leg.expires_at)
        });
        if !matches {
            found(EscrowLegProblem::NoSuchBucket {
                account_key: leg.source_account_key.clone(),
            });
        }
    }
}

impl InvariantViolation {
    /// Returns the `kind` tag this violation serializes with.
    pub const fn kind(&self) -> &'static str {
        match self {
            Self::NonPositiveItemQuantity { .. } => "non_positive_item_quantity",
            Self::IllegalNegativeBalance { .. } => "illegal_negative_balance",
            Self::UnbalancedCurrencyAccounts { .. } => "unbalanced_currency_accounts",
            Self::UnbalancedLedgerEntries { .. } => "unbalanced_ledger_entries",
            Self::OrphanedTradeItemLock { .. } => "orphaned_trade_item_lock",
            Self::UnlockedTradeOfferItem { .. } => "unlocked_trade_offer_item",
            Self::EscrowBalanceMismatch { .. } => "escrow_balance_mismatch",
            Self::OrphanedEscrowFunds { .. } => "orphaned_escrow_funds",
            Self::OrphanedAuctionItemLock { .. } => "orphaned_auction_item_lock",
            Self::UnlockedAuctionItem { .. } => "unlocked_auction_item",
            Self::AuctionEscrowBalanceMismatch { .. } => "auction_escrow_balance_mismatch",
            Self::EscrowLegMismatch { .. } => "escrow_leg_mismatch",
            Self::AccountLedgerMismatch { .. } => "account_ledger_mismatch",
        }
    }
}

/// Result of running [`verify_invariants`] on a [`LedgerSnapshot`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InvariantReport {
    /// Total items checked.
    pub items_checked: usize,
    /// Total currency accounts checked.
    pub accounts_checked: usize,
    /// Total ledger entry rows checked.
    pub ledger_entries_checked: usize,
    /// Total trade sessions checked.
    pub trades_checked: usize,
    /// Total auction listings checked.
    #[serde(default)]
    pub auctions_checked: usize,
    /// Empty when every conservation and lock/escrow invariant holds. PostgreSQL audits list at
    /// most 100 of each kind; [`Self::violation_counts`] has the full numbers.
    pub violations: Vec<InvariantViolation>,
    /// Number of violations found per [`InvariantViolation::kind`], including unlisted ones.
    #[serde(default)]
    pub violation_counts: BTreeMap<String, u64>,
    /// Accounts whose old, ambiguous key may have mixed two wallets, whether or not they
    /// reconcile. They are listed in `currency_account_key_aliases`.
    #[serde(default)]
    pub possibly_shared_accounts: u64,
}

impl InvariantReport {
    /// Returns `true` if zero invariant violations were found.
    pub fn is_ok(&self) -> bool {
        self.violations.is_empty()
    }
}

/// Verifies conservation of mass, non-negative constraints, and lock/escrow integrity.
pub fn verify_invariants(snapshot: &LedgerSnapshot) -> InvariantReport {
    let mut violations = Vec::new();

    // Index items and open trades.
    let mut items_by_id: BTreeMap<InstanceId, &ItemInstance> = BTreeMap::new();
    for item in &snapshot.items {
        if item.quantity <= 0 {
            violations.push(InvariantViolation::NonPositiveItemQuantity {
                instance_id: item.instance_id,
                quantity: item.quantity,
            });
        }
        items_by_id.insert(item.instance_id, item);
    }

    let mut open_trades: BTreeMap<TradeId, &TradeSession> = BTreeMap::new();
    for trade in &snapshot.trades {
        if trade.status == TradeStatus::Open {
            open_trades.insert(trade.trade_id, trade);
        }
    }

    let mut active_auctions: BTreeMap<ListingId, &AuctionListing> = BTreeMap::new();
    for listing in &snapshot.auctions {
        if listing.status == AuctionStatus::Active {
            active_auctions.insert(listing.listing_id, listing);
        }
    }

    // 1. Check trade & auction locks on items <-> open trades / active listings (bijections).
    for item in &snapshot.items {
        if let Some(lock) = &item.lock {
            if lock.kind == LockKind::Trade {
                let valid = lock
                    .lock_ref
                    .as_str()
                    .parse::<TradeId>()
                    .ok()
                    .and_then(|tid| open_trades.get(&tid))
                    .is_some_and(|trade| {
                        trade.initiator.item_offers.contains(&item.instance_id)
                            || trade.counterparty.item_offers.contains(&item.instance_id)
                    });
                if !valid {
                    violations.push(InvariantViolation::OrphanedTradeItemLock {
                        instance_id: item.instance_id,
                        lock_ref: lock.lock_ref.to_string(),
                    });
                }
            } else if lock.kind == LockKind::Auction {
                let valid = lock
                    .lock_ref
                    .as_str()
                    .parse::<ListingId>()
                    .ok()
                    .and_then(|lid| active_auctions.get(&lid))
                    .is_some_and(|listing| listing.instance_id == item.instance_id);
                if !valid {
                    violations.push(InvariantViolation::OrphanedAuctionItemLock {
                        instance_id: item.instance_id,
                        lock_ref: lock.lock_ref.to_string(),
                    });
                }
            }
        }
    }

    for listing in active_auctions.values() {
        let locked_by_this = items_by_id
            .get(&listing.instance_id)
            .and_then(|item| item.lock.as_ref())
            .is_some_and(|lock| {
                lock.kind == LockKind::Auction
                    && lock.lock_ref.as_str() == listing.listing_id.to_string()
            });
        if !locked_by_this {
            violations.push(InvariantViolation::UnlockedAuctionItem {
                listing_id: listing.listing_id,
                instance_id: listing.instance_id,
            });
        }
    }

    for trade in open_trades.values() {
        for &iid in trade
            .initiator
            .item_offers
            .iter()
            .chain(trade.counterparty.item_offers.iter())
        {
            let locked_by_this = items_by_id
                .get(&iid)
                .and_then(|item| item.lock.as_ref())
                .is_some_and(|lock| {
                    lock.kind == LockKind::Trade
                        && lock.lock_ref.as_str() == trade.trade_id.to_string()
                });
            if !locked_by_this {
                violations.push(InvariantViolation::UnlockedTradeOfferItem {
                    trade_id: trade.trade_id,
                    instance_id: iid,
                });
            }
        }
    }

    // 2. Check currency accounts: non-negative balances + global sum == 0 per (realm, currency).
    let mut acct_sums: BTreeMap<(RealmId, CurrencyId), i128> = BTreeMap::new();
    let mut accounts_by_key: BTreeMap<&str, &CurrencyAccount> = BTreeMap::new();
    for acc in &snapshot.currency_accounts {
        accounts_by_key.insert(acc.account_key.as_str(), acc);
        if !acc.allow_negative && acc.balance < 0 {
            violations.push(InvariantViolation::IllegalNegativeBalance {
                account_key: acc.account_key.clone(),
                balance: acc.balance,
            });
        }
        *acct_sums
            .entry((acc.realm_id.clone(), acc.currency_id.clone()))
            .or_insert(0) += i128::from(acc.balance);
    }

    for ((realm_id, currency_id), net_sum) in acct_sums {
        if net_sum != 0 {
            violations.push(InvariantViolation::UnbalancedCurrencyAccounts {
                realm_id,
                currency_id,
                net_sum,
            });
        }
    }

    // 3. Check double-entry ledger entries sum == 0 per (realm, currency).
    let mut entry_sums: BTreeMap<(RealmId, CurrencyId), i128> = BTreeMap::new();
    for entry in &snapshot.ledger_entries {
        *entry_sums
            .entry((entry.realm_id.clone(), entry.currency_id.clone()))
            .or_insert(0) += i128::from(entry.delta);
    }
    for ((realm_id, currency_id), net_sum) in entry_sums {
        if net_sum != 0 {
            violations.push(InvariantViolation::UnbalancedLedgerEntries {
                realm_id,
                currency_id,
                net_sum,
            });
        }
    }

    // 4. Check open trade currency offers <-> escrow accounts, and zero balance on closed escrows.
    let mut expected_escrow_keys: BTreeSet<String> = BTreeSet::new();
    for trade in open_trades.values() {
        let mut by_currency: BTreeMap<&CurrencyId, i64> = BTreeMap::new();
        for (cur, &amt) in &trade.initiator.currency_offers {
            *by_currency.entry(cur).or_insert(0) += amt;
        }
        for (cur, &amt) in &trade.counterparty.currency_offers {
            *by_currency.entry(cur).or_insert(0) += amt;
        }
        for (cur, expected) in by_currency {
            let key = escrow_trade_account_key(&trade.realm_id, trade.trade_id, cur);
            expected_escrow_keys.insert(key.clone());
            let actual = accounts_by_key.get(key.as_str()).map_or(0, |a| a.balance);
            if actual != expected {
                violations.push(InvariantViolation::EscrowBalanceMismatch {
                    trade_id: trade.trade_id,
                    currency_id: cur.clone(),
                    expected_escrow: expected,
                    actual_escrow: actual,
                });
            }
        }
    }

    for trade in open_trades.values() {
        for side in [&trade.initiator, &trade.counterparty] {
            let currencies: BTreeSet<_> = (side.currency_offers.keys())
                .chain(side.escrow_legs.keys())
                .collect();
            for currency in currencies {
                check_escrow_legs(
                    (&trade.trade_id.to_string(), "trade"),
                    (
                        currency,
                        side.currency_offers.get(currency).copied().unwrap_or(0),
                    ),
                    side.escrow_legs.get(currency).map_or(&[], Vec::as_slice),
                    true,
                    &accounts_by_key,
                    &mut violations,
                );
            }
        }
    }
    for listing in &snapshot.auctions {
        let id = listing.listing_id.to_string();
        let active = listing.status == AuctionStatus::Active;
        let held = listing.payout_status == PayoutStatus::Held;
        for (kind, amount, legs, expected) in [
            (
                "auction_bid",
                listing.highest_bid.unwrap_or(0),
                &listing.bid_escrow_legs,
                active,
            ),
            (
                "auction_deposit",
                listing.listing_deposit,
                &listing.deposit_escrow_legs,
                active,
            ),
            (
                "auction_payout",
                listing.payout_amount,
                &listing.payout_escrow_legs,
                held,
            ),
        ] {
            check_escrow_legs(
                (&id, kind),
                (&listing.currency_id, if expected { amount } else { 0 }),
                legs,
                kind != "auction_payout",
                &accounts_by_key,
                &mut violations,
            );
        }
    }

    // 4b. Check active auction bid/deposit escrows & sold delayed payout holds.
    for listing in &snapshot.auctions {
        if listing.status == AuctionStatus::Active {
            if let Some(bid) = listing.highest_bid
                && bid > 0
            {
                let bid_key = escrow_auction_bid_account_key(
                    &listing.realm_id,
                    listing.listing_id,
                    &listing.currency_id,
                );
                expected_escrow_keys.insert(bid_key.clone());
                let actual = accounts_by_key
                    .get(bid_key.as_str())
                    .map_or(0, |a| a.balance);
                if actual != bid {
                    violations.push(InvariantViolation::AuctionEscrowBalanceMismatch {
                        listing_id: listing.listing_id,
                        escrow_kind: "auction_bid".to_string(),
                        currency_id: listing.currency_id.clone(),
                        expected_escrow: bid,
                        actual_escrow: actual,
                    });
                }
            }
            if listing.listing_deposit > 0 {
                let dep_key = escrow_auction_deposit_account_key(
                    &listing.realm_id,
                    listing.listing_id,
                    &listing.currency_id,
                );
                expected_escrow_keys.insert(dep_key.clone());
                let actual = accounts_by_key
                    .get(dep_key.as_str())
                    .map_or(0, |a| a.balance);
                if actual != listing.listing_deposit {
                    violations.push(InvariantViolation::AuctionEscrowBalanceMismatch {
                        listing_id: listing.listing_id,
                        escrow_kind: "auction_deposit".to_string(),
                        currency_id: listing.currency_id.clone(),
                        expected_escrow: listing.listing_deposit,
                        actual_escrow: actual,
                    });
                }
            }
        } else if listing.status == AuctionStatus::Sold
            && listing.payout_status == PayoutStatus::Held
            && listing.payout_amount > 0
        {
            let pay_key = escrow_auction_payout_account_key(
                &listing.realm_id,
                listing.listing_id,
                &listing.currency_id,
            );
            expected_escrow_keys.insert(pay_key.clone());
            let actual = accounts_by_key
                .get(pay_key.as_str())
                .map_or(0, |a| a.balance);
            if actual != listing.payout_amount {
                violations.push(InvariantViolation::AuctionEscrowBalanceMismatch {
                    listing_id: listing.listing_id,
                    escrow_kind: "auction_payout".to_string(),
                    currency_id: listing.currency_id.clone(),
                    expected_escrow: listing.payout_amount,
                    actual_escrow: actual,
                });
            }
        }
    }

    for acc in &snapshot.currency_accounts {
        if acc.account_key.starts_with("escrow:")
            && !expected_escrow_keys.contains(&acc.account_key)
            && acc.balance != 0
        {
            violations.push(InvariantViolation::OrphanedEscrowFunds {
                account_key: acc.account_key.clone(),
                balance: acc.balance,
            });
        }
    }

    let mut violation_counts = BTreeMap::new();
    for violation in &violations {
        *violation_counts
            .entry(violation.kind().to_string())
            .or_insert(0) += 1;
    }
    InvariantReport {
        items_checked: snapshot.items.len(),
        accounts_checked: snapshot.currency_accounts.len(),
        ledger_entries_checked: snapshot.ledger_entries.len(),
        trades_checked: snapshot.trades.len(),
        auctions_checked: snapshot.auctions.len(),
        violations,
        violation_counts,
        possibly_shared_accounts: 0,
    }
}
