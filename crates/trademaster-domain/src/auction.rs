//! Pure Sans-I/O escrow-backed auction house state machine, soft-close anti-sniping,
//! listing deposits, marketplace tax math, and CQRS search projection types.

use crate::clock::saturating_deadline;
use crate::error::{EconomyError, Result};
use crate::ids::{
    AccountId, CharacterId, ContainerId, CurrencyId, InstanceId, ListingId, RealmId, TemplateId,
    reject_nul,
};
use crate::trade::{EscrowCurrencyLeg, merge_escrow_legs};
use crate::types::{
    CurrencyPosting, ItemInstance, MIN_LATE_PROCEEDS_SECS, SettlementTimes, SpendPriority,
    checked_add_i64, checked_sub_i64, validate_metadata,
};
use chrono::{DateTime, Duration, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeSet;
use std::fmt;
use std::str::FromStr;

/// Default maximum active auction listings allowed per account per realm.
pub const DEFAULT_MAX_ACTIVE_LISTINGS_PER_ACCOUNT: i64 = 20;

/// Maximum marketplace tax basis points (`10_000` = 100%).
pub const MAX_TAX_BPS: i32 = 10_000;

/// Maximum anti-sniping soft-close window in seconds (24 hours).
pub const MAX_EXTEND_ON_LATE_BID_SECS: i64 = 86_400;

/// Default maximum lifetime of a new auction listing, in seconds (30 days).
pub const DEFAULT_MAX_AUCTION_DURATION_SECS: i64 = 30 * 86_400;

/// Default number of rows returned by an auction search.
pub const DEFAULT_AUCTION_SEARCH_LIMIT: usize = 50;

/// Maximum number of rows returned by an auction search.
pub const MAX_AUCTION_SEARCH_LIMIT: usize = 200;

/// Lifecycle state of an escrow-backed auction listing.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AuctionStatus {
    /// Listing is open for bids, buyouts, or cancellation.
    Active,
    /// Listing sold via buyout or winning bid upon settlement.
    Sold,
    /// Listing was cancelled by the seller before receiving any bid.
    Cancelled,
    /// Listing expired with zero bids and its item was returned to the seller.
    Expired,
}

impl AuctionStatus {
    /// Canonical database string representation.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Active => "active",
            Self::Sold => "sold",
            Self::Cancelled => "cancelled",
            Self::Expired => "expired",
        }
    }
}

impl fmt::Display for AuctionStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for AuctionStatus {
    type Err = EconomyError;

    fn from_str(s: &str) -> Result<Self> {
        match s {
            "active" => Ok(Self::Active),
            "sold" => Ok(Self::Sold),
            "cancelled" => Ok(Self::Cancelled),
            "expired" => Ok(Self::Expired),
            other => Err(EconomyError::InvalidInput {
                field: "auction_status".to_string(),
                reason: format!("unknown auction status `{other}`"),
            }),
        }
    }
}

/// Settlement status of seller proceeds (supporting anti-RMT delayed payout holds).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PayoutStatus {
    /// Listing has not sold (no seller payout applicable).
    None,
    /// Sale proceeds are held in payout escrow pending anti-RMT delay expiration.
    Held,
    /// Net sale proceeds have been credited to the seller's wallet.
    Settled,
}

impl PayoutStatus {
    /// Canonical database string representation.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::Held => "held",
            Self::Settled => "settled",
        }
    }
}

impl fmt::Display for PayoutStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for PayoutStatus {
    type Err = EconomyError;

    fn from_str(s: &str) -> Result<Self> {
        match s {
            "none" => Ok(Self::None),
            "held" => Ok(Self::Held),
            "settled" => Ok(Self::Settled),
            other => Err(EconomyError::InvalidInput {
                field: "payout_status".to_string(),
                reason: format!("unknown payout status `{other}`"),
            }),
        }
    }
}

/// Request payload for posting a new escrow-backed auction listing.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PostAuctionRequest {
    /// Realm isolation scope.
    pub realm_id: RealmId,
    /// Seller account.
    pub seller_account_id: AccountId,
    /// Optional seller character scope.
    pub seller_character_id: Option<CharacterId>,
    /// Item instance to escrow in the listing.
    pub instance_id: InstanceId,
    /// Optional valuation bucket tag (e.g. `"mythic"`, defaults to `"default"`).
    pub valuation_bucket: Option<String>,
    /// Bidding and settlement currency.
    pub currency_id: CurrencyId,
    /// Minimum initial bid (`> 0`).
    pub starting_bid: i64,
    /// Minimum bid increment above the current highest bid (`> 0`).
    pub min_increment: i64,
    /// Optional instant buyout price (`>= starting_bid`).
    pub buyout_price: Option<i64>,
    /// Optional refundable posting deposit (`>= 0`; returned on sale, forfeited on cancel/expiry).
    pub listing_deposit: i64,
    /// Spend priority for collecting the listing deposit.
    pub deposit_spend_priority: SpendPriority,
    /// Marketplace tax in basis points (`0..=10_000`) burned to a striped sink on sale.
    pub tax_bps: i32,
    /// Optional anti-sniping soft-close extension window in seconds (`>= 0`).
    pub extend_on_late_bid_secs: i64,
    /// Listing expiration deadline (must be strictly in the future).
    pub expires_at: DateTime<Utc>,
}

impl PostAuctionRequest {
    /// Validates static numeric and timestamp preconditions at authoritative time `now` with the
    /// default duration limit, returning the normalized valuation bucket.
    pub fn validate(&self, now: DateTime<Utc>) -> Result<String> {
        self.validate_with_max_duration(now, Duration::seconds(DEFAULT_MAX_AUCTION_DURATION_SECS))
    }

    /// [`Self::validate`] with a configured maximum listing duration.
    pub fn validate_with_max_duration(
        &self,
        now: DateTime<Utc>,
        max_duration: Duration,
    ) -> Result<String> {
        if self.starting_bid <= 0 {
            return Err(EconomyError::InvalidInput {
                field: "starting_bid".to_string(),
                reason: "starting_bid must be strictly positive".to_string(),
            });
        }
        if self.min_increment <= 0 {
            return Err(EconomyError::InvalidInput {
                field: "min_increment".to_string(),
                reason: "min_increment must be strictly positive".to_string(),
            });
        }
        if let Some(buyout) = self.buyout_price
            && buyout < self.starting_bid
        {
            return Err(EconomyError::InvalidInput {
                field: "buyout_price".to_string(),
                reason: "buyout_price must be >= starting_bid".to_string(),
            });
        }
        if self.listing_deposit < 0 {
            return Err(EconomyError::InvalidInput {
                field: "listing_deposit".to_string(),
                reason: "listing_deposit must be >= 0".to_string(),
            });
        }
        if !(0..=MAX_TAX_BPS).contains(&self.tax_bps) {
            return Err(EconomyError::InvalidInput {
                field: "tax_bps".to_string(),
                reason: "tax_bps must be within 0..=10000".to_string(),
            });
        }
        if self.extend_on_late_bid_secs < 0 {
            return Err(EconomyError::InvalidInput {
                field: "extend_on_late_bid_secs".to_string(),
                reason: "extend_on_late_bid_secs must be >= 0".to_string(),
            });
        }
        if self.extend_on_late_bid_secs > MAX_EXTEND_ON_LATE_BID_SECS {
            return Err(EconomyError::InvalidInput {
                field: "extend_on_late_bid_secs".to_string(),
                reason: format!("extend_on_late_bid_secs must be <= {MAX_EXTEND_ON_LATE_BID_SECS}"),
            });
        }
        if self.expires_at <= now {
            return Err(EconomyError::InvalidInput {
                field: "expires_at".to_string(),
                reason: "expires_at must be strictly in the future".to_string(),
            });
        }
        if self.expires_at.signed_duration_since(now) > max_duration {
            return Err(EconomyError::InvalidInput {
                field: "expires_at".to_string(),
                reason: format!(
                    "auction duration exceeds the maximum of {} seconds",
                    max_duration.num_seconds()
                ),
            });
        }
        let bucket = self
            .valuation_bucket
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("default")
            .to_string();
        if bucket.len() > 128 {
            return Err(EconomyError::InvalidInput {
                field: "valuation_bucket".to_string(),
                reason: "valuation_bucket exceeds maximum length of 128".to_string(),
            });
        }
        reject_nul("valuation_bucket", &bucket)?;
        Ok(bucket)
    }
}

/// Escrow-backed auction house listing (`ledger.auction_listings`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AuctionListing {
    /// Globally unique UUIDv7 listing identifier.
    pub listing_id: ListingId,
    /// Realm isolation scope.
    pub realm_id: RealmId,
    /// Seller account.
    pub seller_account_id: AccountId,
    /// Optional seller character.
    pub seller_character_id: Option<CharacterId>,
    /// Escrowed item instance identifier.
    pub instance_id: InstanceId,
    /// Item template identifier (denormalized for indexing and risk rules).
    pub template_id: TemplateId,
    /// Valuation bucket for anti-RMT baselines (e.g. `"default"`, `"mythic"`).
    pub valuation_bucket: String,
    /// Escrowed stack quantity.
    pub quantity: i64,
    /// Snapshot of item metadata for CQRS search projection.
    pub metadata: Value,
    /// Bidding and settlement currency.
    pub currency_id: CurrencyId,
    /// Minimum opening bid.
    pub starting_bid: i64,
    /// Minimum increment over current highest bid.
    pub min_increment: i64,
    /// Optional instant buyout price.
    pub buyout_price: Option<i64>,
    /// Refundable posting deposit held in escrow until resolution.
    pub listing_deposit: i64,
    /// Source-bucket legs for the escrowed listing deposit.
    pub deposit_escrow_legs: Vec<EscrowCurrencyLeg>,
    /// Marketplace tax in basis points (`0..=10_000`).
    pub tax_bps: i32,
    /// Soft-close extension window in seconds on late bids.
    pub extend_on_late_bid_secs: i64,
    /// Current highest bidder account, if any bid exists.
    pub highest_bidder_account_id: Option<AccountId>,
    /// Optional character for receiving the item on win.
    pub highest_bidder_character_id: Option<CharacterId>,
    /// Destination container for the winning bidder.
    pub highest_bidder_receive_container: Option<ContainerId>,
    /// Current highest bid amount in minor units.
    pub highest_bid: Option<i64>,
    /// Source-bucket legs for the active highest bid escrow (preserved for outbid refunds & settlement).
    pub bid_escrow_legs: Vec<EscrowCurrencyLeg>,
    /// Lifecycle status.
    pub status: AuctionStatus,
    /// Seller payout status (`None`, `Held`, or `Settled`).
    pub payout_status: PayoutStatus,
    /// Release timestamp if seller payout is held in escrow.
    pub payout_hold_until: Option<DateTime<Utc>>,
    /// Net seller payout amount (when sold; held in payout escrow while `payout_status == Held`).
    pub payout_amount: i64,
    /// Source-bucket legs held in payout escrow while `payout_status == Held`.
    pub payout_escrow_legs: Vec<EscrowCurrencyLeg>,
    /// Monotonic optimistic concurrency version.
    pub version: i64,
    /// Creation timestamp.
    pub created_at: DateTime<Utc>,
    /// Current expiration timestamp (may advance via soft-close).
    pub expires_at: DateTime<Utc>,
    /// Resolution timestamp once sold, cancelled, or expired.
    pub closed_at: Option<DateTime<Utc>>,
    /// Set when auctions were paused after the deadline but before the listing was settled:
    /// `expires_at` moved by those pauses. Only decides how long expiring money that had to wait
    /// for a late settlement still lives.
    #[serde(default)]
    pub escrow_due_at: Option<DateTime<Utc>>,
}

impl AuctionListing {
    /// Ensures the listing is currently active and has not expired at `now`.
    pub fn ensure_active_and_live(&self, now: DateTime<Utc>, action: &str) -> Result<()> {
        if self.status != AuctionStatus::Active {
            return Err(EconomyError::InvalidAuctionState {
                listing_id: self.listing_id,
                state: self.status,
                action: action.to_string(),
            });
        }
        if now >= self.expires_at {
            return Err(EconomyError::InvalidAuctionState {
                listing_id: self.listing_id,
                state: AuctionStatus::Expired,
                action: action.to_string(),
            });
        }
        Ok(())
    }

    /// Computes the minimum valid next bid amount in minor units.
    pub fn minimum_next_bid(&self) -> Result<i64> {
        match self.highest_bid {
            None => Ok(self.starting_bid),
            Some(current) => checked_add_i64(current, self.min_increment, "auction_min_next_bid"),
        }
    }

    /// Returns the price of an instant buyout.
    ///
    /// Fails with `InvalidInput` when the listing has none, and with `BidTooLow` once a standing
    /// bid has reached it, since a buyout would then pay the seller less than the auction.
    pub fn buyout_price_against_standing_bid(&self) -> Result<i64> {
        let price = self
            .buyout_price
            .ok_or_else(|| EconomyError::InvalidInput {
                field: "buyout_price".to_string(),
                reason: "listing does not allow instant buyout".to_string(),
            })?;
        match self.highest_bid {
            Some(bid) if bid >= price => Err(EconomyError::BidTooLow {
                listing_id: self.listing_id,
                min_required: bid.saturating_add(self.min_increment),
                offered: price,
            }),
            _ => Ok(price),
        }
    }

    /// Returns `true` if `buyer` could have bought this listing at `now` instead of `sold`: a live
    /// listing of the same kind of item and currency, with a buyout price no bid has reached,
    /// from somebody other than `buyer` and the seller of `sold`.
    ///
    /// Anything else says nothing about the price of a sale, and would let strangers get
    /// another seller's payout held by posting offers nobody can accept.
    pub fn is_alternative_to(&self, sold: &Self, buyer: &AccountId, now: DateTime<Utc>) -> bool {
        self.realm_id == sold.realm_id
            && self.template_id == sold.template_id
            && self.valuation_bucket == sold.valuation_bucket
            && self.currency_id == sold.currency_id
            && self.seller_account_id != sold.seller_account_id
            && &self.seller_account_id != buyer
            && self.ensure_active_and_live(now, "buyout_auction").is_ok()
            && self.buyout_price_against_standing_bid().is_ok()
    }

    /// Times that decide the expiry of the proceeds when they are credited at `now`.
    pub fn settlement_times(&self, now: DateTime<Utc>) -> SettlementTimes {
        SettlementTimes {
            deadline: self.escrow_due_at.unwrap_or(self.expires_at),
            settled_at: self.closed_at.unwrap_or(now),
            credited_at: now,
        }
    }

    /// Ensures the seller payout can still be held or have its hold changed.
    ///
    /// An active listing accepts a hold for its future sale. Once proceeds were paid out, or the
    /// listing closed without a sale, a hold cannot take effect and is an error.
    pub fn ensure_payout_holdable(&self, action: &str) -> Result<()> {
        match (self.status, self.payout_status) {
            (AuctionStatus::Active, _) | (AuctionStatus::Sold, PayoutStatus::Held) => Ok(()),
            _ => Err(EconomyError::InvalidAuctionState {
                listing_id: self.listing_id,
                state: self.status,
                action: action.to_string(),
            }),
        }
    }

    /// Moves the deadline by the length of a realm-wide auction pause, returning `true` if it
    /// changed. Listings that had already ended when the pause began stay ended.
    ///
    /// Expiring currency in the bid and the deposit lives longer by the same time in either
    /// case, see [`EscrowCurrencyLeg::stop_clock`]: during the pause its owners could neither be
    /// outbid nor paid. The caller must make sure the buckets the legs name afterwards exist.
    pub fn extend_for_pause(
        &mut self,
        paused_at: DateTime<Utc>,
        resumed_at: DateTime<Utc>,
    ) -> bool {
        let paused_for = resumed_at.signed_duration_since(paused_at);
        if self.status != AuctionStatus::Active || paused_for <= Duration::zero() {
            return false;
        }
        let mut waits = false;
        for leg in (self.bid_escrow_legs.iter_mut()).chain(&mut self.deposit_escrow_legs) {
            waits |= leg.expires_at.is_some();
            leg.stop_clock(paused_for);
        }
        merge_escrow_legs(&mut self.bid_escrow_legs);
        merge_escrow_legs(&mut self.deposit_escrow_legs);
        let ended = self.expires_at <= paused_at;
        if !ended {
            self.expires_at = saturating_deadline(self.expires_at, paused_for);
        } else if waits {
            let due_at = self.escrow_due_at.unwrap_or(self.expires_at);
            self.escrow_due_at = Some(saturating_deadline(due_at, paused_for));
        } else {
            return false;
        }
        self.version += 1;
        !ended
    }

    /// Computes `(seller_net_payout, tax_burned)` for `sale_price` using checked integer math
    /// so `seller_net_payout + tax_burned == sale_price` strictly holds.
    pub fn compute_sale_split(&self, sale_price: i64) -> Result<(i64, i64)> {
        if sale_price <= 0 {
            return Err(EconomyError::InvalidInput {
                field: "sale_price".to_string(),
                reason: "sale price must be strictly positive".to_string(),
            });
        }
        let tax_128 = (i128::from(sale_price) * i128::from(self.tax_bps)) / 10_000;
        let tax = i64::try_from(tax_128).map_err(|_| EconomyError::Overflow {
            context: "auction_tax_calc".to_string(),
        })?;
        let net = checked_sub_i64(sale_price, tax, "auction_net_payout")?;
        Ok((net, tax))
    }

    /// Returns the deadline this listing has after a bid at `now`: `now` plus the soft-close
    /// window when that is later than `expires_at`, otherwise `expires_at` unchanged.
    ///
    /// See [`Self::bid_money_must_outlive`] for what may fund the bid. Windows stored above
    /// [`MAX_EXTEND_ON_LATE_BID_SECS`] are treated as that maximum.
    pub fn deadline_after_bid(&self, now: DateTime<Utc>) -> DateTime<Utc> {
        let window = self
            .extend_on_late_bid_secs
            .clamp(0, MAX_EXTEND_ON_LATE_BID_SECS);
        if window == 0 {
            return self.expires_at;
        }
        saturating_deadline(now, Duration::seconds(window)).max(self.expires_at)
    }

    /// The time money of a bid at `now` must outlive: it has to last at least
    /// [`MIN_LATE_PROCEEDS_SECS`] beyond [`Self::deadline_after_bid`].
    ///
    /// Otherwise a sale swept a little late could pay out money with more time left than it had,
    /// and expiring currency could be kept alive by selling it back and forth.
    pub fn bid_money_must_outlive(&self, now: DateTime<Utc>) -> DateTime<Utc> {
        // Exactly the minimum is enough.
        let margin = Duration::seconds(MIN_LATE_PROCEEDS_SECS) - Duration::microseconds(1);
        saturating_deadline(self.deadline_after_bid(now), margin)
    }

    /// Applies anti-sniping soft-close extension if a bid lands within `extend_on_late_bid_secs`
    /// of `expires_at`. Returns `true` if `expires_at` was extended.
    pub fn maybe_extend_soft_close(&mut self, now: DateTime<Utc>) -> bool {
        let deadline = self.deadline_after_bid(now);
        let extended = deadline > self.expires_at;
        self.expires_at = deadline;
        extended
    }
}

/// Price of one unit when `total` buys `quantity`, rounded down and at least 1.
pub fn unit_price(total: i64, quantity: i64) -> i64 {
    (total / quantity.max(1)).max(1)
}

/// Offers the buyer could have taken instead at the moment of a sale; see
/// [`AuctionListing::is_alternative_to`]. Every seller counts once, at their lowest price, so one
/// account cannot fill the book.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct OrderBookSnapshot {
    /// Sellers asking a [`unit_price`] strictly below the sale's.
    pub cheaper_listings: i64,
    /// Lowest [`unit_price`] among all alternatives.
    pub lowest_unit_price: Option<i64>,
}

impl OrderBookSnapshot {
    /// Summarizes `(seller, unit price)` of every alternative against the unit price of a sale.
    pub fn new<S: Ord>(
        sale_unit_price: i64,
        alternatives: impl IntoIterator<Item = (S, i64)>,
    ) -> Self {
        let mut cheaper = BTreeSet::new();
        let mut lowest_unit_price: Option<i64> = None;
        for (seller, price) in alternatives {
            lowest_unit_price = Some(lowest_unit_price.map_or(price, |p| p.min(price)));
            if price < sale_unit_price {
                cheaper.insert(seller);
            }
        }
        Self {
            cheaper_listings: i64::try_from(cheaper.len()).unwrap_or(i64::MAX),
            lowest_unit_price,
        }
    }
}

/// Order-book-skip rule evaluated while a sale settles, so suspicious proceeds are escrowed
/// before the seller can move them.
///
/// Buying far above several cheaper identical listings is the usual way to pay for an off-game
/// deal through the auction house.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct PayoutScreening {
    /// Turns the rule on.
    pub enabled: bool,
    /// Minimum number of strictly cheaper competing listings.
    pub min_cheaper_listings: i64,
    /// Minimum ratio of the sale's unit price to the lowest competing one, in basis points
    /// (`50_000` = 5x).
    pub min_price_ratio_bps: i64,
    /// How long the payout is held when the rule hits, in seconds.
    pub hold_secs: i64,
}

impl Default for PayoutScreening {
    fn default() -> Self {
        Self {
            enabled: true,
            min_cheaper_listings: 3,
            min_price_ratio_bps: 50_000,
            hold_secs: 86_400,
        }
    }
}

impl PayoutScreening {
    /// Returns `true` if the sale skipped the order book and its payout must be held.
    ///
    /// `appraised_value` is the studio's own unit valuation, if known; a sale below the ratio
    /// relative to it is considered justified.
    pub fn is_order_book_skip(
        &self,
        sale_unit_price: i64,
        book: &OrderBookSnapshot,
        appraised_value: Option<i64>,
    ) -> bool {
        let reaches_ratio = |reference: i64| {
            i128::from(sale_unit_price) * 10_000
                >= i128::from(reference.max(1)) * i128::from(self.min_price_ratio_bps)
        };
        self.enabled
            && book.cheaper_listings >= self.min_cheaper_listings
            && book.lowest_unit_price.is_some_and(reaches_ratio)
            && appraised_value.filter(|v| *v > 0).is_none_or(reaches_ratio)
    }
}

/// Combines every reason to hold a payout into one release time: the latest of a hold already
/// set on the listing, the configured review window for all payouts, and the screening hold.
///
/// Returns `None` when the payout may be credited immediately.
pub fn payout_hold_deadline(
    now: DateTime<Utc>,
    existing_hold: Option<DateTime<Utc>>,
    review_window: Duration,
    screening_hold: Option<Duration>,
) -> Option<DateTime<Utc>> {
    [
        existing_hold,
        Some(saturating_deadline(now, review_window)),
        screening_hold.map(|hold| saturating_deadline(now, hold)),
    ]
    .into_iter()
    .flatten()
    .max()
    .filter(|until| *until > now)
}

/// Why the seller proceeds of a sale are held instead of paid out at once.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PayoutHoldReason {
    /// An operator or risk rule had already placed a hold on the listing.
    ListingHold,
    /// The engine is configured to hold every payout for a review window.
    ReviewWindow,
    /// The sale skipped cheaper competing listings (see [`PayoutScreening`]).
    OrderBookSkip,
}

/// Decides whether the proceeds of a sale at `now` are held, for how long, and why.
///
/// Returns the release time from [`payout_hold_deadline`] with every reason in force, or `None`
/// when the payout may be credited immediately.
pub fn assess_payout_hold(
    now: DateTime<Utc>,
    existing_hold: Option<DateTime<Utc>>,
    review_window: Duration,
    screening: &PayoutScreening,
    order_book_skip: bool,
) -> Option<(DateTime<Utc>, Vec<PayoutHoldReason>)> {
    let screening_hold = order_book_skip
        .then(|| Duration::try_seconds(screening.hold_secs).unwrap_or(Duration::MAX));
    let until = payout_hold_deadline(now, existing_hold, review_window, screening_hold)?;
    let reasons = [
        (
            existing_hold.is_some_and(|t| t > now),
            PayoutHoldReason::ListingHold,
        ),
        (
            review_window > Duration::zero(),
            PayoutHoldReason::ReviewWindow,
        ),
        (
            screening_hold.is_some_and(|hold| hold > Duration::zero()),
            PayoutHoldReason::OrderBookSkip,
        ),
    ]
    .into_iter()
    .filter_map(|(applies, reason)| applies.then_some(reason))
    .collect();
    Some((until, reasons))
}

/// Result returned when placing a bid on an active auction listing.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AuctionBidResult {
    /// Updated listing state.
    pub listing: AuctionListing,
    /// Double-entry postings executed (new bidder escrow + optional outbid refund).
    pub postings: Vec<CurrencyPosting>,
    /// Whether anti-sniping soft-close extended `listing.expires_at`.
    pub soft_close_extended: bool,
}

/// Result returned when an auction settles (via instant buyout or winning-bid expiry).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AuctionSettlementResult {
    /// Updated listing state (`status == Sold`).
    pub listing: AuctionListing,
    /// Item delivered to the winning buyer (unlocked and re-owned).
    pub delivered_item: ItemInstance,
    /// Net amount payable to the seller (credited immediately or held in payout escrow).
    pub seller_net_payout: i64,
    /// Marketplace tax burned to a striped sink account.
    pub tax_burned: i64,
    /// Refundable listing deposit returned to the seller.
    pub deposit_refunded: i64,
    /// True if seller proceeds were placed into delayed payout hold escrow. They are released
    /// at `listing.payout_hold_until`.
    pub payout_held: bool,
    /// Every reason for holding the proceeds; empty when they were paid out.
    #[serde(default)]
    pub payout_hold_reasons: Vec<PayoutHoldReason>,
}

/// Position after the last row of a search page, in `(current_price, expires_at, listing_id)`
/// order.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AuctionSearchCursor {
    /// `current_price` of the last row.
    pub current_price: i64,
    /// `expires_at` of the last row.
    pub expires_at: DateTime<Utc>,
    /// `listing_id` of the last row.
    pub listing_id: ListingId,
}

const fn default_search_limit() -> usize {
    DEFAULT_AUCTION_SEARCH_LIMIT
}

/// CQRS read-path search filter querying `ledger.auction_search_projection`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AuctionSearchFilter {
    /// Realm isolation scope.
    pub realm_id: RealmId,
    /// Optional item template filter.
    pub template_id: Option<TemplateId>,
    /// Optional valuation bucket filter.
    pub valuation_bucket: Option<String>,
    /// Optional currency filter.
    pub currency_id: Option<CurrencyId>,
    /// Optional upper bound on buyout price.
    pub max_buyout_price: Option<i64>,
    /// Optional JSONB containment filter (`metadata @> filter`).
    pub metadata_contains: Option<Value>,
    /// Maximum rows returned (default 50, clamped to `1..=200`).
    #[serde(default = "default_search_limit")]
    pub limit: usize,
    /// Returns only rows after this position; pass [`AuctionSearchRow::cursor`] of the last row
    /// of the previous page.
    #[serde(default)]
    pub after: Option<AuctionSearchCursor>,
}

impl AuctionSearchFilter {
    /// Creates a filter matching every active listing of `realm_id`, with the default limit.
    pub fn new(realm_id: RealmId) -> Self {
        Self {
            realm_id,
            template_id: None,
            valuation_bucket: None,
            currency_id: None,
            max_buyout_price: None,
            metadata_contains: None,
            limit: DEFAULT_AUCTION_SEARCH_LIMIT,
            after: None,
        }
    }

    /// Rejects text and JSON that can never be stored, and so never match.
    pub fn validate(&self) -> Result<()> {
        if let Some(bucket) = &self.valuation_bucket {
            reject_nul("valuation_bucket", bucket)?;
        }
        if let Some(metadata) = &self.metadata_contains {
            validate_metadata("metadata_contains", metadata)?;
        }
        Ok(())
    }

    /// Row limit after clamping to `1..=200`.
    pub fn effective_limit(&self) -> usize {
        self.limit.clamp(1, MAX_AUCTION_SEARCH_LIMIT)
    }
}

/// Read-optimized auction search row from the CQRS projection (`ledger.auction_search_projection`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AuctionSearchRow {
    /// Listing identifier.
    pub listing_id: ListingId,
    /// Realm scope.
    pub realm_id: RealmId,
    /// Item template identifier.
    pub template_id: TemplateId,
    /// Valuation bucket tag.
    pub valuation_bucket: String,
    /// Escrowed stack quantity.
    pub quantity: i64,
    /// Currency identifier.
    pub currency_id: CurrencyId,
    /// Effective current price (`highest_bid` if present, else `starting_bid`).
    pub current_price: i64,
    /// Optional instant buyout price.
    pub buyout_price: Option<i64>,
    /// Listing expiration timestamp.
    pub expires_at: DateTime<Utc>,
    /// Item metadata for client rendering and filtering.
    pub metadata: Value,
}

impl AuctionSearchRow {
    /// Position of this row, for [`AuctionSearchFilter::after`].
    pub fn cursor(&self) -> AuctionSearchCursor {
        AuctionSearchCursor {
            current_price: self.current_price,
            expires_at: self.expires_at,
            listing_id: self.listing_id,
        }
    }
}
