//! Pure Sans-I/O escrow-backed auction house state machine, soft-close anti-sniping,
//! listing deposits, marketplace tax math, and CQRS search projection types.

use crate::error::{EconomyError, Result};
use crate::ids::{
    AccountId, CharacterId, ContainerId, CurrencyId, InstanceId, ListingId, RealmId, TemplateId,
};
use crate::trade::EscrowCurrencyLeg;
use crate::types::{
    CurrencyPosting, ItemInstance, SpendPriority, checked_add_i64, checked_sub_i64,
};
use chrono::{DateTime, Duration, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::fmt;
use std::str::FromStr;

/// Default maximum active auction listings allowed per account per realm.
pub const DEFAULT_MAX_ACTIVE_LISTINGS_PER_ACCOUNT: i64 = 20;

/// Maximum marketplace tax basis points (`10_000` = 100%).
pub const MAX_TAX_BPS: i32 = 10_000;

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
    /// Validates static numeric and timestamp preconditions at authoritative time `now`.
    pub fn validate(&self, now: DateTime<Utc>) -> Result<String> {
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
        if self.expires_at <= now {
            return Err(EconomyError::InvalidInput {
                field: "expires_at".to_string(),
                reason: "expires_at must be strictly in the future".to_string(),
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

    /// Applies anti-sniping soft-close extension if a bid lands within `extend_on_late_bid_secs`
    /// of `expires_at`. Returns `true` if `expires_at` was extended.
    pub fn maybe_extend_soft_close(&mut self, now: DateTime<Utc>) -> bool {
        if self.extend_on_late_bid_secs <= 0 {
            return false;
        }
        let window = Duration::seconds(self.extend_on_late_bid_secs);
        let new_deadline = now + window;
        if new_deadline > self.expires_at {
            self.expires_at = new_deadline;
            true
        } else {
            false
        }
    }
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
    /// True if seller proceeds were placed into delayed payout hold escrow.
    pub payout_held: bool,
}

/// CQRS read-path search filter querying `ledger.auction_search_projection`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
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
    /// Maximum rows returned (clamped `1..=200`).
    pub limit: usize,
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
