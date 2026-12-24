//! The operations simulated players perform, and what an answer means for their belongings.
//!
//! An [`Op`] holds everything needed to repeat the identical call, so a player whose game
//! server died can retry it from another process with the same idempotency key.

use chrono::{DateTime, Duration, Utc};
use serde::{Deserialize, Serialize};
use serde_json::json;
use trademaster_domain::{
    AccountId, AuctionSearchFilter, BindingPolicy, ContainerId, CraftCurrencyFee, CraftItemInput,
    CraftOutputSpec, CraftRequest, CurrencyId, IdempotencyKey, InstanceId, ListingId,
    PostAuctionRequest, RealmId, Result, SpendPriority, TemplateId, TradeId,
};
use trademaster_pg::PgEconomy;

/// Marketplace tax of every simulated listing, in basis points.
pub const TAX_BPS: i32 = 500;
/// Gold burned by one craft.
pub const CRAFT_FEE: i64 = 5;
/// Ore burned by one craft.
pub const CRAFT_ORE: i64 = 2;
/// Lifetime of a trade between two players. One left behind by a dead pod is swept after it.
const TRADE_TTL_SECS: i64 = 60;

/// One call to the engine by a player.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum Op {
    /// Reads a spendable balance.
    Balance { who: String },
    /// Reads one item.
    Item { item: InstanceId },
    /// Reads a page of the auction house.
    Search { max_price: Option<i64> },
    /// Reads one listing.
    Listing { listing: ListingId },
    /// Sends gold.
    Pay {
        from: String,
        to: String,
        amount: i64,
    },
    /// Gives an item away.
    Give {
        from: String,
        to: String,
        item: InstanceId,
    },
    /// Opens a trade.
    TradeOpen { who: String, with: String },
    /// Offers an item in a trade.
    TradeItem {
        who: String,
        trade: TradeId,
        item: InstanceId,
    },
    /// Offers gold in a trade.
    TradeGold {
        who: String,
        trade: TradeId,
        amount: i64,
    },
    /// Confirms a trade.
    TradeConfirm {
        who: String,
        trade: TradeId,
        revision: i64,
    },
    /// Completes a trade of `item` for `amount` gold.
    TradeCommit {
        seller: String,
        buyer: String,
        trade: TradeId,
        revision: i64,
        item: InstanceId,
        amount: i64,
    },
    /// Abandons a trade.
    TradeCancel { who: String, trade: TradeId },
    /// Lists an item for sale.
    Post {
        who: String,
        item: InstanceId,
        start: i64,
        buyout: Option<i64>,
        deposit: i64,
        expires_at: DateTime<Utc>,
    },
    /// Bids on a listing.
    Bid {
        who: String,
        listing: ListingId,
        amount: i64,
    },
    /// Buys a listing outright.
    Buyout { who: String, listing: ListingId },
    /// Withdraws a listing.
    Cancel { who: String, listing: ListingId },
    /// Turns ore and gold into a sword.
    Craft { who: String, ore: InstanceId },
}

/// Facts from a successful answer that the final audit and the player's next step need.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Answer {
    /// Listing created.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub listing: Option<ListingId>,
    /// Item created.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub item: Option<InstanceId>,
    /// Trade touched, with its revision.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trade: Option<(TradeId, i64)>,
    /// Price paid.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub price: Option<i64>,
    /// Listings found, as `(listing, current price, buyout price)`. Not journaled.
    #[serde(skip)]
    pub found: Vec<(ListingId, i64, Option<i64>)>,
}

/// The realm all simulated players live in.
pub fn realm() -> Result<RealmId> {
    RealmId::new("load")
}
/// The only currency.
pub fn gold() -> Result<CurrencyId> {
    CurrencyId::new("gold")
}
/// Where every item is kept.
pub fn bag() -> Result<ContainerId> {
    ContainerId::new("bag")
}
fn account(id: &str) -> Result<AccountId> {
    AccountId::new(id)
}

impl Op {
    /// Name used in reports.
    pub const fn name(&self) -> &'static str {
        match self {
            Self::Balance { .. } => "read balance",
            Self::Item { .. } => "read item",
            Self::Search { .. } => "search auctions",
            Self::Listing { .. } => "read listing",
            Self::Pay { .. } => "pay",
            Self::Give { .. } => "give item",
            Self::TradeOpen { .. } => "trade open",
            Self::TradeItem { .. } => "trade add item",
            Self::TradeGold { .. } => "trade set gold",
            Self::TradeConfirm { .. } => "trade confirm",
            Self::TradeCommit { .. } => "trade commit",
            Self::TradeCancel { .. } => "trade cancel",
            Self::Post { .. } => "post auction",
            Self::Bid { .. } => "bid",
            Self::Buyout { .. } => "buyout",
            Self::Cancel { .. } => "cancel auction",
            Self::Craft { .. } => "craft",
        }
    }

    /// Returns `true` for calls that change nothing and carry no idempotency key.
    pub const fn is_read(&self) -> bool {
        matches!(
            self,
            Self::Balance { .. } | Self::Item { .. } | Self::Search { .. } | Self::Listing { .. }
        )
    }

    /// Error codes that are an ordinary "no" in this simulation: players act on what they saw a
    /// moment ago, while others bid, buy, and trade the same things.
    pub fn may_be_refused_with(&self, code: &str) -> bool {
        const ANY: [&str; 2] = ["InsufficientFunds", "NotFound"];
        const ITEM: [&str; 4] = [
            "ItemAlreadyLocked",
            "UnauthorizedOwner",
            "StaleVersion",
            "InsufficientQuantity",
        ];
        const TRADE: [&str; 3] = ["InvalidTradeState", "StaleTradeRevision", "CapExceeded"];
        const AUCTION: [&str; 4] = [
            "BidTooLow",
            "InvalidAuctionState",
            "CapExceeded",
            "UnauthorizedOwner",
        ];
        let extra: &[&str] = match self {
            Self::Give { .. } | Self::Craft { .. } => &ITEM,
            Self::TradeOpen { .. }
            | Self::TradeItem { .. }
            | Self::TradeGold { .. }
            | Self::TradeConfirm { .. }
            | Self::TradeCommit { .. }
            | Self::TradeCancel { .. } => &TRADE,
            Self::Post { .. } | Self::Bid { .. } | Self::Buyout { .. } | Self::Cancel { .. } => {
                &AUCTION
            }
            _ => &[],
        };
        let item_too = matches!(self, Self::Post { .. } | Self::TradeItem { .. });
        ANY.contains(&code) || extra.contains(&code) || (item_too && ITEM.contains(&code))
    }

    /// Performs the call once.
    pub async fn call(&self, econ: &PgEconomy, key: &IdempotencyKey) -> Result<Answer> {
        let player = econ.player();
        let realm = realm()?;
        let mut answer = Answer::default();
        match self {
            Self::Balance { who } => {
                player
                    .spendable_balance(&realm, &account(who)?, None, &gold()?)
                    .await?;
            }
            Self::Item { item } => {
                player.get_item(&realm, *item).await?;
            }
            Self::Search { max_price } => {
                let mut filter = AuctionSearchFilter::new(realm);
                filter.template_id = Some(TemplateId::new("sword")?);
                filter.max_buyout_price = *max_price;
                answer.found = player
                    .search_auctions(&filter)
                    .await?
                    .into_iter()
                    .map(|row| (row.listing_id, row.current_price, row.buyout_price))
                    .collect();
            }
            Self::Listing { listing } => {
                player.get_auction(&realm, *listing).await?;
            }
            Self::Pay { from, to, amount } => {
                player
                    .transfer_currency(
                        &realm,
                        &account(from)?,
                        None,
                        &account(to)?,
                        None,
                        &gold()?,
                        *amount,
                        SpendPriority::default(),
                        key,
                    )
                    .await?;
            }
            Self::Give { from, to, item } => {
                player
                    .transfer_item(
                        &realm,
                        &account(from)?,
                        *item,
                        &account(to)?,
                        None,
                        &bag()?,
                        None,
                        key,
                    )
                    .await?;
            }
            Self::TradeOpen { who, with } => {
                let trade = player
                    .open_trade(
                        &realm,
                        &account(who)?,
                        None,
                        &account(with)?,
                        None,
                        Duration::seconds(TRADE_TTL_SECS),
                        key,
                    )
                    .await?;
                answer.trade = Some((trade.trade_id, trade.revision));
            }
            Self::TradeItem { who, trade, item } => {
                let trade = player
                    .add_trade_item(&realm, &account(who)?, *trade, *item, key)
                    .await?;
                answer.trade = Some((trade.trade_id, trade.revision));
            }
            Self::TradeGold { who, trade, amount } => {
                let trade = player
                    .set_trade_currency(
                        &realm,
                        &account(who)?,
                        *trade,
                        &gold()?,
                        *amount,
                        SpendPriority::default(),
                        key,
                    )
                    .await?;
                answer.trade = Some((trade.trade_id, trade.revision));
            }
            Self::TradeConfirm {
                who,
                trade,
                revision,
            } => {
                let trade = player
                    .confirm_trade(&realm, &account(who)?, *trade, *revision, key)
                    .await?;
                answer.trade = Some((trade.trade_id, trade.revision));
            }
            Self::TradeCommit {
                seller,
                trade,
                revision,
                ..
            } => {
                player
                    .commit_trade(&realm, &account(seller)?, *trade, *revision, key)
                    .await?;
            }
            Self::TradeCancel { who, trade } => {
                player
                    .cancel_trade(&realm, &account(who)?, *trade, key)
                    .await?;
            }
            Self::Post {
                who,
                item,
                start,
                buyout,
                deposit,
                expires_at,
            } => {
                let listing = player
                    .create_auction(
                        &PostAuctionRequest {
                            realm_id: realm,
                            seller_account_id: account(who)?,
                            seller_character_id: None,
                            instance_id: *item,
                            valuation_bucket: None,
                            currency_id: gold()?,
                            starting_bid: *start,
                            min_increment: 1,
                            buyout_price: *buyout,
                            listing_deposit: *deposit,
                            deposit_spend_priority: SpendPriority::default(),
                            tax_bps: TAX_BPS,
                            extend_on_late_bid_secs: 10,
                            expires_at: *expires_at,
                        },
                        key,
                    )
                    .await?;
                answer.listing = Some(listing.listing_id);
            }
            Self::Bid {
                who,
                listing,
                amount,
            } => {
                player
                    .place_bid(
                        &realm,
                        *listing,
                        &account(who)?,
                        None,
                        &bag()?,
                        *amount,
                        SpendPriority::default(),
                        key,
                    )
                    .await?;
            }
            Self::Buyout { who, listing } => {
                let sale = player
                    .buyout_auction(
                        &realm,
                        *listing,
                        &account(who)?,
                        None,
                        &bag()?,
                        SpendPriority::default(),
                        key,
                    )
                    .await?;
                answer.price = Some(sale.seller_net_payout + sale.tax_burned);
            }
            Self::Cancel { who, listing } => {
                player
                    .cancel_auction(&realm, *listing, &account(who)?, key)
                    .await?;
            }
            Self::Craft { who, ore } => {
                let made = player
                    .craft(
                        &CraftRequest {
                            realm_id: realm,
                            account_id: account(who)?,
                            character_id: None,
                            recipe_id: "forge_sword".to_string(),
                            inputs: vec![CraftItemInput {
                                template_id: TemplateId::new("ore")?,
                                instance_ids: vec![*ore],
                                total_quantity: CRAFT_ORE,
                            }],
                            catalysts: Vec::new(),
                            currency_fees: vec![CraftCurrencyFee {
                                currency_id: gold()?,
                                amount: CRAFT_FEE,
                                priority: SpendPriority::default(),
                            }],
                            outputs: vec![CraftOutputSpec {
                                template_id: TemplateId::new("sword")?,
                                quantity: 1,
                                binding_policy: BindingPolicy::Unbound,
                                container_id: bag()?,
                                metadata: json!({ "made": true }),
                            }],
                            rng_seed: None,
                        },
                        key,
                    )
                    .await?;
                answer.item = made.minted_outputs.first().map(|item| item.instance_id);
            }
        }
        Ok(answer)
    }
}
