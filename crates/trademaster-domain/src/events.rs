//! Full lifecycle forensic event log, outbox, rejected attempts, and cursor pagination types.

use crate::auction::AuctionListing;
use crate::error::{EconomyError, Result};
use crate::ids::{
    AccountId, CharacterId, CorrelationId, EventId, IdempotencyKey, RealmId, SubjectId, TxId,
};
use crate::trade::TradeSession;
use crate::types::ItemInstance;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::fmt;
use std::str::FromStr;

/// Current version stamped onto every transactional outbox payload.
pub const OUTBOX_SCHEMA_VERSION: i32 = 1;

/// Origin of an economy mutation or rejected attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EventSource {
    /// Triggered by a player-facing RPC (`PlayerOps`).
    PlayerRpc,
    /// Triggered by a background expiration sweeper.
    ExpirySweeper,
    /// Triggered by an operator via `AdminOps` or `trademaster-cli`.
    GmCli,
    /// Triggered by the async anti-RMT risk engine.
    RiskEngine,
}

impl EventSource {
    /// Canonical database string representation.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::PlayerRpc => "player_rpc",
            Self::ExpirySweeper => "expiry_sweeper",
            Self::GmCli => "gm_cli",
            Self::RiskEngine => "risk_engine",
        }
    }
}

impl fmt::Display for EventSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for EventSource {
    type Err = EconomyError;

    fn from_str(s: &str) -> Result<Self> {
        match s {
            "player_rpc" => Ok(Self::PlayerRpc),
            "expiry_sweeper" => Ok(Self::ExpirySweeper),
            "gm_cli" => Ok(Self::GmCli),
            "risk_engine" => Ok(Self::RiskEngine),
            other => Err(EconomyError::InvalidInput {
                field: "event_source".to_string(),
                reason: format!("unknown event source `{other}`"),
            }),
        }
    }
}

/// Complete lifecycle event type taxonomy recorded in `ledger.economy_event_log`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum EventType {
    /// New item stack minted by `AdminOps`.
    ItemMinted,
    /// Existing stack split into parent + child (`parent_instance_id` recorded).
    ItemSplit,
    /// Source stack merged into destination stack.
    ItemMerged,
    /// Item moved between accounts, characters, or containers.
    ItemMovedContainer,
    /// Item JSONB metadata replaced or RFC 7396 merge-patched.
    ItemMetadataPatched,
    /// Item locked with a reason-tagged lock.
    ItemLocked,
    /// Item lock released (or force-unlocked by admin).
    ItemUnlocked,
    /// Item quantity reduced or fully burned.
    ItemBurned,
    /// Currency granted into a bucket via double-entry mint.
    CurrencyGranted,
    /// Currency transferred across accounts using spend-priority splitting.
    CurrencyTransferred,
    /// P2P trade session opened.
    TradeOpened,
    /// Item added to a trade side and locked.
    TradeItemAdded,
    /// Item removed from a trade side and unlocked.
    TradeItemRemoved,
    /// Escrowed currency amount changed on a trade side.
    TradeCurrencySet,
    /// Trade revision bumped due to offer change.
    TradeRevisionBumped,
    /// Participant confirmed current trade revision.
    TradeConfirmed,
    /// Participant confirmation reset due to revision bump.
    TradeUnconfirmed,
    /// Trade atomically settled; assets swapped.
    TradeCommitted,
    /// Open trade cancelled; escrowed assets returned.
    TradeCancelled,
    /// Open trade expired; escrowed assets returned by sweeper.
    TradeExpired,
    /// Runtime circuit breaker updated by admin.
    CircuitBreakerUpdated,
    /// Template live-patch rule updated by admin.
    TemplateRuleUpdated,
    /// Account quarantined or unquarantined by admin.
    AccountQuarantined,
    /// External player identity scrubbed for GDPR without altering ledger history.
    SubjectAnonymized,
    /// Atomic crafting consumed inputs/fees and minted outputs.
    ItemCrafted,
    /// Escrow-backed auction listing created.
    AuctionPosted,
    /// New highest bid placed on an active auction listing.
    AuctionBidPlaced,
    /// Previous highest bidder's escrowed currency refunded upon being outbid.
    AuctionOutbidRefunded,
    /// Anti-sniping soft-close extended an active listing's expiration deadline.
    AuctionSoftCloseExtended,
    /// Active auction listing settled via instant buyout.
    AuctionBuyout,
    /// Active auction listing cancelled by seller prior to receiving bids.
    AuctionCancelled,
    /// Active auction listing expired (settled to highest bidder or returned to seller).
    AuctionExpired,
    /// Seller auction payout placed into delayed payout hold escrow for anti-RMT review.
    AuctionPayoutHeld,
    /// Held seller auction payout released to seller wallet.
    AuctionPayoutSettled,
    /// Audited LiveOps rollback executed (strict or compensating).
    RollbackExecuted,
    /// External IAP chargeback clawed back from player balance.
    ChargebackClawback,
    /// Admin reset market price baselines and opened a discovery window.
    MarketBaselineReset,
    /// Async risk engine created a new anti-RMT flag.
    RiskFlagCreated,
    /// Operator resolved/triaged an anti-RMT risk flag.
    RiskFlagResolved,
}

impl EventType {
    /// Canonical database string representation.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::ItemMinted => "ItemMinted",
            Self::ItemSplit => "ItemSplit",
            Self::ItemMerged => "ItemMerged",
            Self::ItemMovedContainer => "ItemMovedContainer",
            Self::ItemMetadataPatched => "ItemMetadataPatched",
            Self::ItemLocked => "ItemLocked",
            Self::ItemUnlocked => "ItemUnlocked",
            Self::ItemBurned => "ItemBurned",
            Self::CurrencyGranted => "CurrencyGranted",
            Self::CurrencyTransferred => "CurrencyTransferred",
            Self::TradeOpened => "TradeOpened",
            Self::TradeItemAdded => "TradeItemAdded",
            Self::TradeItemRemoved => "TradeItemRemoved",
            Self::TradeCurrencySet => "TradeCurrencySet",
            Self::TradeRevisionBumped => "TradeRevisionBumped",
            Self::TradeConfirmed => "TradeConfirmed",
            Self::TradeUnconfirmed => "TradeUnconfirmed",
            Self::TradeCommitted => "TradeCommitted",
            Self::TradeCancelled => "TradeCancelled",
            Self::TradeExpired => "TradeExpired",
            Self::CircuitBreakerUpdated => "CircuitBreakerUpdated",
            Self::TemplateRuleUpdated => "TemplateRuleUpdated",
            Self::AccountQuarantined => "AccountQuarantined",
            Self::SubjectAnonymized => "SubjectAnonymized",
            Self::ItemCrafted => "ItemCrafted",
            Self::AuctionPosted => "AuctionPosted",
            Self::AuctionBidPlaced => "AuctionBidPlaced",
            Self::AuctionOutbidRefunded => "AuctionOutbidRefunded",
            Self::AuctionSoftCloseExtended => "AuctionSoftCloseExtended",
            Self::AuctionBuyout => "AuctionBuyout",
            Self::AuctionCancelled => "AuctionCancelled",
            Self::AuctionExpired => "AuctionExpired",
            Self::AuctionPayoutHeld => "AuctionPayoutHeld",
            Self::AuctionPayoutSettled => "AuctionPayoutSettled",
            Self::RollbackExecuted => "RollbackExecuted",
            Self::ChargebackClawback => "ChargebackClawback",
            Self::MarketBaselineReset => "MarketBaselineReset",
            Self::RiskFlagCreated => "RiskFlagCreated",
            Self::RiskFlagResolved => "RiskFlagResolved",
        }
    }
}

impl FromStr for EventType {
    type Err = EconomyError;

    fn from_str(s: &str) -> Result<Self> {
        match s {
            "ItemMinted" => Ok(Self::ItemMinted),
            "ItemSplit" => Ok(Self::ItemSplit),
            "ItemMerged" => Ok(Self::ItemMerged),
            "ItemMovedContainer" => Ok(Self::ItemMovedContainer),
            "ItemMetadataPatched" => Ok(Self::ItemMetadataPatched),
            "ItemLocked" => Ok(Self::ItemLocked),
            "ItemUnlocked" => Ok(Self::ItemUnlocked),
            "ItemBurned" => Ok(Self::ItemBurned),
            "CurrencyGranted" => Ok(Self::CurrencyGranted),
            "CurrencyTransferred" => Ok(Self::CurrencyTransferred),
            "TradeOpened" => Ok(Self::TradeOpened),
            "TradeItemAdded" => Ok(Self::TradeItemAdded),
            "TradeItemRemoved" => Ok(Self::TradeItemRemoved),
            "TradeCurrencySet" => Ok(Self::TradeCurrencySet),
            "TradeRevisionBumped" => Ok(Self::TradeRevisionBumped),
            "TradeConfirmed" => Ok(Self::TradeConfirmed),
            "TradeUnconfirmed" => Ok(Self::TradeUnconfirmed),
            "TradeCommitted" => Ok(Self::TradeCommitted),
            "TradeCancelled" => Ok(Self::TradeCancelled),
            "TradeExpired" => Ok(Self::TradeExpired),
            "CircuitBreakerUpdated" => Ok(Self::CircuitBreakerUpdated),
            "TemplateRuleUpdated" => Ok(Self::TemplateRuleUpdated),
            "AccountQuarantined" => Ok(Self::AccountQuarantined),
            "SubjectAnonymized" => Ok(Self::SubjectAnonymized),
            "ItemCrafted" => Ok(Self::ItemCrafted),
            "AuctionPosted" => Ok(Self::AuctionPosted),
            "AuctionBidPlaced" => Ok(Self::AuctionBidPlaced),
            "AuctionOutbidRefunded" => Ok(Self::AuctionOutbidRefunded),
            "AuctionSoftCloseExtended" => Ok(Self::AuctionSoftCloseExtended),
            "AuctionBuyout" => Ok(Self::AuctionBuyout),
            "AuctionCancelled" => Ok(Self::AuctionCancelled),
            "AuctionExpired" => Ok(Self::AuctionExpired),
            "AuctionPayoutHeld" => Ok(Self::AuctionPayoutHeld),
            "AuctionPayoutSettled" => Ok(Self::AuctionPayoutSettled),
            "RollbackExecuted" => Ok(Self::RollbackExecuted),
            "ChargebackClawback" => Ok(Self::ChargebackClawback),
            "MarketBaselineReset" => Ok(Self::MarketBaselineReset),
            "RiskFlagCreated" => Ok(Self::RiskFlagCreated),
            "RiskFlagResolved" => Ok(Self::RiskFlagResolved),
            other => Err(EconomyError::Internal {
                message: format!("unknown event_type `{other}`"),
            }),
        }
    }
}

/// Entity index categories stored in `ledger.event_entity_refs` and `entity_activity_bounds`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EntityType {
    /// Auction listing (`listing_id`).
    Listing,
    /// P2P trade session (`trade_id`).
    Trade,
    /// Item instance (`instance_id`).
    Item,
    /// Player or system account (`account_id`).
    Account,
    /// Item template (`template_id`).
    Template,
}

impl EntityType {
    /// Canonical database string representation.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Listing => "listing",
            Self::Trade => "trade",
            Self::Item => "item",
            Self::Account => "account",
            Self::Template => "template",
        }
    }
}

impl FromStr for EntityType {
    type Err = EconomyError;

    fn from_str(s: &str) -> Result<Self> {
        match s {
            "listing" => Ok(Self::Listing),
            "trade" => Ok(Self::Trade),
            "item" => Ok(Self::Item),
            "account" => Ok(Self::Account),
            "template" => Ok(Self::Template),
            other => Err(EconomyError::InvalidInput {
                field: "entity_type".to_string(),
                reason: format!("unknown entity type `{other}`"),
            }),
        }
    }
}

/// Indexed entity touchpoint for sub-10ms debug queries.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct EntityRef {
    /// Entity category.
    pub entity_type: EntityType,
    /// Entity string or UUID identifier.
    pub entity_id: String,
}

impl EntityRef {
    /// Builds an [`EntityRef`].
    pub fn new(entity_type: EntityType, entity_id: impl Into<String>) -> Self {
        Self {
            entity_type,
            entity_id: entity_id.into(),
        }
    }
}

/// Committed forensic lifecycle event (`ledger.economy_event_log`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EconomyEvent {
    /// Time-ordered UUIDv7 event ID.
    pub event_id: EventId,
    /// Authoritative timestamp from injected [`Clock`](crate::Clock).
    pub occurred_at: DateTime<Utc>,
    /// Realm isolation scope.
    pub realm_id: RealmId,
    /// Groups all events written inside one atomic transaction.
    pub tx_id: TxId,
    /// Request-level trace correlation ID.
    pub correlation_id: CorrelationId,
    /// Optional parent event causing this event.
    pub causation_id: Option<EventId>,
    /// Optional caller idempotency key.
    pub idempotency_key: Option<IdempotencyKey>,
    /// Optional acting account or operator ID.
    pub actor_account_id: Option<String>,
    /// Optional acting character ID.
    pub actor_character_id: Option<CharacterId>,
    /// Subsystem source.
    pub source: EventSource,
    /// Optional server node identifier.
    pub server_node_id: Option<String>,
    /// Specific lifecycle event type.
    pub event_type: EventType,
    /// Optional reason/audit code.
    pub reason_code: Option<String>,
    /// Compact pre-mutation snapshot.
    pub state_before: Option<Value>,
    /// Compact post-mutation snapshot.
    pub state_after: Option<Value>,
    /// Indexed touched entities.
    pub entity_refs: Vec<EntityRef>,
}

/// Rejected/rolled-back attempt logged outside the aborted transaction (`ledger.rejected_attempts`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RejectedAttempt {
    /// Unique UUIDv7 attempt ID.
    pub attempt_id: EventId,
    /// Authoritative rejection timestamp.
    pub occurred_at: DateTime<Utc>,
    /// Realm scope.
    pub realm_id: RealmId,
    /// Trace correlation ID matching the failed request.
    pub correlation_id: CorrelationId,
    /// Optional idempotency key from the failed request.
    pub idempotency_key: Option<IdempotencyKey>,
    /// Optional actor account.
    pub actor_account_id: Option<AccountId>,
    /// Optional target entity category.
    pub entity_type: Option<EntityType>,
    /// Optional target entity ID.
    pub entity_id: Option<String>,
    /// Action attempted (e.g. `"commit_trade"`, `"transfer_item"`).
    pub action: String,
    /// Stable [`EconomyError::code`](crate::EconomyError::code) string.
    pub error_code: String,
    /// Conflicting state details (e.g. `{"expected_revision": 2, "actual_revision": 3}`).
    pub details: Value,
}

/// Transactional outbox row written in the same transaction as ledger state changes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OutboxEvent {
    /// Unique UUIDv7 outbox ID.
    pub outbox_id: EventId,
    /// Explicit consumer schema version.
    pub schema_version: i32,
    /// Authoritative timestamp.
    pub occurred_at: DateTime<Utc>,
    /// Realm scope.
    pub realm_id: RealmId,
    /// Event type name.
    pub event_type: EventType,
    /// Aggregate entity type.
    pub aggregate_type: EntityType,
    /// Aggregate entity ID.
    pub aggregate_id: String,
    /// Versioned JSON payload.
    pub payload: Value,
}

/// Unified chronological entry returned by `debug_trade`, `trace_item`, and `debug_player`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum TimelineEntry {
    /// Committed lifecycle event.
    Committed(EconomyEvent),
    /// Rejected attempt interleaved by timestamp.
    Rejected(RejectedAttempt),
}

impl TimelineEntry {
    /// Timestamp used for chronological ordering and keyset pagination.
    pub fn occurred_at(&self) -> DateTime<Utc> {
        match self {
            Self::Committed(e) => e.occurred_at,
            Self::Rejected(r) => r.occurred_at,
        }
    }

    /// Unique UUIDv7 identifier for deterministic tie-breaking.
    pub fn entry_id(&self) -> EventId {
        match self {
            Self::Committed(e) => e.event_id,
            Self::Rejected(r) => r.attempt_id,
        }
    }
}

/// Keyset/cursor-paginated query result.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CursorPage<T> {
    /// Returned items in chronological order.
    pub items: Vec<T>,
    /// Opaque keyset cursor (`"<rfc3339>|<uuid>"`) for fetching the next page.
    pub next_cursor: Option<String>,
}

/// Builds a GDPR-safe compact JSON snapshot of an [`ItemInstance`] using opaque `owner_subject_id`
/// instead of raw external `account_id` so append-only event logs never embed PII.
pub fn item_event_snapshot(item: &ItemInstance, owner_subject_id: SubjectId) -> Value {
    json!({
        "instance_id": item.instance_id,
        "realm_id": item.realm_id,
        "template_id": item.template_id,
        "owner_subject_id": owner_subject_id,
        "character_id": item.character_id,
        "container_id": item.container_id,
        "quantity": item.quantity,
        "binding_policy": item.binding_policy,
        "lock": item.lock,
        "version": item.version,
        "metadata": item.metadata,
    })
}

/// Builds a GDPR-safe compact JSON snapshot of a [`TradeSession`] using opaque subject IDs.
pub fn trade_event_snapshot(
    trade: &TradeSession,
    initiator_subject_id: SubjectId,
    counterparty_subject_id: SubjectId,
) -> Value {
    json!({
        "trade_id": trade.trade_id,
        "realm_id": trade.realm_id,
        "revision": trade.revision,
        "status": trade.status,
        "expires_at": trade.expires_at,
        "initiator_subject_id": initiator_subject_id,
        "initiator_confirmed": trade.initiator.confirmed,
        "initiator_items": trade.initiator.item_offers,
        "initiator_currency": trade.initiator.currency_offers,
        "counterparty_subject_id": counterparty_subject_id,
        "counterparty_confirmed": trade.counterparty.confirmed,
        "counterparty_items": trade.counterparty.item_offers,
        "counterparty_currency": trade.counterparty.currency_offers,
    })
}

/// Builds a GDPR-safe compact JSON snapshot of an [`AuctionListing`] using opaque subject IDs.
pub fn auction_event_snapshot(
    listing: &AuctionListing,
    seller_subject_id: SubjectId,
    highest_bidder_subject_id: Option<SubjectId>,
) -> Value {
    json!({
        "listing_id": listing.listing_id,
        "realm_id": listing.realm_id,
        "seller_subject_id": seller_subject_id,
        "instance_id": listing.instance_id,
        "template_id": listing.template_id,
        "valuation_bucket": listing.valuation_bucket,
        "quantity": listing.quantity,
        "currency_id": listing.currency_id,
        "starting_bid": listing.starting_bid,
        "min_increment": listing.min_increment,
        "buyout_price": listing.buyout_price,
        "listing_deposit": listing.listing_deposit,
        "tax_bps": listing.tax_bps,
        "highest_bidder_subject_id": highest_bidder_subject_id,
        "highest_bid": listing.highest_bid,
        "status": listing.status,
        "payout_status": listing.payout_status,
        "payout_hold_until": listing.payout_hold_until,
        "payout_amount": listing.payout_amount,
        "version": listing.version,
        "expires_at": listing.expires_at,
        "closed_at": listing.closed_at,
    })
}
