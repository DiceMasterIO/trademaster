//! Pure Sans-I/O game economy domain engine.
//!
//! `trademaster-domain` has zero async runtime and zero database dependencies,
//! making it directly usable across PostgreSQL backends, Python/JS FFI,
//! WebAssembly, and SpacetimeDB adapters.

pub mod auction;
pub mod clock;
pub mod crafting;
pub mod error;
pub mod events;
pub mod ids;
pub mod invariants;
pub mod liveops;
pub mod memory;
pub mod prepare;
pub mod trade;
pub mod types;

pub use auction::{
    AuctionBidResult, AuctionListing, AuctionSearchFilter, AuctionSearchRow,
    AuctionSettlementResult, AuctionStatus, DEFAULT_MAX_ACTIVE_LISTINGS_PER_ACCOUNT, MAX_TAX_BPS,
    PayoutStatus, PostAuctionRequest,
};
pub use clock::{Clock, SystemClock, VirtualClock};
pub use crafting::{
    CraftCatalyst, CraftConsumptionPlan, CraftCurrencyFee, CraftItemInput, CraftOutputSpec,
    CraftRequest, CraftResult, plan_multi_stack_consumption,
};
pub use error::{EconomyError, Result};
pub use events::{
    CursorPage, EconomyEvent, EntityRef, EntityType, EventSource, EventType, OutboxEvent,
    RejectedAttempt, TimelineEntry, auction_event_snapshot, item_event_snapshot,
    trade_event_snapshot,
};
pub use ids::{
    AccountId, CharacterId, ContainerId, CorrelationId, CurrencyId, EntryId, EventId, FlagId,
    IdempotencyKey, InstanceId, ListingId, LockRef, OperatorId, PreparedTokenId, ProviderTxId,
    RealmId, SubjectId, TemplateId, TradeId, TxId,
};
pub use invariants::{InvariantReport, InvariantViolation, LedgerSnapshot, verify_invariants};
pub use liveops::{
    ChargebackResult, IapGrantRecord, RollbackCurrencyDelta, RollbackItemAssessment,
    RollbackItemStatus, RollbackMode, RollbackReport,
};
pub use prepare::{
    PreparedAuctionBuyoutToken, PreparedCraftToken, PreparedTradeCommitToken,
    PreparedTransferToken, canonical_request_hash,
};
pub use trade::{
    EscrowCurrencyLeg, TradeMutation, TradeSession, TradeSide, TradeStatus, add_escrow_legs,
    take_refund_legs,
};
pub use types::{
    AdminContext, BindingPolicy, CircuitBreakers, CurrencyAccount, CurrencyBucket, CurrencyPosting,
    ItemInstance, ItemLock, LockKind, MetadataPatch, PlannedSpendLeg, SpendPriority,
    SubjectIdentity, TemplateRule, apply_merge_patch, checked_add_i64, checked_sub_i64,
    escrow_auction_bid_account_key, escrow_auction_deposit_account_key,
    escrow_auction_payout_account_key, escrow_trade_account_key, plan_spend_split,
    player_currency_account_key, system_sink_stripe, validate_balanced_postings,
    validate_new_or_growing_stack, validate_split_or_consume, validate_transfer_binding,
};
