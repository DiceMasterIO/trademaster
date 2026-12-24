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
pub mod limits;
pub mod lineage;
pub mod liveops;
pub mod memory;
pub mod prepare;
pub mod promo;
pub mod token_sign;
pub mod trade;
pub mod types;

pub use auction::{
    AuctionBidResult, AuctionListing, AuctionSearchCursor, AuctionSearchFilter, AuctionSearchRow,
    AuctionSettlementResult, AuctionStatus, DEFAULT_AUCTION_SEARCH_LIMIT,
    DEFAULT_MAX_ACTIVE_LISTINGS_PER_ACCOUNT, DEFAULT_MAX_AUCTION_DURATION_SECS,
    MAX_AUCTION_SEARCH_LIMIT, MAX_EXTEND_ON_LATE_BID_SECS, MAX_TAX_BPS, OrderBookSnapshot,
    PayoutHoldReason, PayoutScreening, PayoutStatus, PostAuctionRequest, assess_payout_hold,
    payout_hold_deadline, unit_price,
};
pub use clock::{Clock, SystemClock, VirtualClock, checked_deadline, saturating_deadline};
pub use crafting::{
    CraftCatalyst, CraftConsumptionPlan, CraftCurrencyFee, CraftItemInput, CraftOutputSpec,
    CraftRequest, CraftResult, plan_multi_stack_consumption,
};
pub use error::{EconomyError, Result};
pub use events::{
    CraftConsumedItem, CraftEventSnapshot, CraftFeePostings, CursorPage, EconomyEvent, EntityRef,
    EntityType, EventSource, EventType, ItemSnapshot, OutboxEvent, RejectedAttempt,
    RollbackSupport, TimelineEntry, auction_event_snapshot, item_event_snapshot,
    trade_event_snapshot,
};
#[doc(hidden)]
pub use ids::reading_stored;
pub use ids::{
    AccountId, CharacterId, ContainerId, CorrelationId, CurrencyId, EntryId, EventId, FlagId,
    IdempotencyKey, InstanceId, ListingId, LockRef, OperatorId, PreparedTokenId, ProviderTxId,
    RealmId, SubjectId, TemplateId, TradeId, TxId, reject_nul,
};
pub use invariants::{
    EscrowLegProblem, InvariantReport, InvariantViolation, LedgerSnapshot, verify_invariants,
};
pub use limits::{EngineLimits, MAX_CONFIG_DURATION_DAYS};
pub use lineage::{ItemLineage, LineageFrontier, LineageLink, LineageWindow, MAX_LINEAGE_ITEMS};
pub use liveops::{
    AccountAmount, ChargebackResult, CraftInputRestore, IapGrantRecord, ItemFate, ItemHistoryEvent,
    RollbackBalanceCheck, RollbackCurrencyDelta, RollbackItemAssessment, RollbackItemReturn,
    RollbackItemStatus, RollbackLeg, RollbackMode, RollbackPlan, RollbackReport, RollbackSale,
    RollbackSourceEvent, SalePayoutState, assess_consumed_item, assess_created_item,
    assess_returned_item, check_rollback_balances, describe_rollback_obstacle,
    expired_credit_warnings, redirect_promo_legs,
};
pub use prepare::{
    PreparedAuctionBuyoutToken, PreparedCraftToken, PreparedTradeCommitToken,
    PreparedTransferToken, canonical_request_hash, token_already_used,
};
pub use promo::{BucketOrigins, PromoBuckets, promo_wallet};
pub use token_sign::{SignedToken, TOKEN_KEY_LEN, TokenSigner};
pub use trade::{
    DEFAULT_MAX_TRADE_TTL_SECS, EscrowCurrencyLeg, TradeMutation, TradeSession, TradeSide,
    TradeStatus, add_escrow_legs, take_refund_legs, take_refund_legs_by_priority, trade_deadline,
};
pub use types::{
    AdminContext, BindingPolicy, CircuitBreakers, CurrencyAccount, CurrencyBucket, CurrencyPosting,
    ItemInstance, ItemLock, LockKind, MAX_METADATA_DEPTH, MIN_LATE_PROCEEDS_SECS, MetadataPatch,
    PlannedSpendLeg, PlayerAccountKey, SettlementTimes, SpendPriority, SubjectIdentity,
    TemplateRule, TemplateRulePatch, account_key_expiry, account_key_with_expiry,
    apply_merge_patch, checked_add_i64, checked_sub_i64, escape_key_component,
    escrow_auction_bid_account_key, escrow_auction_deposit_account_key,
    escrow_auction_payout_account_key, escrow_trade_account_key, is_escrow_account_key,
    is_player_account_key, parse_player_currency_account_key, plan_spend_split,
    plan_spend_split_outliving, player_currency_account_key, proceeds_expiry, system_sink_stripe,
    validate_balanced_postings, validate_bind_on_equip, validate_leaves_account, validate_metadata,
    validate_new_or_growing_stack, validate_split_or_consume, validate_transfer_binding,
    wallet_spendable,
};
