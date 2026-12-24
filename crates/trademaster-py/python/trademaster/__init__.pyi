"""PEP 484 type stubs for the native Trademaster Python bindings."""

from os import PathLike
from typing import Any, Callable, Literal, Mapping, Optional, Sequence, TypedDict, Union

__version__: str

CurrencyBucket = Literal["paid", "free", "promo_expiring"]
SpendPriority = Literal["soonest_expiring_first", "free_before_paid", "paid_before_free"]
BindingPolicy = Literal["unbound", "bind_on_equip", "account_bound", "character_bound"]
MetadataPatchMode = Literal["merge_patch", "replace"]
RollbackMode = Literal["dry_run", "strict", "compensating"]
RiskFlagStatus = Literal["open", "investigating", "dismissed", "confirmed"]


class TrademasterError(Exception):
    code: str
    details: dict[str, Any]
    retryable: bool


EconomyError = TrademasterError
class InvalidInputError(TrademasterError):
    field: str
    reason: str
class InsufficientFundsError(TrademasterError):
    account_id: str
    currency_id: str
    required: int
    available: int
class IdempotencyConflictError(TrademasterError):
    key: str
class NotFoundError(TrademasterError):
    entity_type: str
    entity_id: str
class UnauthorizedOwnerError(TrademasterError):
    entity_id: str
    expected_account: str
    actual_account: str
class StaleVersionError(TrademasterError):
    entity_id: str
    expected: int
    actual: int
class StaleTradeRevisionError(TrademasterError):
    trade_id: str
    expected: int
    actual: int
class InvalidTradeStateError(TrademasterError):
    trade_id: str
    state: str
    action: str
class ItemBoundError(TrademasterError):
    instance_id: str
    policy: str
class ItemAlreadyLockedError(TrademasterError):
    instance_id: str
    lock_kind: Any
    lock_ref: str
class ItemNotLockedError(TrademasterError):
    instance_id: str
class LockOwnerMismatchError(TrademasterError):
    instance_id: str
    expected_ref: str
    actual_ref: str
class CapExceededError(TrademasterError):
    cap: str
    limit: int
    current: int
class CircuitBreakerActiveError(TrademasterError):
    scope: str
    reason: str
class AccountFrozenError(TrademasterError):
    account_id: str
    reason: str
class TemplateRetiredError(TrademasterError):
    template_id: str
class InsufficientQuantityError(TrademasterError):
    instance_id: str
    required: int
    available: int
class StackMergeMismatchError(TrademasterError):
    reason: str
class EconomyOverflowError(TrademasterError):
    context: str
class PreparedTokenExpiredError(TrademasterError):
    token_id: str
class InvalidAuctionStateError(TrademasterError):
    listing_id: str
    state: str
    action: str
class BidTooLowError(TrademasterError):
    listing_id: str
    min_required: int
    offered: int
class RollbackBlockedError(TrademasterError):
    tx_id: str
    reason: str
class AlreadyClawedBackError(TrademasterError):
    provider_tx_id: str
class InternalEconomyError(TrademasterError):
    message: str


class BusyError(TrademasterError):
    message: str


OverflowError = EconomyOverflowError


class ArgumentTypeError(InvalidInputError, TypeError): ...


class ArgumentValueError(InvalidInputError, ValueError): ...


PayoutHoldReason = Literal["listing_hold", "review_window", "order_book_skip"]


StrPath = Union[str, PathLike[str]]


class ReportedError(TypedDict, total=False):
    """An error carried inside a report. ``code`` is snake_case here (``"busy"``), unlike
    ``TrademasterError.code``; the other keys are that error's fields."""

    code: str
    message: str
    field: str
    reason: str


class SweepFailure(TypedDict):
    realm_id: str
    entity_id: str
    error: ReportedError
    attempts: int
    next_attempt_at: str


class SweepStepReport(TypedDict):
    completed: int
    failures: list[SweepFailure]
    error: Optional[ReportedError]


class MaintenanceStepError(TypedDict):
    step: str
    error: ReportedError


class MaintenanceReport(TypedDict):
    acquired_lock: bool
    partitions_created: int
    idempotency_keys_pruned: int
    rejected_attempts_pruned: int
    outbox_events_pruned: int
    escrow_accounts_pruned: int
    sweep_failures_pruned: int
    used_tokens_pruned: int
    erasures_completed: int
    step_errors: list[MaintenanceStepError]


class SweepSummary(TypedDict):
    ok: bool
    trades: SweepStepReport
    auctions: SweepStepReport
    payouts: SweepStepReport
    locks: SweepStepReport
    maintenance: MaintenanceReport
    maintenance_error: Optional[ReportedError]


class PartitionFailure(TypedDict):
    table_name: str
    step: str
    error: ReportedError


class PartitionDetachReport(TypedDict):
    detached: list[str]
    failures: list[PartitionFailure]


class ArchivedPartitionArtifact(TypedDict):
    schema: str
    table_name: str
    format: str
    file_path: str
    manifest_path: str
    row_count: int
    bytes_written: int
    sha256: str
    content_sha256: str
    exported_at: str
    dropped: bool


class PartitionArchiveReport(TypedDict):
    schema: str
    retention_days: int
    detached_now: list[str]
    archived: list[ArchivedPartitionArtifact]
    dropped: list[str]
    failures: list[PartitionFailure]


class LedgerRebaseAdjustment(TypedDict):
    account_key: str
    currency_id: str
    adjustment: int


class LedgerRebaseReport(TypedDict):
    realm_id: str
    executed: bool
    history_starts_at: Optional[str]
    accounts_adjusted: int
    adjustments: list[LedgerRebaseAdjustment]


class OutboxCursor(TypedDict):
    tx_xid: int
    outbox_id: str


class OutboxEvent(TypedDict):
    outbox_id: str
    schema_version: int
    occurred_at: str
    realm_id: str
    event_type: str
    aggregate_type: str
    aggregate_id: str
    payload: Any


class OutboxDelivery(TypedDict):
    event: OutboxEvent
    cursor: OutboxCursor


class AuctionSearchCursor(TypedDict):
    current_price: int
    expires_at: str
    listing_id: str


class PayoutScreening(TypedDict, total=False):
    enabled: bool
    min_cheaper_listings: int
    min_price_ratio_bps: int
    hold_secs: int


class PreparedTransferToken(TypedDict):
    token_id: str
    realm_id: str
    instance_id: str
    expected_version: int
    expected_from_account: str
    to_account: str
    to_character: Optional[str]
    to_container: str
    issued_at: str
    expires_at: str
    signature: str


class PreparedCraftToken(TypedDict):
    token_id: str
    request: Any
    item_versions: Any
    issued_at: str
    expires_at: str
    signature: str


class PreparedTradeCommitToken(TypedDict):
    token_id: str
    realm_id: str
    trade_id: str
    expected_revision: int
    item_versions: Any
    issued_at: str
    expires_at: str
    signature: str


class PreparedAuctionBuyoutToken(TypedDict):
    token_id: str
    realm_id: str
    listing_id: str
    expected_listing_version: int
    expected_item_version: int
    expected_buyout_price: int
    buyer_account_id: str
    buyer_character_id: Optional[str]
    receive_container: str
    issued_at: str
    expires_at: str
    signature: str


class AuctionSettlementResult(TypedDict):
    listing: Any
    delivered_item: Any
    seller_net_payout: int
    tax_burned: int
    deposit_refunded: int
    payout_held: bool
    payout_hold_reasons: list[PayoutHoldReason]


class CraftItemInput(TypedDict):
    template_id: str
    instance_ids: list[str]
    total_quantity: int


class CraftCatalyst(TypedDict):
    instance_id: str
    required_template_id: str


class CraftCurrencyFee(TypedDict):
    currency_id: str
    amount: int
    priority: SpendPriority


class CraftOutputSpec(TypedDict):
    template_id: str
    container_id: str
    quantity: int
    binding_policy: BindingPolicy
    metadata: dict[str, Any]


class CraftRequest(TypedDict, total=False):
    realm_id: str
    account_id: str
    character_id: Optional[str]
    recipe_id: str
    inputs: list[CraftItemInput]
    catalysts: list[CraftCatalyst]
    currency_fees: list[CraftCurrencyFee]
    outputs: list[CraftOutputSpec]
    rng_seed: Optional[str]


class PostAuctionRequest(TypedDict, total=False):
    realm_id: str
    seller_account_id: str
    seller_character_id: Optional[str]
    instance_id: str
    valuation_bucket: Optional[str]
    currency_id: str
    starting_bid: int
    min_increment: int
    buyout_price: Optional[int]
    listing_deposit: int
    deposit_spend_priority: SpendPriority
    tax_bps: int
    extend_on_late_bid_secs: int
    expires_at: str


class _AuctionSearchRealm(TypedDict):
    realm_id: str


class AuctionSearchFilter(_AuctionSearchRealm, total=False):
    template_id: Optional[str]
    valuation_bucket: Optional[str]
    currency_id: Optional[str]
    max_buyout_price: Optional[int]
    metadata_contains: Optional[dict[str, Any]]
    limit: Optional[int]
    after: Optional[AuctionSearchCursor]


class PlayerView:
    def spendable_balance(
        self,
        realm_id: str,
        account_id: str,
        currency_id: str,
        character_id: Optional[str] = None,
    ) -> int: ...
    def get_item(self, realm_id: str, instance_id: str) -> Optional[dict[str, Any]]: ...
    def get_auction(self, realm_id: str, listing_id: str) -> Optional[dict[str, Any]]: ...
    def transfer_currency(
        self,
        realm_id: str,
        from_account: str,
        to_account: str,
        currency_id: str,
        amount: int,
        idempotency_key: str,
        priority: SpendPriority = "soonest_expiring_first",
        from_character: Optional[str] = None,
        to_character: Optional[str] = None,
    ) -> dict[str, Any]: ...
    def transfer_item(
        self,
        realm_id: str,
        actor_account: str,
        instance_id: str,
        to_account: str,
        to_container: str,
        idempotency_key: str,
        to_character: Optional[str] = None,
        expected_version: Optional[int] = None,
    ) -> dict[str, Any]: ...
    def prepare_transfer_item(
        self,
        realm_id: str,
        actor_account: str,
        instance_id: str,
        to_account: str,
        to_container: str,
        to_character: Optional[str] = None,
    ) -> PreparedTransferToken: ...
    def commit_prepared_transfer(
        self, token: Mapping[str, Any], idempotency_key: str
    ) -> dict[str, Any]: ...
    def split_item(
        self,
        realm_id: str,
        actor_account: str,
        instance_id: str,
        split_qty: int,
        idempotency_key: str,
    ) -> dict[str, Any]: ...
    def merge_items(
        self,
        realm_id: str,
        actor_account: str,
        source_id: str,
        target_id: str,
        idempotency_key: str,
    ) -> dict[str, Any]: ...
    def update_metadata(
        self,
        realm_id: str,
        actor_account: str,
        instance_id: str,
        expected_version: int,
        patch_value: Any,
        idempotency_key: str,
        mode: MetadataPatchMode = "merge_patch",
        affect_quantity: Optional[int] = None,
    ) -> dict[str, Any]: ...
    def lock_item(
        self,
        realm_id: str,
        actor_account: str,
        instance_id: str,
        lock_kind: str,
        lock_ref: str,
        idempotency_key: str,
        expires_at: Optional[str] = None,
    ) -> dict[str, Any]: ...
    def unlock_item(
        self,
        realm_id: str,
        actor_account: str,
        instance_id: str,
        lock_ref: str,
        idempotency_key: str,
    ) -> dict[str, Any]: ...
    def open_trade(
        self,
        realm_id: str,
        initiator_account: str,
        counterparty_account: str,
        ttl_secs: int,
        idempotency_key: str,
        initiator_character: Optional[str] = None,
        counterparty_character: Optional[str] = None,
        initiator_receive_container: Optional[str] = None,
        counterparty_receive_container: Optional[str] = None,
    ) -> dict[str, Any]: ...
    def add_trade_item(
        self,
        realm_id: str,
        actor_account: str,
        trade_id: str,
        instance_id: str,
        idempotency_key: str,
    ) -> dict[str, Any]: ...
    def remove_trade_item(
        self,
        realm_id: str,
        actor_account: str,
        trade_id: str,
        instance_id: str,
        idempotency_key: str,
    ) -> dict[str, Any]: ...
    def set_trade_currency(
        self,
        realm_id: str,
        actor_account: str,
        trade_id: str,
        currency_id: str,
        amount: int,
        idempotency_key: str,
        priority: SpendPriority = "soonest_expiring_first",
    ) -> dict[str, Any]: ...
    def confirm_trade(
        self,
        realm_id: str,
        actor_account: str,
        trade_id: str,
        expected_revision: int,
        idempotency_key: str,
    ) -> dict[str, Any]: ...
    def commit_trade(
        self,
        realm_id: str,
        actor_account: str,
        trade_id: str,
        expected_revision: int,
        idempotency_key: str,
    ) -> dict[str, Any]: ...
    def prepare_trade_commit(
        self, realm_id: str, trade_id: str, expected_revision: int
    ) -> PreparedTradeCommitToken: ...
    def commit_prepared_trade(
        self, actor_account: str, token: Mapping[str, Any], idempotency_key: str
    ) -> dict[str, Any]: ...
    def cancel_trade(
        self, realm_id: str, actor_account: str, trade_id: str, idempotency_key: str
    ) -> dict[str, Any]: ...
    def craft(self, request: CraftRequest, idempotency_key: str) -> dict[str, Any]: ...
    def prepare_craft(self, request: CraftRequest) -> PreparedCraftToken: ...
    def commit_prepared_craft(
        self, token: Mapping[str, Any], idempotency_key: str
    ) -> dict[str, Any]: ...
    def create_auction(
        self, request: PostAuctionRequest, idempotency_key: str
    ) -> dict[str, Any]: ...
    def place_bid(
        self,
        realm_id: str,
        listing_id: str,
        bidder_account: str,
        receive_container: str,
        bid_amount: int,
        idempotency_key: str,
        priority: SpendPriority = "soonest_expiring_first",
        bidder_character: Optional[str] = None,
    ) -> dict[str, Any]: ...
    def buyout_auction(
        self,
        realm_id: str,
        listing_id: str,
        buyer_account: str,
        receive_container: str,
        idempotency_key: str,
        priority: SpendPriority = "soonest_expiring_first",
        buyer_character: Optional[str] = None,
    ) -> AuctionSettlementResult: ...
    def prepare_auction_buyout(
        self,
        realm_id: str,
        listing_id: str,
        buyer_account: str,
        receive_container: str,
        buyer_character: Optional[str] = None,
    ) -> PreparedAuctionBuyoutToken: ...
    def commit_prepared_auction_buyout(
        self,
        token: Mapping[str, Any],
        idempotency_key: str,
        priority: SpendPriority = "soonest_expiring_first",
    ) -> AuctionSettlementResult: ...
    def cancel_auction(
        self, realm_id: str, listing_id: str, seller_account: str, idempotency_key: str
    ) -> dict[str, Any]: ...
    def search_auctions(self, filter: AuctionSearchFilter) -> list[dict[str, Any]]: ...
    def bind_item(
        self,
        realm_id: str,
        actor_account: str,
        instance_id: str,
        character_id: str,
        idempotency_key: str,
    ) -> dict[str, Any]: ...


class AdminView:
    def verify_invariants(self) -> dict[str, Any]: ...
    def grant_currency(
        self,
        operator_id: str,
        reason: str,
        realm_id: str,
        account_id: str,
        currency_id: str,
        amount: int,
        idempotency_key: str,
        bucket: CurrencyBucket = "free",
        character_id: Optional[str] = None,
        expires_at: Optional[str] = None,
    ) -> dict[str, Any]: ...
    def grant_currency_with_provider(
        self,
        operator_id: str,
        reason: str,
        realm_id: str,
        provider_tx_id: str,
        account_id: str,
        currency_id: str,
        amount: int,
        idempotency_key: str,
        bucket: CurrencyBucket = "paid",
        character_id: Optional[str] = None,
        expires_at: Optional[str] = None,
    ) -> dict[str, Any]: ...
    def mint_item(
        self,
        operator_id: str,
        reason: str,
        realm_id: str,
        template_id: str,
        account_id: str,
        container_id: str,
        quantity: int,
        idempotency_key: str,
        binding_policy: BindingPolicy = "unbound",
        metadata: Optional[dict[str, Any]] = None,
        character_id: Optional[str] = None,
    ) -> dict[str, Any]: ...
    def burn_item(
        self,
        operator_id: str,
        reason: str,
        realm_id: str,
        instance_id: str,
        quantity: int,
        idempotency_key: str,
    ) -> Optional[dict[str, Any]]: ...
    def force_unlock_item(
        self, operator_id: str, reason: str, realm_id: str, instance_id: str
    ) -> dict[str, Any]: ...
    def set_template_rule(
        self,
        operator_id: str,
        reason: str,
        realm_id: str,
        template_id: str,
        max_stack_size: int,
        binding_policy: BindingPolicy,
        retired: bool,
        frozen: bool,
    ) -> None: ...
    def patch_template_rule(
        self,
        operator_id: str,
        reason: str,
        realm_id: str,
        template_id: str,
        *,
        max_stack_size: Optional[int] = None,
        binding_policy: Optional[BindingPolicy] = None,
        retired: Optional[bool] = None,
        frozen: Optional[bool] = None,
    ) -> dict[str, Any]: ...
    def set_trading_paused(
        self, operator_id: str, reason: str, realm_id: str, paused: bool
    ) -> None: ...
    def set_auctions_paused(
        self, operator_id: str, reason: str, realm_id: str, paused: bool
    ) -> None: ...
    def set_account_quarantine(
        self, operator_id: str, reason: str, realm_id: str, account_id: str, quarantined: bool
    ) -> None: ...
    def set_auction_payout_hold(
        self, operator_id: str, reason: str, realm_id: str, listing_id: str, hold_until: str
    ) -> dict[str, Any]: ...
    def anonymize_subject(
        self, operator_id: str, reason: str, realm_id: str, account_id: str
    ) -> dict[str, Any]: ...
    def rollback_tx(
        self,
        operator_id: str,
        reason: str,
        realm_id: str,
        target_tx_id: str,
        mode: RollbackMode,
        idempotency_key: str,
    ) -> dict[str, Any]: ...
    def execute_chargeback_clawback(
        self,
        operator_id: str,
        reason: str,
        realm_id: str,
        provider_tx_id: str,
        idempotency_key: str,
        auto_quarantine: bool = False,
    ) -> dict[str, Any]: ...
    def extend_auction_payout_hold(
        self,
        operator_id: str,
        reason: str,
        realm_id: str,
        listing_id: str,
        hold_until: str,
    ) -> dict[str, Any]: ...


class PgAdminView(AdminView):
    def write_balance_checkpoints(self) -> list[dict[str, Any]]: ...
    def reset_market_baseline(
        self,
        operator_id: str,
        reason: str,
        realm_id: str,
        template_ids: Sequence[str],
        discovery_hours: int = 24,
    ) -> int: ...
    def rebase_ledger_totals(
        self,
        operator_id: str,
        reason: str,
        realm_id: str,
        execute: bool = False,
    ) -> LedgerRebaseReport: ...


class SweeperView:
    def sweep_expired_trades(self, batch_size: int = 100) -> int: ...
    def sweep_expired_locks(self) -> int: ...
    def sweep_expired_auctions(self, batch_size: int = 100) -> int: ...
    def sweep_due_auction_payouts(self, batch_size: int = 100) -> int: ...


class MemorySweeperView(SweeperView):
    def prune_idempotency_keys(self) -> int: ...


class PgSweeperView(SweeperView):
    def sweep_expired_locks(self, batch_size: int = 100) -> int: ...
    def maintain_singleton(self) -> dict[str, Any]: ...
    def detach_expired_partitions(self, retention_days: int = 90) -> list[str]: ...
    def sweep_all(
        self,
        batch_size: int = 100,
    ) -> SweepSummary: ...
    def detach_partitions(
        self,
        retention_days: int = 90,
    ) -> PartitionDetachReport: ...
    def list_detached_partitions(self) -> list[str]: ...
    def export_detached_partition(
        self,
        table_name: str,
        output_dir: StrPath,
        compress_gzip: bool = True,
    ) -> ArchivedPartitionArtifact: ...
    def drop_detached_partition(self, table_name: str) -> bool: ...
    def archive_expired_partitions(
        self,
        retention_days: int,
        output_dir: StrPath,
        compress_gzip: bool = True,
        drop_after_export: bool = False,
        include_already_detached: bool = True,
    ) -> PartitionArchiveReport: ...


class DebugView:
    def debug_trade(
        self, realm_id: str, trade_id: str, cursor: Optional[str] = None, limit: int = 100
    ) -> dict[str, Any]: ...
    def debug_listing(
        self, realm_id: str, listing_id: str, cursor: Optional[str] = None, limit: int = 100
    ) -> dict[str, Any]: ...
    def trace_item(
        self, realm_id: str, instance_id: str, cursor: Optional[str] = None, limit: int = 100
    ) -> dict[str, Any]: ...
    def debug_player(
        self,
        realm_id: str,
        account_id: str,
        from_ts: Optional[str] = None,
        to_ts: Optional[str] = None,
        cursor: Optional[str] = None,
        limit: int = 100,
    ) -> dict[str, Any]: ...


class MemoryEngine:
    def __init__(
        self,
        start_time: Optional[str] = None,
        max_open_trades_per_account: int = 1,
        max_active_listings_per_account: int = 20,
        prepared_token_ttl_secs: int = 30,
        *,
        idempotency_ttl_secs: Optional[int] = None,
        default_trade_receive_container: Optional[str] = None,
        max_trade_ttl_secs: Optional[int] = None,
        max_auction_duration_secs: Optional[int] = None,
        auction_payout_review_window_secs: Optional[int] = None,
        payout_screening: Optional[PayoutScreening] = None,
        deterministic_ids: Optional[bool] = None,
    ) -> None: ...
    def player(self) -> PlayerView: ...
    def admin(self) -> AdminView: ...
    def sweeper(self) -> MemorySweeperView: ...
    def debug(self) -> DebugView: ...
    def advance_time_secs(self, seconds: int) -> str: ...
    def now_iso(self) -> str: ...
    def state_fingerprint(self) -> str: ...
    def verify_invariants(self) -> dict[str, Any]: ...
    def spendable_balance(
        self,
        realm_id: str,
        account_id: str,
        currency_id: str,
        character_id: Optional[str] = None,
    ) -> int: ...
    def get_item(self, realm_id: str, instance_id: str) -> Optional[dict[str, Any]]: ...
    def get_auction(self, realm_id: str, listing_id: str) -> Optional[dict[str, Any]]: ...
    def grant_currency(
        self,
        operator_id: str,
        reason: str,
        realm_id: str,
        account_id: str,
        currency_id: str,
        amount: int,
        idempotency_key: str,
        bucket: CurrencyBucket = "free",
        character_id: Optional[str] = None,
        expires_at: Optional[str] = None,
    ) -> dict[str, Any]: ...
    def grant_currency_with_provider(
        self,
        operator_id: str,
        reason: str,
        realm_id: str,
        provider_tx_id: str,
        account_id: str,
        currency_id: str,
        amount: int,
        idempotency_key: str,
        bucket: CurrencyBucket = "paid",
        character_id: Optional[str] = None,
        expires_at: Optional[str] = None,
    ) -> dict[str, Any]: ...
    def transfer_currency(
        self,
        realm_id: str,
        from_account: str,
        to_account: str,
        currency_id: str,
        amount: int,
        idempotency_key: str,
        priority: SpendPriority = "soonest_expiring_first",
        from_character: Optional[str] = None,
        to_character: Optional[str] = None,
    ) -> dict[str, Any]: ...
    def mint_item(
        self,
        operator_id: str,
        reason: str,
        realm_id: str,
        template_id: str,
        account_id: str,
        container_id: str,
        quantity: int,
        idempotency_key: str,
        binding_policy: BindingPolicy = "unbound",
        metadata: Optional[dict[str, Any]] = None,
        character_id: Optional[str] = None,
    ) -> dict[str, Any]: ...
    def burn_item(
        self,
        operator_id: str,
        reason: str,
        realm_id: str,
        instance_id: str,
        quantity: int,
        idempotency_key: str,
    ) -> Optional[dict[str, Any]]: ...
    def transfer_item(
        self,
        realm_id: str,
        actor_account: str,
        instance_id: str,
        to_account: str,
        to_container: str,
        idempotency_key: str,
        to_character: Optional[str] = None,
        expected_version: Optional[int] = None,
    ) -> dict[str, Any]: ...
    def prepare_transfer_item(
        self,
        realm_id: str,
        actor_account: str,
        instance_id: str,
        to_account: str,
        to_container: str,
        to_character: Optional[str] = None,
    ) -> PreparedTransferToken: ...
    def commit_prepared_transfer(
        self, token: Mapping[str, Any], idempotency_key: str
    ) -> dict[str, Any]: ...
    def split_item(
        self,
        realm_id: str,
        actor_account: str,
        instance_id: str,
        split_qty: int,
        idempotency_key: str,
    ) -> dict[str, Any]: ...
    def merge_items(
        self,
        realm_id: str,
        actor_account: str,
        source_id: str,
        target_id: str,
        idempotency_key: str,
    ) -> dict[str, Any]: ...
    def update_metadata(
        self,
        realm_id: str,
        actor_account: str,
        instance_id: str,
        expected_version: int,
        patch_value: Any,
        idempotency_key: str,
        mode: MetadataPatchMode = "merge_patch",
        affect_quantity: Optional[int] = None,
    ) -> dict[str, Any]: ...
    def lock_item(
        self,
        realm_id: str,
        actor_account: str,
        instance_id: str,
        lock_kind: str,
        lock_ref: str,
        idempotency_key: str,
        expires_at: Optional[str] = None,
    ) -> dict[str, Any]: ...
    def unlock_item(
        self,
        realm_id: str,
        actor_account: str,
        instance_id: str,
        lock_ref: str,
        idempotency_key: str,
    ) -> dict[str, Any]: ...
    def force_unlock_item(
        self, operator_id: str, reason: str, realm_id: str, instance_id: str
    ) -> dict[str, Any]: ...
    def open_trade(
        self,
        realm_id: str,
        initiator_account: str,
        counterparty_account: str,
        ttl_secs: int,
        idempotency_key: str,
        initiator_character: Optional[str] = None,
        counterparty_character: Optional[str] = None,
        initiator_receive_container: Optional[str] = None,
        counterparty_receive_container: Optional[str] = None,
    ) -> dict[str, Any]: ...
    def add_trade_item(
        self,
        realm_id: str,
        actor_account: str,
        trade_id: str,
        instance_id: str,
        idempotency_key: str,
    ) -> dict[str, Any]: ...
    def remove_trade_item(
        self,
        realm_id: str,
        actor_account: str,
        trade_id: str,
        instance_id: str,
        idempotency_key: str,
    ) -> dict[str, Any]: ...
    def set_trade_currency(
        self,
        realm_id: str,
        actor_account: str,
        trade_id: str,
        currency_id: str,
        amount: int,
        idempotency_key: str,
        priority: SpendPriority = "soonest_expiring_first",
    ) -> dict[str, Any]: ...
    def confirm_trade(
        self,
        realm_id: str,
        actor_account: str,
        trade_id: str,
        expected_revision: int,
        idempotency_key: str,
    ) -> dict[str, Any]: ...
    def commit_trade(
        self,
        realm_id: str,
        actor_account: str,
        trade_id: str,
        expected_revision: int,
        idempotency_key: str,
    ) -> dict[str, Any]: ...
    def prepare_trade_commit(
        self, realm_id: str, trade_id: str, expected_revision: int
    ) -> PreparedTradeCommitToken: ...
    def commit_prepared_trade(
        self, actor_account: str, token: Mapping[str, Any], idempotency_key: str
    ) -> dict[str, Any]: ...
    def cancel_trade(
        self, realm_id: str, actor_account: str, trade_id: str, idempotency_key: str
    ) -> dict[str, Any]: ...
    def craft(self, request: CraftRequest, idempotency_key: str) -> dict[str, Any]: ...
    def prepare_craft(self, request: CraftRequest) -> PreparedCraftToken: ...
    def commit_prepared_craft(
        self, token: Mapping[str, Any], idempotency_key: str
    ) -> dict[str, Any]: ...
    def create_auction(
        self, request: PostAuctionRequest, idempotency_key: str
    ) -> dict[str, Any]: ...
    def place_bid(
        self,
        realm_id: str,
        listing_id: str,
        bidder_account: str,
        receive_container: str,
        bid_amount: int,
        idempotency_key: str,
        priority: SpendPriority = "soonest_expiring_first",
        bidder_character: Optional[str] = None,
    ) -> dict[str, Any]: ...
    def buyout_auction(
        self,
        realm_id: str,
        listing_id: str,
        buyer_account: str,
        receive_container: str,
        idempotency_key: str,
        priority: SpendPriority = "soonest_expiring_first",
        buyer_character: Optional[str] = None,
    ) -> AuctionSettlementResult: ...
    def prepare_auction_buyout(
        self,
        realm_id: str,
        listing_id: str,
        buyer_account: str,
        receive_container: str,
        buyer_character: Optional[str] = None,
    ) -> PreparedAuctionBuyoutToken: ...
    def commit_prepared_auction_buyout(
        self,
        token: Mapping[str, Any],
        idempotency_key: str,
        priority: SpendPriority = "soonest_expiring_first",
    ) -> AuctionSettlementResult: ...
    def cancel_auction(
        self, realm_id: str, listing_id: str, seller_account: str, idempotency_key: str
    ) -> dict[str, Any]: ...
    def search_auctions(self, filter: AuctionSearchFilter) -> list[dict[str, Any]]: ...
    def set_template_rule(
        self,
        operator_id: str,
        reason: str,
        realm_id: str,
        template_id: str,
        max_stack_size: int,
        binding_policy: BindingPolicy,
        retired: bool,
        frozen: bool,
    ) -> None: ...
    def patch_template_rule(
        self,
        operator_id: str,
        reason: str,
        realm_id: str,
        template_id: str,
        *,
        max_stack_size: Optional[int] = None,
        binding_policy: Optional[BindingPolicy] = None,
        retired: Optional[bool] = None,
        frozen: Optional[bool] = None,
    ) -> dict[str, Any]: ...
    def set_trading_paused(
        self, operator_id: str, reason: str, realm_id: str, paused: bool
    ) -> None: ...
    def set_auctions_paused(
        self, operator_id: str, reason: str, realm_id: str, paused: bool
    ) -> None: ...
    def set_account_quarantine(
        self, operator_id: str, reason: str, realm_id: str, account_id: str, quarantined: bool
    ) -> None: ...
    def set_auction_payout_hold(
        self, operator_id: str, reason: str, realm_id: str, listing_id: str, hold_until: str
    ) -> dict[str, Any]: ...
    def anonymize_subject(
        self, operator_id: str, reason: str, realm_id: str, account_id: str
    ) -> dict[str, Any]: ...
    def rollback_tx(
        self,
        operator_id: str,
        reason: str,
        realm_id: str,
        target_tx_id: str,
        mode: RollbackMode,
        idempotency_key: str,
    ) -> dict[str, Any]: ...
    def execute_chargeback_clawback(
        self,
        operator_id: str,
        reason: str,
        realm_id: str,
        provider_tx_id: str,
        idempotency_key: str,
        auto_quarantine: bool = False,
    ) -> dict[str, Any]: ...
    def sweep_expired_trades(self, batch_size: int = 100) -> int: ...
    def sweep_expired_locks(self) -> int: ...
    def sweep_expired_auctions(self, batch_size: int = 100) -> int: ...
    def sweep_due_auction_payouts(self, batch_size: int = 100) -> int: ...
    def debug_trade(
        self, realm_id: str, trade_id: str, cursor: Optional[str] = None, limit: int = 100
    ) -> dict[str, Any]: ...
    def debug_listing(
        self, realm_id: str, listing_id: str, cursor: Optional[str] = None, limit: int = 100
    ) -> dict[str, Any]: ...
    def trace_item(
        self, realm_id: str, instance_id: str, cursor: Optional[str] = None, limit: int = 100
    ) -> dict[str, Any]: ...
    def debug_player(
        self,
        realm_id: str,
        account_id: str,
        from_ts: Optional[str] = None,
        to_ts: Optional[str] = None,
        cursor: Optional[str] = None,
        limit: int = 100,
    ) -> dict[str, Any]: ...
    def bind_item(
        self,
        realm_id: str,
        actor_account: str,
        instance_id: str,
        character_id: str,
        idempotency_key: str,
    ) -> dict[str, Any]: ...
    def extend_auction_payout_hold(
        self,
        operator_id: str,
        reason: str,
        realm_id: str,
        listing_id: str,
        hold_until: str,
    ) -> dict[str, Any]: ...
    def prune_idempotency_keys(self) -> int: ...


class PgEconomy:
    @staticmethod
    def connect(
        database_url: str,
        schema: str = "ledger",
        max_connections: int = 16,
        pgbouncer_transaction_pooling: bool = True,
        *,
        lock_timeout_ms: Optional[int] = None,
        statement_timeout_ms: Optional[int] = None,
        max_transient_retries: Optional[int] = None,
        retry_base_backoff_ms: Optional[int] = None,
        max_open_trades_per_character: Optional[int] = None,
        max_active_listings_per_account: Optional[int] = None,
        idempotency_ttl_secs: Optional[int] = None,
        prepared_token_ttl_secs: Optional[int] = None,
        default_trade_receive_container: Optional[str] = None,
        server_node_id: Optional[str] = None,
        maintenance_statement_timeout_ms: Optional[int] = None,
        max_trade_ttl_secs: Optional[int] = None,
        max_auction_duration_secs: Optional[int] = None,
        auction_payout_review_window_secs: Optional[int] = None,
        payout_screening: Optional[PayoutScreening] = None,
        rejected_attempt_retention_secs: Optional[int] = None,
        outbox_retention_secs: Optional[int] = None,
        closed_escrow_retention_secs: Optional[int] = None,
        min_connections: Optional[int] = None,
        acquire_timeout_ms: Optional[int] = None,
        idle_connection_timeout_ms: Optional[int] = None,
        max_connection_lifetime_ms: Optional[int] = None,
        idle_in_transaction_timeout_ms: Optional[int] = None,
        player_operation_timeout_ms: Optional[int] = None,
    ) -> "PgEconomy": ...
    def player(self) -> PlayerView: ...
    def admin(self) -> PgAdminView: ...
    def sweeper(self) -> PgSweeperView: ...
    def debug(self) -> DebugView: ...
    def schema(self) -> str: ...
    def migrate(self) -> None: ...
    def verify_invariants(self) -> dict[str, Any]: ...
    def write_balance_checkpoints(self) -> list[dict[str, Any]]: ...
    def spendable_balance(
        self,
        realm_id: str,
        account_id: str,
        currency_id: str,
        character_id: Optional[str] = None,
    ) -> int: ...
    def get_item(self, realm_id: str, instance_id: str) -> Optional[dict[str, Any]]: ...
    def get_auction(self, realm_id: str, listing_id: str) -> Optional[dict[str, Any]]: ...
    def grant_currency(
        self,
        operator_id: str,
        reason: str,
        realm_id: str,
        account_id: str,
        currency_id: str,
        amount: int,
        idempotency_key: str,
        bucket: CurrencyBucket = "free",
        character_id: Optional[str] = None,
        expires_at: Optional[str] = None,
    ) -> dict[str, Any]: ...
    def grant_currency_with_provider(
        self,
        operator_id: str,
        reason: str,
        realm_id: str,
        provider_tx_id: str,
        account_id: str,
        currency_id: str,
        amount: int,
        idempotency_key: str,
        bucket: CurrencyBucket = "paid",
        character_id: Optional[str] = None,
        expires_at: Optional[str] = None,
    ) -> dict[str, Any]: ...
    def transfer_currency(
        self,
        realm_id: str,
        from_account: str,
        to_account: str,
        currency_id: str,
        amount: int,
        idempotency_key: str,
        priority: SpendPriority = "soonest_expiring_first",
        from_character: Optional[str] = None,
        to_character: Optional[str] = None,
    ) -> dict[str, Any]: ...
    def mint_item(
        self,
        operator_id: str,
        reason: str,
        realm_id: str,
        template_id: str,
        account_id: str,
        container_id: str,
        quantity: int,
        idempotency_key: str,
        binding_policy: BindingPolicy = "unbound",
        metadata: Optional[dict[str, Any]] = None,
        character_id: Optional[str] = None,
    ) -> dict[str, Any]: ...
    def burn_item(
        self,
        operator_id: str,
        reason: str,
        realm_id: str,
        instance_id: str,
        quantity: int,
        idempotency_key: str,
    ) -> Optional[dict[str, Any]]: ...
    def transfer_item(
        self,
        realm_id: str,
        actor_account: str,
        instance_id: str,
        to_account: str,
        to_container: str,
        idempotency_key: str,
        to_character: Optional[str] = None,
        expected_version: Optional[int] = None,
    ) -> dict[str, Any]: ...
    def prepare_transfer_item(
        self,
        realm_id: str,
        actor_account: str,
        instance_id: str,
        to_account: str,
        to_container: str,
        to_character: Optional[str] = None,
    ) -> PreparedTransferToken: ...
    def commit_prepared_transfer(
        self, token: Mapping[str, Any], idempotency_key: str
    ) -> dict[str, Any]: ...
    def split_item(
        self,
        realm_id: str,
        actor_account: str,
        instance_id: str,
        split_qty: int,
        idempotency_key: str,
    ) -> dict[str, Any]: ...
    def merge_items(
        self,
        realm_id: str,
        actor_account: str,
        source_id: str,
        target_id: str,
        idempotency_key: str,
    ) -> dict[str, Any]: ...
    def update_metadata(
        self,
        realm_id: str,
        actor_account: str,
        instance_id: str,
        expected_version: int,
        patch_value: Any,
        idempotency_key: str,
        mode: MetadataPatchMode = "merge_patch",
        affect_quantity: Optional[int] = None,
    ) -> dict[str, Any]: ...
    def lock_item(
        self,
        realm_id: str,
        actor_account: str,
        instance_id: str,
        lock_kind: str,
        lock_ref: str,
        idempotency_key: str,
        expires_at: Optional[str] = None,
    ) -> dict[str, Any]: ...
    def unlock_item(
        self,
        realm_id: str,
        actor_account: str,
        instance_id: str,
        lock_ref: str,
        idempotency_key: str,
    ) -> dict[str, Any]: ...
    def force_unlock_item(
        self, operator_id: str, reason: str, realm_id: str, instance_id: str
    ) -> dict[str, Any]: ...
    def open_trade(
        self,
        realm_id: str,
        initiator_account: str,
        counterparty_account: str,
        ttl_secs: int,
        idempotency_key: str,
        initiator_character: Optional[str] = None,
        counterparty_character: Optional[str] = None,
        initiator_receive_container: Optional[str] = None,
        counterparty_receive_container: Optional[str] = None,
    ) -> dict[str, Any]: ...
    def add_trade_item(
        self,
        realm_id: str,
        actor_account: str,
        trade_id: str,
        instance_id: str,
        idempotency_key: str,
    ) -> dict[str, Any]: ...
    def remove_trade_item(
        self,
        realm_id: str,
        actor_account: str,
        trade_id: str,
        instance_id: str,
        idempotency_key: str,
    ) -> dict[str, Any]: ...
    def set_trade_currency(
        self,
        realm_id: str,
        actor_account: str,
        trade_id: str,
        currency_id: str,
        amount: int,
        idempotency_key: str,
        priority: SpendPriority = "soonest_expiring_first",
    ) -> dict[str, Any]: ...
    def confirm_trade(
        self,
        realm_id: str,
        actor_account: str,
        trade_id: str,
        expected_revision: int,
        idempotency_key: str,
    ) -> dict[str, Any]: ...
    def commit_trade(
        self,
        realm_id: str,
        actor_account: str,
        trade_id: str,
        expected_revision: int,
        idempotency_key: str,
    ) -> dict[str, Any]: ...
    def prepare_trade_commit(
        self, realm_id: str, trade_id: str, expected_revision: int
    ) -> PreparedTradeCommitToken: ...
    def commit_prepared_trade(
        self, actor_account: str, token: Mapping[str, Any], idempotency_key: str
    ) -> dict[str, Any]: ...
    def cancel_trade(
        self, realm_id: str, actor_account: str, trade_id: str, idempotency_key: str
    ) -> dict[str, Any]: ...
    def craft(self, request: CraftRequest, idempotency_key: str) -> dict[str, Any]: ...
    def prepare_craft(self, request: CraftRequest) -> PreparedCraftToken: ...
    def commit_prepared_craft(
        self, token: Mapping[str, Any], idempotency_key: str
    ) -> dict[str, Any]: ...
    def create_auction(
        self, request: PostAuctionRequest, idempotency_key: str
    ) -> dict[str, Any]: ...
    def place_bid(
        self,
        realm_id: str,
        listing_id: str,
        bidder_account: str,
        receive_container: str,
        bid_amount: int,
        idempotency_key: str,
        priority: SpendPriority = "soonest_expiring_first",
        bidder_character: Optional[str] = None,
    ) -> dict[str, Any]: ...
    def buyout_auction(
        self,
        realm_id: str,
        listing_id: str,
        buyer_account: str,
        receive_container: str,
        idempotency_key: str,
        priority: SpendPriority = "soonest_expiring_first",
        buyer_character: Optional[str] = None,
    ) -> AuctionSettlementResult: ...
    def prepare_auction_buyout(
        self,
        realm_id: str,
        listing_id: str,
        buyer_account: str,
        receive_container: str,
        buyer_character: Optional[str] = None,
    ) -> PreparedAuctionBuyoutToken: ...
    def commit_prepared_auction_buyout(
        self,
        token: Mapping[str, Any],
        idempotency_key: str,
        priority: SpendPriority = "soonest_expiring_first",
    ) -> AuctionSettlementResult: ...
    def cancel_auction(
        self, realm_id: str, listing_id: str, seller_account: str, idempotency_key: str
    ) -> dict[str, Any]: ...
    def search_auctions(self, filter: AuctionSearchFilter) -> list[dict[str, Any]]: ...
    def set_template_rule(
        self,
        operator_id: str,
        reason: str,
        realm_id: str,
        template_id: str,
        max_stack_size: int,
        binding_policy: BindingPolicy,
        retired: bool,
        frozen: bool,
    ) -> None: ...
    def patch_template_rule(
        self,
        operator_id: str,
        reason: str,
        realm_id: str,
        template_id: str,
        *,
        max_stack_size: Optional[int] = None,
        binding_policy: Optional[BindingPolicy] = None,
        retired: Optional[bool] = None,
        frozen: Optional[bool] = None,
    ) -> dict[str, Any]: ...
    def set_trading_paused(
        self, operator_id: str, reason: str, realm_id: str, paused: bool
    ) -> None: ...
    def set_auctions_paused(
        self, operator_id: str, reason: str, realm_id: str, paused: bool
    ) -> None: ...
    def set_account_quarantine(
        self, operator_id: str, reason: str, realm_id: str, account_id: str, quarantined: bool
    ) -> None: ...
    def set_auction_payout_hold(
        self, operator_id: str, reason: str, realm_id: str, listing_id: str, hold_until: str
    ) -> dict[str, Any]: ...
    def anonymize_subject(
        self, operator_id: str, reason: str, realm_id: str, account_id: str
    ) -> dict[str, Any]: ...
    def rollback_tx(
        self,
        operator_id: str,
        reason: str,
        realm_id: str,
        target_tx_id: str,
        mode: RollbackMode,
        idempotency_key: str,
    ) -> dict[str, Any]: ...
    def execute_chargeback_clawback(
        self,
        operator_id: str,
        reason: str,
        realm_id: str,
        provider_tx_id: str,
        idempotency_key: str,
        auto_quarantine: bool = False,
    ) -> dict[str, Any]: ...
    def reset_market_baseline(
        self,
        operator_id: str,
        reason: str,
        realm_id: str,
        template_ids: Sequence[str],
        discovery_hours: int = 24,
    ) -> int: ...
    def sweep_expired_trades(self, batch_size: int = 100) -> int: ...
    def sweep_expired_locks(self, batch_size: int = 100) -> int: ...
    def sweep_expired_auctions(self, batch_size: int = 100) -> int: ...
    def sweep_due_auction_payouts(self, batch_size: int = 100) -> int: ...
    def maintain_singleton(self) -> dict[str, Any]: ...
    def detach_expired_partitions(self, retention_days: int = 90) -> list[str]: ...
    def debug_trade(
        self, realm_id: str, trade_id: str, cursor: Optional[str] = None, limit: int = 100
    ) -> dict[str, Any]: ...
    def debug_listing(
        self, realm_id: str, listing_id: str, cursor: Optional[str] = None, limit: int = 100
    ) -> dict[str, Any]: ...
    def trace_item(
        self, realm_id: str, instance_id: str, cursor: Optional[str] = None, limit: int = 100
    ) -> dict[str, Any]: ...
    def debug_player(
        self,
        realm_id: str,
        account_id: str,
        from_ts: Optional[str] = None,
        to_ts: Optional[str] = None,
        cursor: Optional[str] = None,
        limit: int = 100,
    ) -> dict[str, Any]: ...
    def bind_item(
        self,
        realm_id: str,
        actor_account: str,
        instance_id: str,
        character_id: str,
        idempotency_key: str,
    ) -> dict[str, Any]: ...
    def extend_auction_payout_hold(
        self,
        operator_id: str,
        reason: str,
        realm_id: str,
        listing_id: str,
        hold_until: str,
    ) -> dict[str, Any]: ...
    def rebase_ledger_totals(
        self,
        operator_id: str,
        reason: str,
        realm_id: str,
        execute: bool = False,
    ) -> LedgerRebaseReport: ...
    def sweep_all(
        self,
        batch_size: int = 100,
    ) -> SweepSummary: ...
    def detach_partitions(
        self,
        retention_days: int = 90,
    ) -> PartitionDetachReport: ...
    def list_detached_partitions(self) -> list[str]: ...
    def export_detached_partition(
        self,
        table_name: str,
        output_dir: StrPath,
        compress_gzip: bool = True,
    ) -> ArchivedPartitionArtifact: ...
    def drop_detached_partition(self, table_name: str) -> bool: ...
    def archive_expired_partitions(
        self,
        retention_days: int,
        output_dir: StrPath,
        compress_gzip: bool = True,
        drop_after_export: bool = False,
        include_already_detached: bool = True,
    ) -> PartitionArchiveReport: ...
    def outbox(self) -> OutboxView: ...


class ContextTags(TypedDict, total=False):
    same_guild: bool
    friend_days: Optional[int]
    min_account_age_days: Optional[int]


ContextTagsSource = (
    Callable[[str, list[str]], Optional[ContextTags]]
    | Mapping[tuple[str, str], ContextTags]
)


class OutboxView:
    def register(self, consumer_id: str) -> None: ...
    def unregister(self, consumer_id: str) -> bool: ...
    def poll(self, consumer_id: str, limit: int = 100) -> list[OutboxDelivery]: ...
    def ack(self, consumer_id: str, cursor: Mapping[str, Any]) -> bool: ...


class RiskEngine:
    def __init__(
        self, economy: PgEconomy, config: Optional[dict[str, Any]] = None
    ) -> None: ...
    def refresh_baselines(self) -> int: ...
    def get_baseline(
        self,
        realm_id: str,
        template_id: str,
        currency_id: str,
        valuation_bucket: str = "default",
    ) -> Optional[dict[str, Any]]: ...
    def poll_outbox(
        self,
        consumer_id: str = "default",
        batch_size: int = 200,
        context_tags: Optional[ContextTagsSource] = None,
    ) -> list[dict[str, Any]]: ...
    def list_dead_letters(
        self, include_resolved: bool = False, limit: int = 100
    ) -> list[dict[str, Any]]: ...
    def count_dead_letters(self, consumer_id: Optional[str] = None) -> int: ...
    def retry_dead_letter(
        self, dead_letter_id: str, context_tags: Optional[ContextTagsSource] = None
    ) -> list[dict[str, Any]]: ...
    def list_flags(
        self, realm_id: str, status: Optional[RiskFlagStatus] = None, limit: int = 100
    ) -> list[dict[str, Any]]: ...
    def resolve_flag(
        self,
        operator_id: str,
        reason: str,
        realm_id: str,
        flag_id: str,
        status: RiskFlagStatus,
    ) -> dict[str, Any]: ...
