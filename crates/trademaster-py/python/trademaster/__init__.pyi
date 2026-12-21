"""PEP 484 type stubs for the native Trademaster Python bindings."""

from typing import Any, Literal, Optional, Sequence, TypedDict

__version__: str

CurrencyBucket = Literal["paid", "free", "promo_expiring"]
SpendPriority = Literal["soonest_expiring_first", "free_before_paid", "paid_before_free"]
BindingPolicy = Literal["unbound", "bind_on_equip", "account_bound", "character_bound"]
MetadataPatchMode = Literal["merge_patch", "replace"]
RollbackMode = Literal["dry_run", "strict", "compensating"]
RiskFlagStatus = Literal["open", "investigating", "dismissed", "confirmed"]


class TrademasterError(Exception): ...
class InvalidInputError(TrademasterError): ...
class InsufficientFundsError(TrademasterError): ...
class IdempotencyConflictError(TrademasterError): ...
class NotFoundError(TrademasterError): ...
class UnauthorizedOwnerError(TrademasterError): ...
class StaleVersionError(TrademasterError): ...
class StaleTradeRevisionError(TrademasterError): ...
class InvalidTradeStateError(TrademasterError): ...
class ItemBoundError(TrademasterError): ...
class ItemAlreadyLockedError(TrademasterError): ...
class ItemNotLockedError(TrademasterError): ...
class LockOwnerMismatchError(TrademasterError): ...
class CapExceededError(TrademasterError): ...
class CircuitBreakerActiveError(TrademasterError): ...
class AccountFrozenError(TrademasterError): ...
class TemplateRetiredError(TrademasterError): ...
class InsufficientQuantityError(TrademasterError): ...
class StackMergeMismatchError(TrademasterError): ...
class OverflowError(TrademasterError): ...
class PreparedTokenExpiredError(TrademasterError): ...
class InvalidAuctionStateError(TrademasterError): ...
class BidTooLowError(TrademasterError): ...
class RollbackBlockedError(TrademasterError): ...
class AlreadyClawedBackError(TrademasterError): ...
class InternalEconomyError(TrademasterError): ...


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


class AuctionSearchFilter(TypedDict, total=False):
    realm_id: str
    template_id: Optional[str]
    valuation_bucket: Optional[str]
    currency_id: Optional[str]
    max_buyout_price: Optional[int]
    metadata_contains: Optional[dict[str, Any]]
    limit: int


class MemoryEngine:
    def __init__(
        self,
        start_time: Optional[str] = None,
        max_open_trades_per_account: int = 10,
        max_active_listings_per_account: int = 20,
        prepared_token_ttl_secs: int = 30,
    ) -> None: ...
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
    ) -> dict[str, Any]: ...
    def commit_prepared_transfer(
        self, token: dict[str, Any], idempotency_key: str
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
    ) -> dict[str, Any]: ...
    def commit_prepared_trade(
        self, actor_account: str, token: dict[str, Any], idempotency_key: str
    ) -> dict[str, Any]: ...
    def cancel_trade(
        self, realm_id: str, actor_account: str, trade_id: str, idempotency_key: str
    ) -> dict[str, Any]: ...
    def craft(self, request: CraftRequest, idempotency_key: str) -> dict[str, Any]: ...
    def prepare_craft(self, request: CraftRequest) -> dict[str, Any]: ...
    def commit_prepared_craft(
        self, token: dict[str, Any], idempotency_key: str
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
    ) -> dict[str, Any]: ...
    def prepare_auction_buyout(
        self,
        realm_id: str,
        listing_id: str,
        buyer_account: str,
        receive_container: str,
        buyer_character: Optional[str] = None,
    ) -> dict[str, Any]: ...
    def commit_prepared_auction_buyout(
        self,
        token: dict[str, Any],
        idempotency_key: str,
        priority: SpendPriority = "soonest_expiring_first",
    ) -> dict[str, Any]: ...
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
        max_stack_size: int = 999,
        binding_policy: BindingPolicy = "unbound",
        retired: bool = False,
        frozen: bool = False,
    ) -> None: ...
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


class PgEconomy:
    @staticmethod
    def connect(
        database_url: str,
        schema: str = "ledger",
        max_connections: int = 16,
        pgbouncer_transaction_pooling: bool = True,
    ) -> "PgEconomy": ...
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
    ) -> dict[str, Any]: ...
    def commit_prepared_transfer(
        self, token: dict[str, Any], idempotency_key: str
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
    ) -> dict[str, Any]: ...
    def commit_prepared_trade(
        self, actor_account: str, token: dict[str, Any], idempotency_key: str
    ) -> dict[str, Any]: ...
    def cancel_trade(
        self, realm_id: str, actor_account: str, trade_id: str, idempotency_key: str
    ) -> dict[str, Any]: ...
    def craft(self, request: CraftRequest, idempotency_key: str) -> dict[str, Any]: ...
    def prepare_craft(self, request: CraftRequest) -> dict[str, Any]: ...
    def commit_prepared_craft(
        self, token: dict[str, Any], idempotency_key: str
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
    ) -> dict[str, Any]: ...
    def prepare_auction_buyout(
        self,
        realm_id: str,
        listing_id: str,
        buyer_account: str,
        receive_container: str,
        buyer_character: Optional[str] = None,
    ) -> dict[str, Any]: ...
    def commit_prepared_auction_buyout(
        self,
        token: dict[str, Any],
        idempotency_key: str,
        priority: SpendPriority = "soonest_expiring_first",
    ) -> dict[str, Any]: ...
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
        max_stack_size: int = 999,
        binding_policy: BindingPolicy = "unbound",
        retired: bool = False,
        frozen: bool = False,
    ) -> None: ...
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
        context_tags: Optional[dict[str, Any]] = None,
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
