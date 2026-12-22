"""Trademaster: headless, server-authoritative game economy, inventory, and trading engine."""

from ._trademaster import (
    AccountFrozenError,
    AlreadyClawedBackError,
    BidTooLowError,
    CapExceededError,
    BusyError,
    CircuitBreakerActiveError,
    EconomyOverflowError,
    IdempotencyConflictError,
    InsufficientFundsError,
    InsufficientQuantityError,
    InternalEconomyError,
    InvalidAuctionStateError,
    InvalidInputError,
    InvalidTradeStateError,
    ItemAlreadyLockedError,
    ItemBoundError,
    ItemNotLockedError,
    LockOwnerMismatchError,
    MemoryEngine,
    NotFoundError,
    OutboxView,
    PgEconomy,
    PreparedTokenExpiredError,
    RiskEngine,
    RollbackBlockedError,
    StackMergeMismatchError,
    StaleTradeRevisionError,
    StaleVersionError,
    TemplateRetiredError,
    TrademasterError,
    UnauthorizedOwnerError,
    __version__,
)
from ._errors import ArgumentTypeError, ArgumentValueError, make_strict, strict_constructor
from ._views import (
    AdminView,
    DebugView,
    MemorySweeperView,
    PgAdminView,
    PgSweeperView,
    PlayerView,
    SweeperView,
)

for _cls in (MemoryEngine, PgEconomy, RiskEngine, OutboxView):
    make_strict(_cls)
del _cls
MemoryEngine = strict_constructor(MemoryEngine)
RiskEngine = strict_constructor(RiskEngine)

EconomyError = TrademasterError
# Kept for existing callers, but left out of ``__all__``: a star import must not
# replace the builtin of the same name.
OverflowError = EconomyOverflowError

__all__ = [
    "__version__",
    "MemoryEngine",
    "PgEconomy",
    "RiskEngine",
    "PlayerView",
    "AdminView",
    "PgAdminView",
    "SweeperView",
    "PgSweeperView",
    "MemorySweeperView",
    "OutboxView",
    "ArgumentTypeError",
    "ArgumentValueError",
    "DebugView",
    "TrademasterError",
    "EconomyError",
    "InvalidInputError",
    "InsufficientFundsError",
    "IdempotencyConflictError",
    "NotFoundError",
    "UnauthorizedOwnerError",
    "StaleVersionError",
    "StaleTradeRevisionError",
    "InvalidTradeStateError",
    "ItemBoundError",
    "ItemAlreadyLockedError",
    "ItemNotLockedError",
    "LockOwnerMismatchError",
    "CapExceededError",
    "CircuitBreakerActiveError",
    "AccountFrozenError",
    "TemplateRetiredError",
    "InsufficientQuantityError",
    "StackMergeMismatchError",
    "EconomyOverflowError",
    "PreparedTokenExpiredError",
    "InvalidAuctionStateError",
    "BidTooLowError",
    "BusyError",
    "RollbackBlockedError",
    "AlreadyClawedBackError",
    "InternalEconomyError",
]
