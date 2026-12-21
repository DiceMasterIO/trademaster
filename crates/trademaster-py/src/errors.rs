//! Typed Python exception hierarchy mapped 1-to-1 from [`EconomyError`].

use pyo3::create_exception;
use pyo3::exceptions::PyException;
use pyo3::prelude::*;
use trademaster_domain::EconomyError;

create_exception!(
    trademaster._trademaster,
    TrademasterError,
    PyException,
    "Base exception for all Trademaster economy errors."
);
create_exception!(
    trademaster._trademaster,
    InvalidInputError,
    TrademasterError,
    "Caller supplied an invalid argument or violated a static precondition."
);
create_exception!(
    trademaster._trademaster,
    InsufficientFundsError,
    TrademasterError,
    "Currency account lacks sufficient non-expired spendable balance."
);
create_exception!(
    trademaster._trademaster,
    IdempotencyConflictError,
    TrademasterError,
    "Idempotency key was already committed with a different request payload."
);
create_exception!(
    trademaster._trademaster,
    NotFoundError,
    TrademasterError,
    "Target item, trade, listing, account, or subject was not found."
);
create_exception!(
    trademaster._trademaster,
    UnauthorizedOwnerError,
    TrademasterError,
    "Calling account does not own the targeted entity."
);
create_exception!(
    trademaster._trademaster,
    StaleVersionError,
    TrademasterError,
    "Optimistic concurrency version check failed."
);
create_exception!(
    trademaster._trademaster,
    StaleTradeRevisionError,
    TrademasterError,
    "Trade confirmation or commit targeted an outdated trade revision."
);
create_exception!(
    trademaster._trademaster,
    InvalidTradeStateError,
    TrademasterError,
    "Trade session is not in a valid state for the requested transition."
);
create_exception!(
    trademaster._trademaster,
    ItemBoundError,
    TrademasterError,
    "Item binding policy forbids crossing the requested ownership boundary."
);
create_exception!(
    trademaster._trademaster,
    ItemAlreadyLockedError,
    TrademasterError,
    "Item currently holds an active lock and cannot be mutated or re-locked."
);
create_exception!(
    trademaster._trademaster,
    ItemNotLockedError,
    TrademasterError,
    "Unlock attempted on an item with no active lock."
);
create_exception!(
    trademaster._trademaster,
    LockOwnerMismatchError,
    TrademasterError,
    "Unlock attempted with a lock_ref that does not match the active lock."
);
create_exception!(
    trademaster._trademaster,
    CapExceededError,
    TrademasterError,
    "Per-player, stack, or system cap exceeded."
);
create_exception!(
    trademaster._trademaster,
    CircuitBreakerActiveError,
    TrademasterError,
    "Operation blocked by an active runtime circuit breaker or frozen template."
);
create_exception!(
    trademaster._trademaster,
    AccountFrozenError,
    TrademasterError,
    "Account is quarantined and blocked from outbound transfers and trades."
);
create_exception!(
    trademaster._trademaster,
    TemplateRetiredError,
    TrademasterError,
    "Template is retired and cannot create or grow stacks."
);
create_exception!(
    trademaster._trademaster,
    InsufficientQuantityError,
    TrademasterError,
    "Item stack lacks sufficient units for split, burn, or craft."
);
create_exception!(
    trademaster._trademaster,
    StackMergeMismatchError,
    TrademasterError,
    "Two stacks cannot be merged due to mismatched template, owner, binding, or metadata."
);
create_exception!(
    trademaster._trademaster,
    OverflowError,
    TrademasterError,
    "Checked 64-bit integer arithmetic overflowed."
);
create_exception!(
    trademaster._trademaster,
    PreparedTokenExpiredError,
    TrademasterError,
    "Optimistic Prepare/Commit token expired before commit."
);
create_exception!(
    trademaster._trademaster,
    InvalidAuctionStateError,
    TrademasterError,
    "Auction listing is not in a valid state for the requested transition."
);
create_exception!(
    trademaster._trademaster,
    BidTooLowError,
    TrademasterError,
    "Offered bid is below the required minimum bid or increment."
);
create_exception!(
    trademaster._trademaster,
    RollbackBlockedError,
    TrademasterError,
    "Strict rollback aborted due to downstream asset movement or negative balance risk."
);
create_exception!(
    trademaster._trademaster,
    AlreadyClawedBackError,
    TrademasterError,
    "External IAP provider transaction has already been clawed back."
);
create_exception!(
    trademaster._trademaster,
    InternalEconomyError,
    TrademasterError,
    "Storage or unexpected internal economy engine error."
);

/// Converts any [`EconomyError`] into the corresponding typed Python exception subclass.
pub fn map_err(err: EconomyError) -> PyErr {
    let msg = format!("[{}] {}", err.code(), err);
    match err {
        EconomyError::InvalidInput { .. } => InvalidInputError::new_err(msg),
        EconomyError::InsufficientFunds { .. } => InsufficientFundsError::new_err(msg),
        EconomyError::IdempotencyConflict { .. } => IdempotencyConflictError::new_err(msg),
        EconomyError::NotFound { .. } => NotFoundError::new_err(msg),
        EconomyError::UnauthorizedOwner { .. } => UnauthorizedOwnerError::new_err(msg),
        EconomyError::StaleVersion { .. } => StaleVersionError::new_err(msg),
        EconomyError::StaleTradeRevision { .. } => StaleTradeRevisionError::new_err(msg),
        EconomyError::InvalidTradeState { .. } => InvalidTradeStateError::new_err(msg),
        EconomyError::ItemBound { .. } => ItemBoundError::new_err(msg),
        EconomyError::ItemAlreadyLocked { .. } => ItemAlreadyLockedError::new_err(msg),
        EconomyError::ItemNotLocked { .. } => ItemNotLockedError::new_err(msg),
        EconomyError::LockOwnerMismatch { .. } => LockOwnerMismatchError::new_err(msg),
        EconomyError::CapExceeded { .. } => CapExceededError::new_err(msg),
        EconomyError::CircuitBreakerActive { .. } => CircuitBreakerActiveError::new_err(msg),
        EconomyError::AccountFrozen { .. } => AccountFrozenError::new_err(msg),
        EconomyError::TemplateRetired { .. } => TemplateRetiredError::new_err(msg),
        EconomyError::InsufficientQuantity { .. } => InsufficientQuantityError::new_err(msg),
        EconomyError::StackMergeMismatch { .. } => StackMergeMismatchError::new_err(msg),
        EconomyError::Overflow { .. } => OverflowError::new_err(msg),
        EconomyError::PreparedTokenExpired { .. } => PreparedTokenExpiredError::new_err(msg),
        EconomyError::InvalidAuctionState { .. } => InvalidAuctionStateError::new_err(msg),
        EconomyError::BidTooLow { .. } => BidTooLowError::new_err(msg),
        EconomyError::RollbackBlocked { .. } => RollbackBlockedError::new_err(msg),
        EconomyError::AlreadyClawedBack { .. } => AlreadyClawedBackError::new_err(msg),
        EconomyError::Internal { .. } => InternalEconomyError::new_err(msg),
    }
}

/// Registers the full exception hierarchy on the Python extension module.
pub fn register_exceptions(m: &Bound<'_, PyModule>) -> PyResult<()> {
    let py = m.py();
    m.add("TrademasterError", py.get_type::<TrademasterError>())?;
    m.add("InvalidInputError", py.get_type::<InvalidInputError>())?;
    m.add(
        "InsufficientFundsError",
        py.get_type::<InsufficientFundsError>(),
    )?;
    m.add(
        "IdempotencyConflictError",
        py.get_type::<IdempotencyConflictError>(),
    )?;
    m.add("NotFoundError", py.get_type::<NotFoundError>())?;
    m.add(
        "UnauthorizedOwnerError",
        py.get_type::<UnauthorizedOwnerError>(),
    )?;
    m.add("StaleVersionError", py.get_type::<StaleVersionError>())?;
    m.add(
        "StaleTradeRevisionError",
        py.get_type::<StaleTradeRevisionError>(),
    )?;
    m.add(
        "InvalidTradeStateError",
        py.get_type::<InvalidTradeStateError>(),
    )?;
    m.add("ItemBoundError", py.get_type::<ItemBoundError>())?;
    m.add(
        "ItemAlreadyLockedError",
        py.get_type::<ItemAlreadyLockedError>(),
    )?;
    m.add("ItemNotLockedError", py.get_type::<ItemNotLockedError>())?;
    m.add(
        "LockOwnerMismatchError",
        py.get_type::<LockOwnerMismatchError>(),
    )?;
    m.add("CapExceededError", py.get_type::<CapExceededError>())?;
    m.add(
        "CircuitBreakerActiveError",
        py.get_type::<CircuitBreakerActiveError>(),
    )?;
    m.add("AccountFrozenError", py.get_type::<AccountFrozenError>())?;
    m.add(
        "TemplateRetiredError",
        py.get_type::<TemplateRetiredError>(),
    )?;
    m.add(
        "InsufficientQuantityError",
        py.get_type::<InsufficientQuantityError>(),
    )?;
    m.add(
        "StackMergeMismatchError",
        py.get_type::<StackMergeMismatchError>(),
    )?;
    m.add("OverflowError", py.get_type::<OverflowError>())?;
    m.add(
        "PreparedTokenExpiredError",
        py.get_type::<PreparedTokenExpiredError>(),
    )?;
    m.add(
        "InvalidAuctionStateError",
        py.get_type::<InvalidAuctionStateError>(),
    )?;
    m.add("BidTooLowError", py.get_type::<BidTooLowError>())?;
    m.add(
        "RollbackBlockedError",
        py.get_type::<RollbackBlockedError>(),
    )?;
    m.add(
        "AlreadyClawedBackError",
        py.get_type::<AlreadyClawedBackError>(),
    )?;
    m.add(
        "InternalEconomyError",
        py.get_type::<InternalEconomyError>(),
    )?;
    Ok(())
}
