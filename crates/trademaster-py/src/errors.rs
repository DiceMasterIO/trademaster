//! Typed Python exception hierarchy mapped 1-to-1 from [`EconomyError`].

use crate::convert::json_to_py;
use pyo3::create_exception;
use pyo3::exceptions::PyException;
use pyo3::prelude::*;
use pyo3::types::{PyDict, PyType};
use serde_json::Value;
use std::any::Any;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicBool, Ordering};
use trademaster_domain::EconomyError;

create_exception!(
    trademaster._trademaster,
    TrademasterError,
    PyException,
    "Base exception for all Trademaster economy errors."
);
/// Declares one exception class per [`EconomyError::code`] and registers them all.
macro_rules! exceptions {
    ($($code:literal => $class:ident: $doc:literal,)*) => {
        $(create_exception!(trademaster._trademaster, $class, TrademasterError, $doc);)*

        /// Exception class for a code; an unknown code is reported as an internal error.
        fn class_for<'py>(py: Python<'py>, code: &str) -> Bound<'py, PyType> {
            match code {
                $($code => py.get_type::<$class>(),)*
                _ => py.get_type::<InternalEconomyError>(),
            }
        }

        /// Registers the full exception hierarchy on the Python extension module.
        pub fn register_exceptions(m: &Bound<'_, PyModule>) -> PyResult<()> {
            let py = m.py();
            m.add("TrademasterError", py.get_type::<TrademasterError>())?;
            $(
                let class = py.get_type::<$class>();
                class.setattr("code", $code)?;
                m.add(stringify!($class), class)?;
            )*
            Ok(())
        }
    };
}

exceptions! {
    "InvalidInput" => InvalidInputError: "Caller supplied an invalid argument or violated a static precondition.",
    "InsufficientFunds" => InsufficientFundsError: "Currency account lacks sufficient non-expired spendable balance.",
    "IdempotencyConflict" => IdempotencyConflictError: "Idempotency key was already committed with a different request payload.",
    "NotFound" => NotFoundError: "Target item, trade, listing, account, or subject was not found.",
    "UnauthorizedOwner" => UnauthorizedOwnerError: "Calling account does not own the targeted entity.",
    "StaleVersion" => StaleVersionError: "Optimistic concurrency version check failed.",
    "StaleTradeRevision" => StaleTradeRevisionError: "Trade confirmation or commit targeted an outdated trade revision.",
    "InvalidTradeState" => InvalidTradeStateError: "Trade session is not in a valid state for the requested transition.",
    "ItemBound" => ItemBoundError: "Item binding policy forbids crossing the requested ownership boundary.",
    "ItemAlreadyLocked" => ItemAlreadyLockedError: "Item currently holds an active lock and cannot be mutated or re-locked.",
    "ItemNotLocked" => ItemNotLockedError: "Unlock attempted on an item with no active lock.",
    "LockOwnerMismatch" => LockOwnerMismatchError: "Unlock attempted with a lock_ref that does not match the active lock.",
    "CapExceeded" => CapExceededError: "Per-player, stack, or system cap exceeded.",
    "CircuitBreakerActive" => CircuitBreakerActiveError: "Operation blocked by an active runtime circuit breaker or frozen template.",
    "AccountFrozen" => AccountFrozenError: "Account is quarantined and blocked from outbound transfers and trades.",
    "TemplateRetired" => TemplateRetiredError: "Template is retired and cannot create or grow stacks.",
    "InsufficientQuantity" => InsufficientQuantityError: "Item stack lacks sufficient units for split, burn, or craft.",
    "StackMergeMismatch" => StackMergeMismatchError: "Two stacks cannot be merged due to mismatched template, owner, binding, or metadata.",
    "Overflow" => EconomyOverflowError: "Checked 64-bit integer arithmetic overflowed.",
    "PreparedTokenExpired" => PreparedTokenExpiredError: "Optimistic Prepare/Commit token expired before commit.",
    "InvalidAuctionState" => InvalidAuctionStateError: "Auction listing is not in a valid state for the requested transition.",
    "BidTooLow" => BidTooLowError: "Offered bid is below the required minimum bid or increment.",
    "RollbackBlocked" => RollbackBlockedError: "Strict rollback aborted due to downstream asset movement or negative balance risk.",
    "AlreadyClawedBack" => AlreadyClawedBackError: "External IAP provider transaction has already been clawed back.",
    "Internal" => InternalEconomyError: "Storage or unexpected internal economy engine error.",
    "Busy" => BusyError: "The engine could not finish in time (lock, statement or pool timeout); safe to retry.",
}

/// Converts any [`EconomyError`] into its exception class, with `details` and one
/// attribute per structured field.
pub fn map_err(err: EconomyError) -> PyErr {
    Python::attach(|py| build(py, &err).unwrap_or_else(|failure| failure))
}

fn build(py: Python<'_>, err: &EconomyError) -> PyResult<PyErr> {
    let exc = class_for(py, err.code()).call1((format!("[{}] {err}", err.code()),))?;
    let details = PyDict::new(py);
    if let Ok(Value::Object(fields)) = serde_json::to_value(err) {
        for (name, value) in fields.iter().filter(|(name, _)| *name != "code") {
            let value = json_to_py(py, value)?;
            exc.setattr(name.as_str(), &value)?;
            details.set_item(name, value)?;
        }
    }
    exc.setattr("details", details)?;
    exc.setattr("retryable", err.is_retryable())?;
    Ok(PyErr::from_value(exc))
}

/// An `InvalidInputError` raised by the binding itself.
pub fn invalid(field: &str, reason: impl Into<String>) -> PyErr {
    map_err(EconomyError::InvalidInput {
        field: field.to_string(),
        reason: reason.into(),
    })
}

/// An `InternalEconomyError` raised by the binding itself.
pub fn internal(message: impl Into<String>) -> PyErr {
    map_err(EconomyError::Internal {
        message: message.into(),
    })
}

/// One of the `InvalidInputError` subclasses of `trademaster._errors`, which are also
/// `TypeError` or `ValueError`.
pub fn argument_error(py: Python<'_>, class: &str, field: &str, reason: &str) -> PyErr {
    let build = || -> PyResult<PyErr> {
        let exc = py
            .import("trademaster._errors")?
            .getattr(class)?
            .call1((field, reason))?;
        Ok(PyErr::from_value(exc))
    };
    build().unwrap_or_else(|failure| failure)
}

fn from_panic(payload: Box<dyn Any + Send>) -> PyErr {
    let text = payload
        .downcast_ref::<&str>()
        .map(ToString::to_string)
        .or_else(|| payload.downcast_ref::<String>().cloned())
        .unwrap_or_default();
    internal(format!("panic: {text}"))
}

/// Runs a method body, turning a panic into an `InternalEconomyError`.
///
/// Every `#[pymethods]` body goes through this or [`guard_engine`], because
/// `PanicException` is not caught by `except Exception`.
pub fn guard<T>(body: impl FnOnce() -> PyResult<T>) -> PyResult<T> {
    catch_unwind(AssertUnwindSafe(body)).unwrap_or_else(|payload| Err(from_panic(payload)))
}

/// [`guard`] for an engine holding its state in memory: after a panic the state may be
/// half applied, so every later call is refused.
pub fn guard_engine<T>(poisoned: &AtomicBool, body: impl FnOnce() -> PyResult<T>) -> PyResult<T> {
    if poisoned.load(Ordering::SeqCst) {
        return Err(internal(
            "engine disabled by an earlier panic: its state may be incomplete",
        ));
    }
    catch_unwind(AssertUnwindSafe(body)).unwrap_or_else(|payload| {
        poisoned.store(true, Ordering::SeqCst);
        Err(from_panic(payload))
    })
}
