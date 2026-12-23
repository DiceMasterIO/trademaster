//! Strict integer arguments. `PyO3`'s own extraction accepts `True` as 1 and reports
//! failures as builtin exceptions, so every integer parameter names one of these in
//! `#[pyo3(from_py_with = ...)]`.

use crate::errors::invalid;
use pyo3::prelude::*;
use pyo3::types::PyBool;
use std::ops::RangeInclusive;

fn int<T: TryFrom<i64>>(obj: &Bound<'_, PyAny>, field: &str) -> PyResult<T> {
    Some(obj)
        .filter(|o| !o.is_instance_of::<PyBool>())
        .and_then(|o| o.extract::<i64>().ok())
        .and_then(|v| T::try_from(v).ok())
        .ok_or_else(|| {
            invalid(
                field,
                "must be an integer in range (bool and float are refused)",
            )
        })
}

fn optional(obj: &Bound<'_, PyAny>, field: &str) -> PyResult<Option<i64>> {
    if obj.is_none() {
        Ok(None)
    } else {
        int(obj, field).map(Some)
    }
}

macro_rules! int_args {
    ($convert:path => $out:ty: $($function:ident $(= $field:literal)?),* $(,)?) => {
        $(
            pub fn $function(obj: &Bound<'_, PyAny>) -> PyResult<$out> {
                $convert(obj, int_args!(@field $function $($field)?))
            }
        )*
    };
    (@field $function:ident) => { stringify!($function) };
    (@field $function:ident $field:literal) => { $field };
}

/// One converter per integer parameter, named after it so errors can say which.
pub mod arg {
    use super::{Bound, PyAny, PyResult, int, optional};

    int_args!(int => i64:
        amount, quantity, split_qty, expected_revision, ttl_secs, bid_amount, max_stack_size,
        seconds, discovery_hours, retention_days, prepared_token_ttl_secs,
        max_open_trades_per_account, max_active_listings_per_account, max_connections,
        required_version = "expected_version",
    );
    int_args!(optional => Option<i64>:
        expected_version, affect_quantity, lock_timeout_ms, statement_timeout_ms,
        max_transient_retries, retry_base_backoff_ms, max_open_trades_per_character,
        idempotency_ttl_secs,
        maintenance_statement_timeout_ms, max_trade_ttl_secs, max_auction_duration_secs,
        auction_payout_review_window_secs, rejected_attempt_retention_secs, outbox_retention_secs,
        closed_escrow_retention_secs, min_connections, acquire_timeout_ms, idle_connection_timeout_ms, max_connection_lifetime_ms, idle_in_transaction_timeout_ms, player_operation_timeout_ms,
        max_active_listings_cap = "max_active_listings_per_account",
        patch_max_stack_size = "max_stack_size",
        prepared_token_ttl_override = "prepared_token_ttl_secs",
    );
}

/// Like [`arg`], for the parameters whose type differs between the two engines.
pub mod sized {
    use super::{Bound, PyAny, PyResult, int};

    int_args!(int => usize: batch_size, limit);
}

/// `batch_size` and `limit` where the engine takes a signed count.
pub mod int {
    use super::{Bound, PyAny, PyResult};

    int_args!(super::int => i64: batch_size, limit);
}

/// Applies an optional connect setting after checking its range.
pub fn knob<T: TryFrom<i64>>(
    target: &mut T,
    field: &str,
    value: Option<i64>,
    range: RangeInclusive<i64>,
) -> PyResult<()> {
    if let Some(value) = value {
        *target = Some(value)
            .filter(|v| range.contains(v))
            .and_then(|v| T::try_from(v).ok())
            .ok_or_else(|| {
                invalid(
                    field,
                    format!("must be between {} and {}", range.start(), range.end()),
                )
            })?;
    }
    Ok(())
}
