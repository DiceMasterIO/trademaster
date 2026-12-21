//! Mapping PostgreSQL/SQLx errors into typed [`EconomyError`] and transient retry classification.

use trademaster_domain::EconomyError;

/// Returns `true` for PostgreSQL SQLSTATE codes that are safe to retry transparently:
/// - `40001`: serialization_failure
/// - `40P01`: deadlock_detected
pub fn is_transient_sqlx_error(err: &sqlx::Error) -> bool {
    if let sqlx::Error::Database(db_err) = err
        && let Some(code) = db_err.code()
    {
        return code == "40001" || code == "40P01";
    }
    false
}

/// Converts a [`sqlx::Error`] into an [`EconomyError`].
pub fn map_sqlx_error(err: sqlx::Error) -> EconomyError {
    if let sqlx::Error::Database(db_err) = &err
        && let Some(code) = db_err.code()
        && code == "23514"
        && db_err.constraint() == Some("chk_currency_balance_non_negative")
    {
        return EconomyError::InsufficientFunds {
            account_id: "unknown".to_string(),
            currency_id: "unknown".to_string(),
            required: 0,
            available: 0,
        };
    }
    EconomyError::Internal {
        message: format!("database error: {err}"),
    }
}
