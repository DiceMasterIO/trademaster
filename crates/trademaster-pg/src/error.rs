//! Mapping PostgreSQL/SQLx errors into typed [`EconomyError`] and transient retry classification.

use trademaster_domain::EconomyError;

const PARTITIONED_TABLES: [&str; 3] = ["ledger_entries", "economy_event_log", "event_entity_refs"];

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

/// Returns `true` when an insert found no weekly partition covering its timestamp.
///
/// PostgreSQL reports this as `check_violation` naming the parent table and no constraint;
/// the message text is not used because it is translated by `lc_messages`.
pub fn is_missing_partition_error(err: &sqlx::Error) -> bool {
    if let sqlx::Error::Database(db_err) = err {
        return db_err.code().as_deref() == Some("23514")
            && db_err.constraint().is_none()
            && db_err
                .table()
                .is_some_and(|t| PARTITIONED_TABLES.contains(&t));
    }
    false
}

/// Returns `true` when the server cancelled a statement that ran for too long.
pub fn is_statement_timeout(err: &sqlx::Error) -> bool {
    matches!(err, sqlx::Error::Database(db_err) if db_err.code().as_deref() == Some("57014"))
}

/// Converts a [`sqlx::Error`] into an [`EconomyError`].
///
/// Contention (lock or statement timeout, serialization failure, deadlock, pool exhaustion)
/// becomes [`EconomyError::Busy`]; the transaction was rolled back and may be retried.
pub fn map_sqlx_error(err: sqlx::Error) -> EconomyError {
    match &err {
        sqlx::Error::PoolTimedOut => {
            return EconomyError::Busy {
                message: "no database connection became available in time".to_string(),
            };
        }
        sqlx::Error::Database(db_err) => match db_err.code().as_deref() {
            Some("23514") if db_err.constraint() == Some("chk_currency_balance_non_negative") => {
                return EconomyError::InsufficientFunds {
                    account_id: "unknown".to_string(),
                    currency_id: "unknown".to_string(),
                    required: 0,
                    available: 0,
                };
            }
            Some("55P03" | "57014" | "40001" | "40P01") => {
                return EconomyError::Busy {
                    message: err.to_string(),
                };
            }
            _ => {}
        },
        _ => {}
    }
    EconomyError::Internal {
        message: format!("database error: {err}"),
    }
}
