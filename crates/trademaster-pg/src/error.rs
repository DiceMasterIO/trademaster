//! Mapping PostgreSQL/SQLx errors into typed [`EconomyError`] and transient retry classification.

use trademaster_domain::EconomyError;

const PARTITIONED_TABLES: [&str; 3] = ["ledger_entries", "economy_event_log", "event_entity_refs"];

/// Returns `true` for PostgreSQL SQLSTATE codes that are safe to retry transparently:
/// - `40001`: serialization_failure
/// - `40P01`: deadlock_detected
/// - `53200`: out_of_memory, which is how a full lock table is reported
pub fn is_transient_sqlx_error(err: &sqlx::Error) -> bool {
    if let sqlx::Error::Database(db_err) = err
        && let Some(code) = db_err.code()
    {
        // Serialization failure, deadlock, and no room left in the table of locks.
        return matches!(code.as_ref(), "40001" | "40P01" | "53200");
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

/// Returns `true` when the connection is gone or the server is not accepting work: it crashed,
/// is restarting, ended the session, or cannot be reached.
///
/// Whether a transaction that was being committed took effect is unknown then. Repeating the
/// operation with its idempotency key finds out and never applies it twice.
pub fn is_connection_lost(err: &sqlx::Error) -> bool {
    match err {
        sqlx::Error::Io(_) => true,
        // How the driver reports that the connection was closed before the server answered at
        // all, as a load balancer or port forwarder does while the server behind it restarts.
        sqlx::Error::Protocol(message) => {
            message.contains("unexpected response from SSLRequest: 0x00")
        }
        // A handshake that was cut short, as opposed to a certificate that was refused.
        sqlx::Error::Tls(err) => err
            .downcast_ref::<std::io::Error>()
            .is_some_and(|io| io.kind() != std::io::ErrorKind::InvalidData),
        sqlx::Error::Database(db_err) => db_err.code().is_some_and(|code| {
            // Connection exceptions, which PgBouncer also uses for its own failures.
            code.starts_with("08")
                || matches!(
                    code.as_ref(),
                    // Shutdown by an operator, a crash, still starting, idle session.
                    "57P01" | "57P02" | "57P03" | "57P05"
                    // Session ended because its transaction was idle or open for too long.
                    | "25P03" | "25P04"
                    // Too many connections; statement completion unknown.
                    | "53300" | "40003"
                )
        }),
        _ => false,
    }
}

/// Converts a [`sqlx::Error`] into an [`EconomyError`].
///
/// Contention (lock or statement timeout, serialization failure, deadlock, no room for
/// locks, pool exhaustion)
/// becomes [`EconomyError::Busy`]; the transaction was rolled back and may be retried. So does
/// losing the connection, see [`is_connection_lost`].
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
            Some("55P03" | "57014" | "40001" | "40P01" | "53200") => {
                return EconomyError::Busy {
                    message: err.to_string(),
                };
            }
            _ => {}
        },
        _ => {}
    }
    if is_connection_lost(&err) {
        return EconomyError::Busy {
            message: format!("lost the database connection: {err}"),
        };
    }
    EconomyError::Internal {
        message: format!("database error: {err}"),
    }
}
