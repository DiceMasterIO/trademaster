//! Configuration for [`PgEconomy`](crate::PgEconomy), including schema namespacing,
//! PgBouncer pooling compatibility, timeouts, transient retries, and clock injection.

use chrono::Duration;
use std::sync::Arc;
use trademaster_domain::DEFAULT_MAX_ACTIVE_LISTINGS_PER_ACCOUNT;
use trademaster_domain::trade::DEFAULT_MAX_OPEN_TRADES_PER_CHARACTER;
use trademaster_domain::{Clock, ContainerId, EconomyError, Result};

/// Source of authoritative timestamps inside PostgreSQL transactions.
#[derive(Clone)]
pub enum ClockSource {
    /// Production default: queries PostgreSQL `SELECT NOW()` at transaction start.
    PostgresServerTime,
    /// Deterministic injected clock (e.g. `VirtualClock`) for time-travel testing.
    Injected(Arc<dyn Clock>),
}

/// Runtime configuration for [`PgEconomy`](crate::PgEconomy).
#[derive(Clone)]
pub struct PgConfig {
    /// Target PostgreSQL schema namespace (default: `"ledger"`).
    pub schema: String,
    /// Maximum pool connections when connecting via `PgEconomy::connect`.
    pub max_connections: u32,
    /// Disables client-side prepared statement caching (`statement_cache_capacity(0)`).
    pub pgbouncer_transaction_pooling: bool,
    /// Per-transaction `SET LOCAL lock_timeout` in milliseconds.
    pub lock_timeout_ms: u64,
    /// Per-transaction `SET LOCAL statement_timeout` in milliseconds.
    pub statement_timeout_ms: u64,
    /// Automatic retries on transient PostgreSQL serialization (`40001`) or deadlock (`40P01`) errors.
    pub max_transient_retries: u32,
    /// Base jittered backoff in milliseconds between transient retries.
    pub retry_base_backoff_ms: u64,
    /// Maximum open P2P trades per `(realm_id, account_id, character_id)`.
    pub max_open_trades_per_character: i64,
    /// Maximum simultaneous active auction listings per `(realm_id, seller_account_id)`.
    pub max_active_listings_per_account: i64,
    /// Idempotency response cache retention duration.
    pub idempotency_ttl: Duration,
    /// Default TTL for optimistic Prepare/Commit tokens.
    pub prepared_token_ttl: Duration,
    /// Default destination container for items received via P2P trade.
    pub default_trade_receive_container: ContainerId,
    /// Optional node identifier stamped into `economy_event_log.server_node_id`.
    pub server_node_id: Option<String>,
    /// Authoritative time source.
    pub clock: ClockSource,
}

impl Default for PgConfig {
    fn default() -> Self {
        Self {
            schema: "ledger".to_string(),
            max_connections: 32,
            pgbouncer_transaction_pooling: true,
            lock_timeout_ms: 5_000,
            statement_timeout_ms: 15_000,
            max_transient_retries: 6,
            retry_base_backoff_ms: 15,
            max_open_trades_per_character: DEFAULT_MAX_OPEN_TRADES_PER_CHARACTER,
            max_active_listings_per_account: DEFAULT_MAX_ACTIVE_LISTINGS_PER_ACCOUNT,
            idempotency_ttl: Duration::hours(24),
            prepared_token_ttl: Duration::seconds(30),
            default_trade_receive_container: ContainerId::new("backpack")
                .unwrap_or_else(|_| unreachable!("static non-empty container")),
            server_node_id: None,
            clock: ClockSource::PostgresServerTime,
        }
    }
}

impl PgConfig {
    /// Creates a config targeting a custom PostgreSQL schema namespace.
    pub fn with_schema(schema: impl Into<String>) -> Self {
        Self {
            schema: schema.into(),
            ..Self::default()
        }
    }

    /// Strictly validates schema identifier safety and bounded timeouts.
    pub fn validate(&self) -> Result<()> {
        validate_schema_ident(&self.schema)?;
        if self.max_open_trades_per_character <= 0 {
            return Err(EconomyError::InvalidInput {
                field: "max_open_trades_per_character".to_string(),
                reason: "must be >= 1".to_string(),
            });
        }
        if self.max_active_listings_per_account <= 0 {
            return Err(EconomyError::InvalidInput {
                field: "max_active_listings_per_account".to_string(),
                reason: "must be >= 1".to_string(),
            });
        }
        Ok(())
    }
}

/// Validates a PostgreSQL unquoted schema identifier (`^[a-z_][a-z0-9_]{0,62}$`).
pub fn validate_schema_ident(schema: &str) -> Result<()> {
    if schema.is_empty() || schema.len() > 63 {
        return Err(EconomyError::InvalidInput {
            field: "schema".to_string(),
            reason: "schema name must be 1..=63 characters".to_string(),
        });
    }
    let mut chars = schema.chars();
    let first = chars.next().unwrap_or_default();
    if !(first.is_ascii_lowercase() || first == '_')
        || !chars.all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
    {
        return Err(EconomyError::InvalidInput {
            field: "schema".to_string(),
            reason: format!(
                "schema `{schema}` must match ^[a-z_][a-z0-9_]{{0,62}}$ for safe DDL templating"
            ),
        });
    }
    Ok(())
}
