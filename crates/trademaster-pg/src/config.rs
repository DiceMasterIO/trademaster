//! Configuration for [`PgEconomy`](crate::PgEconomy), including schema namespacing,
//! PgBouncer pooling compatibility, timeouts, transient retries, and clock injection.

use crate::stmt::SqlText;
use chrono::Duration;
use std::sync::Arc;
use trademaster_domain::DEFAULT_MAX_ACTIVE_LISTINGS_PER_ACCOUNT;
use trademaster_domain::trade::DEFAULT_MAX_OPEN_TRADES_PER_CHARACTER;
use trademaster_domain::{
    Clock, ContainerId, EconomyError, EngineLimits, MAX_CONFIG_DURATION_DAYS, PayoutScreening,
    Result,
};

/// Source of authoritative timestamps inside PostgreSQL transactions.
#[derive(Clone)]
pub enum ClockSource {
    /// Production default: PostgreSQL's own clock.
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
    /// Connections `PgEconomy::connect` keeps open even when idle.
    pub min_connections: u32,
    /// How long an operation waits for a pooled connection, in milliseconds, before it fails
    /// with `Busy`.
    pub acquire_timeout_ms: u64,
    /// Closes pooled connections that were unused for this many milliseconds.
    pub idle_connection_timeout_ms: u64,
    /// Replaces pooled connections after this many milliseconds, so that load spreads again
    /// after a failover or when servers are added behind a load balancer.
    pub max_connection_lifetime_ms: u64,
    /// Sends every statement unnamed and disables client-side prepared statement caching, so
    /// connections may go through a transaction pooler such as PgBouncer.
    pub pgbouncer_transaction_pooling: bool,
    /// Per-transaction `SET LOCAL lock_timeout` in milliseconds.
    pub lock_timeout_ms: u64,
    /// Per-transaction `SET LOCAL statement_timeout` in milliseconds.
    pub statement_timeout_ms: u64,
    /// Per-transaction `SET LOCAL idle_in_transaction_session_timeout` in milliseconds. Bounds
    /// how long a game server that lost power or network can keep rows locked, and so also how
    /// long a commit hook may take between two statements. Maintenance work uses its statement
    /// timeout when that is longer.
    pub idle_in_transaction_timeout_ms: u64,
    /// Longest time in milliseconds a player operation, currency grant, mint, or burn takes
    /// before it fails with `Busy`, whatever happened to the server or the network. Covers
    /// waiting for a connection, retries, and hooks.
    pub player_operation_timeout_ms: u64,
    /// Per-transaction `SET LOCAL statement_timeout` in milliseconds for maintenance work
    /// (migrations, partition creation, retention pruning, full audits).
    pub maintenance_statement_timeout_ms: u64,
    /// Automatic retries on transient PostgreSQL errors: serialization (`40001`), deadlock
    /// (`40P01`), full lock table (`53200`).
    pub max_transient_retries: u32,
    /// Base jittered backoff in milliseconds between transient retries.
    pub retry_base_backoff_ms: u64,
    /// Maximum open P2P trades per `(realm_id, account_id, character_id)`.
    pub max_open_trades_per_character: i64,
    /// Maximum simultaneous active auction listings per `(realm_id, seller_account_id)`.
    pub max_active_listings_per_account: i64,
    /// Longest lifetime a P2P trade may be opened with.
    pub max_trade_ttl: Duration,
    /// Longest duration an auction may be listed for.
    pub max_auction_duration: Duration,
    /// Holds every auction payout in escrow for this long before release (zero disables).
    pub auction_payout_review_window: Duration,
    /// Synchronous screening that escrows suspicious auction payouts.
    pub payout_screening: PayoutScreening,
    /// How long `rejected_attempts` rows are kept.
    pub rejected_attempt_retention: Duration,
    /// How long `outbox_events` rows are kept once every registered consumer has acknowledged them.
    pub outbox_retention: Duration,
    /// How long empty escrow accounts of closed trades and listings are kept.
    pub closed_escrow_retention: Duration,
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
            min_connections: 0,
            acquire_timeout_ms: 10_000,
            idle_connection_timeout_ms: 10 * 60 * 1_000,
            max_connection_lifetime_ms: 30 * 60 * 1_000,
            pgbouncer_transaction_pooling: true,
            lock_timeout_ms: 5_000,
            statement_timeout_ms: 15_000,
            idle_in_transaction_timeout_ms: 15_000,
            player_operation_timeout_ms: 20_000,
            maintenance_statement_timeout_ms: 30 * 60 * 1_000,
            max_transient_retries: 6,
            retry_base_backoff_ms: 15,
            max_open_trades_per_character: DEFAULT_MAX_OPEN_TRADES_PER_CHARACTER,
            max_active_listings_per_account: DEFAULT_MAX_ACTIVE_LISTINGS_PER_ACCOUNT,
            max_trade_ttl: Duration::hours(24),
            max_auction_duration: Duration::days(30),
            auction_payout_review_window: Duration::zero(),
            payout_screening: PayoutScreening::default(),
            rejected_attempt_retention: Duration::days(30),
            outbox_retention: Duration::days(14),
            closed_escrow_retention: Duration::days(7),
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
        EngineLimits {
            max_open_trades_per_character: self.max_open_trades_per_character,
            max_active_listings_per_account: self.max_active_listings_per_account,
            idempotency_ttl: self.idempotency_ttl,
            prepared_token_ttl: self.prepared_token_ttl,
            max_trade_ttl: self.max_trade_ttl,
            max_auction_duration: self.max_auction_duration,
            auction_payout_review_window: self.auction_payout_review_window,
            payout_screening: &self.payout_screening,
        }
        .validate()?;
        if self.max_connections == 0 {
            return Err(invalid("max_connections", "must be at least 1"));
        }
        if self.min_connections > self.max_connections {
            return Err(invalid(
                "min_connections",
                "must not be larger than max_connections",
            ));
        }
        for (field, value) in [
            ("lock_timeout_ms", self.lock_timeout_ms),
            ("statement_timeout_ms", self.statement_timeout_ms),
            (
                "idle_in_transaction_timeout_ms",
                self.idle_in_transaction_timeout_ms,
            ),
            (
                "player_operation_timeout_ms",
                self.player_operation_timeout_ms,
            ),
            ("acquire_timeout_ms", self.acquire_timeout_ms),
            (
                "idle_connection_timeout_ms",
                self.idle_connection_timeout_ms,
            ),
            (
                "max_connection_lifetime_ms",
                self.max_connection_lifetime_ms,
            ),
            (
                "maintenance_statement_timeout_ms",
                self.maintenance_statement_timeout_ms,
            ),
        ] {
            if !(1..=MAX_TIMEOUT_MS).contains(&value) {
                return Err(invalid(
                    field,
                    format!("must be between 1 and {MAX_TIMEOUT_MS}"),
                ));
            }
        }
        for (field, value) in [
            (
                "rejected_attempt_retention",
                self.rejected_attempt_retention,
            ),
            ("outbox_retention", self.outbox_retention),
        ] {
            if value <= Duration::zero() {
                return Err(invalid(field, "must be positive"));
            }
            validate_max_duration(field, value)?;
        }
        if self.closed_escrow_retention < Duration::zero() {
            return Err(invalid("closed_escrow_retention", "must not be negative"));
        }
        validate_max_duration("closed_escrow_retention", self.closed_escrow_retention)?;
        Ok(())
    }

    /// Renders a `{{S}}` SQL template for this schema and pooling mode.
    pub(crate) fn sql(&self, template: &str) -> SqlText {
        SqlText::new(
            template.replace("{{S}}", &self.schema),
            !self.pgbouncer_transaction_pooling,
        )
    }
}

/// PostgreSQL stores timeouts as a signed 32-bit number of milliseconds.
const MAX_TIMEOUT_MS: u64 = i32::MAX as u64;

fn invalid(field: &str, reason: impl Into<String>) -> EconomyError {
    EconomyError::InvalidInput {
        field: field.to_string(),
        reason: reason.into(),
    }
}

fn validate_max_duration(field: &str, value: Duration) -> Result<()> {
    if value > Duration::days(MAX_CONFIG_DURATION_DAYS) {
        return Err(invalid(
            field,
            format!("must be at most {MAX_CONFIG_DURATION_DAYS} days"),
        ));
    }
    Ok(())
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
