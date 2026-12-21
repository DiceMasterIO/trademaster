//! PostgreSQL + Tokio + SQLx execution backend for Trademaster.
//!
//! Features:
//! - Configurable PostgreSQL schema namespacing (default `ledger.*`)
//! - PgBouncer transaction-pooling compatibility (`statement_cache_capacity(0)`, `SET LOCAL` timeouts)
//! - Strict global acyclic lock ordering across trades, items, and currency accounts
//! - Zero-race idempotency keys with canonical `request_hash` conflict detection
//! - Weekly range-partitioned immutable ledger & forensic event tables with `entity_activity_bounds` pruning
//! - Strict `PlayerOps` vs. `AdminOps` separation, `SweeperOps`, and `DebugOps`

pub mod admin;
pub mod archival;
pub mod auction;
pub mod config;
pub mod crafting;
pub mod debug;
pub mod error;
mod internal;
pub mod liveops;
pub mod migrate;
pub mod player;
pub mod sweeper;

pub use admin::{AdminOps, BalanceCheckpoint};
pub use archival::{
    ArchivedPartitionArtifact, PartitionArchiveOptions, PartitionArchiveReport,
    validate_weekly_partition_name,
};
pub use config::{ClockSource, PgConfig};
pub use debug::DebugOps;
pub use player::{PgCurrencyTransferResult, PgSplitResult, PlayerOps};
pub use sweeper::{MaintenanceReport, SweeperOps};

use sqlx::PgPool;
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use std::str::FromStr;
use std::sync::Arc;
use trademaster_domain::{Clock, EconomyError, Result};

/// Main PostgreSQL economy engine handle.
///
/// Use `.player()`, `.admin()`, `.sweeper()`, and `.debug()` to access strictly
/// separated operation surfaces.
#[derive(Clone)]
pub struct PgEconomy {
    pub(crate) pool: PgPool,
    pub(crate) config: PgConfig,
}

impl PgEconomy {
    /// Connects to PostgreSQL using `database_url` and [`PgConfig`], disabling
    /// statement caching automatically when PgBouncer transaction pooling is enabled.
    pub async fn connect(database_url: &str, config: PgConfig) -> Result<Self> {
        config.validate()?;
        let mut opts =
            PgConnectOptions::from_str(database_url).map_err(|e| EconomyError::InvalidInput {
                field: "database_url".to_string(),
                reason: format!("invalid postgres URL: {e}"),
            })?;
        if config.pgbouncer_transaction_pooling {
            opts = opts.statement_cache_capacity(0);
        }
        let pool = PgPoolOptions::new()
            .max_connections(config.max_connections)
            .connect_with(opts)
            .await
            .map_err(error::map_sqlx_error)?;
        Ok(Self { pool, config })
    }

    /// Wraps an existing [`PgPool`] with [`PgConfig`].
    pub fn from_pool(pool: PgPool, config: PgConfig) -> Result<Self> {
        config.validate()?;
        Ok(Self { pool, config })
    }

    /// Returns a clone with an injected deterministic [`Clock`] (for time-travel testing).
    pub fn with_clock(mut self, clock: Arc<dyn Clock>) -> Self {
        self.config.clock = ClockSource::Injected(clock);
        self
    }

    /// Runs embedded idempotent schema migrations and pre-creates weekly partitions.
    pub async fn migrate(&self) -> Result<()> {
        migrate::run_migrations(&self.pool, &self.config).await
    }

    /// Returns the underlying SQLx pool.
    pub fn pool(&self) -> &PgPool {
        &self.pool
    }

    /// Returns the active [`PgConfig`].
    pub fn config(&self) -> &PgConfig {
        &self.config
    }

    /// Returns the player-facing operation surface (`PlayerOps`).
    pub fn player(&self) -> PlayerOps<'_> {
        PlayerOps { engine: self }
    }

    /// Returns the audited privileged admin surface (`AdminOps`).
    pub fn admin(&self) -> AdminOps<'_> {
        AdminOps { engine: self }
    }

    /// Returns the background expiration & maintenance sweeper surface (`SweeperOps`).
    pub fn sweeper(&self) -> SweeperOps<'_> {
        SweeperOps { engine: self }
    }

    /// Returns the read-only forensic debugging query surface (`DebugOps`).
    pub fn debug(&self) -> DebugOps<'_> {
        DebugOps { engine: self }
    }

    pub(crate) fn sql(&self, template: &str) -> String {
        template.replace("{{S}}", &self.config.schema)
    }
}
