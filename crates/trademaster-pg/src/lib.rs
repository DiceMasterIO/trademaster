//! PostgreSQL + Tokio + SQLx execution backend for Trademaster.
//!
//! Features:
//! - Configurable PostgreSQL schema namespacing (default `ledger.*`)
//! - PgBouncer transaction-pooling compatibility (unnamed statements,
//!   every statement inside a transaction, `SET LOCAL` timeouts)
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
mod erasure;
pub mod error;
pub mod health;
mod internal;
mod invariants;
pub mod liveops;
pub mod market;
pub mod migrate;
pub mod outbox;
mod partitions;
pub mod player;
mod retention;
mod rollback;
#[doc(hidden)]
pub mod stmt;
pub mod sweeper;

pub use admin::{AdminOps, BalanceCheckpoint, TemplateRulePatch};
pub use archival::{
    ArchivedPartitionArtifact, PartitionArchiveOptions, PartitionArchiveReport,
    PartitionDetachReport, PartitionFailure, validate_weekly_partition_name,
};
pub use config::{ClockSource, PgConfig};
pub use debug::DebugOps;
pub use erasure::ERASED_ACCOUNT_PREFIX;
#[doc(hidden)]
pub use internal::{TxFailure, TxResult};
pub use invariants::{LedgerRebaseAdjustment, LedgerRebaseReport, MAX_LISTED_VIOLATIONS};
pub use market::{PayoutHoldOutcome, QuarantineOutcome};
pub use outbox::{OutboxConsumer, OutboxCursor, OutboxDelivery, OutboxOps};
pub use player::{PgCurrencyTransferResult, PgSplitResult, PlayerOps};
#[doc(hidden)]
pub use rollback::ITEM_HISTORY_SQL;
pub use sweeper::{
    MaintenanceReport, MaintenanceStepError, RecordedSweepFailure, SweepFailure, SweepStepReport,
    SweepSummary, SweeperOps,
};

use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use sqlx::{Executor, PgPool, Row};
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::OnceCell;
use trademaster_domain::{Clock, EconomyError, Result};
use trademaster_domain::{SignedToken, TokenSigner};

/// How long a connection may take to answer before it goes back into the pool.
const RELEASE_CHECK_TIMEOUT: Duration = Duration::from_secs(5);

/// Main PostgreSQL economy engine handle.
///
/// Use `.player()`, `.admin()`, `.sweeper()`, and `.debug()` to access strictly
/// separated operation surfaces.
#[derive(Clone)]
pub struct PgEconomy {
    pub(crate) pool: PgPool,
    pub(crate) config: PgConfig,
    /// Loaded from `engine_secrets` on first use, so every node of a deployment shares it.
    token_signer: Arc<OnceCell<TokenSigner>>,
    /// Whether the pool closes connections that come back with a transaction open.
    pool_checks_release: bool,
}

impl PgEconomy {
    /// Connects to PostgreSQL using `database_url` and [`PgConfig`], disabling
    /// prepared statements automatically when PgBouncer transaction pooling is enabled.
    pub async fn connect(database_url: &str, config: PgConfig) -> Result<Self> {
        config.validate()?;
        let mut opts =
            PgConnectOptions::from_str(database_url).map_err(|e| EconomyError::InvalidInput {
                field: "database_url".to_string(),
                reason: format!("invalid postgres URL: {e}"),
            })?;
        if config.pgbouncer_transaction_pooling {
            // PgBouncer refuses connections that send startup parameters it does not track.
            opts = opts.statement_cache_capacity(0).extra_float_digits(None);
        }
        let pool = PgPoolOptions::new()
            .max_connections(config.max_connections)
            .min_connections(config.min_connections)
            .acquire_timeout(Duration::from_millis(config.acquire_timeout_ms))
            .idle_timeout(Duration::from_millis(config.idle_connection_timeout_ms))
            .max_lifetime(Duration::from_millis(config.max_connection_lifetime_ms))
            // `begin_with` replaces a dead connection itself, without a round trip per operation.
            .test_before_acquire(false)
            .after_release(|conn, _| {
                Box::pin(async move {
                    // Without a limit, a connection whose server lost power keeps its place in
                    // the pool until the kernel gives up on it, which takes a quarter of an hour.
                    match tokio::time::timeout(RELEASE_CHECK_TIMEOUT, is_idle(conn)).await {
                        Ok(idle) => idle,
                        Err(_) => Err(sqlx::Error::Io(std::io::ErrorKind::TimedOut.into())),
                    }
                })
            })
            .connect_with(opts)
            .await
            .map_err(error::map_sqlx_error)?;
        Ok(Self {
            pool,
            config,
            token_signer: Arc::default(),
            pool_checks_release: true,
        })
    }

    /// Wraps an existing [`PgPool`] with [`PgConfig`].
    ///
    /// Prefer [`Self::connect`]: it sets up the pool so that a dead or silent connection costs
    /// the next operation nothing. A pool made elsewhere keeps a connection to a server that
    /// fell silent until the operating system gives it up.
    pub fn from_pool(pool: PgPool, config: PgConfig) -> Result<Self> {
        config.validate()?;
        Ok(Self {
            pool,
            config,
            token_signer: Arc::default(),
            pool_checks_release: false,
        })
    }

    /// Returns a clone with an injected deterministic [`Clock`] (for time-travel testing).
    pub fn with_clock(mut self, clock: Arc<dyn Clock>) -> Self {
        self.config.clock = ClockSource::Injected(clock);
        self
    }

    /// Applies missing schema migrations and pre-creates weekly partitions.
    ///
    /// See [`migrate::run_migrations`] for locking behaviour and errors.
    pub async fn migrate(&self) -> Result<()> {
        migrate::run_migrations(&self.pool, &self.config).await
    }

    async fn token_signer(&self) -> Result<&TokenSigner> {
        self.token_signer
            .get_or_try_init(|| async {
                let (mut tx, _) = self.begin_read_tx().await?;
                let secret: Vec<u8> = stmt::query_scalar(&self.sql(
                    "SELECT secret FROM {{S}}.engine_secrets WHERE name = 'prepared_token_hmac'",
                ))
                .fetch_one(&mut *tx)
                .await
                .map_err(error::map_sqlx_error)?;
                tx.commit().await.map_err(error::map_sqlx_error)?;
                TokenSigner::from_slice(&secret)
            })
            .await
    }

    pub(crate) async fn sign_token<T: SignedToken>(&self, mut token: T) -> Result<T> {
        self.token_signer().await?.sign(&mut token)?;
        Ok(token)
    }

    /// Rejects a token whose content was changed after this deployment issued it.
    pub(crate) async fn verify_token<T: SignedToken>(&self, token: &T) -> Result<()> {
        self.token_signer().await?.verify(token)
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

    /// Returns the outbox consumer surface (`OutboxOps`).
    pub fn outbox(&self) -> OutboxOps<'_> {
        OutboxOps { engine: self }
    }

    /// Renders a `{{S}}` SQL template for the configured schema and pooling mode.
    #[doc(hidden)]
    pub fn sql(&self, template: &str) -> stmt::SqlText {
        self.config.sql(template)
    }
}

/// Whether the connection answers and has no transaction open, so that the next operation does
/// not continue somebody else's. Outside a transaction `now()` is the time of the statement.
async fn is_idle(conn: &mut sqlx::PgConnection) -> std::result::Result<bool, sqlx::Error> {
    // As plain text this takes one round trip.
    conn.fetch_one("SELECT now() = statement_timestamp()")
        .await?
        .try_get(0)
}
