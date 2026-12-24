//! Embedded schema migrations with configurable schema templating and advisory locking.

use crate::PgEconomy;
use crate::config::PgConfig;
use crate::internal::TxResult;
use crate::stmt;
use chrono::Duration;
use sqlx::{Executor, PgPool, Postgres, Transaction};
use std::collections::BTreeSet;
use trademaster_domain::{EconomyError, Result};

const MIGRATION_0001_SQL: &str = include_str!("../migrations/0001_initial.sql");
const MIGRATION_0002_SQL: &str = include_str!("../migrations/0002_phase2_v05.sql");
const MIGRATION_0003_SQL: &str = include_str!("../migrations/0003_foundation.sql");
const MIGRATION_0004_SQL: &str = include_str!("../migrations/0004_rollback.sql");
const MIGRATION_0005_SQL: &str = include_str!("../migrations/0005_market.sql");
const MIGRATION_0006_SQL: &str = include_str!("../migrations/0006_admin_archival.sql");
const MIGRATION_0007_SQL: &str = include_str!("../migrations/0007_risk_consumer.sql");

/// First version whose schema can create partitions one at a time.
const SINGLE_PARTITION_VERSION: i32 = 3;
/// First version that records which server issued the outbox's transaction ids.
const OUTBOX_ORIGIN_VERSION: i32 = 3;

/// Ordered list of embedded forward schema migrations `(version, name, sql)`.
pub const EMBEDDED_MIGRATIONS: &[(i32, &str, &str)] = &[
    (1, "0001_initial", MIGRATION_0001_SQL),
    (2, "0002_phase2_v05", MIGRATION_0002_SQL),
    (3, "0003_foundation", MIGRATION_0003_SQL),
    (4, "0004_rollback", MIGRATION_0004_SQL),
    (5, "0005_market", MIGRATION_0005_SQL),
    (6, "0006_admin_archival", MIGRATION_0006_SQL),
    (7, "0007_risk_consumer", MIGRATION_0007_SQL),
];

/// Tables a migration adds columns to or fills, analyzed once it has committed.
///
/// The planner has no statistics for a new column and guesses that comparisons with it match
/// a third of the table. Autovacuum does not help: adding a column changes no row it counts.
pub const TABLES_TO_ANALYZE: &[(i32, &[&str])] = &[
    (
        3,
        &[
            "currency_accounts",
            "currency_account_key_aliases",
            "trade_currency_escrow_legs",
            "auction_escrow_legs",
            "outbox_events",
            "outbox_origin",
            "engine_secrets",
        ],
    ),
    (
        4,
        &[
            "rolled_back_txs",
            "auction_sales_history",
            "iap_currency_grants",
        ],
    ),
    (
        5,
        &[
            "item_instances",
            "trade_sessions",
            "circuit_breakers",
            "auction_listings",
            "auction_escrow_legs",
        ],
    ),
    (
        6,
        &[
            "subject_identities",
            "iap_currency_grants",
            "idempotency_keys",
            "rejected_attempts",
        ],
    ),
    (
        7,
        &[
            "outbox_consumers",
            "risk_consumer_skips",
            "risk_consumer_watermarks",
            "risk_transfer_edges",
            "market_resets",
            "market_price_baselines",
            "risk_flags",
        ],
    ),
];

/// Deterministic 64-bit PostgreSQL advisory lock key derived from schema name and purpose.
pub fn advisory_lock_key(schema: &str, purpose: &str) -> i64 {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for b in schema
        .bytes()
        .chain(std::iter::once(b':'))
        .chain(purpose.bytes())
    {
        hash ^= u64::from(b);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    hash as i64
}

/// Applies the embedded migrations this database does not have yet and pre-creates weekly
/// partitions around the authoritative clock.
///
/// On an up-to-date database this reads the version table and the catalog and locks no other
/// table, so it is safe to call on every process start. When a migration cannot get a table
/// lock within `lock_timeout_ms` it is rolled back and [`EconomyError::Busy`] is returned.
///
/// Version 4 adds indexes to the partitioned tables. They are built here one partition at a
/// time, which reads each past partition once but blocks no writer; see `index_partitions`.
///
/// A dump restored into another server is recognised here, and its outbox events are
/// delivered again from the oldest retained one.
///
/// # Errors
/// Fails without changing anything when the database was migrated by a newer release.
pub async fn run_migrations(pool: &PgPool, config: &PgConfig) -> Result<()> {
    run_migrations_up_to(pool, config, i32::MAX).await
}

/// Applies embedded migrations up to and including `max_version` (useful for testing
/// forward schema upgrades against live data).
pub async fn run_migrations_up_to(
    pool: &PgPool,
    config: &PgConfig,
    max_version: i32,
) -> Result<()> {
    migrate_with(
        &PgEconomy::from_pool(pool.clone(), config.clone())?,
        max_version,
    )
    .await
}

/// Like [`run_migrations_up_to`], over the pool of `engine`.
pub(crate) async fn migrate_with(engine: &PgEconomy, max_version: i32) -> Result<()> {
    let mut applied = engine
        .execute_with_retries(|_| async {
            let (mut tx, _) = engine.begin_maintenance_read_tx().await?;
            let applied = engine.applied_versions_in_tx(&mut tx).await?;
            tx.commit().await?;
            Ok(applied)
        })
        .await?;
    reject_newer_schema(&applied)?;

    for &(version, name, sql) in EMBEDDED_MIGRATIONS {
        if version > max_version {
            break;
        }
        if applied.contains(&version) {
            continue;
        }
        let applied_here = engine
            .execute_with_retries(|_| engine.apply_migration(version, name, sql))
            .await?;
        if applied_here {
            engine.analyze_migrated_tables(version).await;
        }
        applied.insert(version);
    }

    if applied.contains(&OUTBOX_ORIGIN_VERSION) {
        engine.adopt_moved_outbox().await?;
    }

    let now = engine.current_now().await?;
    let (from, to) = (now - Duration::weeks(4), now + Duration::weeks(12));
    if applied.contains(&SINGLE_PARTITION_VERSION) {
        let outcome = engine.ensure_partitions(from, to).await?;
        let index_errors = engine.index_partitions(now).await?;
        if let Some((_, err)) = outcome.errors.into_iter().chain(index_errors).next() {
            return Err(err);
        }
    } else if applied.contains(&1) {
        engine
            .execute_with_retries(|_| async {
                let (mut tx, _) = engine.begin_maintenance_tx().await?;
                stmt::query(&engine.sql("SELECT {{S}}.ensure_weekly_partitions($1, $2)"))
                    .bind(from)
                    .bind(to)
                    .execute(&mut *tx)
                    .await?;
                tx.commit().await?;
                Ok(())
            })
            .await?;
    }
    Ok(())
}

fn reject_newer_schema(applied: &BTreeSet<i32>) -> Result<()> {
    let newest_known = EMBEDDED_MIGRATIONS.last().map_or(0, |m| m.0);
    match applied.last() {
        Some(&found) if found > newest_known => Err(EconomyError::InvalidInput {
            field: "schema_version".to_string(),
            reason: format!(
                "database is at schema version {found} but this release only knows up to \
                 {newest_known}; deploy a newer release"
            ),
        }),
        _ => Ok(()),
    }
}

impl PgEconomy {
    async fn applied_versions_in_tx(
        &self,
        tx: &mut Transaction<'_, Postgres>,
    ) -> TxResult<BTreeSet<i32>> {
        // Reads the catalog itself because to_regclass() may answer from a cache that waiting
        // for the migration lock did not refresh.
        let exists: bool = stmt::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace \
                            WHERE n.nspname = $1 AND c.relname = 'schema_migrations')",
        )
        .bind(&self.config.schema)
        .fetch_one(&mut **tx)
        .await?;
        if !exists {
            return Ok(BTreeSet::new());
        }
        let versions: Vec<i32> =
            stmt::query_scalar(&self.sql("SELECT version FROM {{S}}.schema_migrations"))
                .fetch_all(&mut **tx)
                .await?;
        Ok(versions.into_iter().collect())
    }

    /// Gathers statistics for what migration `version` changed, one table per transaction and
    /// after the migration's own locks are gone. Blocks neither readers nor writers. Failing
    /// is harmless: regular queries are written to use their index without statistics.
    async fn analyze_migrated_tables(&self, version: i32) {
        let tables = TABLES_TO_ANALYZE
            .iter()
            .filter(|(v, _)| *v == version)
            .flat_map(|(_, tables)| *tables);
        for table in tables {
            // Statistics of an empty table say nothing about the rows it is about to receive.
            let filled = &self.sql(&format!("SELECT EXISTS (SELECT 1 FROM {{{{S}}}}.{table})"));
            let analyze = &self.sql(&format!("ANALYZE {{{{S}}}}.{table}"));
            let analyzed = self
                .execute_with_retries(|_| async move {
                    let (mut tx, _) = self.begin_maintenance_tx().await?;
                    if stmt::query_scalar(filled).fetch_one(&mut *tx).await? {
                        stmt::query(analyze).execute(&mut *tx).await?;
                    }
                    tx.commit().await?;
                    Ok(())
                })
                .await;
            if let Err(error) = analyzed {
                tracing::warn!(table, %error, "could not analyze a migrated table");
            }
        }
    }

    /// Returns `false` when another process applied the migration first.
    async fn apply_migration(&self, version: i32, name: &str, sql: &str) -> TxResult<bool> {
        let (mut tx, now) = self.begin_maintenance_tx().await?;

        // Waiting for another node to finish migrating is expected and may take long; only
        // waits on tables, which would queue up live traffic, are kept short.
        self.set_lock_timeout(&mut tx, self.config.maintenance_statement_timeout_ms)
            .await?;
        stmt::query("SELECT pg_advisory_xact_lock($1)")
            .bind(advisory_lock_key(&self.config.schema, "migrate"))
            .execute(&mut *tx)
            .await?;
        self.set_lock_timeout(&mut tx, self.config.lock_timeout_ms)
            .await?;

        let applied = self.applied_versions_in_tx(&mut tx).await?;
        reject_newer_schema(&applied)?;
        let missing = !applied.contains(&version);
        if missing {
            let rendered = self.sql(sql);
            (&mut *tx).execute(rendered.text()).await?;
            stmt::query(&self.sql(
                "INSERT INTO {{S}}.schema_migrations (version, name, applied_at) VALUES ($1, $2, $3)",
            ))
            .bind(version)
            .bind(name)
            .bind(now)
            .execute(&mut *tx)
            .await?;
        }
        tx.commit().await?;
        Ok(missing)
    }

    pub(crate) async fn set_lock_timeout(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        millis: u64,
    ) -> TxResult<()> {
        stmt::query("SELECT set_config('lock_timeout', $1, true)")
            .bind(format!("{millis}ms"))
            .execute(&mut **tx)
            .await?;
        Ok(())
    }
}
