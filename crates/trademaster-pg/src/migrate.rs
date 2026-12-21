//! Embedded schema migrations with configurable schema templating and advisory locking.

use crate::config::{ClockSource, PgConfig};
use crate::error::map_sqlx_error;
use chrono::{DateTime, Duration, Utc};
use sqlx::{Executor, PgPool, Row};
use trademaster_domain::Result;

const MIGRATION_0001_SQL: &str = include_str!("../migrations/0001_initial.sql");
const MIGRATION_0002_SQL: &str = include_str!("../migrations/0002_phase2_v05.sql");

/// Ordered list of embedded forward schema migrations `(version, name, sql)`.
pub const EMBEDDED_MIGRATIONS: &[(i32, &str, &str)] = &[
    (1, "0001_initial", MIGRATION_0001_SQL),
    (2, "0002_phase2_v05", MIGRATION_0002_SQL),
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

/// Applies all embedded migrations idempotently under a schema-scoped PostgreSQL advisory lock
/// and pre-creates weekly partitions around the authoritative clock.
pub async fn run_migrations(pool: &PgPool, config: &PgConfig) -> Result<()> {
    run_migrations_up_to(pool, config, i32::MAX).await
}

/// Applies embedded migrations up to and including `max_version` (useful for testing
/// forward schema upgrades from `v1` to `v2` against live data).
pub async fn run_migrations_up_to(
    pool: &PgPool,
    config: &PgConfig,
    max_version: i32,
) -> Result<()> {
    config.validate()?;
    let mut tx = pool.begin().await.map_err(map_sqlx_error)?;

    let lock_key = advisory_lock_key(&config.schema, "migrate");
    sqlx::query("SELECT pg_advisory_xact_lock($1)")
        .bind(lock_key)
        .execute(&mut *tx)
        .await
        .map_err(map_sqlx_error)?;

    let now: DateTime<Utc> = match &config.clock {
        ClockSource::PostgresServerTime => {
            let row = sqlx::query("SELECT NOW() AS ts")
                .fetch_one(&mut *tx)
                .await
                .map_err(map_sqlx_error)?;
            row.try_get("ts").map_err(map_sqlx_error)?
        }
        ClockSource::Injected(c) => c.now(),
    };

    for &(version, name, sql_tpl) in EMBEDDED_MIGRATIONS {
        if version > max_version {
            break;
        }
        let rendered = sql_tpl.replace("{{S}}", &config.schema);
        (&mut *tx)
            .execute(rendered.as_str())
            .await
            .map_err(map_sqlx_error)?;

        let insert_mig = format!(
            "INSERT INTO {}.schema_migrations (version, name, applied_at) VALUES ($1, $2, $3) ON CONFLICT (version) DO NOTHING",
            config.schema
        );
        sqlx::query(&insert_mig)
            .bind(version)
            .bind(name)
            .bind(now)
            .execute(&mut *tx)
            .await
            .map_err(map_sqlx_error)?;
    }

    // Pre-create weekly partitions from 4 weeks ago through 12 weeks ahead.
    let ensure_sql = format!("SELECT {}.ensure_weekly_partitions($1, $2)", config.schema);
    sqlx::query(&ensure_sql)
        .bind(now - Duration::weeks(4))
        .bind(now + Duration::weeks(12))
        .execute(&mut *tx)
        .await
        .map_err(map_sqlx_error)?;

    tx.commit().await.map_err(map_sqlx_error)?;
    Ok(())
}
