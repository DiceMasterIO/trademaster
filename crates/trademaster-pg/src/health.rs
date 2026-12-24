//! Read-only figures a long-running worker publishes as health and metrics.

use crate::PgEconomy;
use crate::migrate::EMBEDDED_MIGRATIONS;
use crate::stmt;
use sqlx::Row;
use trademaster_domain::Result;

/// Pending events are counted up to this many per consumer, so that a long backlog cannot
/// make the query itself expensive.
pub const MAX_COUNTED_PENDING_EVENTS: i64 = 100_000;
/// Consumers reported at most.
const MAX_REPORTED_CONSUMERS: i64 = 50;

/// Schema version this release needs.
pub fn latest_schema_version() -> i32 {
    EMBEDDED_MIGRATIONS.last().map_or(0, |m| m.0)
}

/// How far behind one outbox consumer is.
#[derive(Debug, Clone, PartialEq)]
pub struct ConsumerLag {
    /// Consumer id.
    pub consumer_id: String,
    /// Events not yet acknowledged, at most [`MAX_COUNTED_PENDING_EVENTS`].
    pub pending_events: i64,
    /// Age of the next event to be delivered, or 0 without one.
    pub oldest_pending_secs: f64,
}

/// Figures about the database that an operator alerts on.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct OperationalStats {
    /// Rows the sweeps keep failing to complete.
    pub sweep_failures: i64,
    /// Events the risk engine set aside and nobody has resolved.
    pub risk_dead_letters: i64,
    /// Lag of up to 50 consumers, by id.
    pub consumers: Vec<ConsumerLag>,
    /// Age of the oldest transaction on the whole server that has written and not ended,
    /// prepared transactions included. Such a transaction delays every outbox event. Without
    /// `pg_read_all_stats`, sessions of other roles are not visible.
    pub oldest_write_transaction_secs: f64,
}

impl PgEconomy {
    /// Highest migration applied to the configured schema, or `None` before the first one.
    pub async fn schema_version(&self) -> Result<Option<i32>> {
        self.execute_with_retries(|_| async move {
            let (mut tx, _) = self.begin_read_tx().await?;
            let exists: bool = stmt::query_scalar(
                "SELECT EXISTS (SELECT 1 FROM pg_class c \
                                JOIN pg_namespace n ON n.oid = c.relnamespace \
                                WHERE n.nspname = $1 AND c.relname = 'schema_migrations')",
            )
            .bind(&self.config.schema)
            .fetch_one(&mut *tx)
            .await?;
            let version = if exists {
                stmt::query_scalar(&self.sql("SELECT MAX(version) FROM {{S}}.schema_migrations"))
                    .fetch_one(&mut *tx)
                    .await?
            } else {
                None
            };
            tx.commit().await?;
            Ok(version)
        })
        .await
    }

    /// Reads [`OperationalStats`]. Needs a schema at [`latest_schema_version`].
    pub async fn operational_stats(&self) -> Result<OperationalStats> {
        self.execute_with_retries(|_| async move {
            let (mut tx, _) = self.begin_read_tx().await?;
            let totals = stmt::query(&self.sql(
                "SELECT (SELECT COUNT(*) FROM {{S}}.sweep_failures) AS sweep_failures, \
                        (SELECT COUNT(*) FROM {{S}}.risk_dead_letters \
                         WHERE resolved_at IS NULL) AS dead_letters, \
                        (SELECT COALESCE(EXTRACT(EPOCH FROM clock_timestamp() - MIN(since)), 0) \
                                ::FLOAT8 \
                         FROM (SELECT xact_start AS since FROM pg_stat_activity \
                               WHERE backend_xid IS NOT NULL AND pid <> pg_backend_pid() \
                               UNION ALL SELECT prepared FROM pg_prepared_xacts) w) AS oldest",
            ))
            .fetch_one(&mut *tx)
            .await?;
            let consumers = stmt::query(&self.sql(
                "SELECT c.consumer_id, p.pending, \
                        COALESCE(EXTRACT(EPOCH FROM clock_timestamp() - o.occurred_at), 0) \
                            ::FLOAT8 AS age \
                 FROM {{S}}.outbox_consumers c \
                 CROSS JOIN LATERAL (SELECT COUNT(*) AS pending FROM ( \
                     SELECT 1 FROM {{S}}.outbox_events e \
                     WHERE (e.tx_xid, e.outbox_id) > \
                           (COALESCE(c.last_tx_xid, '0'::xid8), \
                            COALESCE(c.last_outbox_id, '00000000-0000-0000-0000-000000000000')) \
                     LIMIT $1) capped) p \
                 LEFT JOIN LATERAL ( \
                     SELECT e.occurred_at FROM {{S}}.outbox_events e \
                     WHERE (e.tx_xid, e.outbox_id) > \
                           (COALESCE(c.last_tx_xid, '0'::xid8), \
                            COALESCE(c.last_outbox_id, '00000000-0000-0000-0000-000000000000')) \
                     ORDER BY e.tx_xid, e.outbox_id LIMIT 1) o ON TRUE \
                 ORDER BY c.consumer_id LIMIT $2",
            ))
            .bind(MAX_COUNTED_PENDING_EVENTS)
            .bind(MAX_REPORTED_CONSUMERS)
            .fetch_all(&mut *tx)
            .await?;
            tx.commit().await?;
            Ok(OperationalStats {
                sweep_failures: totals.try_get("sweep_failures")?,
                risk_dead_letters: totals.try_get("dead_letters")?,
                oldest_write_transaction_secs: totals.try_get("oldest")?,
                consumers: consumers
                    .iter()
                    .map(|row| {
                        Ok(ConsumerLag {
                            consumer_id: row.try_get("consumer_id")?,
                            pending_events: row.try_get("pending")?,
                            oldest_pending_secs: row.try_get("age")?,
                        })
                    })
                    .collect::<std::result::Result<_, sqlx::Error>>()?,
            })
        })
        .await
    }
}
