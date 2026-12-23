//! Pruning of short-retention rows in independently committed batches.

use crate::PgEconomy;
use crate::internal::{TxFailure, TxResult};
use crate::migrate::advisory_lock_key;
use crate::stmt::{self, SqlText};
use chrono::{DateTime, Utc};
use sqlx::{Postgres, Transaction};
use trademaster_domain::Result;

/// Rows deleted per transaction. The victims are picked in a materialized CTE because a
/// plain subquery with `LIMIT ... SKIP LOCKED` may be re-executed and exceed the limit.
const PRUNE_BATCH: i64 = 10_000;

/// A table's pruning rule. `$1` is the cutoff and `$2` the batch size.
pub(crate) struct PruneStep {
    pub name: &'static str,
    pub cutoff: DateTime<Utc>,
    sql: &'static str,
}

impl PruneStep {
    pub(crate) const OUTBOX_EVENTS: &str = "prune_outbox_events";

    pub(crate) fn idempotency_keys(now: DateTime<Utc>) -> Self {
        Self {
            name: "prune_idempotency_keys",
            cutoff: now,
            sql: "WITH v AS MATERIALIZED (SELECT realm_id, idempotency_key FROM {{S}}.idempotency_keys \
                         WHERE expires_at <= $1 ORDER BY expires_at \
                         LIMIT $2 FOR UPDATE SKIP LOCKED) \
                  DELETE FROM {{S}}.idempotency_keys d USING v \
                  WHERE d.realm_id = v.realm_id AND d.idempotency_key = v.idempotency_key",
        }
    }

    pub(crate) fn rejected_attempts(cutoff: DateTime<Utc>) -> Self {
        Self {
            name: "prune_rejected_attempts",
            cutoff,
            sql: "WITH v AS MATERIALIZED ( \
                      SELECT attempt_id FROM {{S}}.rejected_attempts \
                      WHERE occurred_at < $1 ORDER BY occurred_at \
                      LIMIT $2 FOR UPDATE SKIP LOCKED) \
                  DELETE FROM {{S}}.rejected_attempts d USING v \
                  WHERE d.attempt_id = v.attempt_id",
        }
    }

    /// Keeps whatever any registered consumer, or a risk consumer still on the timestamp
    /// cursor of `risk_consumer_state`, has not processed.
    pub(crate) fn outbox_events(cutoff: DateTime<Utc>) -> Self {
        Self {
            name: Self::OUTBOX_EVENTS,
            cutoff,
            sql: "WITH v AS MATERIALIZED ( \
                      SELECT o.outbox_id FROM {{S}}.outbox_events o \
                      WHERE o.occurred_at < $1 \
                        AND NOT EXISTS (SELECT 1 FROM {{S}}.outbox_consumers c \
                                        WHERE c.last_tx_xid IS NULL \
                                           OR (o.tx_xid, o.outbox_id) > (c.last_tx_xid, c.last_outbox_id)) \
                        AND NOT EXISTS (SELECT 1 FROM {{S}}.risk_consumer_state r \
                                        WHERE r.last_occurred_at IS NULL \
                                           OR (o.occurred_at, o.outbox_id) > (r.last_occurred_at, r.last_outbox_id)) \
                      ORDER BY o.occurred_at \
                      LIMIT $2 FOR UPDATE OF o SKIP LOCKED) \
                  DELETE FROM {{S}}.outbox_events d USING v \
                  WHERE d.outbox_id = v.outbox_id",
        }
    }

    /// An expired token is refused for that alone, so its row is no longer needed.
    pub(crate) fn used_prepared_tokens(cutoff: DateTime<Utc>) -> Self {
        Self {
            name: "prune_used_prepared_tokens",
            cutoff,
            sql: "WITH v AS MATERIALIZED ( \
                      SELECT token_id FROM {{S}}.used_prepared_tokens \
                      WHERE expires_at < $1 ORDER BY expires_at \
                      LIMIT $2 FOR UPDATE SKIP LOCKED) \
                  DELETE FROM {{S}}.used_prepared_tokens d USING v \
                  WHERE d.token_id = v.token_id",
        }
    }

    /// A row that is still due gets a new `next_attempt_at` whenever it fails, so an old one
    /// belongs to something that was resolved another way, such as a cancelled trade.
    pub(crate) fn stale_sweep_failures(cutoff: DateTime<Utc>) -> Self {
        Self {
            name: "prune_sweep_failures",
            cutoff,
            sql: "WITH v AS MATERIALIZED ( \
                      SELECT step, entity_id FROM {{S}}.sweep_failures \
                      WHERE next_attempt_at < $1 ORDER BY next_attempt_at \
                      LIMIT $2 FOR UPDATE SKIP LOCKED) \
                  DELETE FROM {{S}}.sweep_failures d USING v \
                  WHERE d.step = v.step AND d.entity_id = v.entity_id",
        }
    }

    /// Escaped keys contain no stray `:`, so the last three segments are always
    /// `kind:id:currency`.
    pub(crate) fn closed_escrow_accounts(cutoff: DateTime<Utc>) -> Self {
        Self {
            name: "prune_closed_escrow_accounts",
            cutoff,
            sql: "WITH v AS MATERIALIZED (SELECT c.account_key FROM {{S}}.currency_accounts c \
                         CROSS JOIN LATERAL regexp_match(c.account_key, \
                             ':(trade|auction_bid|auction_deposit|auction_payout):([0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}):[^:]*$') AS k(part) \
                         WHERE c.account_id = 'escrow' AND c.created_at < $1 AND c.balance = 0 \
                           AND CASE WHEN k.part[1] = 'trade' THEN EXISTS ( \
                                   SELECT 1 FROM {{S}}.trade_sessions t \
                                   WHERE t.trade_id = k.part[2]::UUID \
                                     AND t.status <> 'open' AND t.expires_at < $1) \
                               ELSE EXISTS ( \
                                   SELECT 1 FROM {{S}}.auction_listings a \
                                   WHERE a.listing_id = k.part[2]::UUID \
                                     AND a.status <> 'active' AND a.payout_status <> 'held' \
                                     AND a.closed_at < $1) \
                               END \
                         ORDER BY c.created_at \
                         LIMIT $2 FOR UPDATE OF c SKIP LOCKED) \
                  DELETE FROM {{S}}.currency_accounts d USING v \
                  WHERE d.account_key = v.account_key AND d.balance = 0",
        }
    }
}

impl PgEconomy {
    /// Tries to become the only node running maintenance until `tx` ends.
    pub(crate) async fn try_maintenance_lock(
        &self,
        tx: &mut Transaction<'_, Postgres>,
    ) -> TxResult<bool> {
        Ok(stmt::query_scalar("SELECT pg_try_advisory_xact_lock($1)")
            .bind(advisory_lock_key(
                &self.config.schema,
                "singleton_maintenance",
            ))
            .fetch_one(&mut **tx)
            .await?)
    }

    /// Deletes everything `step` matches, one committed batch at a time, adding each batch to
    /// `pruned` so progress is known even when a later batch fails.
    pub(crate) async fn run_prune_step(&self, step: &PruneStep, pruned: &mut u64) -> Result<()> {
        let sql = self.sql(step.sql);
        loop {
            let deleted = self
                .execute_with_retries(|_| self.prune_batch(&sql, step.cutoff))
                .await?;
            *pruned += deleted;
            if deleted < PRUNE_BATCH.unsigned_abs() {
                return Ok(());
            }
        }
    }

    async fn prune_batch(&self, sql: &SqlText, cutoff: DateTime<Utc>) -> TxResult<u64> {
        let (mut tx, _) = self.begin_maintenance_tx().await?;
        if !self.try_maintenance_lock(&mut tx).await? {
            // Another node took over; it prunes the same rows.
            tx.commit().await?;
            return Ok(0);
        }
        let deleted = stmt::query(sql)
            .bind(cutoff)
            .bind(PRUNE_BATCH)
            .execute(&mut *tx)
            .await
            .map(|done| done.rows_affected())
            .map_err(TxFailure::from);
        Self::finish_tx(tx, deleted).await
    }
}
