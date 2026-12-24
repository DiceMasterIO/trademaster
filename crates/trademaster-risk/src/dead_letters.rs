//! Events the risk engine gave up on, and the retention of everything it stores.

use crate::engine::{Relevant, RiskEngine, TransferRules, map_err};
use crate::events::RiskEvent;
use crate::rules::{ContextTags, RiskFlag};
use chrono::{DateTime, Duration, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sqlx::postgres::PgRow;
use sqlx::{Postgres, Row, Transaction};
use trademaster_domain::ids::uuid_v7_at;
use trademaster_domain::{EconomyError, RealmId, Result};
use trademaster_pg::outbox::decode_event;
use trademaster_pg::{OutboxCursor, TxResult, stmt};
use uuid::Uuid;

/// Most dead letters listed at once.
const MAX_LISTED: i64 = 500;
/// Rows deleted per kind and housekeeping run.
const PRUNE_BATCH: i64 = 1_000;

/// An event a risk consumer could not process and set aside (`ledger.risk_dead_letters`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RiskDeadLetter {
    /// Pass to [`RiskEngine::retry_dead_letter`].
    pub dead_letter_id: Uuid,
    /// Consumer that gave up on the event.
    pub consumer_id: String,
    /// Outbox row of the event, which may have been pruned since.
    pub outbox_id: Uuid,
    /// Realm of the event, as stored.
    pub realm_id: String,
    /// Event type, as stored; possibly one this release does not know.
    pub event_type: String,
    /// When the event happened.
    pub occurred_at: DateTime<Utc>,
    /// Full event payload.
    pub payload: Value,
    /// Why the event could not be processed, as of the last attempt.
    pub error: String,
    /// When it was set aside.
    pub recorded_at: DateTime<Utc>,
    /// How often it was retried.
    pub retries: i32,
    /// When it was last retried.
    pub last_retried_at: Option<DateTime<Utc>>,
    /// When a retry processed it.
    pub resolved_at: Option<DateTime<Utc>>,
}

impl RiskEngine {
    pub(crate) async fn record_dead_letter(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        consumer_id: &str,
        cursor: &OutboxCursor,
        reason: &str,
        now: DateTime<Utc>,
    ) -> TxResult<()> {
        tracing::error!(
            consumer = consumer_id, outbox_id = %cursor.outbox_id, reason,
            "risk event was not or not completely evaluated and was set aside"
        );
        stmt::query(&self.sql(
            "INSERT INTO {{S}}.risk_dead_letters \
             (dead_letter_id, consumer_id, outbox_id, schema_version, occurred_at, realm_id, \
              event_type, aggregate_type, aggregate_id, payload, error, recorded_at) \
             SELECT $5, $1, outbox_id, schema_version, occurred_at, realm_id, \
                    event_type, aggregate_type, aggregate_id, payload, $3, $4 \
             FROM {{S}}.outbox_events WHERE outbox_id = $2 \
             ON CONFLICT (consumer_id, outbox_id) DO UPDATE \
             SET error = EXCLUDED.error, recorded_at = EXCLUDED.recorded_at, resolved_at = NULL",
        ))
        .bind(consumer_id)
        .bind(cursor.outbox_id)
        .bind(reason)
        .bind(now)
        .bind(uuid_v7_at(now))
        .execute(&mut **tx)
        .await?;
        Ok(())
    }

    /// Lists events that could not be processed, newest first. Those a retry has resolved are
    /// kept for [`dead_letter_retention_days`](crate::RiskConfig::dead_letter_retention_days) and listed on request.
    pub async fn list_dead_letters(
        &self,
        include_resolved: bool,
        limit: i64,
    ) -> Result<Vec<RiskDeadLetter>> {
        let (mut tx, _) = self.economy.begin_read_tx().await?;
        let rows = stmt::query(&self.sql(
            "SELECT dead_letter_id, consumer_id, outbox_id, realm_id, event_type, occurred_at, payload, \
                    error, recorded_at, retries, last_retried_at, resolved_at \
             FROM {{S}}.risk_dead_letters WHERE $1 OR resolved_at IS NULL \
             ORDER BY recorded_at DESC, dead_letter_id DESC LIMIT $2",
        ))
        .bind(include_resolved)
        .bind(limit.clamp(1, MAX_LISTED))
        .fetch_all(&mut *tx)
        .await
        .map_err(map_err)?;
        tx.commit().await.map_err(map_err)?;
        rows.iter()
            .map(|r| decode_dead_letter(r).map_err(map_err))
            .collect()
    }

    /// Counts the unresolved dead letters of one consumer, or of all. Anything above zero needs
    /// an operator: those events were not evaluated, or not completely.
    pub async fn count_dead_letters(&self, consumer_id: Option<&str>) -> Result<i64> {
        let (mut tx, _) = self.economy.begin_read_tx().await?;
        let open = stmt::query_scalar(&self.sql(
            "SELECT count(*) FROM {{S}}.risk_dead_letters \
             WHERE resolved_at IS NULL AND ($1::TEXT IS NULL OR consumer_id = $1)",
        ))
        .bind(consumer_id)
        .fetch_one(&mut *tx)
        .await
        .map_err(map_err)?;
        tx.commit().await.map_err(map_err)?;
        Ok(open)
    }

    /// Evaluates the event of a dead letter again, for example after the cause was fixed or a
    /// newer release was installed, and returns the flags it raises.
    ///
    /// The event is judged like any other, as of the time it happened, and never raises a flag
    /// twice: retrying a resolved dead letter does nothing. Transfers are related to each other
    /// for two days only, so a late retry may miss the rules that depend on earlier transfers.
    ///
    /// # Errors
    /// [`EconomyError::NotFound`] for an unknown id. When the event fails again, its error is
    /// returned and recorded, and the dead letter stays.
    pub async fn retry_dead_letter(&self, dead_letter_id: Uuid) -> Result<Vec<RiskFlag>> {
        self.retry_dead_letter_with_context(dead_letter_id, |_, _| ContextTags::default())
            .await
    }

    /// Like [`Self::retry_dead_letter`] with context tags, see
    /// [`Self::poll_outbox_with_context`].
    pub async fn retry_dead_letter_with_context<F>(
        &self,
        dead_letter_id: Uuid,
        context_resolver: F,
    ) -> Result<Vec<RiskFlag>>
    where
        F: FnOnce(&RealmId, &[String]) -> ContextTags,
    {
        let Ok(flags) = self
            .retry_dead_letter_fallible(dead_letter_id, |realm, involved| {
                Ok::<_, std::convert::Infallible>(context_resolver(realm, involved))
            })
            .await?;
        Ok(flags)
    }

    /// Like [`Self::retry_dead_letter_with_context`] for a resolver that can fail. Its error is
    /// returned as the inner one and leaves the dead letter untouched.
    pub async fn retry_dead_letter_fallible<F, E>(
        &self,
        dead_letter_id: Uuid,
        context_resolver: F,
    ) -> Result<std::result::Result<Vec<RiskFlag>, E>>
    where
        F: FnOnce(&RealmId, &[String]) -> std::result::Result<ContextTags, E>,
    {
        self.config.validate()?;
        let select = "SELECT consumer_id, resolved_at, outbox_id, schema_version, occurred_at, \
                             realm_id, event_type, aggregate_type, aggregate_id, payload \
                      FROM {{S}}.risk_dead_letters WHERE dead_letter_id = $1";
        let (mut tx, _) = self.economy.begin_read_tx().await?;
        let row = stmt::query(&self.sql(select))
            .bind(dead_letter_id)
            .fetch_optional(&mut *tx)
            .await
            .map_err(map_err)?
            .ok_or_else(|| EconomyError::NotFound {
                entity_type: "risk_dead_letter".to_string(),
                entity_id: dead_letter_id.to_string(),
            })?;
        tx.commit().await.map_err(map_err)?;
        let consumer_id: String = row.try_get("consumer_id").map_err(map_err)?;

        let read = decode_event(&row)
            .map_err(EconomyError::from)
            .and_then(|event| Ok((RiskEvent::parse(&event)?, event)));
        let relevant = match read {
            Ok((Some(parsed), event)) => {
                let tags = match &parsed {
                    RiskEvent::Rollback { .. } => ContextTags::default(),
                    parsed => match context_resolver(&event.realm_id, &parsed.involved()) {
                        Ok(tags) => tags,
                        Err(err) => return Ok(Err(err)),
                    },
                };
                Some((Relevant { event, parsed }, tags))
            }
            Ok((None, _)) => None,
            Err(err) => return Err(self.record_failed_retry(dead_letter_id, err).await),
        };

        let (consumer_id, relevant) = (&consumer_id, &relevant);
        let outcome = self
            .economy
            .execute_with_retries(|_| async move {
                let (mut tx, now) = self.economy.begin_tx().await?;
                // Whoever gets the row first evaluates the event; the others find it resolved.
                let open = stmt::query(&self.sql(
                    "UPDATE {{S}}.risk_dead_letters \
                     SET resolved_at = $2, last_retried_at = $2, retries = retries + 1 \
                     WHERE dead_letter_id = $1 AND resolved_at IS NULL",
                ))
                .bind(dead_letter_id)
                .bind(now)
                .execute(&mut *tx)
                .await?
                .rows_affected()
                    > 0;
                let flags = match relevant {
                    Some((relevant, tags)) if open => {
                        self.evaluate(&mut tx, consumer_id, relevant, tags, TransferRules::Apply)
                            .await?
                    }
                    _ => Vec::new(),
                };
                tx.commit().await?;
                Ok(flags)
            })
            .await;
        match outcome {
            Err(err) if !err.is_retryable() => {
                Err(self.record_failed_retry(dead_letter_id, err).await)
            }
            other => other.map(Ok),
        }
    }

    /// Notes why a retry failed. Returns the error to report: the original one, also when the
    /// note could not be written.
    async fn record_failed_retry(&self, dead_letter_id: Uuid, err: EconomyError) -> EconomyError {
        let reason = &err.to_string();
        let noted = self
            .economy
            .execute_with_retries(|_| async move {
                let (mut tx, now) = self.economy.begin_tx().await?;
                stmt::query(&self.sql(
                    "UPDATE {{S}}.risk_dead_letters \
                     SET error = $2, last_retried_at = $3, retries = retries + 1 \
                     WHERE dead_letter_id = $1 AND resolved_at IS NULL",
                ))
                .bind(dead_letter_id)
                .bind(reason)
                .bind(now)
                .execute(&mut *tx)
                .await?;
                tx.commit().await?;
                Ok(())
            })
            .await;
        if let Err(cause) = noted {
            tracing::warn!(%dead_letter_id, error = %cause, "could not record a failed retry");
        }
        err
    }

    /// Deletes what nobody needs any more, at most every few minutes per engine.
    pub(crate) async fn housekeeping_in_tx(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        now: DateTime<Utc>,
    ) -> TxResult<()> {
        let resolved_letters = now - Duration::days(self.config.dead_letter_retention_days);
        let resolved_flags = now - Duration::days(self.config.resolved_flag_retention_days);
        // Skips matter for as long as the outbox can deliver the event again.
        for (what, cutoff, sql) in [
            (
                "resolved dead letters",
                resolved_letters,
                "DELETE FROM {{S}}.risk_dead_letters WHERE dead_letter_id IN ( \
                     SELECT dead_letter_id FROM {{S}}.risk_dead_letters \
                     WHERE resolved_at < $1 ORDER BY resolved_at LIMIT $2 FOR UPDATE SKIP LOCKED)",
            ),
            (
                "resolved flags",
                resolved_flags,
                "DELETE FROM {{S}}.risk_flags WHERE flag_id IN ( \
                     SELECT flag_id FROM {{S}}.risk_flags \
                     WHERE status IN ('dismissed', 'confirmed') AND resolved_at < $1 \
                     ORDER BY resolved_at LIMIT $2 FOR UPDATE SKIP LOCKED)",
            ),
            (
                "timeout records",
                resolved_letters,
                "DELETE FROM {{S}}.risk_event_timeouts WHERE (consumer_id, outbox_id) IN ( \
                     SELECT consumer_id, outbox_id FROM {{S}}.risk_event_timeouts \
                     WHERE last_at < $1 LIMIT $2 FOR UPDATE SKIP LOCKED)",
            ),
            (
                "watermarks of migrated consumers",
                now,
                "DELETE FROM {{S}}.risk_consumer_watermarks w \
                 WHERE $1::TIMESTAMPTZ IS NOT NULL AND $2 > 0 \
                   AND (NOT EXISTS (SELECT 1 FROM {{S}}.outbox_events o \
                                    WHERE o.occurred_at <= w.judged_until) \
                        OR NOT EXISTS (SELECT 1 FROM {{S}}.outbox_consumers c \
                                       WHERE c.consumer_id = w.consumer_id))",
            ),
            (
                "skips of migrated consumers",
                now,
                "DELETE FROM {{S}}.risk_consumer_skips WHERE (consumer_id, outbox_id) IN ( \
                     SELECT s.consumer_id, s.outbox_id FROM {{S}}.risk_consumer_skips s \
                     WHERE $1::TIMESTAMPTZ IS NOT NULL \
                       AND (NOT EXISTS (SELECT 1 FROM {{S}}.outbox_events o \
                                        WHERE o.outbox_id = s.outbox_id) \
                            OR NOT EXISTS (SELECT 1 FROM {{S}}.outbox_consumers c \
                                           WHERE c.consumer_id = s.consumer_id)) \
                     LIMIT $2 FOR UPDATE SKIP LOCKED)",
            ),
        ] {
            let pruned = stmt::query(&self.sql(sql))
                .bind(cutoff)
                .bind(PRUNE_BATCH)
                .execute(&mut **tx)
                .await?
                .rows_affected();
            if pruned > 0 {
                tracing::info!(pruned, what, "deleted risk data past its retention");
            }
        }
        Ok(())
    }
}

fn decode_dead_letter(r: &PgRow) -> std::result::Result<RiskDeadLetter, sqlx::Error> {
    Ok(RiskDeadLetter {
        dead_letter_id: r.try_get("dead_letter_id")?,
        consumer_id: r.try_get("consumer_id")?,
        outbox_id: r.try_get("outbox_id")?,
        realm_id: r.try_get("realm_id")?,
        event_type: r.try_get("event_type")?,
        occurred_at: r.try_get("occurred_at")?,
        payload: r.try_get("payload")?,
        error: r.try_get("error")?,
        recorded_at: r.try_get("recorded_at")?,
        retries: r.try_get("retries")?,
        last_retried_at: r.try_get("last_retried_at")?,
        resolved_at: r.try_get("resolved_at")?,
    })
}
