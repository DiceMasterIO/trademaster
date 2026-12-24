//! Background sweepers that complete due rows one by one, isolating failures, and singleton maintenance jobs
//! coordinated via `pg_try_advisory_xact_lock`.

use crate::PgEconomy;
use crate::auction::AUCTION_COLUMNS;
use crate::internal::{MarketGate, TRADE_COLUMNS, TxResult};
use crate::retention::PruneStep;
use crate::stmt;
use chrono::{DateTime, Duration, Utc};
use serde::{Deserialize, Serialize};
use serde_json::json;
use sqlx::postgres::PgRow;
use sqlx::{Postgres, Row, Transaction};
use trademaster_domain::{
    AccountId, CorrelationId, EconomyError, EntityRef, EntityType, EventSource, EventType,
    InstanceId, RealmId, Result, TradeStatus, TxId,
};
use uuid::Uuid;

/// Summary returned by singleton maintenance (`maintain_singleton`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct MaintenanceReport {
    /// True if this node acquired the advisory lock; false if another worker held it.
    pub acquired_lock: bool,
    /// Number of newly created weekly partitions.
    pub partitions_created: i32,
    /// Number of expired idempotency rows pruned.
    pub idempotency_keys_pruned: u64,
    /// Number of `rejected_attempts` rows past their retention pruned.
    #[serde(default)]
    pub rejected_attempts_pruned: u64,
    /// Number of `outbox_events` rows past their retention and fully consumed pruned.
    #[serde(default)]
    pub outbox_events_pruned: u64,
    /// Number of empty escrow accounts of closed trades and listings pruned.
    #[serde(default)]
    pub escrow_accounts_pruned: u64,
    /// Number of `sweep_failures` rows pruned because nothing has retried them for a month.
    #[serde(default)]
    pub sweep_failures_pruned: u64,
    /// Number of `used_prepared_tokens` rows pruned an hour after their token expired.
    #[serde(default)]
    pub used_tokens_pruned: u64,
    /// Number of interrupted erasures completed.
    #[serde(default)]
    pub erasures_completed: u64,
    /// Steps that failed. The other steps ran regardless.
    #[serde(default)]
    pub step_errors: Vec<MaintenanceStepError>,
}

impl MaintenanceReport {
    fn record_error(&mut self, step: &str, error: EconomyError) {
        push_step_error(&mut self.step_errors, step, error);
    }
}

/// A maintenance step that failed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MaintenanceStepError {
    /// Step name, for example `prune_outbox_events` or `create_partition:<table>`.
    pub step: String,
    /// Why it failed.
    pub error: EconomyError,
}

/// Most rows one sweep lets fail before leaving the rest to the next run, so that a long series
/// of lock timeouts cannot occupy a worker for hours. Failed rows are not first in line then.
const MAX_FAILURES_PER_RUN: usize = 100;
/// Due rows looked up at a time.
const SWEEP_PAGE: usize = 500;
/// Most rows [`SweeperOps::failures`] returns at once.
const MAX_LISTED_FAILURES: i64 = 1_000;
/// Delay before a failed row is tried again; doubles with every further failure.
const FIRST_RETRY_SECS: f64 = 30.0;
const MAX_RETRY_SECS: f64 = 6.0 * 3_600.0;

/// Outcome of [`SweeperOps::sweep_all`], per kind of row.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SweepSummary {
    /// Overdue P2P trades released.
    pub trades: SweepStepReport,
    /// Ended auction listings settled.
    pub auctions: SweepStepReport,
    /// Held auction payouts released.
    pub payouts: SweepStepReport,
    /// Expired custom item locks cleared.
    pub locks: SweepStepReport,
    /// Partition creation and pruning.
    pub maintenance: MaintenanceReport,
    /// Set when maintenance could not run at all.
    pub maintenance_error: Option<EconomyError>,
}

impl SweepSummary {
    /// Returns `true` when nothing failed.
    pub fn is_ok(&self) -> bool {
        [&self.trades, &self.auctions, &self.payouts, &self.locks]
            .iter()
            .all(|step| step.is_ok())
            && self.maintenance.step_errors.is_empty()
            && self.maintenance_error.is_none()
    }
}

/// Outcome of sweeping one kind of row.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SweepStepReport {
    /// Rows completed.
    pub completed: usize,
    /// Rows that failed. They are unchanged and will be retried.
    pub failures: Vec<SweepFailure>,
    /// Set when the sweep stopped early, for example because the database became unreachable.
    pub error: Option<EconomyError>,
}

impl SweepStepReport {
    /// Returns `true` when every due row was completed.
    pub fn is_ok(&self) -> bool {
        self.failures.is_empty() && self.error.is_none()
    }

    fn aborted(mut self, step: SweepStep, error: EconomyError) -> Self {
        tracing::error!(step = step.as_str(), error = %error, "sweep stopped early");
        self.error = Some(error);
        self
    }

    fn into_count(self) -> Result<usize> {
        match self.error {
            Some(err) => Err(err),
            None => Ok(self.completed),
        }
    }
}

/// A row that failed in earlier sweeps and has not completed since.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecordedSweepFailure {
    /// Sweep that failed: `trades`, `auctions`, `payouts`, or `locks`.
    pub step: String,
    /// Realm of the row.
    pub realm_id: String,
    /// Trade, listing, or item instance ID.
    pub entity_id: String,
    /// Failures so far.
    pub attempts: i32,
    /// Error code of the latest failure.
    pub error_code: String,
    /// When it first failed.
    pub first_failed_at: DateTime<Utc>,
    /// Earliest time a sweep tries it again.
    pub next_attempt_at: DateTime<Utc>,
}

/// A row a sweep could not complete.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SweepFailure {
    /// Realm of the row.
    pub realm_id: String,
    /// Trade, listing, or item instance ID.
    pub entity_id: String,
    /// Why it failed this time.
    pub error: EconomyError,
    /// How often it has failed so far.
    pub attempts: i32,
    /// Earliest time a later sweep tries it again.
    pub next_attempt_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SweepStep {
    Trades,
    Auctions,
    Payouts,
    Locks,
}

impl SweepStep {
    const fn as_str(self) -> &'static str {
        match self {
            Self::Trades => "trades",
            Self::Auctions => "auctions",
            Self::Payouts => "payouts",
            Self::Locks => "locks",
        }
    }

    const fn action(self) -> &'static str {
        match self {
            Self::Trades => "sweep_expired_trades",
            Self::Auctions => "sweep_expired_auctions",
            Self::Payouts => "sweep_due_auction_payouts",
            Self::Locks => "sweep_expired_locks",
        }
    }

    const fn entity_type(self) -> EntityType {
        match self {
            Self::Trades => EntityType::Trade,
            Self::Auctions | Self::Payouts => EntityType::Listing,
            Self::Locks => EntityType::Item,
        }
    }

    /// Selects `(id, realm_id, due_at)` of every row due at `$1`.
    const fn due_sql(self) -> &'static str {
        match self {
            Self::Trades => {
                "SELECT trade_id AS id, realm_id, expires_at AS due_at FROM {{S}}.trade_sessions \
                 WHERE status = 'open' AND expires_at <= $1"
            }
            Self::Auctions => {
                "SELECT a.listing_id AS id, a.realm_id, a.expires_at AS due_at \
                 FROM {{S}}.auction_listings a \
                 WHERE a.status = 'active' AND a.expires_at <= $1 \
                   AND NOT EXISTS (SELECT 1 FROM {{S}}.circuit_breakers b \
                                   WHERE b.realm_id = a.realm_id AND b.auctions_paused_reason IS NOT NULL)"
            }
            Self::Payouts => {
                "SELECT a.listing_id AS id, a.realm_id, a.payout_hold_until AS due_at \
                 FROM {{S}}.auction_listings a \
                 WHERE a.status = 'sold' AND a.payout_status = 'held' AND a.payout_hold_until <= $1 \
                   AND NOT EXISTS (SELECT 1 FROM {{S}}.circuit_breakers b \
                                   WHERE b.realm_id = a.realm_id AND b.auctions_paused_reason IS NOT NULL)"
            }
            Self::Locks => {
                "SELECT instance_id AS id, realm_id, lock_expires_at AS due_at \
                 FROM {{S}}.item_instances \
                 WHERE lock_kind IS NOT NULL AND lock_kind NOT IN ('trade', 'auction') \
                   AND lock_expires_at IS NOT NULL AND lock_expires_at <= $1"
            }
        }
    }
}

/// A row that was due when it was looked up.
struct DueRow {
    id: Uuid,
    realm_id: String,
    due_at: DateTime<Utc>,
    /// Has an entry in `sweep_failures` to remove once it completes.
    failed_before: bool,
}

/// Background worker operations surface (`economy.sweeper()`).
pub struct SweeperOps<'a> {
    pub(crate) engine: &'a PgEconomy,
}

impl SweeperOps<'_> {
    /// Runs every sweep and then singleton maintenance, whatever fails on the way.
    ///
    /// Each kind of row gets up to `batch_size` completions. Check [`SweepSummary::is_ok`]:
    /// failures are part of the result, not an `Err`.
    pub async fn sweep_all(&self, batch_size: i64) -> SweepSummary {
        let trades = self.sweep(SweepStep::Trades, batch_size).await;
        let auctions = self.sweep(SweepStep::Auctions, batch_size).await;
        let payouts = self.sweep(SweepStep::Payouts, batch_size).await;
        let locks = self.sweep_locks(batch_size).await;
        let (maintenance, maintenance_error) = match self.maintain_singleton().await {
            Ok(report) => (report, None),
            Err(err) => {
                tracing::error!(error = %err, "maintenance failed");
                (MaintenanceReport::default(), Some(err))
            }
        };
        SweepSummary {
            trades,
            auctions,
            payouts,
            locks,
            maintenance,
            maintenance_error,
        }
    }

    /// Lists up to `limit` (1 to 1000) rows that are still failing, longest failing first.
    /// Error details are in the rows' rejected attempts.
    pub async fn failures(&self, limit: i64) -> Result<Vec<RecordedSweepFailure>> {
        self.engine
            .execute_with_retries(|_| async move {
                let (mut tx, _) = self.engine.begin_read_tx().await?;
                let rows = stmt::query(&self.engine.sql(
                    "SELECT step, realm_id, entity_id, attempts, error_code, first_failed_at, \
                            next_attempt_at \
                     FROM {{S}}.sweep_failures ORDER BY first_failed_at, entity_id LIMIT $1",
                ))
                .bind(limit.clamp(1, MAX_LISTED_FAILURES))
                .fetch_all(&mut *tx)
                .await?;
                tx.commit().await?;
                rows.iter()
                    .map(|row| {
                        Ok(RecordedSweepFailure {
                            step: row.try_get("step")?,
                            realm_id: row.try_get("realm_id")?,
                            entity_id: row.try_get::<Uuid, _>("entity_id")?.to_string(),
                            attempts: row.try_get("attempts")?,
                            error_code: row.try_get("error_code")?,
                            first_failed_at: row.try_get("first_failed_at")?,
                            next_attempt_at: row.try_get("next_attempt_at")?,
                        })
                    })
                    .collect()
            })
            .await
    }

    /// Expires up to `batch_size` overdue open P2P trades, returning how many.
    ///
    /// Like every sweep it completes each row in a short transaction of its own, oldest deadline
    /// first, and several nodes may run it at once. A row that fails is left untouched, logged,
    /// recorded as a rejected attempt, and retried by later runs after a growing delay; it never
    /// blocks the others. Use [`Self::sweep_all`] to see failures.
    pub async fn sweep_expired_trades(&self, batch_size: i64) -> Result<usize> {
        self.sweep(SweepStep::Trades, batch_size).await.into_count()
    }

    /// Settles up to `batch_size` auction listings whose deadline has passed, returning how many:
    /// sells to the highest bidder (honoring payout holds), or returns the item and forfeits the
    /// deposit when nobody bid. Realms with paused auctions are skipped.
    ///
    /// Failing rows are handled as in [`Self::sweep_expired_trades`].
    pub async fn sweep_expired_auctions(&self, batch_size: i64) -> Result<usize> {
        self.sweep(SweepStep::Auctions, batch_size)
            .await
            .into_count()
    }

    /// Releases up to `batch_size` held auction payouts whose hold is over, returning how many.
    /// Realms with paused auctions are skipped.
    ///
    /// Failing rows are handled as in [`Self::sweep_expired_trades`].
    pub async fn sweep_due_auction_payouts(&self, batch_size: i64) -> Result<usize> {
        self.sweep(SweepStep::Payouts, batch_size)
            .await
            .into_count()
    }

    /// Clears up to `batch_size` expired custom item locks, returning how many, and emits
    /// `ItemUnlocked` (`reason_code = "lock_expired"`) for each.
    ///
    /// Failing rows are handled as in [`Self::sweep_expired_trades`].
    pub async fn sweep_expired_locks(&self, batch_size: i64) -> Result<u64> {
        let count = self.sweep_locks(batch_size).await.into_count()?;
        Ok(u64::try_from(count).unwrap_or(u64::MAX))
    }

    /// Clears locks in one transaction, which is much cheaper, and falls back to one per lock
    /// when any of them cannot be cleared.
    async fn sweep_locks(&self, batch_size: i64) -> SweepStepReport {
        let corr = self.engine.new_correlation_id();
        let batch = self
            .engine
            .execute_with_retries(|_| async move {
                let (mut tx, now) = self.engine.begin_tx().await?;
                let cleared = self
                    .clear_locks_in_tx(&mut tx, None, batch_size.max(1), corr, now)
                    .await?;
                tx.commit().await?;
                Ok(cleared)
            })
            .await;
        match batch {
            Ok(completed) => SweepStepReport {
                completed,
                ..SweepStepReport::default()
            },
            Err(err) => {
                tracing::warn!(error = %err, "could not clear a batch of locks; clearing them one by one");
                self.sweep(SweepStep::Locks, batch_size).await
            }
        }
    }

    async fn clear_locks_in_tx(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        only: Option<Uuid>,
        limit: i64,
        corr: CorrelationId,
        now: DateTime<Utc>,
    ) -> TxResult<usize> {
        let only_clause = if only.is_some() {
            "i.instance_id = $3"
        } else {
            "$3::UUID IS NULL AND NOT EXISTS (SELECT 1 FROM {{S}}.sweep_failures f \
                 WHERE f.step = 'locks' AND f.entity_id = i.instance_id AND f.next_attempt_at > $1)"
        };
        let sql = self.engine.sql(
            &[
                "WITH expired AS ( \
                    SELECT i.instance_id, i.realm_id, i.account_id, i.lock_kind, i.lock_ref, i.lock_expires_at \
                    FROM {{S}}.item_instances i \
                    WHERE i.lock_kind IS NOT NULL AND i.lock_kind NOT IN ('trade', 'auction') \
                      AND i.lock_expires_at IS NOT NULL AND i.lock_expires_at <= $1 AND ",
                only_clause,
                " ORDER BY i.instance_id ASC \
                    FOR UPDATE OF i SKIP LOCKED \
                    LIMIT $2 \
                 ) \
                 UPDATE {{S}}.item_instances i \
                 SET lock_kind = NULL, lock_ref = NULL, lock_expires_at = NULL, version = version + 1 \
                 FROM expired e \
                 WHERE i.instance_id = e.instance_id \
                 RETURNING e.instance_id, e.realm_id, e.account_id, e.lock_kind, e.lock_ref, e.lock_expires_at",
            ]
            .concat(),
        );
        let rows = stmt::query(&sql)
            .bind(now)
            .bind(limit)
            .bind(only)
            .fetch_all(&mut **tx)
            .await?;

        let tx_id = TxId::new_v7(now);
        for row in &rows {
            let instance_id = InstanceId::from_uuid(row.try_get("instance_id")?);
            let realm_id = RealmId::from_stored(row.try_get::<String, _>("realm_id")?)?;
            let account_id = AccountId::from_stored(row.try_get::<String, _>("account_id")?)?;
            let old_kind: Option<String> = row.try_get("lock_kind")?;
            let old_ref: Option<String> = row.try_get("lock_ref")?;
            let old_exp: Option<DateTime<Utc>> = row.try_get("lock_expires_at")?;

            let owner_subj = self
                .engine
                .ensure_subject_in_tx(tx, &realm_id, &account_id, now)
                .await?;
            self.engine
                .append_event_in_tx(
                    tx,
                    &realm_id,
                    tx_id,
                    corr,
                    None,
                    None,
                    None,
                    None,
                    EventSource::ExpirySweeper,
                    EventType::ItemUnlocked,
                    Some("lock_expired"),
                    Some(json!({
                        "lock": {
                            "kind": old_kind,
                            "lock_ref": old_ref,
                            "expires_at": old_exp,
                        }
                    })),
                    Some(json!({ "lock": null })),
                    &[
                        EntityRef::new(EntityType::Item, instance_id.to_string()),
                        EntityRef::new(EntityType::Account, owner_subj.to_string()),
                    ],
                    now,
                )
                .await?;
        }
        Ok(rows.len())
    }

    /// Completes due rows of `step`, oldest first, until `batch_size` succeeded. Rows are found
    /// without locks and each is locked and checked again in its own transaction.
    async fn sweep(&self, step: SweepStep, batch_size: i64) -> SweepStepReport {
        let limit = usize::try_from(batch_size.max(1)).unwrap_or(usize::MAX);
        let mut report = SweepStepReport::default();
        let mut after = None;
        'pages: while report.completed < limit {
            let page = (limit - report.completed).min(SWEEP_PAGE);
            let rows = match self.due_rows(step, after, page).await {
                Ok(rows) => rows,
                Err(err) => return report.aborted(step, err),
            };
            let Some(last) = rows.last() else { break };
            after = Some((last.due_at, last.id));
            let last_page = rows.len() < page;

            for row in rows {
                if report.failures.len() >= MAX_FAILURES_PER_RUN {
                    break 'pages;
                }
                let corr = self.engine.new_correlation_id();
                let row = &row;
                let outcome = self
                    .engine
                    .execute_in_background(|_| self.complete_row(step, row, corr))
                    .await;
                match outcome {
                    Ok(true) => report.completed += 1,
                    Ok(false) => {}
                    Err(err) => match self.record_failure(step, row, corr, err).await {
                        Ok(failure) => report.failures.push(failure),
                        // Without the database every remaining row would only time out too.
                        Err(err) => return report.aborted(step, err),
                    },
                }
            }
            if last_page {
                break;
            }
        }
        report
    }

    async fn due_rows(
        &self,
        step: SweepStep,
        after: Option<(DateTime<Utc>, Uuid)>,
        limit: usize,
    ) -> Result<Vec<DueRow>> {
        let sql = self.engine.sql(
            &[
                "SELECT d.id, d.realm_id, d.due_at, f.attempts IS NOT NULL AS failed_before FROM (",
                step.due_sql(),
                ") d LEFT JOIN {{S}}.sweep_failures f ON f.step = $2 AND f.entity_id = d.id \
                 WHERE (f.next_attempt_at IS NULL OR f.next_attempt_at <= $1) \
                   AND ($3::TIMESTAMPTZ IS NULL OR (d.due_at, d.id) > ($3, $4)) \
                 ORDER BY d.due_at, d.id LIMIT $5",
            ]
            .concat(),
        );
        let sql = &sql;
        self.engine
            .execute_in_background(|_| async move {
                let (mut tx, now) = self.engine.begin_read_tx().await?;
                let rows = stmt::query(sql)
                    .bind(now)
                    .bind(step.as_str())
                    .bind(after.map(|(due_at, _)| due_at))
                    .bind(after.map(|(_, id)| id))
                    .bind(i64::try_from(limit).unwrap_or(i64::MAX))
                    .fetch_all(&mut *tx)
                    .await?;
                tx.commit().await?;
                rows.iter()
                    .map(|r| {
                        Ok(DueRow {
                            id: r.try_get("id")?,
                            realm_id: r.try_get("realm_id")?,
                            due_at: r.try_get("due_at")?,
                            failed_before: r.try_get("failed_before")?,
                        })
                    })
                    .collect()
            })
            .await
    }

    /// Completes one due row. Returns `false` when it is no longer due, its realm is paused, or
    /// another worker has it.
    async fn complete_row(
        &self,
        step: SweepStep,
        row: &DueRow,
        corr: CorrelationId,
    ) -> TxResult<bool> {
        let engine = self.engine;
        let (mut tx, _) = engine.begin_tx().await?;
        if matches!(step, SweepStep::Auctions | SweepStep::Payouts) {
            let realm_id = RealmId::from_stored(&row.realm_id)?;
            if !engine
                .try_pass_gate_in_tx(&mut tx, &realm_id, MarketGate::Auctions)
                .await?
            {
                tx.commit().await?;
                return Ok(false);
            }
        }
        let now = engine.refresh_now(&mut tx).await?;

        let done = match step {
            SweepStep::Trades => {
                let sql = [
                    "SELECT ",
                    TRADE_COLUMNS,
                    " FROM {{S}}.trade_sessions \
                     WHERE trade_id = $1 AND status = 'open' AND expires_at <= $2 \
                     FOR UPDATE SKIP LOCKED",
                ]
                .concat();
                match self.lock_due_row(&mut tx, &sql, row.id, now).await? {
                    Some(found) => {
                        let trade = engine.hydrate_trade_offers_in_tx(&mut tx, &found).await?;
                        engine
                            .release_trade_in_tx(
                                &mut tx,
                                &trade,
                                TradeStatus::Expired,
                                EventType::TradeExpired,
                                EventSource::ExpirySweeper,
                                None,
                                TxId::new_v7(now),
                                corr,
                                None,
                                now,
                            )
                            .await?;
                        true
                    }
                    None => false,
                }
            }
            SweepStep::Auctions | SweepStep::Payouts => {
                let due = if step == SweepStep::Auctions {
                    "status = 'active' AND expires_at <= $2"
                } else {
                    "status = 'sold' AND payout_status = 'held' AND payout_hold_until <= $2"
                };
                let sql = [
                    "SELECT ",
                    AUCTION_COLUMNS,
                    " FROM {{S}}.auction_listings WHERE listing_id = $1 AND ",
                    due,
                    " FOR UPDATE SKIP LOCKED",
                ]
                .concat();
                match self.lock_due_row(&mut tx, &sql, row.id, now).await? {
                    Some(found) => {
                        let listing = engine.hydrate_auction_in_tx(&mut tx, &found).await?;
                        if step == SweepStep::Auctions {
                            engine
                                .settle_expired_auction_in_tx(&mut tx, listing, corr, now)
                                .await?;
                        } else {
                            engine
                                .release_auction_payout_in_tx(&mut tx, &listing, corr, now)
                                .await?;
                        }
                        true
                    }
                    None => false,
                }
            }
            SweepStep::Locks => {
                self.clear_locks_in_tx(&mut tx, Some(row.id), 1, corr, now)
                    .await?
                    > 0
            }
        };

        if done && row.failed_before {
            stmt::query(
                &engine.sql("DELETE FROM {{S}}.sweep_failures WHERE step = $1 AND entity_id = $2"),
            )
            .bind(step.as_str())
            .bind(row.id)
            .execute(&mut *tx)
            .await?;
        }
        tx.commit().await?;
        Ok(done)
    }

    async fn lock_due_row(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        sql: &str,
        id: Uuid,
        now: DateTime<Utc>,
    ) -> TxResult<Option<PgRow>> {
        Ok(stmt::query(&self.engine.sql(sql))
            .bind(id)
            .bind(now)
            .fetch_optional(&mut **tx)
            .await?)
    }

    /// Records that `row` failed and when it may be tried again.
    async fn record_failure(
        &self,
        step: SweepStep,
        row: &DueRow,
        corr: CorrelationId,
        error: EconomyError,
    ) -> Result<SweepFailure> {
        let error = &error;
        let (attempts, next_attempt_at) = self
            .engine
            .execute_with_retries(|_| async move {
                let (mut tx, now) = self.engine.begin_tx().await?;
                let recorded = stmt::query(&self.engine.sql(
                    "INSERT INTO {{S}}.sweep_failures AS f \
                         (step, entity_id, realm_id, attempts, error_code, first_failed_at, next_attempt_at) \
                     VALUES ($1, $2, $3, 1, $4, $5, $5 + make_interval(secs => $6)) \
                     ON CONFLICT (step, entity_id) DO UPDATE \
                     SET attempts = f.attempts + 1, \
                         error_code = EXCLUDED.error_code, \
                         next_attempt_at = $5 + make_interval( \
                             secs => LEAST($6 * power(2, LEAST(f.attempts, 30)), $7)) \
                     RETURNING attempts, next_attempt_at",
                ))
                .bind(step.as_str())
                .bind(row.id)
                .bind(&row.realm_id)
                .bind(error.code())
                .bind(now)
                .bind(FIRST_RETRY_SECS)
                .bind(MAX_RETRY_SECS)
                .fetch_one(&mut *tx)
                .await?;
                tx.commit().await?;
                Ok((
                    recorded.try_get::<i32, _>("attempts")?,
                    recorded.try_get::<DateTime<Utc>, _>("next_attempt_at")?,
                ))
            })
            .await?;
        tracing::error!(
            step = step.as_str(),
            realm_id = %row.realm_id,
            entity_id = %row.id,
            attempts,
            next_attempt_at = %next_attempt_at,
            error = %error,
            "sweep could not complete a row; it will be retried"
        );
        if let Ok(realm_id) = RealmId::from_stored(&row.realm_id) {
            self.engine
                .log_rejection(
                    &realm_id,
                    corr,
                    None,
                    None,
                    Some(step.entity_type()),
                    Some(&row.id.to_string()),
                    step.action(),
                    error,
                )
                .await;
        }
        Ok(SweepFailure {
            realm_id: row.realm_id.clone(),
            entity_id: row.id.to_string(),
            error: error.clone(),
            attempts,
            next_attempt_at,
        })
    }

    /// Runs singleton maintenance: weekly partition creation, completion of interrupted
    /// erasures, then retention pruning.
    ///
    /// `pg_try_advisory_xact_lock` keeps replicated nodes from doing the same work at once.
    /// Every partition and every pruning batch commits separately, and a step that fails is
    /// reported in [`MaintenanceReport::step_errors`] while the remaining steps still run, so
    /// callers must check that list even when this returns `Ok`.
    pub async fn maintain_singleton(&self) -> Result<MaintenanceReport> {
        let engine = self.engine;
        let (acquired_lock, now) = engine
            .execute_with_retries(|_| async move {
                let (mut tx, now) = engine.begin_maintenance_tx().await?;
                let acquired = engine.try_maintenance_lock(&mut tx).await?;
                tx.commit().await?;
                Ok((acquired, now))
            })
            .await?;
        let mut report = MaintenanceReport {
            acquired_lock,
            ..MaintenanceReport::default()
        };
        if !acquired_lock {
            return Ok(report);
        }

        match engine
            .ensure_partitions(now - Duration::weeks(2), now + Duration::weeks(12))
            .await
        {
            Ok(outcome) => {
                report.partitions_created = outcome.created;
                for (partition, error) in outcome.errors {
                    report.record_error(&format!("create_partition:{partition}"), error);
                }
            }
            Err(error) => report.record_error("create_partitions", error),
        }
        match engine.index_partitions(now).await {
            Ok(errors) => {
                for (partition, error) in errors {
                    report.record_error(&format!("index_partition:{partition}"), error);
                }
            }
            Err(error) => report.record_error("index_partitions", error),
        }

        let outbox_usable = match engine.adopt_foreign_outbox_rows().await {
            Ok(()) => true,
            Err(error) => {
                report.record_error("adopt_outbox_rows", error);
                false
            }
        };

        if let Err(error) = engine
            .finish_pending_erasures(&mut report.erasures_completed)
            .await
        {
            report.record_error("finish_erasures", error);
        }

        let config = &engine.config;
        for (step, pruned) in [
            (
                PruneStep::idempotency_keys(now),
                &mut report.idempotency_keys_pruned,
            ),
            (
                PruneStep::rejected_attempts(now - config.rejected_attempt_retention),
                &mut report.rejected_attempts_pruned,
            ),
            (
                PruneStep::outbox_events(now - config.outbox_retention),
                &mut report.outbox_events_pruned,
            ),
            (
                PruneStep::closed_escrow_accounts(now - config.closed_escrow_retention),
                &mut report.escrow_accounts_pruned,
            ),
            (
                PruneStep::stale_sweep_failures(now - Duration::days(30)),
                &mut report.sweep_failures_pruned,
            ),
            (
                PruneStep::used_prepared_tokens(now - Duration::hours(1)),
                &mut report.used_tokens_pruned,
            ),
        ] {
            // Positions from another server would pass for acknowledged events.
            if step.name == PruneStep::OUTBOX_EVENTS && !outbox_usable {
                continue;
            }
            if let Err(error) = engine.run_prune_step(&step, pruned).await {
                push_step_error(&mut report.step_errors, step.name, error);
            }
        }
        Ok(report)
    }
}

fn push_step_error(errors: &mut Vec<MaintenanceStepError>, step: &str, error: EconomyError) {
    tracing::error!(step, error = %error, "maintenance step failed");
    errors.push(MaintenanceStepError {
        step: step.to_string(),
        error,
    });
}
