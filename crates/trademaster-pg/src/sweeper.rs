//! Background sweepers (`FOR UPDATE SKIP LOCKED`) and singleton maintenance jobs
//! coordinated via `pg_try_advisory_xact_lock`.

use crate::PgEconomy;
use crate::migrate::advisory_lock_key;
use chrono::{DateTime, Duration, Utc};
use serde::{Deserialize, Serialize};
use serde_json::json;
use sqlx::Row;
use trademaster_domain::{
    AccountId, EntityRef, EntityType, EventSource, EventType, InstanceId, RealmId, Result,
    TradeStatus, TxId,
};

/// Summary returned by singleton maintenance (`maintain_singleton`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MaintenanceReport {
    /// True if this node acquired the advisory lock; false if another worker held it.
    pub acquired_lock: bool,
    /// Number of newly created weekly partitions.
    pub partitions_created: i32,
    /// Number of expired idempotency rows pruned.
    pub idempotency_keys_pruned: u64,
}

/// Background worker operations surface (`economy.sweeper()`).
pub struct SweeperOps<'a> {
    pub(crate) engine: &'a PgEconomy,
}

impl SweeperOps<'_> {
    /// Expires up to `batch_size` overdue open P2P trades, committing ONE short transaction
    /// per trade (`LIMIT 1 FOR UPDATE SKIP LOCKED`) so every expiration strictly obeys the
    /// global `trade_sessions -> item_instances ASC -> currency_accounts ASC` lock order
    /// without cross-trade lock-order inversions.
    pub async fn sweep_expired_trades(&self, batch_size: i64) -> Result<usize> {
        let limit = usize::try_from(batch_size.max(1)).unwrap_or(1);
        let mut expired_total = 0usize;

        for _ in 0..limit {
            let corr = self.engine.new_correlation_id();
            let expired_one = self
                .engine
                .execute_with_retries(|_| async move {
                    let (mut tx, now) = self.engine.begin_tx().await?;
                    let select_sql = self.engine.sql(
                        "SELECT trade_id, realm_id, revision, status, expires_at, created_at, \
                                initiator_account_id, initiator_character_id, initiator_receive_container, initiator_confirmed, \
                                counterparty_account_id, counterparty_character_id, counterparty_receive_container, counterparty_confirmed \
                         FROM {{S}}.trade_sessions \
                         WHERE status = 'open' AND expires_at <= $1 \
                         ORDER BY trade_id ASC \
                         FOR UPDATE SKIP LOCKED \
                         LIMIT 1",
                    );
                    let Some(row) = sqlx::query(&select_sql)
                        .bind(now)
                        .fetch_optional(&mut *tx)
                        .await?
                    else {
                        tx.commit().await?;
                        return Ok(false);
                    };

                    let trade = self.engine.hydrate_trade_offers_in_tx(&mut tx, &row).await?;
                    let tx_id = TxId::new_v7(now);
                    self.engine
                        .release_trade_in_tx(
                            &mut tx,
                            &trade,
                            TradeStatus::Expired,
                            EventType::TradeExpired,
                            EventSource::ExpirySweeper,
                            None,
                            tx_id,
                            corr,
                            None,
                            now,
                        )
                        .await?;
                    tx.commit().await?;
                    Ok(true)
                })
                .await?;

            if expired_one {
                expired_total += 1;
            } else {
                break;
            }
        }

        Ok(expired_total)
    }

    /// Batch-clears expired non-trade custom locks using `FOR UPDATE SKIP LOCKED` and emits
    /// explicit `ItemUnlocked` (`reason_code = "lock_expired"`) forensic events for every cleared item.
    pub async fn sweep_expired_locks(&self, batch_size: i64) -> Result<u64> {
        let limit = batch_size.max(1);
        let corr = self.engine.new_correlation_id();
        self.engine
            .execute_with_retries(|_| async move {
                let (mut tx, now) = self.engine.begin_tx().await?;
                let sql = self.engine.sql(
                    "WITH expired AS ( \
                        SELECT instance_id, realm_id, account_id, lock_kind, lock_ref, lock_expires_at \
                        FROM {{S}}.item_instances \
                        WHERE lock_kind IS NOT NULL AND lock_kind NOT IN ('trade', 'auction') \
                          AND lock_expires_at IS NOT NULL AND lock_expires_at <= $1 \
                        ORDER BY instance_id ASC \
                        FOR UPDATE SKIP LOCKED \
                        LIMIT $2 \
                     ) \
                     UPDATE {{S}}.item_instances i \
                     SET lock_kind = NULL, lock_ref = NULL, lock_expires_at = NULL, version = version + 1 \
                     FROM expired e \
                     WHERE i.instance_id = e.instance_id \
                     RETURNING e.instance_id, e.realm_id, e.account_id, e.lock_kind, e.lock_ref, e.lock_expires_at",
                );
                let rows = sqlx::query(&sql)
                    .bind(now)
                    .bind(limit)
                    .fetch_all(&mut *tx)
                    .await?;

                let tx_id = TxId::new_v7(now);
                let cleared = u64::try_from(rows.len()).unwrap_or(0);
                for row in rows {
                    let instance_id = InstanceId::from_uuid(row.try_get("instance_id")?);
                    let realm_id = RealmId::new(row.try_get::<String, _>("realm_id")?)?;
                    let account_id = AccountId::new(row.try_get::<String, _>("account_id")?)?;
                    let old_kind: Option<String> = row.try_get("lock_kind")?;
                    let old_ref: Option<String> = row.try_get("lock_ref")?;
                    let old_exp: Option<DateTime<Utc>> = row.try_get("lock_expires_at")?;

                    let owner_subj = self
                        .engine
                        .ensure_subject_in_tx(&mut tx, &realm_id, &account_id, now)
                        .await?;
                    self.engine
                        .append_event_in_tx(
                            &mut tx,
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

                tx.commit().await?;
                Ok(cleared)
            })
            .await
    }

    /// Runs singleton maintenance (weekly partition pre-creation + expired idempotency pruning)
    /// guarded by `pg_try_advisory_xact_lock` so replicated nodes never run duplicate rollups.
    pub async fn maintain_singleton(&self) -> Result<MaintenanceReport> {
        self.engine
            .execute_with_retries(|_| async move {
                let (mut tx, now) = self.engine.begin_tx().await?;
                let key = advisory_lock_key(&self.engine.config.schema, "singleton_maintenance");
                let lock_row = sqlx::query("SELECT pg_try_advisory_xact_lock($1) AS ok")
                    .bind(key)
                    .fetch_one(&mut *tx)
                    .await?;
                let acquired: bool = lock_row.try_get("ok")?;
                if !acquired {
                    tx.commit().await?;
                    return Ok(MaintenanceReport {
                        acquired_lock: false,
                        partitions_created: 0,
                        idempotency_keys_pruned: 0,
                    });
                }

                let part_sql = self
                    .engine
                    .sql("SELECT {{S}}.ensure_weekly_partitions($1, $2) AS created");
                let part_row = sqlx::query(&part_sql)
                    .bind(now - Duration::weeks(2))
                    .bind(now + Duration::weeks(12))
                    .fetch_one(&mut *tx)
                    .await?;
                let partitions_created: i32 = part_row.try_get("created")?;

                let prune_sql = self
                    .engine
                    .sql("DELETE FROM {{S}}.idempotency_keys WHERE expires_at <= $1");
                let pruned = sqlx::query(&prune_sql)
                    .bind(now)
                    .execute(&mut *tx)
                    .await?
                    .rows_affected();

                tx.commit().await?;
                Ok(MaintenanceReport {
                    acquired_lock: true,
                    partitions_created,
                    idempotency_keys_pruned: pruned,
                })
            })
            .await
    }
}
