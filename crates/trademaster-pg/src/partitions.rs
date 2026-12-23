//! Creation of weekly partitions, one short transaction each.

use crate::PgEconomy;
use crate::internal::TxResult;
use crate::migrate::advisory_lock_key;
use crate::stmt;
use chrono::{DateTime, Duration, Utc};
use sqlx::Row;
use trademaster_domain::{EconomyError, Result};

/// What an attempt to create the missing partitions of a time range achieved.
#[derive(Debug, Default)]
pub(crate) struct PartitionOutcome {
    /// Partitions created by this call.
    pub created: i32,
    /// Partitions that could not be created, by table name.
    pub errors: Vec<(String, EconomyError)>,
}

/// Partition without the child of an index its parent table has.
struct UnindexedPartition {
    partition: String,
    parent_index: String,
    /// Whether writes may still arrive, going by its week.
    live: bool,
}

impl PgEconomy {
    /// Creates every weekly partition overlapping `from..=to` that does not exist yet, except
    /// weeks that were archived.
    ///
    /// Each partition commits on its own, so one that cannot get its lock never costs the
    /// others. When nothing is missing only the catalog is read.
    pub(crate) async fn ensure_partitions(
        &self,
        from: DateTime<Utc>,
        to: DateTime<Utc>,
    ) -> Result<PartitionOutcome> {
        let missing = self
            .execute_with_retries(|_| self.missing_partitions(from, to))
            .await?;

        let create_sql = self.sql("SELECT {{S}}.create_weekly_partition($1, $2) AS created");
        let create_sql = &create_sql;
        let mut outcome = PartitionOutcome::default();
        for (parent, week, name) in &missing {
            let created = self
                .execute_with_retries(|_| async move {
                    let (mut tx, _) = self.begin_maintenance_tx().await?;
                    let created: bool = stmt::query_scalar(create_sql)
                        .bind(parent)
                        .bind(week)
                        .fetch_one(&mut *tx)
                        .await?;
                    tx.commit().await?;
                    Ok(created)
                })
                .await;
            match created {
                Ok(true) => outcome.created += 1,
                Ok(false) => {}
                Err(err) => {
                    tracing::error!(partition = %name, error = %err, "could not create partition");
                    outcome.errors.push((name.clone(), err));
                }
            }
        }
        Ok(outcome)
    }

    async fn missing_partitions(
        &self,
        from: DateTime<Utc>,
        to: DateTime<Utc>,
    ) -> TxResult<Vec<(String, DateTime<Utc>, String)>> {
        let (mut tx, now) = self.begin_maintenance_read_tx().await?;
        // A past week older than every attached one was detached and dropped, possibly by a
        // release that kept no record of it. No new entry can belong there.
        let rows = stmt::query(&self.sql(
            "SELECT m.parent_table, m.week_start, m.partition_name \
             FROM {{S}}.missing_weekly_partitions($1, $2) m \
             WHERE m.week_start + INTERVAL '7 days' > $3 \
                OR m.partition_name > ALL ( \
                    SELECT MIN(c.relname::TEXT) FROM pg_inherits i \
                    JOIN pg_class c ON c.oid = i.inhrelid \
                    WHERE i.inhparent = format('{{S}}.%I', m.parent_table)::REGCLASS \
                    HAVING COUNT(*) > 0)",
        ))
        .bind(from)
        .bind(to)
        .bind(now)
        .fetch_all(&mut *tx)
        .await?;
        tx.commit().await?;
        rows.iter()
            .map(|r| {
                Ok((
                    r.try_get("parent_table")?,
                    r.try_get("week_start")?,
                    r.try_get("partition_name")?,
                ))
            })
            .collect()
    }

    /// Builds the `tx_id` indexes on partitions that existed before the indexes did.
    ///
    /// Partitions created later are born with them, so this normally only reads the catalog.
    /// Each partition is indexed in its own transaction, under a lock that blocks writes to
    /// that partition alone. Past weeks receive no writes, so they may take as long as they
    /// need. A partition that may still be written to gets no more time than writers wait for
    /// a lock anyway; if that is not enough it is left for the next `migrate` or
    /// `maintain_singleton`, at the latest once its week is over. Until then `tx_id` lookups
    /// scan that one partition.
    pub(crate) async fn index_partitions(
        &self,
        now: DateTime<Utc>,
    ) -> Result<Vec<(String, EconomyError)>> {
        let missing = self
            .execute_with_retries(|_| self.unindexed_partitions(now))
            .await?;
        let mut errors = Vec::new();
        for target in &missing {
            match self
                .execute_with_retries(|_| self.index_partition(target))
                .await
            {
                Ok(()) => {
                    tracing::info!(partition = %target.partition, "indexed partition by tx_id");
                }
                Err(err @ EconomyError::Busy { .. }) if target.live => {
                    tracing::warn!(
                        partition = %target.partition,
                        error = %err,
                        "partition is too busy to index by tx_id now; it will be tried again"
                    );
                }
                Err(err) => {
                    tracing::error!(partition = %target.partition, error = %err, "could not index partition");
                    errors.push((target.partition.clone(), err));
                }
            }
        }
        Ok(errors)
    }

    async fn unindexed_partitions(&self, now: DateTime<Utc>) -> TxResult<Vec<UnindexedPartition>> {
        let (mut tx, _) = self.begin_maintenance_read_tx().await?;
        let rows = stmt::query(
            "SELECT child.relname::TEXT AS partition_name, parent_index.relname::TEXT AS parent_index, \
                    right(child.relname, 7) >= to_char($2 AT TIME ZONE 'UTC', 'IYYY\"w\"IW') AS live \
             FROM pg_class parent \
             JOIN pg_namespace n ON n.oid = parent.relnamespace \
             JOIN pg_index pi ON pi.indrelid = parent.oid \
             JOIN pg_class parent_index ON parent_index.oid = pi.indexrelid \
             JOIN pg_inherits part ON part.inhparent = parent.oid \
             JOIN pg_class child ON child.oid = part.inhrelid \
             WHERE n.nspname = $1 \
               AND parent_index.relname IN ('idx_ledger_entries_tx_id', 'idx_economy_event_log_tx_id') \
               AND NOT EXISTS ( \
                   SELECT 1 FROM pg_inherits attached \
                   JOIN pg_index ci ON ci.indexrelid = attached.inhrelid \
                   WHERE attached.inhparent = parent_index.oid AND ci.indrelid = child.oid) \
             ORDER BY live, child.relname",
        )
        .bind(&self.config.schema)
        .bind(now)
        .fetch_all(&mut *tx)
        .await?;
        tx.commit().await?;
        rows.iter()
            .map(|r| {
                Ok(UnindexedPartition {
                    partition: r.try_get("partition_name")?,
                    parent_index: r.try_get("parent_index")?,
                    live: r.try_get("live")?,
                })
            })
            .collect()
    }

    async fn index_partition(&self, target: &UnindexedPartition) -> TxResult<()> {
        let UnindexedPartition {
            partition,
            parent_index,
            live,
        } = target;
        let (mut tx, _) = self.begin_maintenance_tx().await?;
        // Two nodes starting at once would both build the index.
        stmt::query("SELECT pg_advisory_xact_lock($1)")
            .bind(advisory_lock_key(&self.config.schema, "index_partitions"))
            .execute(&mut *tx)
            .await?;
        let index = format!("{partition}_tx_id_idx");
        let state: Option<(bool, bool)> = stmt::query_as(
            "SELECT i.indisvalid, EXISTS (SELECT 1 FROM pg_inherits WHERE inhrelid = c.oid) \
             FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace \
             JOIN pg_index i ON i.indexrelid = c.oid \
             WHERE n.nspname = $1 AND c.relname = $2",
        )
        .bind(&self.config.schema)
        .bind(&index)
        .fetch_optional(&mut *tx)
        .await?;
        if let Some((_, true)) = state {
            tx.commit().await?;
            return Ok(());
        }
        if *live {
            stmt::query("SELECT set_config('statement_timeout', $1, true)")
                .bind(format!("{}ms", self.config.lock_timeout_ms))
                .execute(&mut *tx)
                .await?;
        }
        // An operator may have built the index with CREATE INDEX CONCURRENTLY beforehand; a
        // failed attempt at that leaves an invalid one behind.
        if let Some((false, _)) = state {
            stmt::query(&self.sql(&format!("DROP INDEX {{{{S}}}}.\"{index}\"")))
                .execute(&mut *tx)
                .await?;
        }
        if !matches!(state, Some((true, _))) {
            stmt::query(&self.sql(&format!(
                "CREATE INDEX \"{index}\" ON {{{{S}}}}.\"{partition}\" (tx_id)"
            )))
            .execute(&mut *tx)
            .await?;
        }
        stmt::query(&self.sql(&format!(
            "ALTER INDEX {{{{S}}}}.{parent_index} ATTACH PARTITION {{{{S}}}}.\"{index}\""
        )))
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(())
    }

    /// Creates the partitions a write happening now needs, after one failed for lack of them.
    pub(crate) async fn heal_current_partitions(&self) -> Result<()> {
        let now = self.current_now().await?;
        let outcome = Box::pin(self.ensure_partitions(now, now + Duration::weeks(1))).await?;
        if outcome.created > 0 {
            tracing::warn!(
                created = outcome.created,
                "a write found no partition for the current week; partition maintenance is not running"
            );
        }
        if let Some((_, err)) = outcome.errors.into_iter().next() {
            return Err(err);
        }
        self.refuse_archived_week(now).await
    }

    /// Creates missing current partitions before an operation that calls a host hook, because
    /// discovering one missing afterwards would run the hook again.
    ///
    /// Failing here is not final: the operation itself reports what it could not write.
    pub(crate) async fn prepare_partitions_for_hook(&self) {
        let prepared = async {
            let now = self.current_now().await?;
            self.ensure_partitions(now, now + Duration::weeks(1)).await
        };
        if let Err(error) = prepared.await {
            tracing::warn!(%error, "could not check partitions before running a hook");
        }
    }

    /// Reports a write into a week that has been archived. Creating the partition again would
    /// hide the entry from the archive and from everybody who already read it.
    async fn refuse_archived_week(&self, now: DateTime<Utc>) -> Result<()> {
        let archived: Option<String> = Box::pin(self
            .execute_with_retries(|_| async move {
                let (mut tx, _) = self.begin_maintenance_read_tx().await?;
                let exists: bool = stmt::query_scalar(
                    &self.sql("SELECT to_regclass('{{S}}.archived_partitions') IS NOT NULL"),
                )
                .fetch_one(&mut *tx)
                .await?;
                let mut archived = None;
                if exists {
                    archived = stmt::query_scalar(&self.sql(
                        "SELECT partition_name FROM {{S}}.archived_partitions \
                         WHERE right(partition_name, 7) = to_char($1 AT TIME ZONE 'UTC', 'IYYY\"w\"IW') \
                         ORDER BY partition_name DESC LIMIT 1",
                    ))
                    .bind(now)
                    .fetch_optional(&mut *tx)
                    .await?;
                }
                tx.commit().await?;
                Ok(archived)
            }))
            .await?;
        match archived {
            Some(partition) => Err(EconomyError::Internal {
                message: format!(
                    "cannot write at {now}: that week was archived (partition `{partition}`); \
                     check this node's clock"
                ),
            }),
            None => Ok(()),
        }
    }
}
