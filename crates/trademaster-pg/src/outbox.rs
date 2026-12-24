//! Commit-ordered, at-least-once consumption of the transactional outbox.
//!
//! Ordering by timestamp loses events: a transaction that started first can commit last, after
//! a consumer already moved past its timestamp. Every outbox row therefore records the id of
//! the transaction that wrote it, and only rows older than every transaction still running are
//! delivered, in `(tx_xid, outbox_id)` order. Nothing can appear behind a cursor any more.
//!
//! Delivery waits for the oldest writing transaction on the whole server, including other
//! databases and prepared transactions.

use crate::PgEconomy;
use crate::internal::{TxFailure, TxResult};
use crate::migrate::advisory_lock_key;
use crate::stmt;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sqlx::{Postgres, Row, Transaction};
use std::str::FromStr;
use trademaster_domain::events::OutboxEvent;
use trademaster_domain::{EconomyError, EntityType, EventId, EventType, RealmId, Result};
use uuid::Uuid;

const MAX_POLL_LIMIT: i64 = 1_000;
/// Longest consumer id, in bytes.
pub const MAX_CONSUMER_ID_LEN: usize = 128;

/// Position in the outbox: everything up to and including this row has been processed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct OutboxCursor {
    /// Id of the PostgreSQL transaction that wrote the row.
    pub tx_xid: u64,
    /// Outbox row ID.
    pub outbox_id: Uuid,
}

/// Outbox event together with the cursor that acknowledges it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OutboxDelivery {
    /// The event.
    pub event: OutboxEvent,
    /// Pass to [`OutboxOps::ack`] once this event and all earlier ones are processed.
    pub cursor: OutboxCursor,
}

/// A registered consumer and how far behind it is.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OutboxConsumer {
    /// Consumer id.
    pub consumer_id: String,
    /// When it first registered.
    pub registered_at: DateTime<Utc>,
    /// When its cursor last moved, or its registration time.
    pub updated_at: DateTime<Utc>,
    /// Last acknowledged position; `None` when it never acknowledged anything.
    pub last_acknowledged: Option<OutboxCursor>,
    /// Retained events after that position. They cannot be pruned while it is registered.
    pub pending_events: u64,
    /// When the oldest of those events occurred.
    pub oldest_pending_at: Option<DateTime<Utc>>,
}

/// Outbox consumer surface (`economy.outbox()`).
///
/// Delivery is at least once. The same event is delivered again when a consumer stops before
/// acknowledging, when several workers poll under one consumer id, and after the database was
/// restored into a new server, so consumers must be idempotent (deduplicate on `outbox_id`).
pub struct OutboxOps<'a> {
    pub(crate) engine: &'a PgEconomy,
}

impl OutboxOps<'_> {
    /// Registers a consumer starting at the oldest retained event; a no-op if it exists.
    ///
    /// Events a registered consumer has not acknowledged are never pruned.
    pub async fn register(&self, consumer_id: &str) -> Result<()> {
        validate_consumer_id(consumer_id)?;
        self.engine
            .execute_with_retries(|_| async move {
                let (mut tx, now) = self.engine.begin_tx().await?;
                self.register_in_tx(&mut tx, consumer_id, now).await?;
                tx.commit().await?;
                Ok(())
            })
            .await
    }

    /// Lists every registered consumer with its lag, ordered by id.
    ///
    /// Counts the pending events of each consumer, so it runs with the maintenance timeout.
    pub async fn consumers(&self) -> Result<Vec<OutboxConsumer>> {
        self.engine
            .execute_with_retries(|_| async move {
                let (mut tx, _) = self.engine.begin_maintenance_tx().await?;
                let rows = stmt::query(&self.engine.sql(
                    "SELECT c.consumer_id, c.registered_at, c.updated_at, \
                            c.last_tx_xid::TEXT AS last_tx_xid, c.last_outbox_id, \
                            p.pending, p.oldest \
                     FROM {{S}}.outbox_consumers c \
                     CROSS JOIN LATERAL ( \
                         SELECT COUNT(*) AS pending, MIN(e.occurred_at) AS oldest \
                         FROM {{S}}.outbox_events e \
                         WHERE c.last_tx_xid IS NULL \
                            OR (e.tx_xid, e.outbox_id) > (c.last_tx_xid, c.last_outbox_id) \
                     ) p \
                     ORDER BY c.consumer_id",
                ))
                .fetch_all(&mut *tx)
                .await?;
                tx.commit().await?;
                rows.iter()
                    .map(|row| {
                        let xid: Option<String> = row.try_get("last_tx_xid")?;
                        let outbox_id: Option<Uuid> = row.try_get("last_outbox_id")?;
                        let last_acknowledged = match (xid, outbox_id) {
                            (Some(xid), Some(outbox_id)) => Some(OutboxCursor {
                                tx_xid: parse_xid(&xid)?,
                                outbox_id,
                            }),
                            _ => None,
                        };
                        let pending: i64 = row.try_get("pending")?;
                        Ok(OutboxConsumer {
                            consumer_id: row.try_get("consumer_id")?,
                            registered_at: row.try_get("registered_at")?,
                            updated_at: row.try_get("updated_at")?,
                            last_acknowledged,
                            pending_events: u64::try_from(pending).unwrap_or_default(),
                            oldest_pending_at: row.try_get("oldest")?,
                        })
                    })
                    .collect()
            })
            .await
    }

    /// Forgets a consumer so it no longer holds back pruning. Returns `false` if unknown.
    pub async fn unregister(&self, consumer_id: &str) -> Result<bool> {
        validate_consumer_id(consumer_id)?;
        self.engine
            .execute_in_background(|_| async move {
                let (mut tx, _) = self.engine.begin_tx().await?;
                let removed = stmt::query(
                    &self
                        .engine
                        .sql("DELETE FROM {{S}}.outbox_consumers WHERE consumer_id = $1"),
                )
                .bind(consumer_id)
                .execute(&mut *tx)
                .await?
                .rows_affected();
                tx.commit().await?;
                Ok(removed > 0)
            })
            .await
    }

    /// Returns up to `limit` (1 to 1000) events after the consumer's last acknowledged one,
    /// registering the consumer on first use. Does not move the cursor.
    pub async fn poll(&self, consumer_id: &str, limit: i64) -> Result<Vec<OutboxDelivery>> {
        validate_consumer_id(consumer_id)?;
        self.engine.adopt_foreign_outbox_rows().await?;
        self.engine
            .execute_in_background(|_| async move {
                let (mut tx, _) = self.engine.begin_tx().await?;
                let events = self.poll_in_tx(&mut tx, consumer_id, limit).await?;
                tx.commit().await?;
                Ok(events)
            })
            .await
    }

    /// Acknowledges every event up to and including `cursor`.
    ///
    /// Returns `false` when the consumer had already moved at least that far. The cursor never
    /// moves backwards.
    pub async fn ack(&self, consumer_id: &str, cursor: &OutboxCursor) -> Result<bool> {
        validate_consumer_id(consumer_id)?;
        self.engine
            .execute_in_background(|_| async move {
                let (mut tx, now) = self.engine.begin_tx().await?;
                let moved = self.ack_in_tx(&mut tx, consumer_id, cursor, now).await?;
                tx.commit().await?;
                Ok(moved)
            })
            .await
    }

    /// Like [`Self::poll`] inside the caller's transaction, holding a row lock on the consumer
    /// until it ends so workers sharing a consumer id take turns.
    ///
    /// Processing the events and calling [`Self::ack_in_tx`] in the same transaction makes
    /// their effects exactly once. Call [`PgEconomy::adopt_foreign_outbox_rows`] beforehand.
    #[doc(hidden)]
    pub async fn poll_in_tx(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        consumer_id: &str,
        limit: i64,
    ) -> TxResult<Vec<OutboxDelivery>> {
        self.poll_undecoded_in_tx(tx, consumer_id, limit)
            .await?
            .into_iter()
            .map(|(cursor, event)| {
                Ok(OutboxDelivery {
                    event: event?,
                    cursor,
                })
            })
            .collect()
    }

    /// Like [`Self::poll_in_tx`], but an event this release cannot read is returned as an
    /// error next to its cursor instead of failing the whole batch, so a consumer can set it
    /// aside and go on.
    #[doc(hidden)]
    pub async fn poll_undecoded_in_tx(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        consumer_id: &str,
        limit: i64,
    ) -> TxResult<Vec<(OutboxCursor, Result<OutboxEvent>)>> {
        let cursor = match self.lock_consumer_in_tx(tx, consumer_id).await? {
            Some(cursor) => cursor,
            None => {
                let now = self.engine.refresh_now(tx).await?;
                self.register_in_tx(tx, consumer_id, now).await?;
                self.lock_consumer_in_tx(tx, consumer_id).await?.flatten()
            }
        };
        self.read_after_in_tx(tx, cursor, limit).await
    }

    /// Like [`Self::poll_undecoded_in_tx`], but returns `None` instead of waiting while another
    /// transaction is polling or acknowledging for the same consumer.
    #[doc(hidden)]
    pub async fn try_poll_undecoded_in_tx(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        consumer_id: &str,
        limit: i64,
    ) -> TxResult<Option<Vec<(OutboxCursor, Result<OutboxEvent>)>>> {
        match self.try_lock_consumer_in_tx(tx, consumer_id).await? {
            Lock::Granted(cursor) => self.read_after_in_tx(tx, cursor, limit).await.map(Some),
            Lock::Taken => Ok(None),
            Lock::Unknown => self
                .poll_undecoded_in_tx(tx, consumer_id, limit)
                .await
                .map(Some),
        }
    }

    async fn read_after_in_tx(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        cursor: Option<OutboxCursor>,
        limit: i64,
    ) -> TxResult<Vec<(OutboxCursor, Result<OutboxEvent>)>> {
        let (after_xid, after_id) = cursor.map_or((0, Uuid::nil()), |c| (c.tx_xid, c.outbox_id));

        // The text form must not be called `tx_xid`: ORDER BY prefers an output name to a column,
        // and text puts transaction 10 before 9, so whole batches would be skipped.
        let rows = stmt::query(&self.engine.sql(
            "SELECT outbox_id, tx_xid::TEXT AS tx_xid_text, schema_version, occurred_at, realm_id, \
                    event_type, aggregate_type, aggregate_id, payload \
             FROM {{S}}.outbox_events \
             WHERE tx_xid < pg_snapshot_xmin(pg_current_snapshot()) \
               AND (tx_xid, outbox_id) > ($1::TEXT::XID8, $2) \
             ORDER BY tx_xid ASC, outbox_id ASC \
             LIMIT $3",
        ))
        .bind(after_xid.to_string())
        .bind(after_id)
        .bind(limit.clamp(1, MAX_POLL_LIMIT))
        .fetch_all(&mut **tx)
        .await?;
        let events: Vec<(OutboxCursor, Result<OutboxEvent>)> = rows
            .iter()
            .map(|row| {
                let cursor = OutboxCursor {
                    tx_xid: parse_xid(&row.try_get::<String, _>("tx_xid_text")?)?,
                    outbox_id: row.try_get("outbox_id")?,
                };
                Ok((cursor, decode_event(row).map_err(EconomyError::from)))
            })
            .collect::<TxResult<_>>()?;
        // Acknowledging the last event acknowledges everything before it, so a batch out of
        // order would lose events without a trace.
        if !events.is_sorted_by(|a, b| a.0 < b.0) {
            return Err(EconomyError::Internal {
                message: "outbox events were read out of order".to_string(),
            }
            .into());
        }
        Ok(events)
    }

    /// Like [`Self::ack`] inside the caller's transaction.
    #[doc(hidden)]
    pub async fn ack_in_tx(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        consumer_id: &str,
        cursor: &OutboxCursor,
        now: DateTime<Utc>,
    ) -> TxResult<bool> {
        let Some(position) = self.lock_consumer_in_tx(tx, consumer_id).await? else {
            return Err(unknown_consumer(consumer_id));
        };
        self.advance_in_tx(tx, consumer_id, position, cursor, now)
            .await
    }

    /// Like [`Self::ack_in_tx`], but returns `None` instead of waiting while another
    /// transaction is acknowledging for the same consumer.
    #[doc(hidden)]
    pub async fn try_ack_in_tx(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        consumer_id: &str,
        cursor: &OutboxCursor,
        now: DateTime<Utc>,
    ) -> TxResult<Option<bool>> {
        match self.try_lock_consumer_in_tx(tx, consumer_id).await? {
            Lock::Granted(position) => self
                .advance_in_tx(tx, consumer_id, position, cursor, now)
                .await
                .map(Some),
            Lock::Taken => Ok(None),
            Lock::Unknown => Err(unknown_consumer(consumer_id)),
        }
    }

    async fn try_lock_consumer_in_tx(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        consumer_id: &str,
    ) -> TxResult<Lock> {
        let sql = [CONSUMER_POSITION, " FOR UPDATE SKIP LOCKED"].concat();
        if let Some(position) = self.consumer_position_in_tx(tx, consumer_id, &sql).await? {
            return Ok(Lock::Granted(position));
        }
        let exists = self
            .consumer_position_in_tx(tx, consumer_id, CONSUMER_POSITION)
            .await?
            .is_some();
        Ok(if exists { Lock::Taken } else { Lock::Unknown })
    }

    /// Moves a consumer that is locked and stands at `position`.
    async fn advance_in_tx(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        consumer_id: &str,
        position: Option<OutboxCursor>,
        cursor: &OutboxCursor,
        now: DateTime<Utc>,
    ) -> TxResult<bool> {
        if position.is_some_and(|p| p >= *cursor) {
            return Ok(false);
        }
        // After a restore the ids of a cursor polled on the old server mean nothing here, and
        // moving to it would skip events. Adoption rewrites every id, so such a cursor no
        // longer names a row. Runs after the consumer is locked to see a finished adoption.
        let moved = stmt::query(&self.engine.sql(
            "UPDATE {{S}}.outbox_consumers \
             SET last_tx_xid = $2::TEXT::XID8, last_outbox_id = $3, updated_at = $4 \
             WHERE consumer_id = $1 \
               AND $2::TEXT::XID8 < pg_snapshot_xmax(pg_current_snapshot()) \
               AND EXISTS (SELECT 1 FROM {{S}}.outbox_events \
                           WHERE outbox_id = $3 AND tx_xid = $2::TEXT::XID8)",
        ))
        .bind(consumer_id)
        .bind(cursor.tx_xid.to_string())
        .bind(cursor.outbox_id)
        .bind(now)
        .execute(&mut **tx)
        .await?
        .rows_affected();
        if moved == 0 {
            return Err(EconomyError::InvalidInput {
                field: "cursor".to_string(),
                reason: "cursor names no retained event of this database server; poll again"
                    .to_string(),
            }
            .into());
        }
        Ok(true)
    }

    async fn register_in_tx(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        consumer_id: &str,
        now: DateTime<Utc>,
    ) -> TxResult<()> {
        stmt::query(&self.engine.sql(
            "INSERT INTO {{S}}.outbox_consumers (consumer_id, registered_at, updated_at) \
             VALUES ($1, $2, $2) ON CONFLICT (consumer_id) DO NOTHING",
        ))
        .bind(consumer_id)
        .bind(now)
        .execute(&mut **tx)
        .await?;
        Ok(())
    }

    /// Outer `None`: unknown consumer. Inner `None`: nothing acknowledged yet.
    async fn lock_consumer_in_tx(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        consumer_id: &str,
    ) -> TxResult<Option<Option<OutboxCursor>>> {
        let sql = [CONSUMER_POSITION, " FOR UPDATE"].concat();
        self.consumer_position_in_tx(tx, consumer_id, &sql).await
    }

    async fn consumer_position_in_tx(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        consumer_id: &str,
        sql: &str,
    ) -> TxResult<Option<Option<OutboxCursor>>> {
        let row = stmt::query(&self.engine.sql(sql))
            .bind(consumer_id)
            .fetch_optional(&mut **tx)
            .await?;
        let Some(row) = row else { return Ok(None) };
        let xid: Option<String> = row.try_get("last_tx_xid")?;
        let outbox_id: Option<Uuid> = row.try_get("last_outbox_id")?;
        Ok(Some(match (xid, outbox_id) {
            (Some(xid), Some(outbox_id)) => Some(OutboxCursor {
                tx_xid: parse_xid(&xid)?,
                outbox_id,
            }),
            _ => None,
        }))
    }
}

/// Outcome of locking a consumer without waiting.
enum Lock {
    /// Locked, with its position.
    Granted(Option<OutboxCursor>),
    /// Another transaction holds it.
    Taken,
    /// There is no such consumer.
    Unknown,
}

const CONSUMER_POSITION: &str = "SELECT last_tx_xid::TEXT AS last_tx_xid, last_outbox_id \
     FROM {{S}}.outbox_consumers WHERE consumer_id = $1";

fn unknown_consumer(consumer_id: &str) -> TxFailure {
    EconomyError::NotFound {
        entity_type: "outbox_consumer".to_string(),
        entity_id: consumer_id.to_string(),
    }
    .into()
}

impl PgEconomy {
    /// Makes the outbox usable after a dump was restored into another server.
    ///
    /// The restored rows and consumer positions carry the old server's transaction ids. Rows
    /// ahead of the new server's counter would stay undeliverable, and a position that the
    /// counter passes would hide new events. All rows get this transaction's id and every
    /// consumer starts over from the oldest retained event. Does nothing on the server that
    /// issued the ids.
    #[doc(hidden)]
    pub async fn adopt_foreign_outbox_rows(&self) -> Result<()> {
        // Looks at the newest row instead of asking whether any row is ahead: without
        // statistics the planner expects a third of the table to be, and reads all of it.
        //
        // The recorded origin settles it for a dump. Ids ahead of the counter also give away
        // a dump whose origin cannot be told apart, such as one of a clone of this server.
        self.adopt_outbox_if(
            "SELECT {{S}}.outbox_moved() \
                 OR COALESCE((SELECT tx_xid FROM {{S}}.outbox_events \
                              ORDER BY tx_xid DESC, outbox_id DESC LIMIT 1) \
                             >= pg_snapshot_xmax(pg_current_snapshot()), FALSE) \
                 OR EXISTS (SELECT 1 FROM {{S}}.outbox_consumers \
                            WHERE last_tx_xid >= pg_snapshot_xmax(pg_current_snapshot()))",
        )
        .await
    }

    /// Like [`Self::adopt_foreign_outbox_rows`] going by the recorded origin alone, which
    /// takes no lock on a table in use unless there is something to adopt.
    pub(crate) async fn adopt_moved_outbox(&self) -> Result<()> {
        self.adopt_outbox_if("SELECT {{S}}.outbox_moved()").await
    }

    async fn adopt_outbox_if(&self, condition: &str) -> Result<()> {
        let condition = &self.sql(condition);
        self.execute_with_retries(|_| async move {
            let (mut tx, _) = self.begin_read_tx().await?;
            let foreign: bool = stmt::query_scalar(condition).fetch_one(&mut *tx).await?;
            tx.commit().await?;
            if !foreign {
                return Ok(());
            }

            let (mut tx, now) = self.begin_maintenance_tx().await?;
            stmt::query("SELECT pg_advisory_xact_lock($1)")
                .bind(advisory_lock_key(&self.config.schema, "outbox_adoption"))
                .execute(&mut *tx)
                .await?;
            let still_foreign: bool = stmt::query_scalar(condition).fetch_one(&mut *tx).await?;
            if !still_foreign {
                tx.commit().await?;
                return Ok(());
            }
            // Consumers before events, the order in which consumers lock them. The table lock
            // also stops consumers that have not acknowledged anything, and new ones, from
            // moving to an old id while the events are being restamped. Plain reads go on.
            stmt::query(&self.sql("LOCK TABLE {{S}}.outbox_consumers IN EXCLUSIVE MODE"))
                .execute(&mut *tx)
                .await?;
            let reset = stmt::query(&self.sql(
                "UPDATE {{S}}.outbox_consumers \
                 SET last_tx_xid = NULL, last_outbox_id = NULL, updated_at = $1 \
                 WHERE last_tx_xid IS NOT NULL",
            ))
            .bind(now)
            .execute(&mut *tx)
            .await?
            .rows_affected();
            let adopted = stmt::query(
                &self.sql("UPDATE {{S}}.outbox_events SET tx_xid = pg_current_xact_id()"),
            )
            .execute(&mut *tx)
            .await?
            .rows_affected();
            stmt::query(&self.sql(
                "INSERT INTO {{S}}.outbox_origin \
                     (system_identifier, table_oid, table_created_by, recorded_at) \
                 SELECT system_identifier, table_oid, table_created_by, clock_timestamp() \
                 FROM {{S}}.outbox_server() \
                 ON CONFLICT (singleton) DO UPDATE \
                 SET system_identifier = EXCLUDED.system_identifier, \
                     table_oid = EXCLUDED.table_oid, \
                     table_created_by = EXCLUDED.table_created_by, \
                     recorded_at = EXCLUDED.recorded_at",
            ))
            .execute(&mut *tx)
            .await?;
            tx.commit().await?;
            tracing::warn!(
                adopted,
                consumers_reset = reset,
                "outbox carried transaction ids from another server; events are redelivered"
            );
            Ok(())
        })
        .await
    }
}

fn validate_consumer_id(consumer_id: &str) -> Result<()> {
    if consumer_id.trim().is_empty()
        || consumer_id.len() > MAX_CONSUMER_ID_LEN
        || consumer_id.contains('\0')
    {
        return Err(EconomyError::InvalidInput {
            field: "consumer_id".to_string(),
            reason: format!("must be 1..={MAX_CONSUMER_ID_LEN} bytes without NUL"),
        });
    }
    Ok(())
}

fn parse_xid(raw: &str) -> TxResult<u64> {
    raw.parse().map_err(|e| {
        EconomyError::Internal {
            message: format!("invalid transaction id `{raw}`: {e}"),
        }
        .into()
    })
}

/// Decodes a row with the columns of `outbox_events`.
#[doc(hidden)]
pub fn decode_event(row: &sqlx::postgres::PgRow) -> TxResult<OutboxEvent> {
    Ok(OutboxEvent {
        outbox_id: EventId::from_uuid(row.try_get("outbox_id")?),
        schema_version: row.try_get("schema_version")?,
        occurred_at: row.try_get("occurred_at")?,
        realm_id: RealmId::from_stored(row.try_get::<String, _>("realm_id")?)?,
        event_type: EventType::from_str(&row.try_get::<String, _>("event_type")?)?,
        aggregate_type: EntityType::from_str(&row.try_get::<String, _>("aggregate_type")?)?,
        aggregate_id: row.try_get("aggregate_id")?,
        payload: row.try_get("payload")?,
    })
}
