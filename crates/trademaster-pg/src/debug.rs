//! Realm-scoped, cursor-paginated forensic debug queries (`debug_trade`, `trace_item`, `debug_player`)
//! using `entity_activity_bounds` for automatic PostgreSQL partition pruning and interleaving
//! committed events with out-of-transaction `rejected_attempts`.

use crate::PgEconomy;
use crate::error::map_sqlx_error;
use crate::stmt;
use chrono::{DateTime, Utc};
use serde_json::Value;
use sqlx::{Postgres, Row, Transaction};
use std::str::FromStr;
use trademaster_domain::{
    AccountId, CharacterId, CorrelationId, CursorPage, EconomyError, EconomyEvent, EntityRef,
    EntityType, EventId, EventSource, EventType, IdempotencyKey, InstanceId, ItemLineage,
    LineageLink, LineageWindow, ListingId, RealmId, RejectedAttempt, Result, TimelineEntry,
    TradeId, TxId,
};
use uuid::Uuid;

/// Most links loaded per generation of a lineage and direction.
const MAX_LINKS_PER_GENERATION: usize = 5_000;
/// Longest chain of splits, merges, and crafts followed.
const MAX_GENERATIONS: usize = 1_000;

/// Read-only forensic debug query handle (`economy.debug()`).
pub struct DebugOps<'a> {
    pub(crate) engine: &'a PgEconomy,
}

impl DebugOps<'_> {
    /// Complete timeline of an auction listing within `realm_id` from posting through bids,
    /// outbid refunds, soft-close extensions, payout holds, and rejected attempts.
    pub async fn debug_listing(
        &self,
        realm_id: &RealmId,
        listing_id: ListingId,
        cursor: Option<&str>,
        limit: usize,
    ) -> Result<CursorPage<TimelineEntry>> {
        self.timeline_for(
            realm_id,
            EntityType::Listing,
            &listing_id.to_string(),
            None,
            None,
            cursor,
            limit,
        )
        .await
    }

    /// Step-by-step replay of a P2P trade within `realm_id`, interleaving committed events and rejected attempts.
    pub async fn debug_trade(
        &self,
        realm_id: &RealmId,
        trade_id: TradeId,
        cursor: Option<&str>,
        limit: usize,
    ) -> Result<CursorPage<TimelineEntry>> {
        self.timeline_for(
            realm_id,
            EntityType::Trade,
            &trade_id.to_string(),
            None,
            None,
            cursor,
            limit,
        )
        .await
    }

    /// Timeline of an item stack within `realm_id` and of everything it was split, merged, or
    /// crafted from and into.
    ///
    /// Relatives contribute the part of their life that matters to the traced stack: an
    /// ancestor up to the moment units left it for this lineage, a descendant from the moment
    /// they arrived. Siblings are therefore not included. `entity_refs` of each event names the
    /// stacks of the lineage it is about.
    ///
    /// The result is marked `truncated` when the lineage has more than
    /// [`MAX_LINEAGE_ITEMS`](trademaster_domain::MAX_LINEAGE_ITEMS) stacks or too many links to
    /// follow. History in detached partitions is not available.
    pub async fn trace_item(
        &self,
        realm_id: &RealmId,
        instance_id: InstanceId,
        cursor: Option<&str>,
        limit: usize,
    ) -> Result<CursorPage<TimelineEntry>> {
        let page_limit = limit.clamp(1, 500);
        let cursor = cursor.map(parse_cursor).transpose()?;
        let (mut tx, _) = self.engine.begin_snapshot_read_tx().await?;
        let lineage = self
            .load_lineage_in_tx(&mut tx, realm_id, instance_id)
            .await?;
        let windows = WindowColumns::new(&lineage.windows());
        let fetch_cap = i64::try_from(page_limit + 1).unwrap_or(501);

        // The bounds let PostgreSQL skip partitions, and with them most index lookups.
        let events_sql = self.engine.sql(
            "WITH w AS MATERIALIZED ( \
                SELECT w.item, GREATEST(w.lo, b.first_seen_at) AS lo, LEAST(w.hi, b.last_seen_at) AS hi \
                FROM unnest($2::TEXT[], $3::TIMESTAMPTZ[], $4::TIMESTAMPTZ[]) AS w(item, lo, hi) \
                JOIN {{S}}.entity_activity_bounds b \
                  ON b.realm_id = $1 AND b.entity_type = 'item' AND b.entity_id = w.item \
             ), found AS MATERIALIZED ( \
                SELECT r.occurred_at, r.event_id, array_agg(DISTINCT r.entity_id) AS items \
                FROM w JOIN {{S}}.event_entity_refs r \
                  ON r.realm_id = $1 AND r.entity_type = 'item' AND r.entity_id = w.item \
                 AND r.occurred_at BETWEEN w.lo AND w.hi \
                WHERE r.occurred_at BETWEEN (SELECT MIN(lo) FROM w) AND (SELECT MAX(hi) FROM w) \
                  AND ($5::TIMESTAMPTZ IS NULL OR (r.occurred_at, r.event_id) > ($5, $6)) \
                GROUP BY 1, 2 ORDER BY 1, 2 LIMIT $7 \
             ) \
             SELECT e.event_id, e.occurred_at, e.realm_id, e.tx_id, e.correlation_id, \
                    e.causation_id, e.idempotency_key, e.actor_account_id, e.actor_character_id, \
                    e.source, e.server_node_id, e.event_type, e.reason_code, \
                    e.state_before, e.state_after, f.items \
             FROM found f JOIN {{S}}.economy_event_log e \
               ON e.event_id = f.event_id AND e.occurred_at = f.occurred_at \
             WHERE e.occurred_at BETWEEN (SELECT MIN(occurred_at) FROM found) \
                                     AND (SELECT MAX(occurred_at) FROM found) \
             ORDER BY e.occurred_at, e.event_id",
        );
        let rejections_sql = self.engine.sql(
            "SELECT DISTINCT ON (a.occurred_at, a.attempt_id) \
                    a.attempt_id, a.occurred_at, a.realm_id, a.correlation_id, a.idempotency_key, \
                    a.actor_account_id, a.entity_type, a.entity_id, a.action, a.error_code, a.details \
             FROM unnest($2::TEXT[], $3::TIMESTAMPTZ[], $4::TIMESTAMPTZ[]) AS w(item, lo, hi) \
             JOIN {{S}}.rejected_attempts a \
               ON a.realm_id = $1 AND a.entity_type = 'item' AND a.entity_id = w.item \
              AND a.occurred_at BETWEEN w.lo AND w.hi \
             WHERE ($5::TIMESTAMPTZ IS NULL OR (a.occurred_at, a.attempt_id) > ($5, $6)) \
             ORDER BY a.occurred_at, a.attempt_id LIMIT $7",
        );
        let mut results = Vec::with_capacity(2);
        for sql in [&events_sql, &rejections_sql] {
            let rows = stmt::query(sql)
                .bind(realm_id.as_str())
                .bind(&windows.items)
                .bind(&windows.from)
                .bind(&windows.to)
                .bind(cursor.map(|(at, _)| at))
                .bind(cursor.map(|(_, id)| id.as_uuid()))
                .bind(fetch_cap)
                .fetch_all(&mut *tx)
                .await
                .map_err(map_sqlx_error)?;
            results.push(rows);
        }
        tx.commit().await.map_err(map_sqlx_error)?;

        let mut entries = Vec::new();
        for row in &results[0] {
            let mut event = decode_event_row(row, EntityType::Item, "")?;
            let items: Vec<String> = row.try_get("items").map_err(map_sqlx_error)?;
            event.entity_refs = items
                .into_iter()
                .map(|id| EntityRef::new(EntityType::Item, id))
                .collect();
            entries.push(TimelineEntry::Committed(event));
        }
        for row in &results[1] {
            entries.push(TimelineEntry::Rejected(decode_rejected_row(row)?));
        }
        let mut page = into_page(entries, page_limit);
        page.truncated = lineage.is_truncated();
        Ok(page)
    }

    /// Finds all relatives of `root`, one generation per query.
    async fn load_lineage_in_tx(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        realm_id: &RealmId,
        root: InstanceId,
    ) -> Result<ItemLineage> {
        // An event is only fetched for a stack on the side that leads further.
        let link_sql = |produced: &str| {
            self.engine.sql(&format!(
                "WITH w AS MATERIALIZED ( \
                    SELECT w.item, GREATEST(w.lo, b.first_seen_at) AS lo, LEAST(w.hi, b.last_seen_at) AS hi \
                    FROM unnest($2::TEXT[], $3::TIMESTAMPTZ[], $4::TIMESTAMPTZ[]) AS w(item, lo, hi) \
                    JOIN {{{{S}}}}.entity_activity_bounds b \
                      ON b.realm_id = $1 AND b.entity_type = 'item' AND b.entity_id = w.item) \
                 SELECT e.event_type, e.occurred_at, e.state_before, e.state_after \
                 FROM w \
                 JOIN {{{{S}}}}.event_entity_refs r \
                   ON r.realm_id = $1 AND r.entity_type = 'item' AND r.entity_id = w.item \
                  AND r.occurred_at BETWEEN w.lo AND w.hi \
                 JOIN {{{{S}}}}.economy_event_log e \
                   ON e.event_id = r.event_id AND e.occurred_at = r.occurred_at \
                 WHERE r.occurred_at BETWEEN (SELECT MIN(lo) FROM w) AND (SELECT MAX(hi) FROM w) \
                   AND e.occurred_at BETWEEN (SELECT MIN(lo) FROM w) AND (SELECT MAX(hi) FROM w) \
                   AND {produced} \
                 LIMIT {}",
                MAX_LINKS_PER_GENERATION + 1
            ))
        };
        let produced_sql = link_sql(
            "CASE e.event_type \
                WHEN 'ItemSplit' THEN e.state_after #>> '{child,instance_id}' = w.item \
                WHEN 'ItemMerged' THEN e.state_before #>> '{target,instance_id}' = w.item \
                WHEN 'ItemCrafted' THEN e.state_after -> 'minted_outputs' \
                     @> jsonb_build_array(jsonb_build_object('instance_id', w.item)) \
                ELSE FALSE END",
        );
        let used_sql = link_sql(
            "CASE e.event_type \
                WHEN 'ItemSplit' THEN e.state_after ->> 'parent_instance_id' = w.item \
                WHEN 'ItemMerged' THEN e.state_before #>> '{source,instance_id}' = w.item \
                WHEN 'ItemCrafted' THEN e.state_after -> 'consumed' \
                     @> jsonb_build_array(jsonb_build_object('instance_id', w.item)) \
                ELSE FALSE END",
        );

        let mut lineage = ItemLineage::new(root);
        for _ in 0..MAX_GENERATIONS {
            let frontier = lineage.take_frontier();
            if frontier.is_empty() {
                return Ok(lineage);
            }
            for (windows, sql) in [
                (&frontier.produced, &produced_sql),
                (&frontier.used, &used_sql),
            ] {
                if windows.is_empty() {
                    continue;
                }
                let columns = WindowColumns::new(windows);
                let rows = stmt::query(sql)
                    .bind(realm_id.as_str())
                    .bind(&columns.items)
                    .bind(&columns.from)
                    .bind(&columns.to)
                    .fetch_all(&mut **tx)
                    .await
                    .map_err(map_sqlx_error)?;
                if rows.len() > MAX_LINKS_PER_GENERATION {
                    lineage.mark_truncated();
                }
                for row in &rows {
                    let event_type: String = row.try_get("event_type").map_err(map_sqlx_error)?;
                    let before: Option<Value> =
                        row.try_get("state_before").map_err(map_sqlx_error)?;
                    let after: Option<Value> =
                        row.try_get("state_after").map_err(map_sqlx_error)?;
                    if let Some(link) = LineageLink::from_event(
                        EventType::from_str(&event_type)?,
                        row.try_get("occurred_at").map_err(map_sqlx_error)?,
                        before.as_ref(),
                        after.as_ref(),
                    ) {
                        lineage.absorb(&link);
                    }
                }
            }
        }
        if !lineage.take_frontier().is_empty() {
            lineage.mark_truncated();
        }
        Ok(lineage)
    }

    /// Unified chronological timeline for an account (or post-anonymization `SubjectId` UUID) in `realm_id`.
    pub async fn debug_player(
        &self,
        realm_id: &RealmId,
        account_id: &AccountId,
        from: Option<DateTime<Utc>>,
        to: Option<DateTime<Utc>>,
        cursor: Option<&str>,
        limit: usize,
    ) -> Result<CursorPage<TimelineEntry>> {
        let (mut tx, _) = self.engine.begin_read_tx().await?;
        let subject = self
            .engine
            .lookup_subject_in_tx(&mut tx, realm_id, account_id)
            .await?;
        tx.commit().await.map_err(map_sqlx_error)?;
        let resolved = match subject {
            Some(sid) => sid.to_string(),
            None => {
                // Allow forensic lookups directly by opaque SubjectId UUID after GDPR anonymization.
                if Uuid::parse_str(account_id.as_str()).is_ok() {
                    account_id.to_string()
                } else {
                    return Ok(CursorPage {
                        items: Vec::new(),
                        next_cursor: None,
                        truncated: false,
                    });
                }
            }
        };
        self.timeline_for(
            realm_id,
            EntityType::Account,
            &resolved,
            from,
            to,
            cursor,
            limit,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn timeline_for(
        &self,
        realm_id: &RealmId,
        entity_type: EntityType,
        entity_id: &str,
        from: Option<DateTime<Utc>>,
        to: Option<DateTime<Utc>>,
        cursor: Option<&str>,
        limit: usize,
    ) -> Result<CursorPage<TimelineEntry>> {
        let page_limit = limit.clamp(1, 500);
        let parsed_cursor = match cursor {
            Some(c) => Some(parse_cursor(c)?),
            None => None,
        };

        let (mut tx, _) = self.engine.begin_read_tx().await?;

        // Read realm-scoped unpartitioned activity bounds so PostgreSQL prunes weekly partitions cleanly.
        let bounds_sql = self.engine.sql(
            "SELECT first_seen_at, last_seen_at \
             FROM {{S}}.entity_activity_bounds \
             WHERE realm_id = $1 AND entity_type = $2 AND entity_id = $3",
        );
        let bounds = stmt::query(&bounds_sql)
            .bind(realm_id.as_str())
            .bind(entity_type.as_str())
            .bind(entity_id)
            .fetch_optional(&mut *tx)
            .await
            .map_err(map_sqlx_error)?;

        let mut entries: Vec<TimelineEntry> = Vec::new();
        let fetch_cap = i64::try_from(page_limit + 1).unwrap_or(501);

        if let Some(b) = bounds {
            let first_seen: DateTime<Utc> = b.try_get("first_seen_at").map_err(map_sqlx_error)?;
            let last_seen: DateTime<Utc> = b.try_get("last_seen_at").map_err(map_sqlx_error)?;
            let lower = from.map_or(first_seen, |f| f.max(first_seen));
            let upper = to.map_or(last_seen, |t| t.min(last_seen));

            if lower <= upper {
                let (cur_ts, cur_id) = parsed_cursor
                    .map(|(t, id)| (Some(t), Some(id.as_uuid())))
                    .unwrap_or((None, None));
                let committed_sql = self.engine.sql(
                    "SELECT e.event_id, e.occurred_at, e.realm_id, e.tx_id, e.correlation_id, \
                            e.causation_id, e.idempotency_key, e.actor_account_id, e.actor_character_id, \
                            e.source, e.server_node_id, e.event_type, e.reason_code, \
                            e.state_before, e.state_after \
                     FROM {{S}}.event_entity_refs r \
                     JOIN {{S}}.economy_event_log e \
                       ON e.event_id = r.event_id AND e.occurred_at = r.occurred_at \
                     WHERE r.realm_id = $1 AND e.realm_id = $1 \
                       AND r.entity_type = $2 AND r.entity_id = $3 \
                       AND r.occurred_at >= $4 AND r.occurred_at <= $5 \
                       AND e.occurred_at >= $4 AND e.occurred_at <= $5 \
                       AND ($6::TIMESTAMPTZ IS NULL OR (e.occurred_at, e.event_id) > ($6, $7)) \
                     ORDER BY e.occurred_at ASC, e.event_id ASC \
                     LIMIT $8",
                );
                let rows = stmt::query(&committed_sql)
                    .bind(realm_id.as_str())
                    .bind(entity_type.as_str())
                    .bind(entity_id)
                    .bind(lower)
                    .bind(upper)
                    .bind(cur_ts)
                    .bind(cur_id)
                    .bind(fetch_cap)
                    .fetch_all(&mut *tx)
                    .await
                    .map_err(map_sqlx_error)?;

                for row in rows {
                    let ev = decode_event_row(&row, entity_type, entity_id)?;
                    entries.push(TimelineEntry::Committed(ev));
                }
            }
        }

        // Fetch realm-scoped rejected attempts interleaved by (occurred_at, attempt_id).
        let (cur_ts, cur_id) = parsed_cursor
            .map(|(t, id)| (Some(t), Some(id.as_uuid())))
            .unwrap_or((None, None));
        let rej_sql = if entity_type == EntityType::Account {
            self.engine.sql(
                "SELECT attempt_id, occurred_at, realm_id, correlation_id, idempotency_key, \
                        actor_account_id, entity_type, entity_id, action, error_code, details \
                 FROM {{S}}.rejected_attempts \
                 WHERE realm_id = $1 \
                   AND (actor_account_id = $2 OR (entity_type = 'account' AND entity_id = $2)) \
                   AND ($3::TIMESTAMPTZ IS NULL OR occurred_at >= $3) \
                   AND ($4::TIMESTAMPTZ IS NULL OR occurred_at <= $4) \
                   AND ($5::TIMESTAMPTZ IS NULL OR (occurred_at, attempt_id) > ($5, $6)) \
                 ORDER BY occurred_at ASC, attempt_id ASC \
                 LIMIT $7",
            )
        } else {
            self.engine.sql(
                "SELECT attempt_id, occurred_at, realm_id, correlation_id, idempotency_key, \
                        actor_account_id, entity_type, entity_id, action, error_code, details \
                 FROM {{S}}.rejected_attempts \
                 WHERE realm_id = $1 AND entity_type = $8 AND entity_id = $2 \
                   AND ($3::TIMESTAMPTZ IS NULL OR occurred_at >= $3) \
                   AND ($4::TIMESTAMPTZ IS NULL OR occurred_at <= $4) \
                   AND ($5::TIMESTAMPTZ IS NULL OR (occurred_at, attempt_id) > ($5, $6)) \
                 ORDER BY occurred_at ASC, attempt_id ASC \
                 LIMIT $7",
            )
        };

        let mut q = stmt::query(&rej_sql)
            .bind(realm_id.as_str())
            .bind(entity_id)
            .bind(from)
            .bind(to)
            .bind(cur_ts)
            .bind(cur_id)
            .bind(fetch_cap);
        if entity_type != EntityType::Account {
            q = q.bind(entity_type.as_str());
        }
        let rej_rows = q.fetch_all(&mut *tx).await.map_err(map_sqlx_error)?;

        tx.commit().await.map_err(map_sqlx_error)?;

        for row in rej_rows {
            entries.push(TimelineEntry::Rejected(decode_rejected_row(&row)?));
        }

        Ok(into_page(entries, page_limit))
    }
}

/// Lineage windows as parallel arrays for `unnest`. PostgreSQL has infinite timestamps, but
/// `chrono` does not, so open ends use bounds no event can lie beyond.
struct WindowColumns {
    items: Vec<String>,
    from: Vec<DateTime<Utc>>,
    to: Vec<DateTime<Utc>>,
}

impl WindowColumns {
    fn new(windows: &[LineageWindow]) -> Self {
        let far_future = DateTime::from_timestamp(253_402_300_799, 0).unwrap_or_default();
        Self {
            items: windows.iter().map(|w| w.item.to_string()).collect(),
            from: windows
                .iter()
                .map(|w| w.from.unwrap_or(DateTime::UNIX_EPOCH))
                .collect(),
            to: windows.iter().map(|w| w.to.unwrap_or(far_future)).collect(),
        }
    }
}

/// Orders entries and cuts them to one page.
fn into_page(mut entries: Vec<TimelineEntry>, page_limit: usize) -> CursorPage<TimelineEntry> {
    entries.sort_by_key(|e| (e.occurred_at(), e.entry_id()));
    let has_more = entries.len() > page_limit;
    entries.truncate(page_limit);
    CursorPage {
        next_cursor: entries
            .last()
            .filter(|_| has_more)
            .map(|last| format!("{}|{}", last.occurred_at().to_rfc3339(), last.entry_id())),
        items: entries,
        truncated: false,
    }
}

fn parse_cursor(cursor: &str) -> Result<(DateTime<Utc>, EventId)> {
    let (ts_str, id_str) = cursor
        .split_once('|')
        .ok_or_else(|| EconomyError::InvalidInput {
            field: "cursor".to_string(),
            reason: "cursor must be `<rfc3339>|<uuid>`".to_string(),
        })?;
    let ts = DateTime::parse_from_rfc3339(ts_str)
        .map_err(|e| EconomyError::InvalidInput {
            field: "cursor".to_string(),
            reason: format!("invalid cursor timestamp: {e}"),
        })?
        .with_timezone(&Utc);
    let id = EventId::from_str(id_str)?;
    Ok((ts, id))
}

fn decode_event_row(
    row: &sqlx::postgres::PgRow,
    entity_type: EntityType,
    entity_id: &str,
) -> Result<EconomyEvent> {
    let source_str: String = row.try_get("source").map_err(map_sqlx_error)?;
    let source = EventSource::from_str(&source_str).unwrap_or(EventSource::PlayerRpc);
    let ev_str: String = row.try_get("event_type").map_err(map_sqlx_error)?;
    let event_type = EventType::from_str(&ev_str)?;
    let idem_opt: Option<String> = row.try_get("idempotency_key").map_err(map_sqlx_error)?;
    let char_opt: Option<String> = row.try_get("actor_character_id").map_err(map_sqlx_error)?;
    let caus_opt: Option<uuid::Uuid> = row.try_get("causation_id").map_err(map_sqlx_error)?;
    Ok(EconomyEvent {
        event_id: EventId::from_uuid(row.try_get("event_id").map_err(map_sqlx_error)?),
        occurred_at: row.try_get("occurred_at").map_err(map_sqlx_error)?,
        realm_id: RealmId::from_stored(
            row.try_get::<String, _>("realm_id")
                .map_err(map_sqlx_error)?,
        )?,
        tx_id: TxId::from_uuid(row.try_get("tx_id").map_err(map_sqlx_error)?),
        correlation_id: CorrelationId::from_uuid(
            row.try_get("correlation_id").map_err(map_sqlx_error)?,
        ),
        causation_id: caus_opt.map(EventId::from_uuid),
        idempotency_key: idem_opt.map(IdempotencyKey::from_stored).transpose()?,
        actor_account_id: row.try_get("actor_account_id").map_err(map_sqlx_error)?,
        actor_character_id: char_opt.map(CharacterId::from_stored).transpose()?,
        source,
        server_node_id: row.try_get("server_node_id").map_err(map_sqlx_error)?,
        event_type,
        reason_code: row.try_get("reason_code").map_err(map_sqlx_error)?,
        state_before: row.try_get("state_before").map_err(map_sqlx_error)?,
        state_after: row.try_get("state_after").map_err(map_sqlx_error)?,
        entity_refs: vec![EntityRef::new(entity_type, entity_id)],
    })
}

fn decode_rejected_row(row: &sqlx::postgres::PgRow) -> Result<RejectedAttempt> {
    let idem_opt: Option<String> = row.try_get("idempotency_key").map_err(map_sqlx_error)?;
    let actor_opt: Option<String> = row.try_get("actor_account_id").map_err(map_sqlx_error)?;
    let et_opt: Option<String> = row.try_get("entity_type").map_err(map_sqlx_error)?;
    let entity_type = et_opt.as_deref().and_then(|s| EntityType::from_str(s).ok());
    Ok(RejectedAttempt {
        attempt_id: EventId::from_uuid(row.try_get("attempt_id").map_err(map_sqlx_error)?),
        occurred_at: row.try_get("occurred_at").map_err(map_sqlx_error)?,
        realm_id: RealmId::from_stored(
            row.try_get::<String, _>("realm_id")
                .map_err(map_sqlx_error)?,
        )?,
        correlation_id: CorrelationId::from_uuid(
            row.try_get("correlation_id").map_err(map_sqlx_error)?,
        ),
        idempotency_key: idem_opt.map(IdempotencyKey::from_stored).transpose()?,
        actor_account_id: actor_opt.map(AccountId::from_stored).transpose()?,
        entity_type,
        entity_id: row.try_get("entity_id").map_err(map_sqlx_error)?,
        action: row.try_get("action").map_err(map_sqlx_error)?,
        error_code: row.try_get("error_code").map_err(map_sqlx_error)?,
        details: row.try_get("details").map_err(map_sqlx_error)?,
    })
}
