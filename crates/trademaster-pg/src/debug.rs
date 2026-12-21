//! Realm-scoped, cursor-paginated forensic debug queries (`debug_trade`, `trace_item`, `debug_player`)
//! using `entity_activity_bounds` for automatic PostgreSQL partition pruning and interleaving
//! committed events with out-of-transaction `rejected_attempts`.

use crate::PgEconomy;
use crate::error::map_sqlx_error;
use chrono::{DateTime, Utc};
use sqlx::Row;
use std::str::FromStr;
use trademaster_domain::{
    AccountId, CharacterId, CorrelationId, CursorPage, EconomyError, EconomyEvent, EntityRef,
    EntityType, EventId, EventSource, EventType, IdempotencyKey, InstanceId, ListingId, RealmId,
    RejectedAttempt, Result, TimelineEntry, TradeId, TxId,
};
use uuid::Uuid;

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

    /// Full lineage timeline of an item instance within `realm_id` across mint, splits, merges, locks, and trades.
    pub async fn trace_item(
        &self,
        realm_id: &RealmId,
        instance_id: InstanceId,
        cursor: Option<&str>,
        limit: usize,
    ) -> Result<CursorPage<TimelineEntry>> {
        self.timeline_for(
            realm_id,
            EntityType::Item,
            &instance_id.to_string(),
            None,
            None,
            cursor,
            limit,
        )
        .await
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
        let resolved = match self.engine.lookup_subject_id(realm_id, account_id).await? {
            Some(sid) => sid.to_string(),
            None => {
                // Allow forensic lookups directly by opaque SubjectId UUID after GDPR anonymization.
                if Uuid::parse_str(account_id.as_str()).is_ok() {
                    account_id.to_string()
                } else {
                    return Ok(CursorPage {
                        items: Vec::new(),
                        next_cursor: None,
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

        // Read realm-scoped unpartitioned activity bounds so PostgreSQL prunes weekly partitions cleanly.
        let bounds_sql = self.engine.sql(
            "SELECT first_seen_at, last_seen_at \
             FROM {{S}}.entity_activity_bounds \
             WHERE realm_id = $1 AND entity_type = $2 AND entity_id = $3",
        );
        let bounds = sqlx::query(&bounds_sql)
            .bind(realm_id.as_str())
            .bind(entity_type.as_str())
            .bind(entity_id)
            .fetch_optional(&self.engine.pool)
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
                let rows = sqlx::query(&committed_sql)
                    .bind(realm_id.as_str())
                    .bind(entity_type.as_str())
                    .bind(entity_id)
                    .bind(lower)
                    .bind(upper)
                    .bind(cur_ts)
                    .bind(cur_id)
                    .bind(fetch_cap)
                    .fetch_all(&self.engine.pool)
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

        let mut q = sqlx::query(&rej_sql)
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
        let rej_rows = q
            .fetch_all(&self.engine.pool)
            .await
            .map_err(map_sqlx_error)?;

        for row in rej_rows {
            entries.push(TimelineEntry::Rejected(decode_rejected_row(&row)?));
        }

        entries.sort_by_key(|e| (e.occurred_at(), e.entry_id()));
        let has_more = entries.len() > page_limit;
        entries.truncate(page_limit);
        let next_cursor = if has_more {
            entries
                .last()
                .map(|last| format!("{}|{}", last.occurred_at().to_rfc3339(), last.entry_id()))
        } else {
            None
        };

        Ok(CursorPage {
            items: entries,
            next_cursor,
        })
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
        realm_id: RealmId::new(
            row.try_get::<String, _>("realm_id")
                .map_err(map_sqlx_error)?,
        )?,
        tx_id: TxId::from_uuid(row.try_get("tx_id").map_err(map_sqlx_error)?),
        correlation_id: CorrelationId::from_uuid(
            row.try_get("correlation_id").map_err(map_sqlx_error)?,
        ),
        causation_id: caus_opt.map(EventId::from_uuid),
        idempotency_key: idem_opt.map(IdempotencyKey::new).transpose()?,
        actor_account_id: row.try_get("actor_account_id").map_err(map_sqlx_error)?,
        actor_character_id: char_opt.map(CharacterId::new).transpose()?,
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
        realm_id: RealmId::new(
            row.try_get::<String, _>("realm_id")
                .map_err(map_sqlx_error)?,
        )?,
        correlation_id: CorrelationId::from_uuid(
            row.try_get("correlation_id").map_err(map_sqlx_error)?,
        ),
        idempotency_key: idem_opt.map(IdempotencyKey::new).transpose()?,
        actor_account_id: actor_opt.map(AccountId::new).transpose()?,
        entity_type,
        entity_id: row.try_get("entity_id").map_err(map_sqlx_error)?,
        action: row.try_get("action").map_err(map_sqlx_error)?,
        error_code: row.try_get("error_code").map_err(map_sqlx_error)?,
        details: row.try_get("details").map_err(map_sqlx_error)?,
    })
}
