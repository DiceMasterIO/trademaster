//! Storage of transfer edges and the queries that read one transfer's neighbourhood.

use crate::graph::{GRAPH_WINDOW, GraphSignals, TransferEdge, detect_wash_cycle, loop_amounts};
use crate::rules::RiskConfig;
use chrono::{DateTime, Duration, Utc};
use sqlx::{Postgres, Row, Transaction};
use trademaster_domain::{CurrencyId, EconomyError, RealmId};
use trademaster_pg::{PgEconomy, TxResult, stmt};
use uuid::Uuid;

/// Twice as long as the rules look back, to spare slow transactions the edge of the window.
const EDGE_RETENTION: Duration = Duration::days(2);
/// Rows deleted per poll at most.
const PRUNE_BATCH: i64 = 5_000;
/// A transfer may be delivered after newer ones if its transaction took long to commit.
const LATE_COMMIT: Duration = Duration::hours(1);
/// Newest payments added up per direction.
const MAX_PAYMENTS_SUMMED: i64 = 2_000;
/// Payments of a fitting size considered per subject, and subjects visited by a loop search.
/// Only the surroundings of accounts with many large payments of about the same size are ever
/// cut short.
const MAX_PAYMENTS_PER_SUBJECT: i64 = 64;
const MAX_SUBJECTS: i64 = 256;

/// The movements of money in one event.
pub(crate) struct EdgeSource {
    pub outbox_id: Uuid,
    pub tx_id: Uuid,
    pub occurred_at: DateTime<Utc>,
}

/// Net movement of one currency.
pub(crate) struct NewEdge {
    pub currency_id: CurrencyId,
    pub from: Uuid,
    pub to: Uuid,
    pub amount: i64,
    /// Judged by the configuration of the consumer that recorded it.
    pub one_sided: bool,
    /// Paid for an auction purchase.
    pub auction: bool,
}

/// Records an event's movements and returns their position in delivery order, or `None` when
/// the event was rolled back. Movements that are already known, because another consumer saw
/// the event first, keep their position.
pub(crate) async fn record_in_tx(
    economy: &PgEconomy,
    tx: &mut Transaction<'_, Postgres>,
    realm_id: &RealmId,
    source: &EdgeSource,
    edges: &[NewEdge],
) -> TxResult<Option<i64>> {
    let currencies: Vec<&str> = edges.iter().map(|e| e.currency_id.as_str()).collect();
    let from: Vec<Uuid> = edges.iter().map(|e| e.from).collect();
    let to: Vec<Uuid> = edges.iter().map(|e| e.to).collect();
    let amounts: Vec<i64> = edges.iter().map(|e| e.amount).collect();
    let one_sided: Vec<bool> = edges.iter().map(|e| e.one_sided).collect();
    let auction: Vec<bool> = edges.iter().map(|e| e.auction).collect();
    let known = "SELECT max(edge_seq) FROM {{S}}.risk_transfer_edges WHERE source_outbox_id = $1";
    let seq: Option<i64> = stmt::query_scalar(&economy.sql(&format!(
        "WITH added AS ( \
             INSERT INTO {{{{S}}}}.risk_transfer_edges \
             (source_outbox_id, currency_id, realm_id, from_subject, to_subject, amount, \
              occurred_at, tx_id, one_sided, auction) \
             SELECT $1, e.currency_id, $2, e.from_subject, e.to_subject, e.amount, $3, $4, e.one_sided, e.auction \
             FROM UNNEST($5::TEXT[], $6::UUID[], $7::UUID[], $8::BIGINT[], $9::BOOL[], $10::BOOL[]) \
                  AS e(currency_id, from_subject, to_subject, amount, one_sided, auction) \
             WHERE NOT EXISTS (SELECT 1 FROM {{{{S}}}}.rolled_back_txs \
                               WHERE realm_id = $2 AND target_tx_id = $4) \
             ON CONFLICT DO NOTHING RETURNING edge_seq) \
         SELECT COALESCE((SELECT max(edge_seq) FROM added), ({known}))"
    )))
    .bind(source.outbox_id)
    .bind(realm_id.as_str())
    .bind(source.occurred_at)
    .bind(source.tx_id)
    .bind(currencies)
    .bind(from)
    .bind(to)
    .bind(amounts)
    .bind(one_sided)
    .bind(auction)
    .fetch_one(&mut **tx)
    .await?;
    if seq.is_some() || was_rolled_back_in_tx(economy, tx, realm_id, source.tx_id).await? {
        return Ok(seq);
    }
    // Another consumer recorded the event while this statement was running.
    Ok(stmt::query_scalar(&economy.sql(known))
        .bind(source.outbox_id)
        .fetch_one(&mut **tx)
        .await?)
}

/// Whether an operator reversed the transaction.
pub(crate) async fn was_rolled_back_in_tx(
    economy: &PgEconomy,
    tx: &mut Transaction<'_, Postgres>,
    realm_id: &RealmId,
    tx_id: Uuid,
) -> TxResult<bool> {
    Ok(stmt::query_scalar(&economy.sql(
        "SELECT EXISTS (SELECT 1 FROM {{S}}.rolled_back_txs \
                        WHERE realm_id = $1 AND target_tx_id = $2)",
    ))
    .bind(realm_id.as_str())
    .bind(tx_id)
    .fetch_one(&mut **tx)
    .await?)
}

/// Forgets everything a rolled-back transaction moved.
pub(crate) async fn forget_in_tx(
    economy: &PgEconomy,
    tx: &mut Transaction<'_, Postgres>,
    realm_id: &RealmId,
    target_tx_id: Uuid,
) -> TxResult<()> {
    stmt::query(
        &economy.sql("DELETE FROM {{S}}.risk_transfer_edges WHERE realm_id = $1 AND tx_id = $2"),
    )
    .bind(realm_id.as_str())
    .bind(target_tx_id)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

/// Reads the signals of [`GraphSignals::from_edges`] for a recorded edge, touching only the
/// payments of the subjects around it.
pub(crate) async fn signals_in_tx(
    economy: &PgEconomy,
    tx: &mut Transaction<'_, Postgres>,
    config: &RiskConfig,
    realm_id: &RealmId,
    edge: &NewEdge,
    occurred_at: DateTime<Utc>,
    edge_seq: i64,
) -> TxResult<GraphSignals> {
    let since = occurred_at - GRAPH_WINDOW;
    let until = occurred_at + LATE_COMMIT;
    // Each part reads at most `$8` of the newest payments, so an account with hundreds of
    // thousands of payments a day costs no more than a busy one. Where that cuts the money
    // given short, the money received is counted from the same moment on.
    let row = stmt::query(&economy.sql(
        "WITH sent AS MATERIALIZED ( \
             SELECT amount, occurred_at FROM {{S}}.risk_transfer_edges \
             WHERE NOT $10 AND NOT auction \
               AND realm_id = $1 AND currency_id = $2 AND from_subject = $3 AND to_subject = $4 \
               AND occurred_at > $5 AND occurred_at <= $6 AND edge_seq <= $7 \
             ORDER BY occurred_at DESC LIMIT $8), \
         given AS MATERIALIZED ( \
             SELECT to_subject, amount, occurred_at FROM {{S}}.risk_transfer_edges \
             WHERE $9 AND one_sided \
               AND realm_id = $1 AND currency_id = $2 AND from_subject = $3 \
               AND occurred_at > $5 AND occurred_at <= $6 AND edge_seq <= $7 \
             ORDER BY occurred_at DESC LIMIT $8) \
         SELECT (SELECT count(*) FROM sent) AS pair_tx_count, \
                (SELECT COALESCE(sum(amount), 0)::TEXT FROM sent) AS pair_sent, \
                (SELECT COALESCE(sum(amount), 0)::TEXT FROM ( \
                     SELECT amount FROM {{S}}.risk_transfer_edges \
                     WHERE NOT $10 AND NOT auction \
                       AND realm_id = $1 AND currency_id = $2 AND from_subject = $4 AND to_subject = $3 \
                       AND occurred_at > $5 AND occurred_at <= $6 AND edge_seq <= $7 \
                       AND occurred_at >= COALESCE( \
                           (SELECT min(occurred_at) FROM sent HAVING count(*) = $8), $5) \
                     ORDER BY occurred_at DESC LIMIT $8) r) AS pair_returned, \
                (SELECT count(DISTINCT to_subject) FROM given) AS receivers, \
                (SELECT COALESCE(sum(amount), 0)::TEXT FROM given) AS given, \
                (SELECT COALESCE(sum(amount), 0)::TEXT FROM ( \
                     SELECT amount FROM {{S}}.risk_transfer_edges \
                     WHERE $9 AND one_sided \
                       AND realm_id = $1 AND currency_id = $2 AND to_subject = $3 \
                       AND occurred_at > $5 AND occurred_at <= $6 AND edge_seq <= $7 \
                       AND occurred_at >= COALESCE( \
                           (SELECT min(occurred_at) FROM given HAVING count(*) = $8), $5) \
                     ORDER BY occurred_at DESC LIMIT $8) r) AS received",
    ))
    .bind(realm_id.as_str())
    .bind(edge.currency_id.as_str())
    .bind(edge.from)
    .bind(edge.to)
    .bind(since)
    .bind(until)
    .bind(edge_seq)
    .bind(MAX_PAYMENTS_SUMMED)
    .bind(edge.one_sided)
    .bind(edge.auction)
    .fetch_one(&mut **tx)
    .await?;
    let total = |column: &str| -> TxResult<i128> {
        let raw: String = row.try_get(column)?;
        raw.parse().map_err(|_| {
            EconomyError::Internal {
                message: format!("unexpected transfer total `{raw}`"),
            }
            .into()
        })
    };
    let receivers: i64 = row.try_get("receivers")?;
    Ok(GraphSignals {
        pair_tx_count: row.try_get("pair_tx_count")?,
        pair_sent: total("pair_sent")?,
        pair_returned: total("pair_returned")?,
        receivers: usize::try_from(receivers).unwrap_or(usize::MAX),
        given_total: total("given")?,
        received_total: total("received")?,
        wash_cycle: {
            let focus = TransferEdge {
                from: edge.from.to_string(),
                to: edge.to.to_string(),
                currency_id: edge.currency_id.clone(),
                amount: edge.amount,
                occurred_at,
                one_sided: edge.one_sided,
                auction: edge.auction,
            };
            let candidates = loop_candidates_in_tx(
                economy,
                tx,
                config,
                realm_id,
                edge,
                (since, until),
                edge_seq,
            )
            .await?;
            detect_wash_cycle(config, &focus, &candidates)
        },
    })
}

/// Collects payments that could form a loop with `edge` by following the money backwards
/// from its sender.
async fn loop_candidates_in_tx(
    economy: &PgEconomy,
    tx: &mut Transaction<'_, Postgres>,
    config: &RiskConfig,
    realm_id: &RealmId,
    edge: &NewEdge,
    (since, until): (DateTime<Utc>, DateTime<Utc>),
    edge_seq: i64,
) -> TxResult<Vec<TransferEdge>> {
    let Some(amounts) = loop_amounts(config, &edge.currency_id, edge.amount) else {
        return Ok(Vec::new());
    };
    let payments_to = |subject: &str| {
        format!(
            "SELECT from_subject, amount, occurred_at, one_sided, auction \
             FROM {{{{S}}}}.risk_transfer_edges \
             WHERE realm_id = $1 AND currency_id = $2 AND to_subject = {subject} \
               AND amount BETWEEN $8 AND $9 \
               AND occurred_at > $5 AND occurred_at <= $6 AND edge_seq < $7"
        )
    };
    // Subjects at the last step matter only if the receiver paid them, which completes a
    // loop. That is looked up by the pair, whatever else they were paid.
    let rows = stmt::query(&economy.sql(&format!(
        "WITH RECURSIVE walk(subject, step) AS ( \
             SELECT $3::UUID, 1 \
             UNION \
             SELECT e.from_subject, w.step + 1 FROM walk w \
             CROSS JOIN LATERAL ({} ORDER BY amount DESC LIMIT $11) e \
             WHERE w.step < $10 AND e.from_subject <> $4 AND e.from_subject <> $3), \
         reached AS MATERIALIZED ( \
             SELECT subject, min(step) AS step \
             FROM (SELECT subject, step FROM walk LIMIT $12) w GROUP BY subject) \
         SELECT e.from_subject, r.subject AS to_subject, e.amount, e.occurred_at, e.one_sided, e.auction \
         FROM reached r \
         CROSS JOIN LATERAL ({} ORDER BY amount DESC LIMIT $11) e \
         WHERE r.step < $10 AND e.from_subject <> $4 \
         UNION ALL \
         SELECT $4, r.subject, e.amount, e.occurred_at, e.one_sided, e.auction \
         FROM reached r \
         CROSS JOIN LATERAL ( \
             SELECT amount, occurred_at, one_sided, auction FROM {{{{S}}}}.risk_transfer_edges \
             WHERE realm_id = $1 AND currency_id = $2 AND from_subject = $4 \
               AND to_subject = r.subject AND amount BETWEEN $8 AND $9 \
               AND occurred_at > $5 AND occurred_at <= $6 AND edge_seq < $7 \
             ORDER BY occurred_at DESC LIMIT $11) e",
        payments_to("w.subject"),
        payments_to("r.subject"),
    )))
    .bind(realm_id.as_str())
    .bind(edge.currency_id.as_str())
    .bind(edge.from)
    .bind(edge.to)
    .bind(since)
    .bind(until)
    .bind(edge_seq)
    .bind(amounts.start())
    .bind(amounts.end())
    .bind(i32::try_from(config.wash_cycle_max_hops - 1).unwrap_or(i32::MAX))
    .bind(MAX_PAYMENTS_PER_SUBJECT)
    .bind(MAX_SUBJECTS)
    .fetch_all(&mut **tx)
    .await?;
    rows.iter()
        .map(|row| {
            Ok(TransferEdge {
                from: row.try_get::<Uuid, _>("from_subject")?.to_string(),
                to: row.try_get::<Uuid, _>("to_subject")?.to_string(),
                currency_id: edge.currency_id.clone(),
                amount: row.try_get("amount")?,
                occurred_at: row.try_get("occurred_at")?,
                one_sided: row.try_get("one_sided")?,
                auction: row.try_get("auction")?,
            })
        })
        .collect()
}

/// Deletes a batch of edges no consumer needs any more.
pub(crate) async fn prune_in_tx(
    economy: &PgEconomy,
    tx: &mut Transaction<'_, Postgres>,
    now: DateTime<Utc>,
) -> TxResult<()> {
    // A consumer catching up on old events still relates them to edges of their own time.
    let slowest: Option<DateTime<Utc>> = stmt::query_scalar(&economy.sql(
        "SELECT min(o.occurred_at) FROM {{S}}.outbox_consumers c \
         JOIN {{S}}.outbox_events o ON o.outbox_id = c.last_outbox_id \
         WHERE c.consumer_id LIKE 'risk:%'",
    ))
    .fetch_one(&mut **tx)
    .await?;
    let cutoff = slowest.map_or(now, |s| s.min(now)) - EDGE_RETENTION;
    stmt::query(&economy.sql(
        "WITH old AS MATERIALIZED ( \
             SELECT source_outbox_id, currency_id FROM {{S}}.risk_transfer_edges \
             WHERE occurred_at < $1 LIMIT $2 FOR UPDATE SKIP LOCKED) \
         DELETE FROM {{S}}.risk_transfer_edges e USING old \
         WHERE e.source_outbox_id = old.source_outbox_id AND e.currency_id = old.currency_id",
    ))
    .bind(cutoff)
    .bind(PRUNE_BATCH)
    .execute(&mut **tx)
    .await?;
    Ok(())
}
