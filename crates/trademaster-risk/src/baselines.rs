//! Rolling fair market values computed from auction sales.

use crate::rules::{BASELINE_WINDOW, ConfidenceLevel, MarketPriceBaseline};
use chrono::{DateTime, Duration, Utc};
use sqlx::postgres::PgRow;
use sqlx::{Postgres, Row, Transaction};
use std::str::FromStr;
use trademaster_domain::{CurrencyId, RealmId, Result, TemplateId};
use trademaster_pg::migrate::advisory_lock_key;
use trademaster_pg::{PgEconomy, TxResult, stmt};

const SHORT_WINDOW: Duration = Duration::hours(24);
/// Baselines written per statement.
const UPSERT_BATCH: usize = 1_000;

/// Recomputes every baseline with sales in the window and clears those without. Returns how
/// many were computed; 0 when another process is already at it.
pub(crate) async fn refresh(economy: &PgEconomy) -> Result<usize> {
    economy
        .execute_with_retries(|_| async move {
            let (mut tx, now) = economy.begin_maintenance_tx().await?;
            let acquired: bool = stmt::query_scalar("SELECT pg_try_advisory_xact_lock($1)")
                .bind(advisory_lock_key(
                    &economy.config().schema,
                    "risk_refresh_baselines",
                ))
                .fetch_one(&mut *tx)
                .await?;
            let mut computed = Vec::new();
            if acquired {
                computed = aggregate(economy, &mut tx, now).await?;
                for batch in computed.chunks(UPSERT_BATCH) {
                    store(economy, &mut tx, batch).await?;
                }
                clear_unsold(economy, &mut tx, &computed, now).await?;
            }
            tx.commit().await?;
            Ok(computed.len())
        })
        .await
}

struct Computed {
    baseline: MarketPriceBaseline,
    reset_at: Option<DateTime<Utc>>,
}

/// The two inner values of an even number of prices are found by looking for the middle from
/// either end. See `compute_trimmed_median` for why trimming needs no step of its own.
async fn aggregate(
    economy: &PgEconomy,
    tx: &mut Transaction<'_, Postgres>,
    now: DateTime<Utc>,
) -> TxResult<Vec<Computed>> {
    let rows = stmt::query(&economy.sql(
        "SELECT g.*, g.short_low / 2 + g.short_high / 2 + (g.short_low % 2 + g.short_high % 2) / 2 \
                    AS short_median_price, \
                g.med_low / 2 + g.med_high / 2 + (g.med_low % 2 + g.med_high % 2) / 2 \
                    AS med_median_price \
         FROM (SELECT s.realm_id, s.template_id, s.valuation_bucket, s.currency_id, \
                      r.reset_at, r.discovery_until, \
                      percentile_disc(0.5) WITHIN GROUP (ORDER BY s.unit_price) \
                          FILTER (WHERE s.sold_at >= $2) AS short_low, \
                      percentile_disc(0.5) WITHIN GROUP (ORDER BY s.unit_price DESC) \
                          FILTER (WHERE s.sold_at >= $2) AS short_high, \
                      LEAST(count(*) FILTER (WHERE s.sold_at >= $2), 2147483647)::INT \
                          AS short_sample_size, \
                      LEAST(count(DISTINCT s.buyer_subject_id) FILTER (WHERE s.sold_at >= $2), 2147483647)::INT \
                          AS short_unique_buyers, \
                      percentile_disc(0.5) WITHIN GROUP (ORDER BY s.unit_price) AS med_low, \
                      percentile_disc(0.5) WITHIN GROUP (ORDER BY s.unit_price DESC) AS med_high, \
                      LEAST(count(*), 2147483647)::INT AS med_sample_size, \
                      LEAST(count(DISTINCT s.buyer_subject_id), 2147483647)::INT AS med_unique_buyers \
               FROM {{S}}.auction_sales_history s \
               LEFT JOIN {{S}}.market_resets r USING (realm_id, template_id) \
               WHERE s.sold_at >= $1 AND (r.reset_at IS NULL OR s.sold_at > r.reset_at) \
                 AND s.rolled_back_at IS NULL \
               GROUP BY s.realm_id, s.template_id, s.valuation_bucket, s.currency_id, \
                        r.reset_at, r.discovery_until) g \
         ORDER BY g.realm_id, g.template_id, g.valuation_bucket, g.currency_id",
    ))
    .bind(now - BASELINE_WINDOW)
    .bind(now - SHORT_WINDOW)
    .fetch_all(&mut **tx)
    .await?;
    rows.iter()
        .map(|r| {
            let mut baseline = MarketPriceBaseline {
                realm_id: RealmId::from_stored(r.try_get::<String, _>("realm_id")?)?,
                template_id: TemplateId::from_stored(r.try_get::<String, _>("template_id")?)?,
                valuation_bucket: r.try_get("valuation_bucket")?,
                currency_id: CurrencyId::from_stored(r.try_get::<String, _>("currency_id")?)?,
                short_median_price: r.try_get("short_median_price")?,
                short_sample_size: r.try_get("short_sample_size")?,
                short_unique_buyers: r.try_get("short_unique_buyers")?,
                med_median_price: r.try_get("med_median_price")?,
                med_sample_size: r.try_get("med_sample_size")?,
                med_unique_buyers: r.try_get("med_unique_buyers")?,
                confidence_level: ConfidenceLevel::Unpriced,
                discovery_until: r.try_get("discovery_until")?,
                updated_at: now,
            };
            baseline.confidence_level = baseline.active_fmv(now).1;
            Ok(Computed {
                baseline,
                reset_at: r.try_get("reset_at")?,
            })
        })
        .collect()
}

async fn store(
    economy: &PgEconomy,
    tx: &mut Transaction<'_, Postgres>,
    batch: &[Computed],
) -> TxResult<()> {
    macro_rules! column {
        ($field:ident) => {
            batch.iter().map(|c| c.baseline.$field).collect::<Vec<_>>()
        };
    }
    macro_rules! text_column {
        ($field:ident) => {
            batch
                .iter()
                .map(|c| c.baseline.$field.as_str())
                .collect::<Vec<&str>>()
        };
    }
    stmt::query(&economy.sql(
        "INSERT INTO {{S}}.market_price_baselines \
         (realm_id, template_id, valuation_bucket, currency_id, \
          short_median_price, short_sample_size, short_unique_buyers, \
          med_median_price, med_sample_size, med_unique_buyers, \
          confidence_level, discovery_until, reset_at, updated_at) \
         SELECT * FROM UNNEST($1::TEXT[], $2::TEXT[], $3::TEXT[], $4::TEXT[], \
                              $5::BIGINT[], $6::INT[], $7::INT[], \
                              $8::BIGINT[], $9::INT[], $10::INT[], \
                              $11::TEXT[], $12::TIMESTAMPTZ[], $13::TIMESTAMPTZ[], $14::TIMESTAMPTZ[]) \
         ON CONFLICT (realm_id, template_id, valuation_bucket, currency_id) DO UPDATE \
         SET short_median_price = EXCLUDED.short_median_price, \
             short_sample_size = EXCLUDED.short_sample_size, \
             short_unique_buyers = EXCLUDED.short_unique_buyers, \
             med_median_price = EXCLUDED.med_median_price, \
             med_sample_size = EXCLUDED.med_sample_size, \
             med_unique_buyers = EXCLUDED.med_unique_buyers, \
             confidence_level = EXCLUDED.confidence_level, \
             discovery_until = EXCLUDED.discovery_until, \
             reset_at = EXCLUDED.reset_at, \
             updated_at = EXCLUDED.updated_at",
    ))
    .bind(text_column!(realm_id))
    .bind(text_column!(template_id))
    .bind(text_column!(valuation_bucket))
    .bind(text_column!(currency_id))
    .bind(column!(short_median_price))
    .bind(column!(short_sample_size))
    .bind(column!(short_unique_buyers))
    .bind(column!(med_median_price))
    .bind(column!(med_sample_size))
    .bind(column!(med_unique_buyers))
    .bind(text_column!(confidence_level))
    .bind(column!(discovery_until))
    .bind(batch.iter().map(|c| c.reset_at).collect::<Vec<_>>())
    .bind(column!(updated_at))
    .execute(&mut **tx)
    .await?;
    Ok(())
}

/// Items nobody bought within the window have no current price.
async fn clear_unsold(
    economy: &PgEconomy,
    tx: &mut Transaction<'_, Postgres>,
    computed: &[Computed],
    now: DateTime<Utc>,
) -> TxResult<()> {
    let key = |part: fn(&MarketPriceBaseline) -> &str| -> Vec<&str> {
        computed.iter().map(|c| part(&c.baseline)).collect()
    };
    stmt::query(&economy.sql(
        "UPDATE {{S}}.market_price_baselines b \
         SET short_median_price = NULL, short_sample_size = 0, short_unique_buyers = 0, \
             med_median_price = NULL, med_sample_size = 0, med_unique_buyers = 0, \
             confidence_level = 'unpriced', updated_at = $1 \
         WHERE b.med_sample_size > 0 \
           AND NOT EXISTS (SELECT 1 FROM UNNEST($2::TEXT[], $3::TEXT[], $4::TEXT[], $5::TEXT[]) \
                                AS k(realm_id, template_id, valuation_bucket, currency_id) \
                           WHERE k.realm_id = b.realm_id AND k.template_id = b.template_id \
                             AND k.valuation_bucket = b.valuation_bucket \
                             AND k.currency_id = b.currency_id)",
    ))
    .bind(now)
    .bind(key(|b| b.realm_id.as_str()))
    .bind(key(|b| b.template_id.as_str()))
    .bind(key(|b| b.valuation_bucket.as_str()))
    .bind(key(|b| b.currency_id.as_str()))
    .execute(&mut **tx)
    .await?;
    Ok(())
}

/// Reads the baselines of the given `(template, bucket)` pairs, in one currency or in all.
///
/// A reset wins over a baseline that does not take it into account yet. During its discovery
/// window a template without any baseline is reported as unpriced when `currency` is given.
pub(crate) async fn load_in_tx(
    economy: &PgEconomy,
    tx: &mut Transaction<'_, Postgres>,
    realm_id: &RealmId,
    items: &[(&TemplateId, &str)],
    currency: Option<&CurrencyId>,
    now: DateTime<Utc>,
) -> TxResult<Vec<MarketPriceBaseline>> {
    let templates: Vec<&str> = items.iter().map(|(t, _)| t.as_str()).collect();
    let buckets: Vec<&str> = items.iter().map(|(_, b)| *b).collect();
    let rows = stmt::query(&economy.sql(
        "SELECT i.template_id, i.valuation_bucket, COALESCE(b.currency_id, $4) AS currency_id, \
                b.short_median_price, COALESCE(b.short_sample_size, 0) AS short_sample_size, \
                COALESCE(b.short_unique_buyers, 0) AS short_unique_buyers, \
                b.med_median_price, COALESCE(b.med_sample_size, 0) AS med_sample_size, \
                COALESCE(b.med_unique_buyers, 0) AS med_unique_buyers, \
                COALESCE(b.confidence_level, 'unpriced') AS confidence_level, \
                r.discovery_until, COALESCE(b.updated_at, r.reset_at) AS updated_at, \
                r.reset_at IS NOT NULL AND r.reset_at IS DISTINCT FROM b.reset_at AS outdated \
         FROM (SELECT DISTINCT * FROM UNNEST($2::TEXT[], $3::TEXT[]) AS u(template_id, valuation_bucket)) i \
         LEFT JOIN {{S}}.market_price_baselines b \
             ON b.realm_id = $1 AND b.template_id = i.template_id \
            AND b.valuation_bucket = i.valuation_bucket AND ($4::TEXT IS NULL OR b.currency_id = $4) \
         LEFT JOIN {{S}}.market_resets r ON r.realm_id = $1 AND r.template_id = i.template_id \
         WHERE b.currency_id IS NOT NULL OR ($4 IS NOT NULL AND r.discovery_until > $5)",
    ))
    .bind(realm_id.as_str())
    .bind(templates)
    .bind(buckets)
    .bind(currency.map(CurrencyId::as_str))
    .bind(now)
    .fetch_all(&mut **tx)
    .await?;
    rows.iter().map(|r| decode(r, realm_id)).collect()
}

fn decode(r: &PgRow, realm_id: &RealmId) -> TxResult<MarketPriceBaseline> {
    let mut baseline = MarketPriceBaseline {
        realm_id: realm_id.clone(),
        template_id: TemplateId::from_stored(r.try_get::<String, _>("template_id")?)?,
        valuation_bucket: r.try_get("valuation_bucket")?,
        currency_id: CurrencyId::from_stored(r.try_get::<String, _>("currency_id")?)?,
        short_median_price: r.try_get("short_median_price")?,
        short_sample_size: r.try_get("short_sample_size")?,
        short_unique_buyers: r.try_get("short_unique_buyers")?,
        med_median_price: r.try_get("med_median_price")?,
        med_sample_size: r.try_get("med_sample_size")?,
        med_unique_buyers: r.try_get("med_unique_buyers")?,
        confidence_level: ConfidenceLevel::from_str(&r.try_get::<String, _>("confidence_level")?)?,
        discovery_until: r.try_get("discovery_until")?,
        updated_at: r.try_get("updated_at")?,
    };
    if r.try_get("outdated")? {
        baseline.short_median_price = None;
        baseline.short_sample_size = 0;
        baseline.short_unique_buyers = 0;
        baseline.med_median_price = None;
        baseline.med_sample_size = 0;
        baseline.med_unique_buyers = 0;
        baseline.confidence_level = ConfidenceLevel::Unpriced;
    }
    Ok(baseline)
}
