//! PostgreSQL async outbox consumer, 10% trimmed-median baseline aggregator,
//! automated mitigation triggers (Delayed Payout Hold & optional auto-quarantine),
//! and GM risk flag triage APIs.

use crate::rules::{
    AuctionSaleSignal, ConfidenceLevel, ContextTags, MarketPriceBaseline, RiskAction, RiskConfig,
    RiskFlag, RiskFlagStatus, RiskSeverity, compute_trimmed_median, evaluate_auction_sale,
    evaluate_graph_signals, evaluate_p2p_transfer,
};
use chrono::{DateTime, Duration, Utc};
use serde_json::{Value, json};
use sqlx::Row;
use std::collections::{BTreeMap, BTreeSet};
use std::str::FromStr;
use trademaster_domain::events::OUTBOX_SCHEMA_VERSION;
use trademaster_domain::{
    AccountId, AdminContext, CurrencyId, EconomyError, EntityRef, EntityType, EventId, EventSource,
    EventType, FlagId, ListingId, OperatorId, RealmId, Result, TemplateId, TxId,
};
use trademaster_pg::PgEconomy;
use trademaster_pg::migrate::advisory_lock_key;
use uuid::Uuid;

fn map_err(e: sqlx::Error) -> EconomyError {
    EconomyError::Internal {
        message: format!("risk storage error: {e}"),
    }
}

/// Asynchronous anti-RMT & anomaly flagging engine consuming Trademaster's transactional outbox.
#[derive(Clone)]
pub struct RiskEngine {
    economy: PgEconomy,
    config: RiskConfig,
}

impl RiskEngine {
    /// Creates a new [`RiskEngine`] backed by `economy` and `config`.
    pub fn new(economy: PgEconomy, config: RiskConfig) -> Self {
        Self { economy, config }
    }

    fn sql(&self, template: &str) -> String {
        template.replace("{{S}}", &self.economy.config().schema)
    }

    async fn now(&self) -> Result<DateTime<Utc>> {
        match &self.economy.config().clock {
            trademaster_pg::ClockSource::PostgresServerTime => {
                let ts: DateTime<Utc> = sqlx::query_scalar("SELECT NOW()")
                    .fetch_one(self.economy.pool())
                    .await
                    .map_err(map_err)?;
                Ok(ts)
            }
            trademaster_pg::ClockSource::Injected(c) => Ok(c.now()),
        }
    }

    /// Recomputes 10% trimmed-median rolling baselines (`short`: 24h, `med`: 7d) from
    /// `auction_sales_history` under a schema-scoped advisory lock (`pg_try_advisory_xact_lock`).
    ///
    /// Respects any active patch-day `discovery_until > now` windows by keeping those templates `'unpriced'`.
    pub async fn refresh_baselines(&self) -> Result<usize> {
        let mut tx = self.economy.pool().begin().await.map_err(map_err)?;
        let lock_key = advisory_lock_key(&self.economy.config().schema, "risk_refresh_baselines");
        let acquired: bool = sqlx::query_scalar("SELECT pg_try_advisory_xact_lock($1)")
            .bind(lock_key)
            .fetch_one(&mut *tx)
            .await
            .map_err(map_err)?;
        if !acquired {
            tx.commit().await.map_err(map_err)?;
            return Ok(0);
        }

        let now = self.now().await?;
        let short_cutoff = now - Duration::hours(24);
        let med_cutoff = now - Duration::days(7);

        let rows = sqlx::query(&self.sql(
            "SELECT realm_id, template_id, valuation_bucket, currency_id, \
                    unit_price, buyer_subject_id, sold_at \
             FROM {{S}}.auction_sales_history \
             WHERE sold_at >= $1",
        ))
        .bind(med_cutoff)
        .fetch_all(&mut *tx)
        .await
        .map_err(map_err)?;

        #[derive(Default)]
        struct Acc {
            short_prices: Vec<i64>,
            short_buyers: BTreeSet<Uuid>,
            med_prices: Vec<i64>,
            med_buyers: BTreeSet<Uuid>,
        }
        let mut grouped: BTreeMap<(String, String, String, String), Acc> = BTreeMap::new();
        for r in rows {
            let key = (
                r.try_get::<String, _>("realm_id").map_err(map_err)?,
                r.try_get::<String, _>("template_id").map_err(map_err)?,
                r.try_get::<String, _>("valuation_bucket")
                    .map_err(map_err)?,
                r.try_get::<String, _>("currency_id").map_err(map_err)?,
            );
            let price: i64 = r.try_get("unit_price").map_err(map_err)?;
            let buyer: Uuid = r.try_get("buyer_subject_id").map_err(map_err)?;
            let sold_at: DateTime<Utc> = r.try_get("sold_at").map_err(map_err)?;
            let acc = grouped.entry(key).or_default();
            acc.med_prices.push(price);
            acc.med_buyers.insert(buyer);
            if sold_at >= short_cutoff {
                acc.short_prices.push(price);
                acc.short_buyers.insert(buyer);
            }
        }

        // Preserve any active patch-day discovery_until windows.
        let mut discovery_windows: BTreeMap<(String, String, String, String), DateTime<Utc>> =
            BTreeMap::new();
        for r in sqlx::query(&self.sql(
            "SELECT realm_id, template_id, valuation_bucket, currency_id, discovery_until \
             FROM {{S}}.market_price_baselines \
             WHERE discovery_until IS NOT NULL AND discovery_until > $1",
        ))
        .bind(now)
        .fetch_all(&mut *tx)
        .await
        .map_err(map_err)?
        {
            let key = (
                r.try_get::<String, _>("realm_id").map_err(map_err)?,
                r.try_get::<String, _>("template_id").map_err(map_err)?,
                r.try_get::<String, _>("valuation_bucket")
                    .map_err(map_err)?,
                r.try_get::<String, _>("currency_id").map_err(map_err)?,
            );
            let until: DateTime<Utc> = r.try_get("discovery_until").map_err(map_err)?;
            discovery_windows.insert(key, until);
        }

        let upsert_sql = self.sql(
            "INSERT INTO {{S}}.market_price_baselines \
             (realm_id, template_id, valuation_bucket, currency_id, \
              short_median_price, short_sample_size, short_unique_buyers, \
              med_median_price, med_sample_size, med_unique_buyers, \
              confidence_level, discovery_until, updated_at) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13) \
             ON CONFLICT (realm_id, template_id, valuation_bucket, currency_id) DO UPDATE \
             SET short_median_price = EXCLUDED.short_median_price, \
                 short_sample_size = EXCLUDED.short_sample_size, \
                 short_unique_buyers = EXCLUDED.short_unique_buyers, \
                 med_median_price = EXCLUDED.med_median_price, \
                 med_sample_size = EXCLUDED.med_sample_size, \
                 med_unique_buyers = EXCLUDED.med_unique_buyers, \
                 confidence_level = EXCLUDED.confidence_level, \
                 discovery_until = EXCLUDED.discovery_until, \
                 updated_at = EXCLUDED.updated_at",
        );

        let updated_count = grouped.len();
        for (key, mut acc) in grouped {
            let short_med = compute_trimmed_median(&mut acc.short_prices);
            let med_med = compute_trimmed_median(&mut acc.med_prices);
            let short_n = i32::try_from(acc.short_prices.len()).unwrap_or(i32::MAX);
            let short_u = i32::try_from(acc.short_buyers.len()).unwrap_or(i32::MAX);
            let med_n = i32::try_from(acc.med_prices.len()).unwrap_or(i32::MAX);
            let med_u = i32::try_from(acc.med_buyers.len()).unwrap_or(i32::MAX);
            let disc = discovery_windows.get(&key).copied();

            let tmp = MarketPriceBaseline {
                realm_id: RealmId::new(key.0.clone())?,
                template_id: TemplateId::new(key.1.clone())?,
                valuation_bucket: key.2.clone(),
                currency_id: CurrencyId::new(key.3.clone())?,
                short_median_price: short_med,
                short_sample_size: short_n,
                short_unique_buyers: short_u,
                med_median_price: med_med,
                med_sample_size: med_n,
                med_unique_buyers: med_u,
                confidence_level: ConfidenceLevel::Unpriced,
                discovery_until: disc,
                updated_at: now,
            };
            let (_, confidence) = tmp.active_fmv(now);

            sqlx::query(&upsert_sql)
                .bind(&key.0)
                .bind(&key.1)
                .bind(&key.2)
                .bind(&key.3)
                .bind(short_med)
                .bind(short_n)
                .bind(short_u)
                .bind(med_med)
                .bind(med_n)
                .bind(med_u)
                .bind(confidence.as_str())
                .bind(disc)
                .bind(now)
                .execute(&mut *tx)
                .await
                .map_err(map_err)?;
        }

        tx.commit().await.map_err(map_err)?;
        Ok(updated_count)
    }

    /// Reads a stored [`MarketPriceBaseline`] for `(realm, template, bucket, currency)`.
    pub async fn get_baseline(
        &self,
        realm_id: &RealmId,
        template_id: &TemplateId,
        valuation_bucket: &str,
        currency_id: &CurrencyId,
    ) -> Result<Option<MarketPriceBaseline>> {
        let sql = self.sql(
            "SELECT realm_id, template_id, valuation_bucket, currency_id, \
                    short_median_price, short_sample_size, short_unique_buyers, \
                    med_median_price, med_sample_size, med_unique_buyers, \
                    confidence_level, discovery_until, updated_at \
             FROM {{S}}.market_price_baselines \
             WHERE realm_id = $1 AND template_id = $2 AND valuation_bucket = $3 AND currency_id = $4",
        );
        let Some(r) = sqlx::query(&sql)
            .bind(realm_id.as_str())
            .bind(template_id.as_str())
            .bind(valuation_bucket)
            .bind(currency_id.as_str())
            .fetch_optional(self.economy.pool())
            .await
            .map_err(map_err)?
        else {
            return Ok(None);
        };
        Ok(Some(MarketPriceBaseline {
            realm_id: RealmId::new(r.try_get::<String, _>("realm_id").map_err(map_err)?)?,
            template_id: TemplateId::new(r.try_get::<String, _>("template_id").map_err(map_err)?)?,
            valuation_bucket: r.try_get("valuation_bucket").map_err(map_err)?,
            currency_id: CurrencyId::new(r.try_get::<String, _>("currency_id").map_err(map_err)?)?,
            short_median_price: r.try_get("short_median_price").map_err(map_err)?,
            short_sample_size: r.try_get("short_sample_size").map_err(map_err)?,
            short_unique_buyers: r.try_get("short_unique_buyers").map_err(map_err)?,
            med_median_price: r.try_get("med_median_price").map_err(map_err)?,
            med_sample_size: r.try_get("med_sample_size").map_err(map_err)?,
            med_unique_buyers: r.try_get("med_unique_buyers").map_err(map_err)?,
            confidence_level: ConfidenceLevel::from_str(
                &r.try_get::<String, _>("confidence_level")
                    .map_err(map_err)?,
            )?,
            discovery_until: r.try_get("discovery_until").map_err(map_err)?,
            updated_at: r.try_get("updated_at").map_err(map_err)?,
        }))
    }

    /// Consumes up to `batch_size` new events from `outbox_events` for `consumer_id`, evaluates
    /// all 7 anti-RMT rules across auction sales, direct currency transfers, and P2P trades,
    /// persists any triggered [`RiskFlag`]s (alongside forensic timeline & webhook outbox events),
    /// and applies configured mitigations (Delayed Payout Holds and optional Critical auto-quarantine).
    pub async fn poll_outbox(&self, consumer_id: &str, batch_size: i64) -> Result<Vec<RiskFlag>> {
        self.poll_outbox_with_context(consumer_id, batch_size, |_, _| ContextTags::default())
            .await
    }

    /// Like [`Self::poll_outbox`], allowing the host game to attach optional contextual
    /// [`ContextTags`] (`same_guild`, `friend_days`, `min_account_age_days`) per `(realm_id, involved_subjects)`
    /// as score dampeners or new-account risk multipliers.
    pub async fn poll_outbox_with_context<F>(
        &self,
        consumer_id: &str,
        batch_size: i64,
        mut context_resolver: F,
    ) -> Result<Vec<RiskFlag>>
    where
        F: FnMut(&RealmId, &[String]) -> ContextTags,
    {
        let now = self.now().await?;
        let limit = batch_size.clamp(1, 500);

        let cur_row = sqlx::query(&self.sql(
            "SELECT last_occurred_at, last_outbox_id FROM {{S}}.risk_consumer_state WHERE consumer_id = $1",
        ))
        .bind(consumer_id)
        .fetch_optional(self.economy.pool())
        .await
        .map_err(map_err)?;

        let (cur_ts, cur_id): (Option<DateTime<Utc>>, Option<Uuid>) = match cur_row {
            Some(r) => (
                r.try_get("last_occurred_at").map_err(map_err)?,
                r.try_get("last_outbox_id").map_err(map_err)?,
            ),
            None => (None, None),
        };

        let events = sqlx::query(&self.sql(
            "SELECT outbox_id, occurred_at, realm_id, event_type, aggregate_id, payload \
             FROM {{S}}.outbox_events \
             WHERE ($1::TIMESTAMPTZ IS NULL OR (occurred_at, outbox_id) > ($1, $2)) \
             ORDER BY occurred_at ASC, outbox_id ASC \
             LIMIT $3",
        ))
        .bind(cur_ts)
        .bind(cur_id)
        .bind(limit)
        .fetch_all(self.economy.pool())
        .await
        .map_err(map_err)?;

        let mut flags_created = Vec::new();
        let mut last_seen: Option<(DateTime<Utc>, Uuid)> = None;

        for row in events {
            let outbox_id: Uuid = row.try_get("outbox_id").map_err(map_err)?;
            let occurred_at: DateTime<Utc> = row.try_get("occurred_at").map_err(map_err)?;
            let realm_id = RealmId::new(row.try_get::<String, _>("realm_id").map_err(map_err)?)?;
            let event_type: String = row.try_get("event_type").map_err(map_err)?;
            let aggregate_id: String = row.try_get("aggregate_id").map_err(map_err)?;
            let payload: Value = row.try_get("payload").map_err(map_err)?;
            last_seen = Some((occurred_at, outbox_id));

            let state_after = payload.get("state_after").unwrap_or(&Value::Null);

            if event_type == EventType::AuctionBuyout.as_str()
                || (event_type == EventType::AuctionExpired.as_str()
                    && state_after.get("sale_price").is_some())
            {
                let unit_price = state_after
                    .get("unit_price")
                    .and_then(Value::as_i64)
                    .unwrap_or(0);
                let min_active = state_after
                    .get("min_active_market_price")
                    .and_then(Value::as_i64);
                let cheaper_cnt = state_after
                    .get("cheaper_active_count")
                    .and_then(Value::as_i64)
                    .and_then(|v| i32::try_from(v).ok())
                    .unwrap_or(0);
                let created_at = state_after
                    .get("listing_created_at")
                    .and_then(Value::as_str)
                    .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
                    .map(|dt| dt.with_timezone(&Utc))
                    .unwrap_or(occurred_at);
                let age_secs = (occurred_at - created_at).num_seconds().max(0);
                let tpl = state_after
                    .get("template_id")
                    .and_then(Value::as_str)
                    .and_then(|s| TemplateId::new(s).ok());
                let cur = state_after
                    .get("currency_id")
                    .and_then(Value::as_str)
                    .and_then(|s| CurrencyId::new(s).ok());
                let bucket = state_after
                    .get("valuation_bucket")
                    .and_then(Value::as_str)
                    .unwrap_or("default");
                let appraised_value = state_after
                    .get("appraised_value")
                    .and_then(Value::as_i64)
                    .or_else(|| {
                        state_after
                            .get("delivered_item")
                            .and_then(|d| d.get("metadata"))
                            .and_then(|m| m.get("appraised_value"))
                            .and_then(Value::as_i64)
                    });

                let seller_subj = state_after
                    .get("seller_subject_id")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_string();
                let buyer_subj = state_after
                    .get("buyer_subject_id")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_string();
                let involved: Vec<String> = [seller_subj.clone(), buyer_subj.clone()]
                    .into_iter()
                    .filter(|s| !s.is_empty())
                    .collect();
                let ctx_tags = context_resolver(&realm_id, &involved);

                let baseline = match (&tpl, &cur) {
                    (Some(t), Some(c)) => self.get_baseline(&realm_id, t, bucket, c).await?,
                    _ => None,
                };
                let eval = evaluate_auction_sale(
                    &self.config,
                    &AuctionSaleSignal {
                        unit_price,
                        min_active_market_price: min_active,
                        cheaper_active_count: cheaper_cnt,
                        sale_age_secs: age_secs,
                        baseline: baseline.as_ref(),
                        appraised_value,
                        now: occurred_at,
                        context: &ctx_tags,
                    },
                );

                if let Some(sev) = eval.severity {
                    let flag = self
                        .persist_flag(
                            &realm_id,
                            "auction_sale",
                            &aggregate_id,
                            involved.clone(),
                            eval.score,
                            sev,
                            eval.rule_ids,
                            eval.evidence,
                            eval.action,
                            occurred_at,
                        )
                        .await?;
                    self.apply_mitigation(&realm_id, &flag, eval.action, Some(&aggregate_id), now)
                        .await?;
                    flags_created.push(flag);
                }

                // Also evaluate rolling 24h graph signals (`PAIR_STRUCTURING`, `MULE_FAN_OUT`, `WASH_CYCLE`).
                if !buyer_subj.is_empty() && !seller_subj.is_empty() {
                    let edges = self
                        .load_recent_transfer_edges(&realm_id, occurred_at - Duration::hours(24))
                        .await?;
                    let g_eval = evaluate_graph_signals(
                        &self.config,
                        &buyer_subj,
                        &seller_subj,
                        &edges,
                        &ctx_tags,
                    );
                    if let Some(sev) = g_eval.severity {
                        let flag = self
                            .persist_flag(
                                &realm_id,
                                "transfer_chain",
                                &buyer_subj,
                                involved,
                                g_eval.score,
                                sev,
                                g_eval.rule_ids,
                                g_eval.evidence,
                                g_eval.action,
                                occurred_at,
                            )
                            .await?;
                        self.apply_mitigation(&realm_id, &flag, g_eval.action, None, now)
                            .await?;
                        flags_created.push(flag);
                    }
                }
            } else if event_type == EventType::TradeCommitted.as_str() {
                let init_subj = state_after
                    .get("initiator_subject_id")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_string();
                let other_subj = state_after
                    .get("counterparty_subject_id")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_string();
                let involved: Vec<String> = [init_subj.clone(), other_subj.clone()]
                    .into_iter()
                    .filter(|s| !s.is_empty())
                    .collect();
                let ctx_tags = context_resolver(&realm_id, &involved);

                let (side_a_currency, primary_cur_a) =
                    sum_currency_map(state_after.get("initiator_currency"));
                let (side_b_currency, primary_cur_b) =
                    sum_currency_map(state_after.get("counterparty_currency"));
                let eval_currency = primary_cur_a
                    .or(primary_cur_b)
                    .and_then(|c| CurrencyId::new(c).ok())
                    .or_else(|| CurrencyId::new("gold").ok());

                let mut side_a_item_count = 0usize;
                let mut side_b_item_count = 0usize;
                let mut side_a_items_fmv = 0i64;
                let mut side_b_items_fmv = 0i64;
                let mut all_items_high_confidence = true;

                if let Some(moves) = state_after.get("item_moves").and_then(Value::as_array) {
                    for mv in moves {
                        let before_owner = mv
                            .get("before_owner_subject_id")
                            .and_then(Value::as_str)
                            .unwrap_or_default();
                        let qty = mv
                            .get("quantity")
                            .and_then(Value::as_i64)
                            .unwrap_or(1)
                            .max(1);
                        let is_init_item = before_owner == init_subj;
                        if is_init_item {
                            side_a_item_count += 1;
                        } else {
                            side_b_item_count += 1;
                        }

                        let appraised = mv
                            .get("appraised_value")
                            .and_then(Value::as_i64)
                            .filter(|&v| v > 0);
                        let unit_fmv = if let Some(av) = appraised {
                            Some(av)
                        } else if let (Some(tpl_s), Some(cur)) = (
                            mv.get("template_id").and_then(Value::as_str),
                            eval_currency.as_ref(),
                        ) && let Ok(tpl) = TemplateId::new(tpl_s)
                        {
                            let bucket = mv
                                .get("valuation_bucket")
                                .and_then(Value::as_str)
                                .unwrap_or("default");
                            match self.get_baseline(&realm_id, &tpl, bucket, cur).await? {
                                Some(b) => match b.active_fmv(occurred_at) {
                                    (Some(v), ConfidenceLevel::High) => Some(v),
                                    _ => None,
                                },
                                None => None,
                            }
                        } else {
                            None
                        };

                        if let Some(ufmv) = unit_fmv {
                            let val = ufmv.saturating_mul(qty);
                            if is_init_item {
                                side_a_items_fmv = side_a_items_fmv.saturating_add(val);
                            } else {
                                side_b_items_fmv = side_b_items_fmv.saturating_add(val);
                            }
                        } else {
                            all_items_high_confidence = false;
                        }
                    }
                } else {
                    side_a_item_count = state_after
                        .get("initiator_items")
                        .and_then(Value::as_array)
                        .map_or(0, Vec::len);
                    side_b_item_count = state_after
                        .get("counterparty_items")
                        .and_then(Value::as_array)
                        .map_or(0, Vec::len);
                    if side_a_item_count > 0 || side_b_item_count > 0 {
                        all_items_high_confidence = false;
                    }
                }

                let eval = evaluate_p2p_transfer(
                    &self.config,
                    side_a_currency,
                    side_b_currency,
                    side_a_item_count,
                    side_b_item_count,
                    all_items_high_confidence,
                    side_a_items_fmv,
                    side_b_items_fmv,
                    &ctx_tags,
                );
                if let Some(sev) = eval.severity {
                    let flag = self
                        .persist_flag(
                            &realm_id,
                            "p2p_trade",
                            &aggregate_id,
                            involved.clone(),
                            eval.score,
                            sev,
                            eval.rule_ids,
                            eval.evidence,
                            eval.action,
                            occurred_at,
                        )
                        .await?;
                    self.apply_mitigation(&realm_id, &flag, eval.action, None, now)
                        .await?;
                    flags_created.push(flag);
                }

                // Evaluate rolling 24h graph signals for the directional currency flow of this trade.
                if !init_subj.is_empty() && !other_subj.is_empty() {
                    let focus_pair = if side_a_currency > side_b_currency {
                        Some((&init_subj, &other_subj))
                    } else if side_b_currency > side_a_currency {
                        Some((&other_subj, &init_subj))
                    } else {
                        None
                    };
                    if let Some((focus_sender, focus_receiver)) = focus_pair {
                        let edges = self
                            .load_recent_transfer_edges(
                                &realm_id,
                                occurred_at - Duration::hours(24),
                            )
                            .await?;
                        let g_eval = evaluate_graph_signals(
                            &self.config,
                            focus_sender,
                            focus_receiver,
                            &edges,
                            &ctx_tags,
                        );
                        if let Some(sev) = g_eval.severity {
                            let flag = self
                                .persist_flag(
                                    &realm_id,
                                    "transfer_chain",
                                    focus_sender,
                                    involved,
                                    g_eval.score,
                                    sev,
                                    g_eval.rule_ids,
                                    g_eval.evidence,
                                    g_eval.action,
                                    occurred_at,
                                )
                                .await?;
                            self.apply_mitigation(&realm_id, &flag, g_eval.action, None, now)
                                .await?;
                            flags_created.push(flag);
                        }
                    }
                }
            } else if event_type == EventType::CurrencyTransferred.as_str() {
                let amount = state_after
                    .get("amount")
                    .and_then(Value::as_i64)
                    .unwrap_or(0);
                // Extract debit & credit subject IDs from postings keys `player:<realm>:<subj>:...`
                let mut sender = String::new();
                let mut receiver = String::new();
                if let Some(arr) = state_after.get("postings").and_then(Value::as_array) {
                    for leg in arr {
                        let delta = leg.get("delta").and_then(Value::as_i64).unwrap_or(0);
                        let key = leg
                            .get("account_key")
                            .and_then(Value::as_str)
                            .unwrap_or_default();
                        if let Some(subj) = extract_player_subject_from_key(key) {
                            if delta < 0 && sender.is_empty() {
                                sender = subj.to_string();
                            } else if delta > 0 && receiver.is_empty() {
                                receiver = subj.to_string();
                            }
                        }
                    }
                }
                let involved: Vec<String> = [sender.clone(), receiver.clone()]
                    .into_iter()
                    .filter(|s| !s.is_empty())
                    .collect();
                let ctx_tags = context_resolver(&realm_id, &involved);

                let eval =
                    evaluate_p2p_transfer(&self.config, amount, 0, 0, 0, false, 0, 0, &ctx_tags);
                if let Some(sev) = eval.severity {
                    let flag = self
                        .persist_flag(
                            &realm_id,
                            "p2p_trade",
                            &aggregate_id,
                            involved.clone(),
                            eval.score,
                            sev,
                            eval.rule_ids,
                            eval.evidence,
                            eval.action,
                            occurred_at,
                        )
                        .await?;
                    self.apply_mitigation(&realm_id, &flag, eval.action, None, now)
                        .await?;
                    flags_created.push(flag);
                }

                if !sender.is_empty() && !receiver.is_empty() {
                    let edges = self
                        .load_recent_transfer_edges(&realm_id, occurred_at - Duration::hours(24))
                        .await?;
                    let g_eval =
                        evaluate_graph_signals(&self.config, &sender, &receiver, &edges, &ctx_tags);
                    if let Some(sev) = g_eval.severity {
                        let flag = self
                            .persist_flag(
                                &realm_id,
                                "transfer_chain",
                                &sender,
                                involved,
                                g_eval.score,
                                sev,
                                g_eval.rule_ids,
                                g_eval.evidence,
                                g_eval.action,
                                occurred_at,
                            )
                            .await?;
                        self.apply_mitigation(&realm_id, &flag, g_eval.action, None, now)
                            .await?;
                        flags_created.push(flag);
                    }
                }
            }
        }

        if let Some((ts, oid)) = last_seen {
            let upd = self.sql(
                "INSERT INTO {{S}}.risk_consumer_state (consumer_id, last_occurred_at, last_outbox_id, updated_at) \
                 VALUES ($1, $2, $3, $4) \
                 ON CONFLICT (consumer_id) DO UPDATE \
                 SET last_occurred_at = EXCLUDED.last_occurred_at, \
                     last_outbox_id = EXCLUDED.last_outbox_id, \
                     updated_at = EXCLUDED.updated_at",
            );
            sqlx::query(&upd)
                .bind(consumer_id)
                .bind(ts)
                .bind(oid)
                .bind(now)
                .execute(self.economy.pool())
                .await
                .map_err(map_err)?;
        }

        Ok(flags_created)
    }

    async fn load_recent_transfer_edges(
        &self,
        realm_id: &RealmId,
        since: DateTime<Utc>,
    ) -> Result<Vec<(String, String, i64)>> {
        let mut edges = Vec::new();
        // 1. Auction sales edges (buyer -> seller, total_price)
        let ah_rows = sqlx::query(&self.sql(
            "SELECT buyer_subject_id, seller_subject_id, total_price \
             FROM {{S}}.auction_sales_history \
             WHERE realm_id = $1 AND sold_at >= $2",
        ))
        .bind(realm_id.as_str())
        .bind(since)
        .fetch_all(self.economy.pool())
        .await
        .map_err(map_err)?;
        for r in ah_rows {
            let b: Uuid = r.try_get("buyer_subject_id").map_err(map_err)?;
            let s: Uuid = r.try_get("seller_subject_id").map_err(map_err)?;
            let v: i64 = r.try_get("total_price").map_err(map_err)?;
            edges.push((b.to_string(), s.to_string(), v));
        }

        // 2. Direct currency transfer edges from economy_event_log
        let ct_rows = sqlx::query(&self.sql(
            "SELECT state_after FROM {{S}}.economy_event_log \
             WHERE realm_id = $1 AND event_type = 'CurrencyTransferred' AND occurred_at >= $2",
        ))
        .bind(realm_id.as_str())
        .bind(since)
        .fetch_all(self.economy.pool())
        .await
        .map_err(map_err)?;
        for r in ct_rows {
            let after: Option<Value> = r.try_get("state_after").map_err(map_err)?;
            if let Some(a) = after
                && let Some(arr) = a.get("postings").and_then(Value::as_array)
            {
                let mut src = String::new();
                let mut dst = String::new();
                let amt = a.get("amount").and_then(Value::as_i64).unwrap_or(0);
                for leg in arr {
                    let delta = leg.get("delta").and_then(Value::as_i64).unwrap_or(0);
                    let key = leg
                        .get("account_key")
                        .and_then(Value::as_str)
                        .unwrap_or_default();
                    if let Some(subj) = extract_player_subject_from_key(key) {
                        if delta < 0 && src.is_empty() {
                            src = subj.to_string();
                        } else if delta > 0 && dst.is_empty() {
                            dst = subj.to_string();
                        }
                    }
                }
                if !src.is_empty() && !dst.is_empty() && amt > 0 {
                    edges.push((src, dst, amt));
                }
            }
        }

        // 3. Committed P2P trade currency edges from economy_event_log
        let tr_rows = sqlx::query(&self.sql(
            "SELECT state_after FROM {{S}}.economy_event_log \
             WHERE realm_id = $1 AND event_type = 'TradeCommitted' AND occurred_at >= $2",
        ))
        .bind(realm_id.as_str())
        .bind(since)
        .fetch_all(self.economy.pool())
        .await
        .map_err(map_err)?;
        for r in tr_rows {
            let after: Option<Value> = r.try_get("state_after").map_err(map_err)?;
            if let Some(a) = after {
                let init_s = a
                    .get("initiator_subject_id")
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                let other_s = a
                    .get("counterparty_subject_id")
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                if !init_s.is_empty() && !other_s.is_empty() {
                    let (init_amt, _) = sum_currency_map(a.get("initiator_currency"));
                    let (other_amt, _) = sum_currency_map(a.get("counterparty_currency"));
                    if init_amt > 0 {
                        edges.push((init_s.to_string(), other_s.to_string(), init_amt));
                    }
                    if other_amt > 0 {
                        edges.push((other_s.to_string(), init_s.to_string(), other_amt));
                    }
                }
            }
        }
        Ok(edges)
    }

    #[allow(clippy::too_many_arguments)]
    async fn append_risk_audit_event_in_tx(
        &self,
        tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
        realm_id: &RealmId,
        actor_ref: Option<&str>,
        source: EventSource,
        event_type: EventType,
        reason_code: Option<&str>,
        state_after: Value,
        subject_type: &str,
        subject_id: &str,
        involved_accounts: &[String],
        now: DateTime<Utc>,
    ) -> Result<()> {
        let event_id = EventId::new_v7(now);
        let tx_id = TxId::new_v7(now);
        let corr = trademaster_domain::CorrelationId::new_v7(now);
        let ev_sql = self.sql(
            "INSERT INTO {{S}}.economy_event_log \
             (event_id, occurred_at, realm_id, tx_id, correlation_id, actor_account_id, \
              source, event_type, reason_code, state_after) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)",
        );
        sqlx::query(&ev_sql)
            .bind(event_id.as_uuid())
            .bind(now)
            .bind(realm_id.as_str())
            .bind(tx_id.as_uuid())
            .bind(corr.as_uuid())
            .bind(actor_ref)
            .bind(source.as_str())
            .bind(event_type.as_str())
            .bind(reason_code)
            .bind(&state_after)
            .execute(&mut **tx)
            .await
            .map_err(map_err)?;

        let mut refs: BTreeSet<EntityRef> = BTreeSet::new();
        for acc in involved_accounts {
            if !acc.is_empty() {
                refs.insert(EntityRef::new(EntityType::Account, acc.clone()));
            }
        }
        let primary = match subject_type {
            "auction_sale" => {
                let er = EntityRef::new(EntityType::Listing, subject_id.to_string());
                refs.insert(er.clone());
                er
            }
            "p2p_trade" => {
                let er = EntityRef::new(EntityType::Trade, subject_id.to_string());
                refs.insert(er.clone());
                er
            }
            _ => {
                let id = involved_accounts
                    .first()
                    .cloned()
                    .unwrap_or_else(|| subject_id.to_string());
                let er = EntityRef::new(EntityType::Account, id);
                refs.insert(er.clone());
                er
            }
        };

        let ref_sql = self.sql(
            "INSERT INTO {{S}}.event_entity_refs (realm_id, entity_type, entity_id, occurred_at, event_id) \
             VALUES ($1, $2, $3, $4, $5) ON CONFLICT DO NOTHING",
        );
        let bounds_sql = self.sql(
            "INSERT INTO {{S}}.entity_activity_bounds (realm_id, entity_type, entity_id, first_seen_at, last_seen_at) \
             VALUES ($1, $2, $3, $4, $4) \
             ON CONFLICT (realm_id, entity_type, entity_id) DO UPDATE \
             SET first_seen_at = LEAST({{S}}.entity_activity_bounds.first_seen_at, EXCLUDED.first_seen_at), \
                 last_seen_at  = GREATEST({{S}}.entity_activity_bounds.last_seen_at, EXCLUDED.last_seen_at)",
        );
        for er in &refs {
            sqlx::query(&ref_sql)
                .bind(realm_id.as_str())
                .bind(er.entity_type.as_str())
                .bind(&er.entity_id)
                .bind(now)
                .bind(event_id.as_uuid())
                .execute(&mut **tx)
                .await
                .map_err(map_err)?;
            sqlx::query(&bounds_sql)
                .bind(realm_id.as_str())
                .bind(er.entity_type.as_str())
                .bind(&er.entity_id)
                .bind(now)
                .execute(&mut **tx)
                .await
                .map_err(map_err)?;
        }

        // Emit webhook/outbox notification for external alerting systems.
        let outbox_id = EventId::new_v7(now);
        let outbox_payload = json!({
            "event_id": event_id,
            "tx_id": tx_id,
            "event_type": event_type.as_str(),
            "state_after": state_after,
            "reason_code": reason_code,
        });
        let outbox_sql = self.sql(
            "INSERT INTO {{S}}.outbox_events \
             (outbox_id, schema_version, occurred_at, realm_id, event_type, aggregate_type, aggregate_id, payload) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8)",
        );
        sqlx::query(&outbox_sql)
            .bind(outbox_id.as_uuid())
            .bind(OUTBOX_SCHEMA_VERSION)
            .bind(now)
            .bind(realm_id.as_str())
            .bind(event_type.as_str())
            .bind(primary.entity_type.as_str())
            .bind(&primary.entity_id)
            .bind(outbox_payload)
            .execute(&mut **tx)
            .await
            .map_err(map_err)?;

        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    async fn persist_flag(
        &self,
        realm_id: &RealmId,
        subject_type: &str,
        subject_id: &str,
        involved_accounts: Vec<String>,
        score: i32,
        severity: RiskSeverity,
        rule_ids: Vec<String>,
        evidence_json: Value,
        action: RiskAction,
        created_at: DateTime<Utc>,
    ) -> Result<RiskFlag> {
        let flag_id = FlagId::new_v7(created_at);
        let action_str = Some(action.as_str().to_string());
        let mut tx = self.economy.pool().begin().await.map_err(map_err)?;
        let sql = self.sql(
            "INSERT INTO {{S}}.risk_flags \
             (flag_id, realm_id, subject_type, subject_id, involved_accounts, score, severity, \
              rule_ids, evidence_json, status, action_taken, created_at) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, 'open', $10, $11)",
        );
        sqlx::query(&sql)
            .bind(flag_id.as_uuid())
            .bind(realm_id.as_str())
            .bind(subject_type)
            .bind(subject_id)
            .bind(&involved_accounts)
            .bind(score)
            .bind(severity.as_str())
            .bind(&rule_ids)
            .bind(&evidence_json)
            .bind(action_str.as_deref())
            .bind(created_at)
            .execute(&mut *tx)
            .await
            .map_err(map_err)?;

        self.append_risk_audit_event_in_tx(
            &mut tx,
            realm_id,
            None,
            EventSource::RiskEngine,
            EventType::RiskFlagCreated,
            None,
            json!({
                "flag_id": flag_id,
                "subject_type": subject_type,
                "subject_id": subject_id,
                "involved_accounts": &involved_accounts,
                "score": score,
                "severity": severity,
                "rule_ids": &rule_ids,
                "action_taken": &action_str,
                "evidence_json": &evidence_json,
            }),
            subject_type,
            subject_id,
            &involved_accounts,
            created_at,
        )
        .await?;

        tx.commit().await.map_err(map_err)?;

        Ok(RiskFlag {
            flag_id,
            realm_id: realm_id.clone(),
            subject_type: subject_type.to_string(),
            subject_id: subject_id.to_string(),
            involved_accounts,
            score,
            severity,
            rule_ids,
            evidence_json,
            status: RiskFlagStatus::Open,
            action_taken: action_str,
            created_at,
            resolved_at: None,
            resolved_by: None,
        })
    }

    async fn apply_mitigation(
        &self,
        realm_id: &RealmId,
        flag: &RiskFlag,
        action: RiskAction,
        listing_id_str: Option<&str>,
        now: DateTime<Utc>,
    ) -> Result<()> {
        let risk_op = OperatorId::new("risk_engine")?;
        let ctx = AdminContext::new(
            risk_op,
            format!(
                "risk flag {} ({:?}, score={})",
                flag.flag_id, flag.rule_ids, flag.score
            ),
        )?;

        if (action == RiskAction::PayoutHold || action == RiskAction::AccountQuarantine)
            && let Some(lid_str) = listing_id_str
            && let Ok(lid) = lid_str.parse::<ListingId>()
        {
            let hold_until = now + Duration::hours(self.config.delayed_payout_hold_hours);
            let _ = self
                .economy
                .admin()
                .set_auction_payout_hold(&ctx, realm_id, lid, hold_until)
                .await;
        }

        if action == RiskAction::AccountQuarantine {
            // Resolve opaque subject IDs to external_account_id and quarantine active accounts.
            for subj_str in &flag.involved_accounts {
                if let Ok(uid) = Uuid::parse_str(subj_str) {
                    let ext: Option<Option<String>> = sqlx::query_scalar(&self.sql(
                        "SELECT external_account_id FROM {{S}}.subject_identities \
                         WHERE realm_id = $1 AND subject_id = $2",
                    ))
                    .bind(realm_id.as_str())
                    .bind(uid)
                    .fetch_optional(self.economy.pool())
                    .await
                    .map_err(map_err)?;
                    if let Some(Some(acc_str)) = ext
                        && let Ok(acc_id) = AccountId::new(acc_str)
                    {
                        let _ = self
                            .economy
                            .admin()
                            .set_account_quarantine(&ctx, realm_id, &acc_id, true)
                            .await;
                    }
                }
            }
        }

        Ok(())
    }

    /// Lists risk flags for a realm, optionally filtered by status.
    pub async fn list_flags(
        &self,
        realm_id: &RealmId,
        status: Option<RiskFlagStatus>,
        limit: i64,
    ) -> Result<Vec<RiskFlag>> {
        let cap = limit.clamp(1, 500);
        let rows = sqlx::query(&self.sql(
            "SELECT flag_id, realm_id, subject_type, subject_id, involved_accounts, score, \
                    severity, rule_ids, evidence_json, status, action_taken, created_at, \
                    resolved_at, resolved_by \
             FROM {{S}}.risk_flags \
             WHERE realm_id = $1 AND ($2::TEXT IS NULL OR status = $2) \
             ORDER BY created_at DESC, flag_id DESC \
             LIMIT $3",
        ))
        .bind(realm_id.as_str())
        .bind(status.map(RiskFlagStatus::as_str))
        .bind(cap)
        .fetch_all(self.economy.pool())
        .await
        .map_err(map_err)?;

        let mut out = Vec::with_capacity(rows.len());
        for r in rows {
            out.push(decode_risk_flag(&r)?);
        }
        Ok(out)
    }

    /// Resolves/triages a risk flag (`Investigating`, `Dismissed`, `Confirmed`) with GM attribution.
    pub async fn resolve_flag(
        &self,
        ctx: &AdminContext,
        realm_id: &RealmId,
        flag_id: FlagId,
        new_status: RiskFlagStatus,
    ) -> Result<RiskFlag> {
        let now = self.now().await?;
        let mut tx = self.economy.pool().begin().await.map_err(map_err)?;
        let upd = self.sql(
            "UPDATE {{S}}.risk_flags \
             SET status = $3, resolved_at = $4, resolved_by = $5 \
             WHERE realm_id = $1 AND flag_id = $2 \
             RETURNING flag_id, realm_id, subject_type, subject_id, involved_accounts, score, \
                       severity, rule_ids, evidence_json, status, action_taken, created_at, \
                       resolved_at, resolved_by",
        );
        let row = sqlx::query(&upd)
            .bind(realm_id.as_str())
            .bind(flag_id.as_uuid())
            .bind(new_status.as_str())
            .bind(now)
            .bind(ctx.operator_id.as_str())
            .fetch_optional(&mut *tx)
            .await
            .map_err(map_err)?
            .ok_or_else(|| EconomyError::NotFound {
                entity_type: "risk_flag".to_string(),
                entity_id: flag_id.to_string(),
            })?;

        let flag = decode_risk_flag(&row)?;

        // Record audited GM triage event into economy_event_log, event_entity_refs, activity bounds & outbox.
        self.append_risk_audit_event_in_tx(
            &mut tx,
            realm_id,
            Some(ctx.operator_id.as_str()),
            EventSource::GmCli,
            EventType::RiskFlagResolved,
            Some(&ctx.reason),
            json!({
                "flag_id": flag_id,
                "status": new_status,
                "resolved_by": ctx.operator_id.as_str(),
                "subject_type": &flag.subject_type,
                "subject_id": &flag.subject_id,
                "involved_accounts": &flag.involved_accounts,
            }),
            &flag.subject_type,
            &flag.subject_id,
            &flag.involved_accounts,
            now,
        )
        .await?;

        tx.commit().await.map_err(map_err)?;
        Ok(flag)
    }
}

fn sum_currency_map(val: Option<&Value>) -> (i64, Option<String>) {
    let mut total = 0i64;
    let mut first_cur = None;
    if let Some(obj) = val.and_then(Value::as_object) {
        for (k, v) in obj {
            let amt = v.as_i64().unwrap_or(0);
            if amt > 0 {
                if first_cur.is_none() {
                    first_cur = Some(k.clone());
                }
                total = total.saturating_add(amt);
            }
        }
    }
    (total, first_cur)
}

fn extract_player_subject_from_key(account_key: &str) -> Option<&str> {
    let mut parts = account_key.split(':');
    if parts.next()? != "player" {
        return None;
    }
    let _realm = parts.next()?;
    parts.next()
}

fn decode_risk_flag(r: &sqlx::postgres::PgRow) -> Result<RiskFlag> {
    Ok(RiskFlag {
        flag_id: FlagId::from_uuid(r.try_get("flag_id").map_err(map_err)?),
        realm_id: RealmId::new(r.try_get::<String, _>("realm_id").map_err(map_err)?)?,
        subject_type: r.try_get("subject_type").map_err(map_err)?,
        subject_id: r.try_get("subject_id").map_err(map_err)?,
        involved_accounts: r.try_get("involved_accounts").map_err(map_err)?,
        score: r.try_get("score").map_err(map_err)?,
        severity: RiskSeverity::from_str(&r.try_get::<String, _>("severity").map_err(map_err)?)?,
        rule_ids: r.try_get("rule_ids").map_err(map_err)?,
        evidence_json: r.try_get("evidence_json").map_err(map_err)?,
        status: RiskFlagStatus::from_str(&r.try_get::<String, _>("status").map_err(map_err)?)?,
        action_taken: r.try_get("action_taken").map_err(map_err)?,
        created_at: r.try_get("created_at").map_err(map_err)?,
        resolved_at: r.try_get("resolved_at").map_err(map_err)?,
        resolved_by: r.try_get("resolved_by").map_err(map_err)?,
    })
}
