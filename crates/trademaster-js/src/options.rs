//! Strict parsing of option objects: an unknown key is an error.

use crate::convert::{duration, from_val, invalid, map_err};
use chrono::Duration;
use napi::Result;
use serde::Deserialize;
use serde_json::Value;
use std::collections::HashMap;
use trademaster_domain::memory::MemoryConfig;
use trademaster_domain::{ContainerId, PayoutScreening};
use trademaster_pg::{PartitionArchiveOptions, PgConfig};
use trademaster_risk::{ContextTags, RiskConfig};

/// Retention applied when a caller gives none.
const DEFAULT_ARCHIVE_RETENTION_DAYS: i64 = 90;

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields, rename_all = "camelCase")]
struct ScreeningOptions {
    enabled: Option<bool>,
    min_cheaper_listings: Option<i64>,
    min_price_ratio_bps: Option<i64>,
    hold_secs: Option<i64>,
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields, rename_all = "camelCase")]
struct ConnectOptions {
    schema: Option<String>,
    max_connections: Option<u32>,
    pgbouncer_transaction_pooling: Option<bool>,
    lock_timeout_ms: Option<u64>,
    statement_timeout_ms: Option<u64>,
    maintenance_statement_timeout_ms: Option<u64>,
    max_transient_retries: Option<u32>,
    retry_base_backoff_ms: Option<u64>,
    max_open_trades_per_character: Option<i64>,
    max_active_listings_per_account: Option<i64>,
    max_trade_ttl_secs: Option<i64>,
    max_auction_duration_secs: Option<i64>,
    auction_payout_review_window_secs: Option<i64>,
    payout_screening: Option<ScreeningOptions>,
    rejected_attempt_retention_secs: Option<i64>,
    outbox_retention_secs: Option<i64>,
    closed_escrow_retention_secs: Option<i64>,
    idempotency_ttl_secs: Option<i64>,
    prepared_token_ttl_secs: Option<i64>,
    default_trade_receive_container: Option<String>,
    server_node_id: Option<String>,
    min_connections: Option<u32>,
    acquire_timeout_ms: Option<u64>,
    idle_connection_timeout_ms: Option<u64>,
    max_connection_lifetime_ms: Option<u64>,
    idle_in_transaction_timeout_ms: Option<u64>,
    player_operation_timeout_ms: Option<u64>,
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields, rename_all = "camelCase")]
struct MemoryOptions {
    max_open_trades_per_character: Option<i64>,
    max_active_listings_per_account: Option<i64>,
    max_trade_ttl_secs: Option<i64>,
    max_auction_duration_secs: Option<i64>,
    auction_payout_review_window_secs: Option<i64>,
    payout_screening: Option<ScreeningOptions>,
    idempotency_ttl_secs: Option<i64>,
    prepared_token_ttl_secs: Option<i64>,
    default_trade_receive_container: Option<String>,
    deterministic_ids: Option<bool>,
}

fn parse<T: Default + for<'de> Deserialize<'de>>(options: Option<Value>) -> Result<T> {
    match options {
        Some(v) => from_val(v, "options"),
        None => Ok(T::default()),
    }
}

fn set_secs(target: &mut Duration, value: Option<i64>, field: &str) -> Result<()> {
    if let Some(v) = value {
        *target = duration(v, 1, field)?;
    }
    Ok(())
}

fn set_screening(target: &mut PayoutScreening, options: Option<ScreeningOptions>) {
    let Some(o) = options else { return };
    target.enabled = o.enabled.unwrap_or(target.enabled);
    target.min_cheaper_listings = o
        .min_cheaper_listings
        .unwrap_or(target.min_cheaper_listings);
    target.min_price_ratio_bps = o.min_price_ratio_bps.unwrap_or(target.min_price_ratio_bps);
    target.hold_secs = o.hold_secs.unwrap_or(target.hold_secs);
}

/// Builds a [`PgConfig`] from the options object given to `PgEconomy.connect`.
pub(crate) fn pg_config(options: Option<Value>) -> Result<PgConfig> {
    let o: ConnectOptions = parse(options)?;
    let mut cfg = PgConfig::with_schema(o.schema.as_deref().unwrap_or("ledger"));
    macro_rules! set {
        ($($field:ident),*) => {$(
            if let Some(v) = o.$field {
                cfg.$field = v;
            }
        )*};
    }
    set!(
        max_connections,
        pgbouncer_transaction_pooling,
        lock_timeout_ms,
        statement_timeout_ms,
        maintenance_statement_timeout_ms,
        max_transient_retries,
        retry_base_backoff_ms,
        max_open_trades_per_character,
        max_active_listings_per_account,
        min_connections,
        acquire_timeout_ms,
        idle_connection_timeout_ms,
        max_connection_lifetime_ms,
        idle_in_transaction_timeout_ms,
        player_operation_timeout_ms
    );
    if cfg.max_connections == 0 {
        return Err(invalid("maxConnections", "must be at least 1"));
    }
    set_secs(
        &mut cfg.max_trade_ttl,
        o.max_trade_ttl_secs,
        "maxTradeTtlSecs",
    )?;
    set_secs(
        &mut cfg.max_auction_duration,
        o.max_auction_duration_secs,
        "maxAuctionDurationSecs",
    )?;
    set_secs(
        &mut cfg.auction_payout_review_window,
        o.auction_payout_review_window_secs,
        "auctionPayoutReviewWindowSecs",
    )?;
    set_secs(
        &mut cfg.rejected_attempt_retention,
        o.rejected_attempt_retention_secs,
        "rejectedAttemptRetentionSecs",
    )?;
    set_secs(
        &mut cfg.outbox_retention,
        o.outbox_retention_secs,
        "outboxRetentionSecs",
    )?;
    set_secs(
        &mut cfg.closed_escrow_retention,
        o.closed_escrow_retention_secs,
        "closedEscrowRetentionSecs",
    )?;
    set_screening(&mut cfg.payout_screening, o.payout_screening);
    set_secs(
        &mut cfg.idempotency_ttl,
        o.idempotency_ttl_secs,
        "idempotencyTtlSecs",
    )?;
    set_secs(
        &mut cfg.prepared_token_ttl,
        o.prepared_token_ttl_secs,
        "preparedTokenTtlSecs",
    )?;
    if let Some(v) = o.default_trade_receive_container {
        cfg.default_trade_receive_container = ContainerId::new(v).map_err(map_err)?;
    }
    cfg.server_node_id = o.server_node_id.or(cfg.server_node_id);
    cfg.validate().map_err(map_err)?;
    Ok(cfg)
}

/// Builds a [`MemoryConfig`] from the options object given to the `MemoryEngine` constructor.
pub(crate) fn memory_config(options: Option<Value>) -> Result<MemoryConfig> {
    let o: MemoryOptions = parse(options)?;
    let mut cfg = MemoryConfig::default();
    macro_rules! set {
        ($($field:ident),*) => {$(
            if let Some(v) = o.$field {
                cfg.$field = v;
            }
        )*};
    }
    set!(
        max_open_trades_per_character,
        max_active_listings_per_account,
        deterministic_ids
    );
    set_secs(
        &mut cfg.max_trade_ttl,
        o.max_trade_ttl_secs,
        "maxTradeTtlSecs",
    )?;
    set_secs(
        &mut cfg.max_auction_duration,
        o.max_auction_duration_secs,
        "maxAuctionDurationSecs",
    )?;
    set_secs(
        &mut cfg.auction_payout_review_window,
        o.auction_payout_review_window_secs,
        "auctionPayoutReviewWindowSecs",
    )?;
    set_secs(
        &mut cfg.idempotency_ttl,
        o.idempotency_ttl_secs,
        "idempotencyTtlSecs",
    )?;
    set_secs(
        &mut cfg.prepared_token_ttl,
        o.prepared_token_ttl_secs,
        "preparedTokenTtlSecs",
    )?;
    set_screening(&mut cfg.payout_screening, o.payout_screening);
    if let Some(v) = o.default_trade_receive_container {
        cfg.default_trade_receive_container = ContainerId::new(v).map_err(map_err)?;
    }
    cfg.validate().map_err(map_err)?;
    Ok(cfg)
}

/// Checks a retention window in days; a negative one would detach current data.
pub(crate) fn retention_days(value: Option<i64>) -> Result<i64> {
    let days = value.unwrap_or(DEFAULT_ARCHIVE_RETENTION_DAYS);
    if days < 0 {
        return Err(invalid("retentionDays", "must not be negative"));
    }
    duration(days, 86_400, "retentionDays")?;
    Ok(days)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct ArchiveOptions {
    output_dir: String,
    retention_days: Option<i64>,
    compress_gzip: Option<bool>,
    drop_after_export: Option<bool>,
    include_already_detached: Option<bool>,
}

/// Parses the options of `archiveExpiredPartitions`; dropping tables is opt-in.
pub(crate) fn archive_options(options: Value) -> Result<PartitionArchiveOptions> {
    let o: ArchiveOptions = from_val(options, "options")?;
    if o.output_dir.is_empty() {
        return Err(invalid("outputDir", "must not be empty"));
    }
    let mut parsed = PartitionArchiveOptions::new(retention_days(o.retention_days)?, o.output_dir);
    parsed.compress_gzip = o.compress_gzip.unwrap_or(parsed.compress_gzip);
    parsed.drop_after_export = o.drop_after_export.unwrap_or(parsed.drop_after_export);
    parsed.include_already_detached = o
        .include_already_detached
        .unwrap_or(parsed.include_already_detached);
    Ok(parsed)
}

fn reject_unknown_keys(value: &Value, known: &Value, field: &str) -> Result<()> {
    let Some(given) = value.as_object() else {
        return Err(invalid(field, "expected an object"));
    };
    match given.keys().find(|k| known.get(k.as_str()).is_none()) {
        Some(key) => Err(invalid(field, format!("unknown key `{key}`"))),
        None => Ok(()),
    }
}

/// Builds a [`RiskConfig`]; missing keys keep their defaults.
pub(crate) fn risk_config(config: Option<Value>) -> Result<RiskConfig> {
    let Some(v) = config else {
        return Ok(RiskConfig::default());
    };
    reject_unknown_keys(
        &v,
        &crate::convert::to_val(&RiskConfig::default())?,
        "config",
    )?;
    let cfg: RiskConfig = from_val(v, "config")?;
    duration(
        cfg.delayed_payout_hold_hours,
        3600,
        "delayed_payout_hold_hours",
    )?;
    cfg.validate().map_err(crate::convert::map_err)?;
    Ok(cfg)
}

/// Context tags for one unordered pair of subjects.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PairContext {
    subjects: [String; 2],
    tags: Value,
}

/// Context tags keyed by subject pair; a pair that is not listed gets the neutral defaults.
pub(crate) struct ContextByPair(HashMap<[String; 2], ContextTags>);

impl ContextByPair {
    /// Parses the `contextTags` list given to `pollOutbox`.
    pub(crate) fn parse(value: Option<Value>) -> Result<Self> {
        const FIELD: &str = "contextTags";
        let Some(value) = value else {
            return Ok(Self(HashMap::new()));
        };
        if !value.is_array() {
            return Err(invalid(
                FIELD,
                "expected a list of { subjects: [a, b], tags }; one object for the whole batch \
                 is not accepted because it would apply to unrelated players",
            ));
        }
        let known = crate::convert::to_val(&ContextTags::default())?;
        let mut pairs: HashMap<[String; 2], ContextTags> = HashMap::new();
        for entry in from_val::<Vec<PairContext>>(value, FIELD)? {
            reject_unknown_keys(&entry.tags, &known, FIELD)?;
            let mut merged = known.clone();
            if let (Some(all), Value::Object(given)) = (merged.as_object_mut(), entry.tags) {
                all.extend(given);
            }
            let mut subjects = entry.subjects;
            subjects.sort();
            if subjects[0] == subjects[1] {
                return Err(invalid(FIELD, "a pair needs two different subjects"));
            }
            if pairs.insert(subjects, from_val(merged, FIELD)?).is_some() {
                return Err(invalid(FIELD, "a subject pair is listed twice"));
            }
        }
        Ok(Self(pairs))
    }

    /// Tags for the subjects involved in one event.
    pub(crate) fn resolve(&self, involved: &[String]) -> ContextTags {
        let mut wanted = involved.to_vec();
        wanted.sort();
        <[String; 2]>::try_from(wanted)
            .ok()
            .and_then(|pair| self.0.get(&pair).cloned())
            .unwrap_or_default()
    }
}

/// Treats `limit: null` like a missing one, so the domain default applies.
pub(crate) fn drop_null_limit(mut filter: Value) -> Value {
    if let Some(fields) = filter.as_object_mut()
        && fields.get("limit").is_some_and(Value::is_null)
    {
        fields.remove("limit");
    }
    filter
}
