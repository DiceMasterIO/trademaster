//! Pure anti-RMT ruleset, 10% trimmed-median baseline math, context modifiers, and action
//! threshold classification. Rules over the graph of transfers are in [`crate::graph`].
//!
//! Amounts in different currencies have no common unit here, so no rule ever adds them up:
//! every value rule looks at one currency at a time.

use chrono::{DateTime, Duration, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::fmt;
use std::str::FromStr;
use trademaster_domain::{CurrencyId, EconomyError, FlagId, RealmId, Result, TemplateId};

/// Statistical confidence classification for a [`MarketPriceBaseline`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ConfidenceLevel {
    /// High liquidity across sufficient sales and unique buyers.
    High,
    /// Moderate sample size; informational only.
    Medium,
    /// Sparse sales history.
    Low,
    /// Insufficient data or active patch-day discovery window.
    Unpriced,
}

impl ConfidenceLevel {
    /// Canonical database string representation.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::High => "high",
            Self::Medium => "medium",
            Self::Low => "low",
            Self::Unpriced => "unpriced",
        }
    }
}

impl FromStr for ConfidenceLevel {
    type Err = EconomyError;

    fn from_str(s: &str) -> Result<Self> {
        match s {
            "high" => Ok(Self::High),
            "medium" => Ok(Self::Medium),
            "low" => Ok(Self::Low),
            "unpriced" => Ok(Self::Unpriced),
            other => Err(EconomyError::InvalidInput {
                field: "confidence_level".to_string(),
                reason: format!("unknown confidence level `{other}`"),
            }),
        }
    }
}

/// Severity bucket mapped from cumulative risk score.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RiskSeverity {
    /// Score `25..=34`.
    Low,
    /// Score `35..=49`.
    Medium,
    /// Score `50..=74` (triggers alert + delayed payout hold).
    High,
    /// Score `>= 75` (triggers delayed payout hold + optional auto-quarantine).
    Critical,
}

impl RiskSeverity {
    /// Canonical database string representation.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Low => "low",
            Self::Medium => "medium",
            Self::High => "high",
            Self::Critical => "critical",
        }
    }
}

impl FromStr for RiskSeverity {
    type Err = EconomyError;

    fn from_str(s: &str) -> Result<Self> {
        match s {
            "low" => Ok(Self::Low),
            "medium" => Ok(Self::Medium),
            "high" => Ok(Self::High),
            "critical" => Ok(Self::Critical),
            other => Err(EconomyError::InvalidInput {
                field: "severity".to_string(),
                reason: format!("unknown severity `{other}`"),
            }),
        }
    }
}

/// GM triage workflow status for a [`RiskFlag`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RiskFlagStatus {
    /// Newly created and awaiting operator review.
    Open,
    /// Actively being investigated by LiveOps.
    Investigating,
    /// Reviewed and marked false positive.
    Dismissed,
    /// Reviewed and confirmed RMT/exploit.
    Confirmed,
}

impl RiskFlagStatus {
    /// Canonical database string representation.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Open => "open",
            Self::Investigating => "investigating",
            Self::Dismissed => "dismissed",
            Self::Confirmed => "confirmed",
        }
    }
}

impl fmt::Display for RiskFlagStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for RiskFlagStatus {
    type Err = EconomyError;

    fn from_str(s: &str) -> Result<Self> {
        match s {
            "open" => Ok(Self::Open),
            "investigating" => Ok(Self::Investigating),
            "dismissed" => Ok(Self::Dismissed),
            "confirmed" => Ok(Self::Confirmed),
            other => Err(EconomyError::InvalidInput {
                field: "status".to_string(),
                reason: format!("unknown risk flag status `{other}`"),
            }),
        }
    }
}

/// Automated mitigation action taken for a [`RiskFlag`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RiskAction {
    /// Logged only for GM review.
    None,
    /// Placed suspicious auction sale proceeds into delayed payout hold escrow.
    PayoutHold,
    /// Emitted webhook/outbox alert for LiveOps monitoring.
    WebhookAlert,
    /// Automatically quarantined involved accounts on critical score.
    AccountQuarantine,
}

impl RiskAction {
    /// Canonical database string representation.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::PayoutHold => "payout_hold",
            Self::WebhookAlert => "webhook_alert",
            Self::AccountQuarantine => "account_quarantine",
        }
    }
}

/// Rolling trimmed-median fair market value baseline (`ledger.market_price_baselines`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MarketPriceBaseline {
    /// Realm scope.
    pub realm_id: RealmId,
    /// Item template identifier.
    pub template_id: TemplateId,
    /// Optional stat/rarity tier bucket (`"default"`, `"mythic"`, etc.).
    pub valuation_bucket: String,
    /// Settlement currency.
    pub currency_id: CurrencyId,
    /// 24-hour 10% trimmed median unit price.
    pub short_median_price: Option<i64>,
    /// 24-hour sale sample count.
    pub short_sample_size: i32,
    /// 24-hour distinct buyer count.
    pub short_unique_buyers: i32,
    /// 7-day 10% trimmed median unit price.
    pub med_median_price: Option<i64>,
    /// 7-day sale sample count.
    pub med_sample_size: i32,
    /// 7-day distinct buyer count.
    pub med_unique_buyers: i32,
    /// Computed liquidity confidence.
    pub confidence_level: ConfidenceLevel,
    /// Optional patch-day discovery window suppressing FMV asymmetry rules until expired.
    pub discovery_until: Option<DateTime<Utc>>,
    /// Last baseline recomputation timestamp.
    pub updated_at: DateTime<Utc>,
}

/// Sales older than this never price anything.
pub(crate) const BASELINE_WINDOW: Duration = Duration::days(7);

impl MarketPriceBaseline {
    /// Selects active Fair Market Value (FMV) and confidence according to rolling baseline thresholds.
    ///
    /// Unpriced during a discovery window, and once the baseline has not been recomputed for so
    /// long that every sale behind it has left the rolling window.
    pub fn active_fmv(&self, now: DateTime<Utc>) -> (Option<i64>, ConfidenceLevel) {
        if self.discovery_until.is_some_and(|d| d > now)
            || now.signed_duration_since(self.updated_at) > BASELINE_WINDOW
        {
            return (None, ConfidenceLevel::Unpriced);
        }
        if self.short_sample_size >= 15
            && self.short_unique_buyers >= 8
            && self.short_median_price.is_some()
        {
            return (self.short_median_price, ConfidenceLevel::High);
        }
        if self.med_sample_size >= 10
            && self.med_unique_buyers >= 5
            && self.med_median_price.is_some()
        {
            return (self.med_median_price, ConfidenceLevel::High);
        }
        if self.med_sample_size >= 5 && self.med_median_price.is_some() {
            return (self.med_median_price, ConfidenceLevel::Medium);
        }
        if self.med_sample_size > 0 && self.med_median_price.is_some() {
            return (self.med_median_price, ConfidenceLevel::Low);
        }
        (None, ConfidenceLevel::Unpriced)
    }
}

/// Persisted anti-RMT anomaly alert (`ledger.risk_flags`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RiskFlag {
    /// Globally unique UUIDv7 flag identifier.
    pub flag_id: FlagId,
    /// Realm scope.
    pub realm_id: RealmId,
    /// Flagged subject category (`"auction_sale"`, `"p2p_trade"`, `"account"`, `"transfer_chain"`).
    pub subject_type: String,
    /// Flagged subject identifier (listing ID, trade ID, or opaque subject ID).
    pub subject_id: String,
    /// Involved opaque subject IDs.
    pub involved_accounts: Vec<String>,
    /// Cumulative risk score (`0..100+`).
    pub score: i32,
    /// Mapped severity level.
    pub severity: RiskSeverity,
    /// Triggered rule identifiers (`AH_ORDERBOOK_SKIP`, `WASH_CYCLE`, etc.).
    pub rule_ids: Vec<String>,
    /// Structured evidence JSON for LiveOps triage.
    pub evidence_json: Value,
    /// Triage workflow status.
    pub status: RiskFlagStatus,
    /// What was actually done when the flag was raised, as a comma-separated list:
    /// `none`, `webhook_alert`, `payout_held`, `payout_already_settled`, `sale_not_found`,
    /// `account_quarantined`, `account_already_quarantined`, `account_erased`,
    /// `account_unknown`.
    pub action_taken: Option<String>,
    /// Creation timestamp.
    pub created_at: DateTime<Utc>,
    /// Number of events collected on this flag. Further events of the same kind between the
    /// same players in the same currency are added to an unresolved flag for 24 hours.
    pub event_count: i32,
    /// When the newest of them happened.
    pub last_event_at: Option<DateTime<Utc>>,
    /// Optional GM resolution timestamp.
    pub resolved_at: Option<DateTime<Utc>>,
    /// Optional GM operator ID who resolved this flag.
    pub resolved_by: Option<String>,
}

/// Optional contextual modifiers supplied by the host game (dampeners & risk multipliers).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ContextTags {
    /// Whether both parties belong to the same guild/clan.
    pub same_guild: bool,
    /// Number of days the two accounts have been friends.
    pub friend_days: Option<i64>,
    /// Minimum account age in days among involved accounts.
    pub min_account_age_days: Option<i64>,
}

/// Value thresholds that replace the general ones of [`RiskConfig`] for one currency.
///
/// One gem may be worth thousands of coppers, so a single number cannot suit both.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct CurrencyThresholds {
    /// Replaces [`RiskConfig::p2p_pure_currency_threshold`].
    pub p2p_pure_currency_threshold: Option<i64>,
    /// Replaces [`RiskConfig::p2p_value_asymmetry_threshold`].
    pub p2p_value_asymmetry_threshold: Option<i64>,
    /// Replaces [`RiskConfig::pair_structuring_threshold`].
    pub pair_structuring_threshold: Option<i64>,
    /// Replaces [`RiskConfig::wash_cycle_min_value`].
    pub wash_cycle_min_value: Option<i64>,
}

/// Configurable thresholds for all 7 anti-RMT starter rules and automated mitigations.
///
/// Every value threshold is in minor units of one currency and applies to each currency on
/// its own; use [`Self::currency_overrides`] where currencies differ in worth.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct RiskConfig {
    /// Minimum cheaper identical active listings required to trigger `AH_ORDERBOOK_SKIP`.
    pub orderbook_skip_min_cheaper: i32,
    /// Ratio `P / L` triggering `+50` on `AH_ORDERBOOK_SKIP`.
    pub orderbook_skip_high_ratio: f64,
    /// Ratio `P / L` triggering `+85` on `AH_ORDERBOOK_SKIP`.
    pub orderbook_skip_critical_ratio: f64,
    /// Ratio `P / FMV` triggering `AH_FAST_OUTLIER`.
    pub fast_outlier_ratio: f64,
    /// Maximum seconds between listing creation and purchase for `AH_FAST_OUTLIER` (default: 600s).
    pub fast_outlier_max_age_secs: i64,
    /// Minor-unit threshold for one-sided currency giveaways (`P2P_PURE_CURRENCY`).
    pub p2p_pure_currency_threshold: i64,
    /// Minor-unit net FMV delta threshold (`P2P_VALUE_ASYMMETRY`).
    pub p2p_value_asymmetry_threshold: i64,
    /// Rolling 24h net directional value threshold (`PAIR_STRUCTURING`).
    pub pair_structuring_threshold: i64,
    /// Minimum transactions in 24h for `PAIR_STRUCTURING` (default: 3).
    pub pair_structuring_min_txs: i32,
    /// Minimum unique subjects given money without return in 24h for `MULE_FAN_OUT` (default: 8).
    pub mule_fan_out_min_counterparties: usize,
    /// Largest share of the money given away that the giver may have been given itself to still
    /// count as mule fan-out (default: 0.15).
    pub mule_fan_out_max_inbound_ratio: f64,
    /// Smallest payment considered part of a money loop (`WASH_CYCLE`, default: 10,000).
    pub wash_cycle_min_value: i64,
    /// Most payments a money loop may consist of, `2..=6` (default: 5).
    pub wash_cycle_max_hops: usize,
    /// Smallest payment of a loop divided by its largest; below this the money did not go
    /// around (default: 0.7, which survives several hops of auction tax).
    pub wash_cycle_min_value_retained: f64,
    /// Something given in return is a token, and does not make a payment an exchange, when it
    /// weighs less than this share of the payment (default: 0.1). An amount's weight is the
    /// amount divided by the threshold of its currency, which makes currencies comparable;
    /// give currencies of different worth their own thresholds in `currency_overrides`.
    pub negligible_consideration_ratio: f64,
    /// Days a dead letter is kept after a retry resolved it (default: 30). Unresolved ones are
    /// kept until they are resolved.
    pub dead_letter_retention_days: i64,
    /// Days a flag is kept after it was dismissed or confirmed (default: 730). Unresolved
    /// flags are kept.
    pub resolved_flag_retention_days: i64,
    /// Value thresholds of individual currencies.
    pub currency_overrides: BTreeMap<CurrencyId, CurrencyThresholds>,
    /// Delayed payout hold duration in hours applied to High/Critical auction sales (default: 24h).
    pub delayed_payout_hold_hours: i64,
    /// When `true`, Critical (`>= 75`) flags automatically quarantine the accounts that acted:
    /// the buyer of an auction sale, the giver of a gift or unfair trade, the sender of a
    /// transfer chain, and the members of a loop that passed the money on without getting anything
    /// for it. Accounts that merely received, sold or bought something are named on the flag but
    /// left alone, or others could get a player frozen by paying them.
    pub auto_quarantine_on_critical: bool,
}

impl Default for RiskConfig {
    fn default() -> Self {
        Self {
            orderbook_skip_min_cheaper: 3,
            orderbook_skip_high_ratio: 5.0,
            orderbook_skip_critical_ratio: 20.0,
            fast_outlier_ratio: 10.0,
            fast_outlier_max_age_secs: 600,
            p2p_pure_currency_threshold: 50_000,
            p2p_value_asymmetry_threshold: 50_000,
            pair_structuring_threshold: 50_000,
            pair_structuring_min_txs: 3,
            mule_fan_out_min_counterparties: 8,
            mule_fan_out_max_inbound_ratio: 0.15,
            wash_cycle_min_value: 10_000,
            wash_cycle_max_hops: 5,
            wash_cycle_min_value_retained: 0.7,
            negligible_consideration_ratio: 0.1,
            dead_letter_retention_days: 30,
            resolved_flag_retention_days: 730,
            currency_overrides: BTreeMap::new(),
            delayed_payout_hold_hours: 24,
            auto_quarantine_on_critical: false,
        }
    }
}

/// Longest configurable payout hold (100 years).
const MAX_HOLD_HOURS: i64 = 876_000;
const MAX_RETENTION_DAYS: i64 = 36_500;

/// Value thresholds that apply to one currency.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Thresholds {
    pub pure_currency: i64,
    pub value_asymmetry: i64,
    pub pair_structuring: i64,
    pub wash_min_value: i64,
}

impl RiskConfig {
    /// Checks that every threshold is usable.
    ///
    /// [`RiskEngine`](crate::RiskEngine) calls this before each poll.
    ///
    /// # Errors
    /// [`EconomyError::InvalidInput`] naming the first unusable field.
    pub fn validate(&self) -> Result<()> {
        let invalid = |field: String, reason: String| EconomyError::InvalidInput { field, reason };
        for (field, ratio) in [
            ("orderbook_skip_high_ratio", self.orderbook_skip_high_ratio),
            (
                "orderbook_skip_critical_ratio",
                self.orderbook_skip_critical_ratio,
            ),
            ("fast_outlier_ratio", self.fast_outlier_ratio),
        ] {
            if !(ratio.is_finite() && ratio > 0.0) {
                return Err(invalid(
                    field.to_string(),
                    "must be a finite number above 0".to_string(),
                ));
            }
        }
        if !(self.mule_fan_out_max_inbound_ratio.is_finite()
            && self.mule_fan_out_max_inbound_ratio >= 0.0)
        {
            return Err(invalid(
                "mule_fan_out_max_inbound_ratio".to_string(),
                "must be a finite number, 0 or above".to_string(),
            ));
        }
        if !(self.wash_cycle_min_value_retained > 0.0 && self.wash_cycle_min_value_retained <= 1.0)
        {
            return Err(invalid(
                "wash_cycle_min_value_retained".to_string(),
                "must be above 0 and at most 1".to_string(),
            ));
        }
        if !(0.0..=1.0).contains(&self.negligible_consideration_ratio) {
            return Err(invalid(
                "negligible_consideration_ratio".to_string(),
                "must be between 0 and 1".to_string(),
            ));
        }
        for (field, days) in [
            (
                "dead_letter_retention_days",
                self.dead_letter_retention_days,
            ),
            (
                "resolved_flag_retention_days",
                self.resolved_flag_retention_days,
            ),
        ] {
            if !(1..=MAX_RETENTION_DAYS).contains(&days) {
                return Err(invalid(
                    field.to_string(),
                    format!("must be between 1 and {MAX_RETENTION_DAYS}"),
                ));
            }
        }
        if !(2..=6).contains(&self.wash_cycle_max_hops) {
            return Err(invalid(
                "wash_cycle_max_hops".to_string(),
                "must be between 2 and 6".to_string(),
            ));
        }
        if self.fast_outlier_max_age_secs < 0 {
            return Err(invalid(
                "fast_outlier_max_age_secs".to_string(),
                "must not be negative".to_string(),
            ));
        }
        if !(1..=MAX_HOLD_HOURS).contains(&self.delayed_payout_hold_hours) {
            return Err(invalid(
                "delayed_payout_hold_hours".to_string(),
                format!("must be between 1 and {MAX_HOLD_HOURS}"),
            ));
        }
        let general = [
            (
                "orderbook_skip_min_cheaper",
                Some(i64::from(self.orderbook_skip_min_cheaper)),
            ),
            (
                "pair_structuring_min_txs",
                Some(i64::from(self.pair_structuring_min_txs)),
            ),
            (
                "mule_fan_out_min_counterparties",
                Some(i64::try_from(self.mule_fan_out_min_counterparties).unwrap_or(i64::MAX)),
            ),
            (
                "p2p_pure_currency_threshold",
                Some(self.p2p_pure_currency_threshold),
            ),
            (
                "p2p_value_asymmetry_threshold",
                Some(self.p2p_value_asymmetry_threshold),
            ),
            (
                "pair_structuring_threshold",
                Some(self.pair_structuring_threshold),
            ),
            ("wash_cycle_min_value", Some(self.wash_cycle_min_value)),
        ]
        .map(|(field, value)| (field.to_string(), value));
        let overrides = self.currency_overrides.iter().flat_map(|(currency, o)| {
            [
                ("p2p_pure_currency_threshold", o.p2p_pure_currency_threshold),
                (
                    "p2p_value_asymmetry_threshold",
                    o.p2p_value_asymmetry_threshold,
                ),
                ("pair_structuring_threshold", o.pair_structuring_threshold),
                ("wash_cycle_min_value", o.wash_cycle_min_value),
            ]
            .map(|(field, value)| (format!("currency_overrides.{currency}.{field}"), value))
        });
        match general
            .into_iter()
            .chain(overrides)
            .find(|(_, value)| value.is_some_and(|v| v < 1))
        {
            Some((field, _)) => Err(invalid(field, "must be 1 or above".to_string())),
            None => Ok(()),
        }
    }

    /// Whether `returned` is too little to count as something given in exchange for `given`.
    fn is_negligible(&self, returned: f64, given: f64) -> bool {
        returned == 0.0 || returned < given * self.negligible_consideration_ratio
    }

    /// Thresholds for amounts in `currency`, or the general ones when it is not known.
    pub(crate) fn thresholds(&self, currency: Option<&CurrencyId>) -> Thresholds {
        let own = currency.and_then(|c| self.currency_overrides.get(c));
        let pick = |field: fn(&CurrencyThresholds) -> Option<i64>, general: i64| {
            own.and_then(field).unwrap_or(general)
        };
        Thresholds {
            pure_currency: pick(
                |o| o.p2p_pure_currency_threshold,
                self.p2p_pure_currency_threshold,
            ),
            value_asymmetry: pick(
                |o| o.p2p_value_asymmetry_threshold,
                self.p2p_value_asymmetry_threshold,
            ),
            pair_structuring: pick(
                |o| o.pair_structuring_threshold,
                self.pair_structuring_threshold,
            ),
            wash_min_value: pick(|o| o.wash_cycle_min_value, self.wash_cycle_min_value),
        }
    }
}

/// Pure evaluation outcome produced by rule scoring.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RiskEvaluation {
    /// Final clamped risk score (`>= 0`).
    pub score: i32,
    /// Severity tier if `score >= 25`.
    pub severity: Option<RiskSeverity>,
    /// Recommended automated action.
    pub action: RiskAction,
    /// Triggered rule IDs.
    pub rule_ids: Vec<String>,
    /// Structured evidence payload.
    pub evidence: Value,
}

/// Computes the 10% trimmed median of `prices` (dropping top 10% and bottom 10% outliers
/// so RMT trades cannot poison their own fair market value baseline).
///
/// Dropping equally many prices at both ends does not move the middle, so the result equals
/// the plain median of `prices`; the database computes it that way.
pub fn compute_trimmed_median(prices: &mut [i64]) -> Option<i64> {
    if prices.is_empty() {
        return None;
    }
    prices.sort_unstable();
    let trim = prices.len() / 10;
    let slice = if trim * 2 < prices.len() {
        &prices[trim..(prices.len() - trim)]
    } else {
        prices
    };
    let mid = slice.len() / 2;
    if slice.len() % 2 == 1 {
        Some(slice[mid])
    } else {
        Some((slice[mid - 1] / 2) + (slice[mid] / 2) + ((slice[mid - 1] % 2 + slice[mid] % 2) / 2))
    }
}

/// Maps a cumulative score into `(Option<RiskSeverity>, RiskAction)` according to configured thresholds.
pub fn classify_score(
    score: i32,
    is_auction_sale: bool,
    auto_quarantine_on_critical: bool,
) -> (Option<RiskSeverity>, RiskAction) {
    if score < 25 {
        return (None, RiskAction::None);
    }
    if score < 35 {
        return (Some(RiskSeverity::Low), RiskAction::None);
    }
    if score < 50 {
        return (Some(RiskSeverity::Medium), RiskAction::None);
    }
    if score < 75 {
        let action = if is_auction_sale {
            RiskAction::PayoutHold
        } else {
            RiskAction::WebhookAlert
        };
        return (Some(RiskSeverity::High), action);
    }
    let action = if auto_quarantine_on_critical {
        RiskAction::AccountQuarantine
    } else if is_auction_sale {
        RiskAction::PayoutHold
    } else {
        RiskAction::WebhookAlert
    };
    (Some(RiskSeverity::Critical), action)
}

/// Applies contextual guild/friendship dampeners and new-account multipliers to `base_score`.
pub fn apply_context_modifiers(base_score: i32, tags: &ContextTags) -> i32 {
    let mut score = base_score;
    if tags.same_guild && tags.friend_days.is_some_and(|d| d >= 30) {
        score -= 25;
    }
    if tags.min_account_age_days.is_some_and(|d| d <= 3) {
        score += 25;
    }
    score.max(0)
}

/// Input parameters for evaluating an auction house sale against `AH_ORDERBOOK_SKIP` and `AH_FAST_OUTLIER`.
#[derive(Debug, Clone)]
pub struct AuctionSaleSignal<'a> {
    /// Unit price paid (`total_price / quantity`).
    pub unit_price: i64,
    /// Lowest active competing unit price at sale time (if any).
    pub min_active_market_price: Option<i64>,
    /// Number of strictly cheaper active listings at sale time.
    pub cheaper_active_count: i32,
    /// Seconds elapsed between listing creation and sale.
    pub sale_age_secs: i64,
    /// Optional rolling FMV baseline for `(template_id, valuation_bucket, currency_id)`.
    pub baseline: Option<&'a MarketPriceBaseline>,
    /// Optional studio-supplied appraised value hint (e.g. for unique rare stat rolls).
    pub appraised_value: Option<i64>,
    /// Authoritative evaluation timestamp.
    pub now: DateTime<Utc>,
    /// Optional game context tags.
    pub context: &'a ContextTags,
}

/// Evaluates `AH_ORDERBOOK_SKIP` and `AH_FAST_OUTLIER` on an auction house sale.
pub fn evaluate_auction_sale(
    config: &RiskConfig,
    signal: &AuctionSaleSignal<'_>,
) -> RiskEvaluation {
    let mut score = 0i32;
    let mut rules = Vec::new();
    let mut evidence = serde_json::Map::new();
    evidence.insert("unit_price".to_string(), json!(signal.unit_price));
    evidence.insert("sale_age_secs".to_string(), json!(signal.sale_age_secs));

    // Rule 1: AH_ORDERBOOK_SKIP (suppressed if an explicit appraised_value hint justifies the price)
    let justified_by_appraisal = signal
        .appraised_value
        .filter(|&av| av > 0)
        .is_some_and(|av| {
            (signal.unit_price as f64) / (av as f64) < config.orderbook_skip_high_ratio
        });
    if !justified_by_appraisal
        && signal.cheaper_active_count >= config.orderbook_skip_min_cheaper
        && let Some(lowest) = signal.min_active_market_price
        && lowest > 0
    {
        let ratio = (signal.unit_price as f64) / (lowest as f64);
        if ratio >= config.orderbook_skip_critical_ratio {
            score += 85;
            rules.push("AH_ORDERBOOK_SKIP".to_string());
            evidence.insert("orderbook_skip_ratio".to_string(), json!(ratio));
            evidence.insert("lowest_active_price".to_string(), json!(lowest));
            evidence.insert(
                "cheaper_active_count".to_string(),
                json!(signal.cheaper_active_count),
            );
        } else if ratio >= config.orderbook_skip_high_ratio {
            score += 50;
            rules.push("AH_ORDERBOOK_SKIP".to_string());
            evidence.insert("orderbook_skip_ratio".to_string(), json!(ratio));
            evidence.insert("lowest_active_price".to_string(), json!(lowest));
            evidence.insert(
                "cheaper_active_count".to_string(),
                json!(signal.cheaper_active_count),
            );
        }
    }

    // Rule 2: AH_FAST_OUTLIER (uses studio appraised_value hint if provided, else high-confidence baseline)
    let active_fmv = if let Some(av) = signal.appraised_value.filter(|&v| v > 0) {
        (Some(av), ConfidenceLevel::High)
    } else if let Some(base) = signal.baseline {
        base.active_fmv(signal.now)
    } else {
        (None, ConfidenceLevel::Unpriced)
    };
    if signal.sale_age_secs <= config.fast_outlier_max_age_secs
        && let (Some(fmv), ConfidenceLevel::High) = active_fmv
        && fmv > 0
    {
        let ratio = (signal.unit_price as f64) / (fmv as f64);
        if ratio >= config.fast_outlier_ratio {
            score += 40;
            rules.push("AH_FAST_OUTLIER".to_string());
            evidence.insert("fmv".to_string(), json!(fmv));
            evidence.insert("fmv_outlier_ratio".to_string(), json!(ratio));
        }
    }

    conclude(config, score, rules, evidence, true, signal.context)
}

/// What one participant of a P2P trade gives away.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct P2pSide {
    /// Amount per currency; entries of zero are ignored.
    pub currency: BTreeMap<CurrencyId, i64>,
    /// Number of item stacks.
    pub item_count: usize,
}

impl P2pSide {
    fn amounts(&self) -> impl Iterator<Item = (&CurrencyId, i64)> {
        self.currency
            .iter()
            .filter(|(_, amount)| **amount > 0)
            .map(|(currency, amount)| (currency, *amount))
    }

    /// What this side gives beyond what `other` gives back in the same currency.
    pub(crate) fn net_of<'a>(
        &'a self,
        other: &'a Self,
    ) -> impl Iterator<Item = (&'a CurrencyId, i64)> {
        self.amounts().filter_map(|(currency, amount)| {
            let returned = other.currency.get(currency).copied().unwrap_or(0).max(0);
            (amount > returned).then(|| (currency, amount - returned))
        })
    }
}

/// Which side of a trade makes a payment without getting anything of matching weight for it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Giver {
    SideA,
    SideB,
}

fn money_weight(config: &RiskConfig, side: &P2pSide, other: &P2pSide) -> f64 {
    side.net_of(other)
        .map(|(c, amount)| amount as f64 / config.thresholds(Some(c)).pure_currency as f64)
        .sum()
}

/// Finds the side whose money is given away rather than exchanged. An item without a reliable
/// price may be worth anything, so it always counts as an exchange.
pub(crate) fn one_sided_giver(
    config: &RiskConfig,
    side_a: &P2pSide,
    side_b: &P2pSide,
    valuations: &[ItemValuation],
) -> Option<Giver> {
    let money = [
        money_weight(config, side_a, side_b),
        money_weight(config, side_b, side_a),
    ];
    let item_weight = |side: &P2pSide, value: fn(&ItemValuation) -> i64| {
        if side.item_count == 0 {
            return 0.0;
        }
        valuations
            .iter()
            .map(|v| {
                let scale = config.thresholds(v.currency_id.as_ref()).value_asymmetry;
                value(v) as f64 / scale as f64
            })
            .reduce(f64::max)
            .unwrap_or(f64::INFINITY)
    };
    let returned_to_a = money[1] + item_weight(side_b, |v| v.side_b);
    let returned_to_b = money[0] + item_weight(side_a, |v| v.side_a);
    if money[0] > 0.0 && config.is_negligible(returned_to_a, money[0]) {
        Some(Giver::SideA)
    } else if money[1] > 0.0 && config.is_negligible(returned_to_b, money[1]) {
        Some(Giver::SideB)
    } else {
        None
    }
}

/// High-confidence value of all items in a trade, expressed in one currency.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ItemValuation {
    /// Currency of the values; `None` when they are studio appraisals and the trade contains
    /// no currency that tells their unit.
    pub currency_id: Option<CurrencyId>,
    /// Value of the first side's items.
    pub side_a: i64,
    /// Value of the second side's items.
    pub side_b: i64,
}

/// Evaluates `P2P_PURE_CURRENCY` and `P2P_VALUE_ASYMMETRY` for a P2P trade in any currencies.
///
/// `valuations` holds one entry per currency in which every traded item has a high-confidence
/// price. Without an entry `P2P_VALUE_ASYMMETRY` does not apply.
///
/// Within a currency only the difference between the sides counts. Across currencies amounts
/// are compared by weight, see [`RiskConfig::negligible_consideration_ratio`]: money coming
/// back in another currency makes the trade an exchange only when it weighs enough. The
/// evidence names the side giving more as `giving_side`, `a` or `b`.
pub fn evaluate_p2p_trade(
    config: &RiskConfig,
    side_a: &P2pSide,
    side_b: &P2pSide,
    valuations: &[ItemValuation],
    context: &ContextTags,
) -> RiskEvaluation {
    let mut score = 0i32;
    let mut rules = Vec::new();
    let mut evidence = serde_json::Map::new();

    // Rule 3: P2P_PURE_CURRENCY (one side gives money and gets no items and at most a token)
    let giver = match one_sided_giver(config, side_a, side_b, valuations) {
        Some(Giver::SideA) if side_b.item_count == 0 => Some((side_a, side_b, "a")),
        Some(Giver::SideB) if side_a.item_count == 0 => Some((side_b, side_a, "b")),
        _ => None,
    };
    let largest_gift = giver.and_then(|(side, other, _)| {
        side.net_of(other)
            .map(|(c, amount)| (c, amount, config.thresholds(Some(c)).pure_currency))
            .filter(|(_, amount, threshold)| amount >= threshold)
            .max_by_key(|(_, amount, threshold)| amount / threshold)
    });
    if let Some((currency, amount, _)) = largest_gift {
        score += 35;
        rules.push("P2P_PURE_CURRENCY".to_string());
        evidence.insert("pure_currency_amount".to_string(), json!(amount));
        evidence.insert("currency_id".to_string(), json!(currency));
        evidence.insert("giving_side".to_string(), json!(giver.map(|g| g.2)));
    }

    // Rule 4: P2P_VALUE_ASYMMETRY (only fires when ALL traded items have confidence == High)
    if side_a.item_count > 0 || side_b.item_count > 0 {
        let largest_gap = valuations
            .iter()
            .filter_map(|value| {
                let currency = value.currency_id.as_ref();
                let total = |side: &P2pSide, items: i64| {
                    let money = currency.and_then(|c| side.currency.get(c)).copied();
                    i128::from(money.unwrap_or(0).max(0)) + i128::from(items)
                };
                let gap = total(side_a, value.side_a) - total(side_b, value.side_b);
                let (richer, poorer) = if gap > 0 {
                    (side_a, side_b)
                } else {
                    (side_b, side_a)
                };
                let threshold = i128::from(config.thresholds(currency).value_asymmetry);
                let returned: f64 = poorer
                    .net_of(richer)
                    .filter(|(c, _)| Some(*c) != currency)
                    .map(|(c, amount)| {
                        amount as f64 / config.thresholds(Some(c)).value_asymmetry as f64
                    })
                    .sum();
                let explained =
                    !config.is_negligible(returned, gap.abs() as f64 / threshold as f64);
                (!explained && gap.abs() >= threshold).then_some((
                    gap.abs() / threshold,
                    gap,
                    currency,
                ))
            })
            .max_by_key(|(times_threshold, _, _)| *times_threshold);
        if let Some((_, gap, currency)) = largest_gap {
            score += 35;
            rules.push("P2P_VALUE_ASYMMETRY".to_string());
            evidence.insert("net_fmv_delta".to_string(), json!(gap.abs().to_string()));
            evidence.insert("currency_id".to_string(), json!(currency));
            let side = if gap > 0 { "a" } else { "b" };
            evidence.insert("giving_side".to_string(), json!(side));
        }
    }
    conclude(config, score, rules, evidence, false, context)
}

/// Evaluates `P2P_PURE_CURRENCY` and `P2P_VALUE_ASYMMETRY` for an exchange in a single
/// currency under the general thresholds. See [`evaluate_p2p_trade`] for several currencies
/// and per-currency thresholds.
#[allow(clippy::too_many_arguments)]
pub fn evaluate_p2p_transfer(
    config: &RiskConfig,
    side_a_currency: i64,
    side_b_currency: i64,
    side_a_item_count: usize,
    side_b_item_count: usize,
    all_items_high_confidence: bool,
    side_a_items_fmv: i64,
    side_b_items_fmv: i64,
    context: &ContextTags,
) -> RiskEvaluation {
    let mut score = 0i32;
    let mut rules = Vec::new();
    let mut evidence = serde_json::Map::new();

    // Rule 3: P2P_PURE_CURRENCY (one-sided currency transfer with zero items returned)
    let net = i128::from(side_a_currency) - i128::from(side_b_currency);
    let threshold = i128::from(config.p2p_pure_currency_threshold);
    let a_gives_pure_currency = net >= threshold && side_b_item_count == 0;
    let b_gives_pure_currency = -net >= threshold && side_a_item_count == 0;
    if a_gives_pure_currency || b_gives_pure_currency {
        score += 35;
        rules.push("P2P_PURE_CURRENCY".to_string());
        evidence.insert(
            "pure_currency_amount".to_string(),
            json!(i64::try_from(net.abs()).unwrap_or(i64::MAX)),
        );
    }

    // Rule 4: P2P_VALUE_ASYMMETRY (only fires when ALL traded items have confidence == High)
    if (side_a_item_count > 0 || side_b_item_count > 0) && all_items_high_confidence {
        let total_a = i128::from(side_a_currency) + i128::from(side_a_items_fmv);
        let total_b = i128::from(side_b_currency) + i128::from(side_b_items_fmv);
        let delta = (total_a - total_b).abs();
        if delta >= i128::from(config.p2p_value_asymmetry_threshold) {
            score += 35;
            rules.push("P2P_VALUE_ASYMMETRY".to_string());
            evidence.insert("net_fmv_delta".to_string(), json!(delta.to_string()));
        }
    }
    conclude(config, score, rules, evidence, false, context)
}

/// Turns the points of the rules that fired into a severity and recommended action.
pub(crate) fn conclude(
    config: &RiskConfig,
    score: i32,
    rule_ids: Vec<String>,
    evidence: serde_json::Map<String, Value>,
    is_auction_sale: bool,
    context: &ContextTags,
) -> RiskEvaluation {
    let score = if rule_ids.is_empty() {
        0
    } else {
        apply_context_modifiers(score, context)
    };
    let (severity, action) =
        classify_score(score, is_auction_sale, config.auto_quarantine_on_critical);
    RiskEvaluation {
        score,
        severity,
        action,
        rule_ids,
        evidence: Value::Object(evidence),
    }
}
