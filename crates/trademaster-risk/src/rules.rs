//! Pure anti-RMT ruleset, 10% trimmed-median baseline math, wash-cycle graph detector,
//! context modifiers, and action threshold classification.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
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
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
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

impl MarketPriceBaseline {
    /// Selects active Fair Market Value (FMV) and confidence according to rolling baseline thresholds.
    pub fn active_fmv(&self, now: DateTime<Utc>) -> (Option<i64>, ConfidenceLevel) {
        if self.discovery_until.is_some_and(|d| d > now) {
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
    /// Mitigation action automatically applied.
    pub action_taken: Option<String>,
    /// Creation timestamp.
    pub created_at: DateTime<Utc>,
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

/// Configurable thresholds for all 7 anti-RMT starter rules and automated mitigations.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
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
    /// Minimum unique outbound counterparties in 24h for `MULE_FAN_OUT` (default: 8).
    pub mule_fan_out_min_counterparties: usize,
    /// Maximum inbound/outbound ratio still classified as one-sided mule fan-out (default: 0.15).
    pub mule_fan_out_max_inbound_ratio: f64,
    /// Delayed payout hold duration in hours applied to High/Critical auction sales (default: 24h).
    pub delayed_payout_hold_hours: i64,
    /// When `true`, Critical (`>= 75`) flags automatically quarantine involved accounts.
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
            delayed_payout_hold_hours: 24,
            auto_quarantine_on_critical: false,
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

    let final_score = if rules.is_empty() {
        0
    } else {
        apply_context_modifiers(score, signal.context)
    };
    let (severity, action) = classify_score(final_score, true, config.auto_quarantine_on_critical);
    RiskEvaluation {
        score: final_score,
        severity,
        action,
        rule_ids: rules,
        evidence: Value::Object(evidence),
    }
}

/// Evaluates `P2P_PURE_CURRENCY` and `P2P_VALUE_ASYMMETRY` for a P2P trade or direct currency transfer.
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
    let a_gives_pure_currency = side_a_currency >= config.p2p_pure_currency_threshold
        && side_b_currency == 0
        && side_b_item_count == 0;
    let b_gives_pure_currency = side_b_currency >= config.p2p_pure_currency_threshold
        && side_a_currency == 0
        && side_a_item_count == 0;
    if a_gives_pure_currency || b_gives_pure_currency {
        score += 35;
        rules.push("P2P_PURE_CURRENCY".to_string());
        evidence.insert(
            "pure_currency_amount".to_string(),
            json!(side_a_currency.max(side_b_currency)),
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

    let final_score = if rules.is_empty() {
        0
    } else {
        apply_context_modifiers(score, context)
    };
    let (severity, action) = classify_score(final_score, false, config.auto_quarantine_on_critical);
    RiskEvaluation {
        score: final_score,
        severity,
        action,
        rule_ids: rules,
        evidence: Value::Object(evidence),
    }
}

/// Evaluates `PAIR_STRUCTURING`, `MULE_FAN_OUT`, and `WASH_CYCLE` on a rolling 24h directed transfer graph.
///
/// Each edge in `edges_24h` is `(from_subject, to_subject, value_minor_units)`.
pub fn evaluate_graph_signals(
    config: &RiskConfig,
    focus_sender: &str,
    focus_receiver: &str,
    edges_24h: &[(String, String, i64)],
    context: &ContextTags,
) -> RiskEvaluation {
    let mut score = 0i32;
    let mut rules = Vec::new();
    let mut evidence = serde_json::Map::new();

    // Rule 5: PAIR_STRUCTURING (24h directional net flow A -> B >= threshold across >= 3 txs)
    let mut pair_ab_sum: i128 = 0;
    let mut pair_ba_sum: i128 = 0;
    let mut pair_ab_txs: i32 = 0;
    for (src, dst, val) in edges_24h {
        if src == focus_sender && dst == focus_receiver {
            pair_ab_sum += i128::from(*val);
            pair_ab_txs += 1;
        } else if src == focus_receiver && dst == focus_sender {
            pair_ba_sum += i128::from(*val);
        }
    }
    let net_ab = pair_ab_sum - pair_ba_sum;
    if pair_ab_txs >= config.pair_structuring_min_txs
        && net_ab >= i128::from(config.pair_structuring_threshold)
    {
        score += 45;
        rules.push("PAIR_STRUCTURING".to_string());
        evidence.insert("pair_tx_count".to_string(), json!(pair_ab_txs));
        evidence.insert("pair_net_value".to_string(), json!(net_ab.to_string()));
    }

    // Rule 6: MULE_FAN_OUT (sender sends value to >= 8 unique recipients with near-zero inbound)
    let mut outbound_targets: BTreeSet<&str> = BTreeSet::new();
    let mut outbound_total: i128 = 0;
    let mut inbound_total: i128 = 0;
    for (src, dst, val) in edges_24h {
        if src == focus_sender && dst != focus_sender {
            outbound_targets.insert(dst.as_str());
            outbound_total += i128::from(*val);
        }
        if dst == focus_sender && src != focus_sender {
            inbound_total += i128::from(*val);
        }
    }
    if outbound_targets.len() >= config.mule_fan_out_min_counterparties && outbound_total > 0 {
        let inbound_ratio = (inbound_total as f64) / (outbound_total as f64);
        if inbound_ratio <= config.mule_fan_out_max_inbound_ratio {
            score += 65;
            rules.push("MULE_FAN_OUT".to_string());
            evidence.insert(
                "fan_out_counterparties".to_string(),
                json!(outbound_targets.len()),
            );
            evidence.insert("inbound_ratio".to_string(), json!(inbound_ratio));
        }
    }

    // Rule 7: WASH_CYCLE (closed directed transfer loop A -> ... -> A within 24h)
    if let Some(cycle_path) = detect_wash_cycle(focus_sender, focus_receiver, edges_24h) {
        score += 55;
        rules.push("WASH_CYCLE".to_string());
        evidence.insert("wash_cycle_path".to_string(), json!(cycle_path));
    }

    let final_score = if rules.is_empty() {
        0
    } else {
        apply_context_modifiers(score, context)
    };
    let (severity, action) = classify_score(final_score, false, config.auto_quarantine_on_critical);
    RiskEvaluation {
        score: final_score,
        severity,
        action,
        rule_ids: rules,
        evidence: Value::Object(evidence),
    }
}

/// Detects a directed cycle containing edge `start -> next` (e.g. `A -> B -> C -> A`)
/// of length `>= 3` (or direct round-trip `A -> B -> A` if distinct hops exist) via bounded BFS.
pub fn detect_wash_cycle(
    start: &str,
    next: &str,
    edges: &[(String, String, i64)],
) -> Option<Vec<String>> {
    if start == next {
        return None;
    }
    let mut adj: BTreeMap<&str, BTreeSet<&str>> = BTreeMap::new();
    for (src, dst, val) in edges {
        if *val > 0 && src != dst {
            adj.entry(src.as_str()).or_default().insert(dst.as_str());
        }
    }

    // Search for a path from `next` back to `start` up to depth 5.
    let mut queue: std::collections::VecDeque<Vec<&str>> = std::collections::VecDeque::new();
    queue.push_back(vec![start, next]);
    let mut visited: BTreeSet<&str> = BTreeSet::new();
    visited.insert(next);

    while let Some(path) = queue.pop_front() {
        if path.len() > 6 {
            continue;
        }
        let Some(&last) = path.last() else {
            continue;
        };
        if let Some(neighbors) = adj.get(last) {
            for &nbr in neighbors {
                if nbr == start && path.len() >= 3 {
                    let mut full: Vec<String> = path.iter().map(|s| (*s).to_string()).collect();
                    full.push(start.to_string());
                    return Some(full);
                }
                if nbr != start && visited.insert(nbr) {
                    let mut next_path = path.clone();
                    next_path.push(nbr);
                    queue.push_back(next_path);
                }
            }
        }
    }
    None
}
