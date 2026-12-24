//! Rules over the directed graph of currency transfers within the last 24 hours:
//! `PAIR_STRUCTURING`, `MULE_FAN_OUT`, and `WASH_CYCLE`.

use crate::rules::{ContextTags, RiskConfig, RiskEvaluation, conclude};
use chrono::{DateTime, Duration, Utc};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::collections::{BTreeMap, BTreeSet};
use trademaster_domain::CurrencyId;

/// How far back transfers are related to each other.
pub(crate) const GRAPH_WINDOW: Duration = Duration::hours(24);

/// Bounds the search on dense graphs. Ordinary neighbourhoods need a few dozen steps.
const MAX_SEARCH_STEPS: usize = 200_000;

/// One movement of a single currency from one subject to another.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TransferEdge {
    /// Paying subject.
    pub from: String,
    /// Receiving subject.
    pub to: String,
    /// Currency moved.
    pub currency_id: CurrencyId,
    /// Amount moved, in minor units.
    pub amount: i64,
    /// When the transfer happened.
    pub occurred_at: DateTime<Utc>,
    /// Whether the payer got nothing of matching weight in return. Never the case for an
    /// auction purchase.
    pub one_sided: bool,
    /// Whether this paid for an auction purchase.
    pub auction: bool,
}

/// Money that returned to its origin. The last hop is the transfer that was evaluated,
/// unless that transfer was committed late and closed the loop in the middle.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WashCycle {
    /// Subjects in the order the money passed them, starting and ending with the same one.
    pub path: Vec<String>,
    /// Amount of each hop.
    pub amounts: Vec<i64>,
    /// Whether each hop paid for an auction purchase.
    pub auctions: Vec<bool>,
    /// Whether each hop was paid without getting anything of matching weight in return.
    pub one_sided: Vec<bool>,
}

impl WashCycle {
    /// Members that passed the money on without getting anything of matching weight for it.
    ///
    /// Whoever buys something with money may not know where it came from, or who gets it next:
    /// others can give a player money and sell them something to lead a loop through them.
    pub fn accountable(&self) -> Vec<&str> {
        let mut members: Vec<&str> = self
            .path
            .iter()
            .zip(&self.one_sided)
            .filter(|(_, one_sided)| **one_sided)
            .map(|(member, _)| member.as_str())
            .collect();
        members.sort_unstable();
        members
    }
}

/// Everything the graph rules need to know about one transfer and its neighbourhood, for the
/// currency of that transfer. Totals include the transfer itself.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct GraphSignals {
    /// Transfers from the sender to the receiver, other than auction purchases, or 0 when
    /// this transfer itself is one.
    pub pair_tx_count: i64,
    /// Total of those transfers.
    pub pair_sent: i128,
    /// Total sent back from the receiver to the sender, other than for auction purchases.
    pub pair_returned: i128,
    /// Distinct subjects the sender gave money to without return, or 0 when this transfer
    /// itself was an exchange.
    pub receivers: usize,
    /// Total the sender gave to anyone without return.
    pub given_total: i128,
    /// Total the sender was given by anyone without return.
    pub received_total: i128,
    /// Loop closed by this transfer.
    pub wash_cycle: Option<WashCycle>,
}

impl GraphSignals {
    /// Derives the signals for `focus` from the transfers known before it.
    ///
    /// Transfers in another currency or more than 24 hours older than `focus` are ignored.
    pub fn from_edges(config: &RiskConfig, focus: &TransferEdge, known: &[TransferEdge]) -> Self {
        let mut signals = Self::default();
        let mut receivers = BTreeSet::new();
        for edge in relevant(focus, known).chain(std::iter::once(focus)) {
            let amount = i128::from(edge.amount);
            if edge.from == focus.from && edge.to != focus.from {
                if edge.one_sided {
                    receivers.insert(edge.to.as_str());
                    signals.given_total += amount;
                }
                if edge.to == focus.to && !edge.auction && !focus.auction {
                    signals.pair_tx_count += 1;
                    signals.pair_sent += amount;
                }
            } else if edge.to == focus.from && edge.from != focus.from {
                if edge.one_sided {
                    signals.received_total += amount;
                }
                if edge.from == focus.to && !edge.auction && !focus.auction {
                    signals.pair_returned += amount;
                }
            }
        }
        if focus.one_sided {
            signals.receivers = receivers.len();
        }
        signals.wash_cycle = detect_wash_cycle(config, focus, known);
        signals
    }
}

fn relevant<'a>(
    focus: &'a TransferEdge,
    known: &'a [TransferEdge],
) -> impl Iterator<Item = &'a TransferEdge> {
    let since = focus.occurred_at - GRAPH_WINDOW;
    known
        .iter()
        .filter(move |e| e.currency_id == focus.currency_id && e.occurred_at > since)
}

/// Evaluates `PAIR_STRUCTURING`, `MULE_FAN_OUT`, and `WASH_CYCLE` for a transfer in
/// `currency_id`.
pub fn evaluate_graph_signals(
    config: &RiskConfig,
    currency_id: &CurrencyId,
    signals: &GraphSignals,
    context: &ContextTags,
) -> RiskEvaluation {
    let mut score = 0i32;
    let mut rules = Vec::new();
    let mut evidence = serde_json::Map::new();
    evidence.insert("currency_id".to_string(), json!(currency_id));

    // Rule 5: PAIR_STRUCTURING (24h directional net flow A -> B >= threshold across >= 3 txs).
    // Buying often from the same seller is ordinary, and nobody chooses who buys from them.
    let net = signals.pair_sent - signals.pair_returned;
    if signals.pair_tx_count >= i64::from(config.pair_structuring_min_txs)
        && net >= i128::from(config.thresholds(Some(currency_id)).pair_structuring)
    {
        score += 45;
        rules.push("PAIR_STRUCTURING".to_string());
        evidence.insert("pair_tx_count".to_string(), json!(signals.pair_tx_count));
        evidence.insert("pair_net_value".to_string(), json!(net.to_string()));
    }

    // Rule 6: MULE_FAN_OUT (money given away to >= 8 unique recipients with near-zero inbound)
    if signals.receivers >= config.mule_fan_out_min_counterparties && signals.given_total > 0 {
        let inbound_ratio = (signals.received_total as f64) / (signals.given_total as f64);
        if inbound_ratio <= config.mule_fan_out_max_inbound_ratio {
            score += 65;
            rules.push("MULE_FAN_OUT".to_string());
            evidence.insert(
                "fan_out_counterparties".to_string(),
                json!(signals.receivers),
            );
            evidence.insert("inbound_ratio".to_string(), json!(inbound_ratio));
        }
    }

    // Rule 7: WASH_CYCLE (money passed on in time order until it is back at its origin)
    if let Some(cycle) = &signals.wash_cycle {
        score += 55;
        rules.push("WASH_CYCLE".to_string());
        evidence.insert("wash_cycle_path".to_string(), json!(cycle.path));
        evidence.insert("wash_cycle_amounts".to_string(), json!(cycle.amounts));
        evidence.insert("wash_cycle_auctions".to_string(), json!(cycle.auctions));
        evidence.insert("wash_cycle_one_sided".to_string(), json!(cycle.one_sided));
    }
    conclude(config, score, rules, evidence, false, context)
}

/// Amounts a payment may have to share a loop with one of `amount`, or `None` when `amount`
/// is itself too small to matter.
pub(crate) fn loop_amounts(
    config: &RiskConfig,
    currency_id: &CurrencyId,
    amount: i64,
) -> Option<std::ops::RangeInclusive<i64>> {
    let minimum = config.thresholds(Some(currency_id)).wash_min_value;
    if amount < minimum {
        return None;
    }
    let retained = config.wash_cycle_min_value_retained;
    // Float-to-integer casts saturate, so a tiny ratio simply lifts the upper bound.
    let lowest = ((amount as f64 * retained).floor() as i64).max(minimum);
    let highest = (amount as f64 / retained).ceil() as i64;
    Some(lowest..=highest)
}

/// Finds the shortest loop that `focus` closes: money sent by its receiver that was passed on
/// from subject to subject and comes back with `focus`.
///
/// A coincidence of unrelated payments is told apart from a loop by requiring that every hop
/// uses the same currency, follows the previous one in time within 24 hours, is worth at
/// least `wash_cycle_min_value`, and carries on at least `wash_cycle_min_value_retained` of
/// the money, with no subject visited twice and at most `wash_cycle_max_hops` hops.
pub fn detect_wash_cycle(
    config: &RiskConfig,
    focus: &TransferEdge,
    known: &[TransferEdge],
) -> Option<WashCycle> {
    if focus.from == focus.to {
        return None;
    }
    let amounts = loop_amounts(config, &focus.currency_id, focus.amount)?;
    let mut inbound: BTreeMap<&str, Vec<&TransferEdge>> = BTreeMap::new();
    for edge in relevant(focus, known) {
        if edge.from != edge.to && amounts.contains(&edge.amount) {
            inbound.entry(edge.to.as_str()).or_default().push(edge);
        }
    }
    for edges in inbound.values_mut() {
        edges.sort_by_key(|e| std::cmp::Reverse(e.occurred_at));
    }
    let mut search = Search {
        focus,
        inbound,
        retained: config.wash_cycle_min_value_retained,
        steps: MAX_SEARCH_STEPS,
        // Hops from the end of the loop to its start.
        hops: vec![focus],
    };
    (2..=config.wash_cycle_max_hops).find_map(|length| {
        search.extend(length).then(|| {
            let mut path: Vec<String> = search.hops.iter().rev().map(|e| e.from.clone()).collect();
            path.push(focus.to.clone());
            WashCycle {
                path,
                amounts: search.hops.iter().rev().map(|e| e.amount).collect(),
                auctions: search.hops.iter().rev().map(|e| e.auction).collect(),
                one_sided: search.hops.iter().rev().map(|e| e.one_sided).collect(),
            }
        })
    })
}

struct Search<'a> {
    focus: &'a TransferEdge,
    inbound: BTreeMap<&'a str, Vec<&'a TransferEdge>>,
    retained: f64,
    steps: usize,
    hops: Vec<&'a TransferEdge>,
}

impl<'a> Search<'a> {
    /// Walks back in time from the last hop found, until a loop of exactly `length` is complete.
    fn extend(&mut self, length: usize) -> bool {
        let Some(&next) = self.hops.last() else {
            return false;
        };
        let candidates = self
            .inbound
            .get(next.from.as_str())
            .cloned()
            .unwrap_or_default();
        for edge in candidates {
            if self.steps == 0 {
                return false;
            }
            self.steps -= 1;
            if !self.precedes(edge, next) || !self.retains_value(edge) {
                continue;
            }
            let closes = edge.from == self.focus.to;
            let last_hop = self.hops.len() + 1 == length;
            if closes != last_hop || self.hops.iter().any(|h| h.from == edge.from) {
                continue;
            }
            self.hops.push(edge);
            if closes || self.extend(length) {
                return true;
            }
            self.hops.pop();
        }
        false
    }

    /// Whether the money of `edge` can be the money of `next`.
    ///
    /// Normally `focus` is the newest transfer. If it was committed late, some hops may be
    /// newer: going back in time from it then wraps around once, from the start of the loop
    /// to its true end.
    fn precedes(&self, edge: &TransferEdge, next: &TransferEdge) -> bool {
        let is_newer = |e: &TransferEdge| e.occurred_at > self.focus.occurred_at;
        match (is_newer(edge), is_newer(next)) {
            (true, false) => true,
            (false, true) => false,
            _ => edge.occurred_at <= next.occurred_at,
        }
    }

    fn retains_value(&self, edge: &TransferEdge) -> bool {
        let amounts = || {
            self.hops
                .iter()
                .map(|h| h.amount)
                .chain(std::iter::once(edge.amount))
        };
        let (Some(least), Some(most)) = (amounts().min(), amounts().max()) else {
            return false;
        };
        least as f64 >= most as f64 * self.retained
    }
}
