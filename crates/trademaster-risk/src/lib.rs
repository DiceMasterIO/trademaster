//! Async Risk & Anti-RMT Flagging Engine (`trademaster-risk`).
//!
//! Consumes `outbox_events` off the hot path, computes 10% trimmed-median rolling market
//! baselines, evaluates all 7 starter RMT/laundering rules (`AH_ORDERBOOK_SKIP`,
//! `AH_FAST_OUTLIER`, `P2P_PURE_CURRENCY`, `P2P_VALUE_ASYMMETRY`, `PAIR_STRUCTURING`,
//! `MULE_FAN_OUT`, `WASH_CYCLE`), applies Delayed Payout Holds and optional Critical
//! auto-quarantine, and provides GM flag triage APIs.

mod baselines;
mod dead_letters;
mod edges;
pub mod engine;
mod events;
mod flags;
pub mod graph;
pub mod rules;

pub use dead_letters::RiskDeadLetter;
pub use engine::{RiskEngine, RiskPoll};
pub use graph::{GraphSignals, TransferEdge, WashCycle, detect_wash_cycle, evaluate_graph_signals};
pub use rules::{
    AuctionSaleSignal, ConfidenceLevel, ContextTags, CurrencyThresholds, ItemValuation,
    MarketPriceBaseline, P2pSide, RiskAction, RiskConfig, RiskEvaluation, RiskFlag, RiskFlagStatus,
    RiskSeverity, apply_context_modifiers, classify_score, compute_trimmed_median,
    evaluate_auction_sale, evaluate_p2p_trade, evaluate_p2p_transfer,
};
