//! How well the transfer rules tell planted abuse from ordinary trade.
#![allow(clippy::unwrap_used, clippy::expect_used)]

#[path = "support/sim.rs"]
mod sim;

use sim::{Market, Payment, Scheme, Score, labelled_day, score};
use trademaster_domain::CurrencyId;
use trademaster_risk::{
    ContextTags, CurrencyThresholds, GraphSignals, ItemValuation, P2pSide, RiskConfig,
    TransferEdge, detect_wash_cycle, evaluate_graph_signals, evaluate_p2p_trade,
};

const RULES: [&str; 4] = [
    "WASH_CYCLE",
    "PAIR_STRUCTURING",
    "MULE_FAN_OUT",
    "P2P_PURE_CURRENCY",
];

fn edge(p: &Payment) -> TransferEdge {
    TransferEdge {
        from: p.from.to_string(),
        to: p.to.to_string(),
        currency_id: CurrencyId::new(p.currency).unwrap(),
        amount: p.amount,
        occurred_at: p.at,
        one_sided: !p.sale,
        auction: p.sale,
    }
}

/// Indexes of the flagged payments for each of [`RULES`], replaying the day in order.
fn replay(day: &[Payment]) -> [Vec<usize>; 4] {
    let config = RiskConfig::default();
    let tags = ContextTags::default();
    let edges: Vec<TransferEdge> = day.iter().map(edge).collect();
    let mut flagged: [Vec<usize>; 4] = Default::default();
    for (i, payment) in day.iter().enumerate() {
        let signals = GraphSignals::from_edges(&config, &edges[i], &edges[..i]);
        let mut fired =
            evaluate_graph_signals(&config, &edges[i].currency_id, &signals, &tags).rule_ids;
        if !payment.sale {
            let gift = P2pSide {
                currency: [(edges[i].currency_id.clone(), payment.amount)].into(),
                item_count: 0,
            };
            fired.extend(
                evaluate_p2p_trade(&config, &gift, &P2pSide::default(), &[], &tags).rule_ids,
            );
        }
        for (rule, hits) in RULES.iter().zip(&mut flagged) {
            if fired.iter().any(|f| f == rule) {
                hits.push(i);
            }
        }
    }
    flagged
}

/// Sales, players, and how many random days to look at.
const DAYS: [(usize, usize, u64); 2] = [(2_000, 500, 4), (10_000, 2_000, 1)];

#[test]
fn ordinary_sales_rarely_look_like_a_money_loop() {
    for (sales, players, seeds) in DAYS {
        for uniform in [false, true] {
            let mut worst = 0;
            for seed in 0..seeds {
                let mut market = Market::new(seed, players);
                if uniform {
                    market.uniform_sales(sales, 12_000);
                } else {
                    market.sales(sales);
                }
                worst = worst.max(replay(&market.finish())[0].len());
            }
            println!("{sales} sales, {players} players, uniform={uniform}: at most {worst} loops");
            let limit = if uniform { 2 * sales } else { sales };
            assert!(worst * 100 < limit, "{worst} of {sales} sales flagged");
        }
    }
}

#[test]
fn planted_schemes_are_found_among_ordinary_trade() {
    for (sales, players, seeds) in DAYS {
        let mut totals: Vec<(String, Score)> = Vec::new();
        let mut add = |name: String, s: Score| match totals.iter_mut().find(|(n, _)| *n == name) {
            Some((_, t)) => {
                t.flagged += s.flagged;
                t.correct += s.correct;
                t.schemes += s.schemes;
                t.found += s.found;
            }
            None => totals.push((name, s)),
        };
        for seed in 0..seeds {
            let day = labelled_day(seed, players, sales);
            let flagged = replay(&day);
            for (rule, hits) in RULES.iter().zip(&flagged) {
                add((*rule).to_string(), score(&day, hits, rule, |_| true));
            }
            for parties in 2..=5 {
                add(
                    format!("{parties}-party loops"),
                    score(&day, &flagged[0], RULES[0], |s| s == Scheme::Wash(parties)),
                );
            }
            // Whether any rule notices loops whose hops are split into small payments.
            let mut any: Vec<usize> = flagged.concat();
            any.sort_unstable();
            any.dedup();
            add(
                "split loops, WASH_CYCLE".to_string(),
                score(&day, &flagged[0], RULES[0], |s| s == Scheme::SplitWash(3)),
            );
            add(
                "split loops, any rule".to_string(),
                score(&day, &any, RULES[0], |s| s == Scheme::SplitWash(3)),
            );
        }
        for (name, s) in &totals {
            println!(
                "{sales}/{players} {name}: precision {:.3} recall {:.3} {s:?}",
                s.precision(),
                s.recall()
            );
        }
        let of = |name: &str| totals.iter().find(|(n, _)| n == name).unwrap().1.clone();
        for parties in 2..=4 {
            let found = of(&format!("{parties}-party loops"));
            assert!(found.recall() >= 0.95, "{parties} parties: {found:?}");
        }
        assert!(of("PAIR_STRUCTURING").recall() >= 0.95);
        assert!(of("MULE_FAN_OUT").recall() >= 0.8);
        assert!(of("MULE_FAN_OUT").precision() >= 0.7);
        assert!(of("P2P_PURE_CURRENCY").recall() >= 0.95);
        assert!(
            of("WASH_CYCLE").precision() >= 0.7,
            "{:?}",
            of("WASH_CYCLE")
        );
    }
}

/// Payments `(from, to, amount, minute)` in gold, delivered in the given order.
fn chain(payments: &[(&str, &str, i64, i64)]) -> Vec<TransferEdge> {
    let start = Market::new(0, 1).start;
    payments
        .iter()
        .map(|&(from, to, amount, minute)| TransferEdge {
            from: from.to_string(),
            to: to.to_string(),
            currency_id: CurrencyId::new("gold").unwrap(),
            amount,
            occurred_at: start + chrono::Duration::minutes(minute),
            one_sided: true,
            auction: false,
        })
        .collect()
}

/// Loop closed by the last payment, as `a>b>a`.
fn closed(edges: &[TransferEdge]) -> Option<String> {
    let (focus, known) = edges.split_last().unwrap();
    detect_wash_cycle(&RiskConfig::default(), focus, known).map(|c| c.path.join(">"))
}

#[test]
fn a_loop_needs_order_one_currency_kept_value_and_a_minimum_size() {
    let k = 1_000;
    let real = [
        ("a", "b", 90 * k, 0),
        ("b", "c", 85 * k, 5),
        ("c", "a", 80 * k, 9),
    ];
    assert_eq!(closed(&chain(&real)).unwrap(), "a>b>c>a");
    let back = [("a", "b", 90 * k, 0), ("b", "a", 90 * k, 5)];
    assert_eq!(closed(&chain(&back)).unwrap(), "a>b>a");

    let wrong_order = [
        ("b", "c", 85 * k, 0),
        ("a", "b", 90 * k, 5),
        ("c", "a", 80 * k, 9),
    ];
    assert_eq!(closed(&chain(&wrong_order)), None);
    let value_lost = [
        ("a", "b", 90 * k, 0),
        ("b", "c", 85 * k, 5),
        ("c", "a", 40 * k, 9),
    ];
    assert_eq!(closed(&chain(&value_lost)), None);
    let lost_midway = [
        ("a", "b", 90 * k, 0),
        ("b", "c", 20 * k, 5),
        ("c", "a", 90 * k, 9),
    ];
    assert_eq!(closed(&chain(&lost_midway)), None);
    // Every hop keeps 70% of the closing payment, but not of the largest one.
    let drifting = [
        ("a", "b", 100 * k, 0),
        ("b", "c", 60 * k, 5),
        ("c", "a", 80 * k, 9),
    ];
    assert_eq!(closed(&chain(&drifting)), None);
    let pocket_money = [("a", "b", 900, 0), ("b", "a", 900, 5)];
    assert_eq!(closed(&chain(&pocket_money)), None);
    let yesterday = [("a", "b", 90 * k, 0), ("b", "a", 90 * k, 24 * 60 + 1)];
    assert_eq!(closed(&chain(&yesterday)), None);
    let mut other_currency = chain(&back);
    other_currency[0].currency_id = CurrencyId::new("gems").unwrap();
    assert_eq!(closed(&other_currency), None);
    let names = ["a", "b", "c", "d", "e", "f"];
    let long: Vec<_> = (0..6)
        .map(|i| (names[i], names[(i + 1) % 6], 90 * k, i as i64))
        .collect();
    assert_eq!(
        closed(&chain(&long)),
        None,
        "longer than wash_cycle_max_hops"
    );
}

#[test]
fn a_loop_is_found_when_one_of_its_payments_is_delivered_late() {
    let k = 1_000;
    let hops = [
        ("a", "b", 90 * k, 0),
        ("b", "c", 90 * k, 1),
        ("c", "d", 90 * k, 2),
        ("d", "a", 90 * k, 3),
    ];
    for late in 0..hops.len() {
        let mut delivered = hops.to_vec();
        let last = delivered.remove(late);
        delivered.push(last);
        assert!(closed(&chain(&delivered)).is_some(), "hop {late} late");
    }
}

#[test]
fn unusable_configurations_are_rejected() {
    assert!(RiskConfig::default().validate().is_ok());
    let rejected = |json: serde_json::Value| -> String {
        let config: RiskConfig = serde_json::from_value(json).unwrap();
        config.validate().unwrap_err().to_string()
    };
    use serde_json::json;
    for (config, field) in [
        (json!({ "fast_outlier_ratio": 0.0 }), "fast_outlier_ratio"),
        (
            json!({ "pair_structuring_threshold": -1 }),
            "pair_structuring_threshold",
        ),
        (
            json!({ "delayed_payout_hold_hours": i64::MAX }),
            "delayed_payout_hold_hours",
        ),
        (json!({ "wash_cycle_max_hops": 40 }), "wash_cycle_max_hops"),
        (
            json!({ "currency_overrides": { "gems": { "wash_cycle_min_value": 0 } } }),
            "currency_overrides.gems.wash_cycle_min_value",
        ),
    ] {
        assert!(rejected(config).contains(&format!("`{field}`")), "{field}");
    }
    for bad in [f64::NAN, f64::INFINITY] {
        let config = RiskConfig {
            orderbook_skip_high_ratio: bad,
            ..RiskConfig::default()
        };
        assert!(config.validate().is_err());
    }
    for unknown in [
        json!({ "pair_structuring_treshold": 5 }),
        json!({ "currency_overrides": { "gems": { "threshold": 5 } } }),
    ] {
        assert!(serde_json::from_value::<RiskConfig>(unknown).is_err());
    }
}

fn side(money: &[(&str, i64)], item_count: usize) -> P2pSide {
    P2pSide {
        currency: money
            .iter()
            .map(|(c, amount)| (CurrencyId::new(*c).unwrap(), *amount))
            .collect(),
        item_count,
    }
}

/// Rules fired by a trade, whichever side is named first.
fn trade_rules(
    config: &RiskConfig,
    a: &P2pSide,
    b: &P2pSide,
    values: Option<(&str, i64, i64)>,
) -> Vec<String> {
    let valued = |swap: bool| -> Vec<ItemValuation> {
        values
            .iter()
            .map(|&(currency, a, b)| ItemValuation {
                currency_id: Some(CurrencyId::new(currency).unwrap()),
                side_a: if swap { b } else { a },
                side_b: if swap { a } else { b },
            })
            .collect()
    };
    let tags = ContextTags::default();
    let fired = evaluate_p2p_trade(config, a, b, &valued(false), &tags).rule_ids;
    let mirrored = evaluate_p2p_trade(config, b, a, &valued(true), &tags).rule_ids;
    assert_eq!(fired, mirrored);
    fired
}

/// 100 gems are worth as much as 50,000 of any other currency.
fn gems_are_precious() -> RiskConfig {
    let precious = CurrencyThresholds {
        p2p_pure_currency_threshold: Some(100),
        p2p_value_asymmetry_threshold: Some(100),
        ..CurrencyThresholds::default()
    };
    RiskConfig {
        currency_overrides: [(CurrencyId::new("gems").unwrap(), precious)].into(),
        ..RiskConfig::default()
    }
}

#[test]
fn only_a_return_of_matching_weight_makes_a_payment_an_exchange() {
    let config = gems_are_precious();
    let gift = side(&[("gold", 100_000)], 0);
    for (returned, is_gift) in [
        (side(&[], 0), true),
        (side(&[("copper", 1)], 0), true),
        (side(&[("gold", 1)], 0), true),
        // Weights: gold 100,000 is 2.0, so a return below 0.2 is a token.
        (side(&[("gems", 19)], 0), true),
        (side(&[("gems", 21)], 0), false),
        (side(&[("gems", 200)], 0), false),
        (side(&[("copper", 5_000), ("gems", 9)], 0), true),
        (side(&[("copper", 6_000), ("gems", 9)], 0), false),
        // The difference counts within a currency.
        (side(&[("gold", 50_000)], 0), true),
        (side(&[("gold", 50_001)], 0), false),
        // An item without a price may be worth anything.
        (side(&[], 1), false),
    ] {
        let expected: &[&str] = if is_gift { &["P2P_PURE_CURRENCY"] } else { &[] };
        assert_eq!(
            trade_rules(&config, &gift, &returned, None),
            expected,
            "{returned:?}"
        );
    }
    let strict = RiskConfig {
        negligible_consideration_ratio: 0.0,
        ..config
    };
    let copper = side(&[("copper", 1)], 0);
    assert!(trade_rules(&strict, &gift, &copper, None).is_empty());
}

#[test]
fn a_trace_of_another_currency_does_not_excuse_an_unfair_swap() {
    let config = gems_are_precious();
    let dragon_for_sword = Some(("gold", 1_000_000, 100));
    let unfair = ["P2P_VALUE_ASYMMETRY"];
    let dragon = side(&[], 1);
    for (returned, is_unfair) in [
        (side(&[], 1), true),
        (side(&[("copper", 1)], 1), true),
        // Weight 20 is missing: 150 gems are a token, 2,000 make it fair.
        (side(&[("gems", 150)], 1), true),
        (side(&[("gems", 2_000)], 1), false),
        (side(&[("gold", 999_000)], 1), false),
    ] {
        let expected: &[&str] = if is_unfair { &unfair } else { &[] };
        assert_eq!(
            trade_rules(&config, &dragon, &returned, dragon_for_sword),
            expected,
            "{returned:?}"
        );
    }
    // Extra money from the side that already gives more makes it no fairer.
    let generous = side(&[("gems", 5_000)], 1);
    assert_eq!(
        trade_rules(&config, &generous, &side(&[], 1), dragon_for_sword),
        unfair
    );
    // What is missing decides, not the total: 60,000 of 1,000,000 gold, settled in gems.
    let mostly_gold = side(&[("gold", 940_000), ("gems", 120)], 0);
    assert!(trade_rules(&config, &dragon, &mostly_gold, Some(("gold", 1_000_000, 0))).is_empty());
}

/// Leaving auction purchases out of `PAIR_STRUCTURING` spares regular customers and lets
/// structuring through auctions pass that rule. This keeps both sides of the trade visible.
#[test]
fn auction_purchases_neither_accuse_regular_customers_nor_reveal_structuring() {
    let mut market = Market::new(5, 500);
    market.sales(2_000);
    market.regular_customers(40);
    market.plant(Scheme::Structuring, 20);
    market.plant(Scheme::AuctionStructuring, 20);
    let day = market.finish();
    let mut as_payments = day.clone();
    for payment in &mut as_payments {
        payment.sale = false;
    }
    let mut results = Vec::new();
    for (name, seen) in [("counting auctions", &as_payments), ("without", &day)] {
        let hits = &replay(seen)[1];
        let direct = score(&day, hits, RULES[1], |s| s == Scheme::Structuring);
        let auctions = score(&day, hits, RULES[1], |s| s == Scheme::AuctionStructuring);
        println!(
            "PAIR_STRUCTURING {name}: precision {:.3}, recall {:.3} direct, {:.3} through auctions",
            direct.precision(),
            direct.recall(),
            auctions.recall()
        );
        results.push((direct, auctions));
    }
    let (direct, auctions) = &results[1];
    assert!(direct.precision() >= 0.99 && direct.recall() >= 0.95);
    assert_eq!(auctions.found, 0);
}
