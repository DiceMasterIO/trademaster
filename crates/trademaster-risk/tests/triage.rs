//! How findings are collected on flags, and who is held to account for them.
#![allow(clippy::unwrap_used, clippy::expect_used)]

#[path = "../../trademaster-pg/tests/common/mod.rs"]
mod common;
mod support;

use common::*;
use support::*;
use trademaster_risk::{ContextTags, RiskConfig, RiskEngine, RiskFlagStatus, RiskSeverity};

async fn flag_rows(econ: &PgEconomy) -> Vec<String> {
    texts(
        econ,
        "SELECT format('%s %s events=%s', subject_type, severity, event_count) \
         FROM {{S}}.risk_flags ORDER BY created_at, subject_type",
    )
    .await
}

async fn announced(econ: &PgEconomy, event_type: &str) -> i64 {
    count(
        econ,
        &format!("SELECT count(*) FROM {{{{S}}}}.outbox_events WHERE event_type = '{event_type}'"),
    )
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn repeated_payments_of_one_pair_are_collected_on_one_flag() {
    let url = require_db!();
    let econ = migrated(&url, config("storm")).await;
    let engine = risk(&econ);
    grant(&econ, "p1", 1_000_000_000).await.unwrap();
    for _ in 0..60 {
        transfer(&econ, "p1", "p2", 30_000).await.unwrap();
    }
    let flags = drain(&econ, &engine, "c").await;
    // News are the first and the one that takes the total from 90,000 to five times that.
    let counts: Vec<i32> = flags.iter().map(|f| f.event_count).collect();
    assert_eq!(counts, [1, 13]);
    assert_eq!(flags[0].flag_id, flags[1].flag_id);
    assert_eq!(flags[1].severity, RiskSeverity::Medium);
    assert_eq!(flag_rows(&econ).await, ["transfer_chain medium events=58"]);
    assert_eq!(announced(&econ, "RiskFlagCreated").await, 1);
    assert_eq!(announced(&econ, "RiskFlagEscalated").await, 1);
    let stored = &engine.list_flags(&realm(), None, 10).await.unwrap()[0];
    assert_eq!(stored.evidence_json["pair_tx_count"], 60);
    assert_eq!(stored.evidence_json["pair_net_value"], "1800000");

    // Delivered again, every event still counts once.
    exec(
        &econ,
        "UPDATE {{S}}.outbox_consumers SET last_tx_xid = NULL, last_outbox_id = NULL",
    )
    .await
    .unwrap();
    assert!(drain(&econ, &engine, "c").await.is_empty());
    assert_eq!(flag_rows(&econ).await, ["transfer_chain medium events=58"]);

    // Somebody else, another currency, and the opposite direction are other matters.
    for (from, to, cur) in [
        ("p1", "p3", "gold"),
        ("p1", "p2", "gems"),
        ("p4", "p2", "gold"),
    ] {
        for _ in 0..3 {
            pay(&econ, from, to, cur, 30_000).await;
        }
    }
    assert_eq!(drain(&econ, &engine, "c").await.len(), 3);
    drop_schema(&econ).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_flag_that_becomes_more_severe_is_announced_again() {
    let url = require_db!();
    let econ = migrated(&url, config("worse")).await;
    let engine = risk(&econ);
    for _ in 0..3 {
        pay(&econ, "a", "b", "gold", 30_000).await;
    }
    let first = drain(&econ, &engine, "c").await;
    assert_eq!(first[0].severity, RiskSeverity::Medium);

    let newcomer = async || {
        pay(&econ, "a", "b", "gold", 30_000).await;
        settle(&econ).await;
        let tags = |_: &RealmId, _: &[String]| ContextTags {
            min_account_age_days: Some(1),
            ..ContextTags::default()
        };
        engine
            .poll_outbox_with_context("c", 500, tags)
            .await
            .unwrap()
    };
    let worse = newcomer().await;
    assert_eq!(worse.len(), 1);
    assert_eq!(worse[0].flag_id, first[0].flag_id);
    assert_eq!(worse[0].severity, RiskSeverity::High);
    assert_eq!((worse[0].score, worse[0].event_count), (70, 2));
    assert_eq!(worse[0].action_taken.as_deref(), Some("webhook_alert"));
    assert!(newcomer().await.is_empty(), "no worse than before");
    assert_eq!(announced(&econ, "RiskFlagEscalated").await, 1);
    assert_eq!(flag_rows(&econ).await, ["transfer_chain high events=3"]);
    drop_schema(&econ).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_settled_or_day_old_flag_is_not_added_to() {
    let url = require_db!();
    let clock = Arc::new(VirtualClock::new(Utc::now()));
    let econ = connect(&url, config("again"))
        .await
        .with_clock(clock.clone());
    econ.migrate().await.unwrap();
    let engine = risk(&econ);
    pay(&econ, "a", "b", "gold", 60_000).await;
    let first = drain(&econ, &engine, "c").await[0].flag_id;
    engine
        .resolve_flag(&admin(), &realm(), first, RiskFlagStatus::Investigating)
        .await
        .unwrap();
    clock.advance(Duration::hours(1));
    pay(&econ, "a", "b", "gold", 60_000).await;
    assert!(drain(&econ, &engine, "c").await.is_empty(), "same matter");

    engine
        .resolve_flag(&admin(), &realm(), first, RiskFlagStatus::Dismissed)
        .await
        .unwrap();
    pay(&econ, "a", "b", "gold", 60_000).await;
    let second = drain(&econ, &engine, "c").await;
    assert!(second.iter().all(|f| f.flag_id != first) && !second.is_empty());
    clock.advance(Duration::hours(25));
    pay(&econ, "a", "b", "gold", 60_000).await;
    assert_eq!(drain(&econ, &engine, "c").await.len(), 1, "a new day");

    // Two years later the dismissed flag is gone, the open ones are not.
    let before = engine.list_flags(&realm(), None, 100).await.unwrap().len();
    for (days, gone) in [(700, 0), (60, 1)] {
        clock.advance(Duration::days(days));
        econ.migrate().await.unwrap();
        pay(&econ, "x", "y", "gold", 1).await;
        drain(&econ, &risk(&econ), "c").await;
        let left = engine.list_flags(&realm(), None, 100).await.unwrap();
        assert_eq!(left.len(), before - gone);
        assert_eq!(left.iter().any(|f| f.flag_id == first), gone == 0);
    }
    drop_schema(&econ).await;
}

async fn quarantined(econ: &PgEconomy) -> Vec<String> {
    texts(
        econ,
        "SELECT account_id FROM {{S}}.quarantined_accounts ORDER BY 1",
    )
    .await
}

fn quarantining(econ: &PgEconomy) -> RiskEngine {
    let config = RiskConfig {
        auto_quarantine_on_critical: true,
        ..RiskConfig::default()
    };
    RiskEngine::new(econ.clone(), config)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn nobody_is_frozen_for_receiving_money() {
    let url = require_db!();
    let econ = migrated(&url, config("victim")).await;
    let engine = quarantining(&econ);
    grant(&econ, "attacker", 10_000_000).await.unwrap();
    for i in 0..8 {
        transfer(&econ, "attacker", &format!("alt{i}"), 1)
            .await
            .unwrap();
    }
    for _ in 0..3 {
        transfer(&econ, "attacker", "victim", 20_000).await.unwrap();
    }
    let flags = drain(&econ, &engine, "c").await;
    let critical: Vec<_> = flags
        .iter()
        .filter(|f| f.severity == RiskSeverity::Critical)
        .collect();
    assert_eq!(critical.len(), 1);
    assert_eq!(critical[0].involved_accounts.len(), 2, "both are named");
    assert_eq!(quarantined(&econ).await, ["attacker"]);
    transfer(&econ, "victim", "friend", 1).await.unwrap();
    drop_schema(&econ).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn everyone_who_passed_money_on_in_a_loop_is_held_to_account() {
    let url = require_db!();
    let econ = migrated(&url, config("ring")).await;
    let engine = quarantining(&econ);
    for (from, to) in [("a", "b"), ("b", "c")] {
        pay(&econ, from, to, "gold", 60_000).await;
    }
    // Paid by a member, but never paid anyone.
    pay(&econ, "b", "bystander", "gold", 1_000).await;
    drain(&econ, &engine, "c").await;
    pay(&econ, "c", "a", "gold", 60_000).await;
    settle(&econ).await;
    let flags = engine
        .poll_outbox_with_context("c", 500, |_, _| ContextTags {
            min_account_age_days: Some(1),
            ..ContextTags::default()
        })
        .await
        .unwrap();
    let ring = with_rule(&flags, "WASH_CYCLE");
    assert_eq!(ring.len(), 1);
    assert_eq!(ring[0].involved_accounts.len(), 3);
    assert_eq!(ring[0].action_taken.as_deref(), Some("account_quarantined"));
    assert_eq!(quarantined(&econ).await, ["a", "b", "c"]);
    drop_schema(&econ).await;
}

/// Largest and total amount an announced or stored flag reports.
fn amounts(flag: &trademaster_risk::RiskFlag) -> (&str, &str) {
    let read = |field: &str| flag.evidence_json[field].as_str().unwrap_or("missing");
    (read("largest_amount"), read("total_amount"))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_small_gift_does_not_silence_the_alert_for_a_huge_one() {
    let url = require_db!();
    let econ = migrated(&url, config("bait")).await;
    let engine = risk(&econ);
    let mut announcements = Vec::new();
    for amount in [50_000, 900_000_000, 50_001] {
        pay(&econ, "mule", "x", "gold", amount).await;
        announcements.push(drain(&econ, &engine, "c").await);
    }
    assert_eq!(amounts(&announcements[0][0]), ("50000", "50000"));
    assert_eq!(announcements[1].len(), 1, "the huge gift is news");
    assert_eq!(amounts(&announcements[1][0]), ("900000000", "900050000"));
    assert_eq!(announcements[1][0].flag_id, announcements[0][0].flag_id);
    assert!(with_rule(&announcements[2], "P2P_PURE_CURRENCY").is_empty());
    assert_eq!(announced(&econ, "RiskFlagEscalated").await, 1);
    let stored = engine.list_flags(&realm(), None, 10).await.unwrap();
    let stored = with_rule(&stored, "P2P_PURE_CURRENCY")[0];
    assert_eq!(amounts(stored), ("900000000", "900100001"));
    drop_schema(&econ).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn many_equal_gifts_are_announced_each_time_their_total_grows_fivefold() {
    let url = require_db!();
    let econ = migrated(&url, config("drip")).await;
    let engine = risk(&econ);
    let mut news = Vec::new();
    for n in 1..=25 {
        // Alternates with trades, whose gift is what the counterparty does not give back.
        if n % 2 == 0 {
            exchange(
                &econ,
                ("mule", None, &[("gold", 60_000)]),
                ("x", None, &[("gold", 10_000)]),
            )
            .await;
        } else {
            pay(&econ, "mule", "x", "gold", 50_000).await;
        }
        let gifts = drain(&econ, &engine, "c").await;
        if !with_rule(&gifts, "P2P_PURE_CURRENCY").is_empty() {
            news.push(n);
        }
    }
    assert_eq!(news, [1, 5, 25]);
    drop_schema(&econ).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_fan_out_of_pennies_does_not_silence_the_alert_for_a_large_one() {
    let url = require_db!();
    let econ = migrated(&url, config("pennies")).await;
    let engine = risk(&econ);
    for i in 0..8 {
        pay(&econ, "mule", &format!("alt{i}"), "gold", 1).await;
    }
    assert_eq!(rules(&drain(&econ, &engine, "c").await), ["MULE_FAN_OUT"]);
    // Each below the threshold for a gift.
    pay(&econ, "mule", "buyer", "gold", 49_999).await;
    let flags = drain(&econ, &engine, "c").await;
    assert_eq!(rules(&flags), ["MULE_FAN_OUT"]);
    assert_eq!(amounts(&flags[0]).0, "49999");
    drop_schema(&econ).await;
}

/// `seller` sells an item to `buyer`, who gets the money for it first.
async fn sold(econ: &PgEconomy, seller: &str, buyer: &str, price: i64) {
    let offer = Offer {
        seller,
        tpl: "sword",
        cur: "gold",
        price,
        bucket: None,
    };
    let id = list(econ, &offer, Utc::now()).await;
    grant(econ, buyer, price).await.unwrap();
    buy(econ, id, buyer).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_honest_auction_trader_cannot_be_framed_into_quarantine() {
    let url = require_db!();
    let econ = migrated(&url, config("framed")).await;
    let engine = quarantining(&econ);
    // Two accomplices route a loop through the auctions of somebody who only trades there.
    sold(&econ, "victim", "evb", 20_000).await;
    sold(&econ, "victim", "evb", 20_000).await;
    sold(&econ, "eva", "victim", 20_000).await;
    pay(&econ, "eva", "evb", "gold", 20_000).await;
    sold(&econ, "victim", "evb", 20_000).await;
    settle(&econ).await;
    let newcomers = |_: &RealmId, _: &[String]| ContextTags {
        min_account_age_days: Some(1),
        ..ContextTags::default()
    };
    let flags = engine
        .poll_outbox_with_context("c", 500, newcomers)
        .await
        .unwrap();
    let ring = with_rule(&flags, "WASH_CYCLE");
    assert_eq!(ring.len(), 1);
    assert_eq!(ring[0].severity, RiskSeverity::Critical);
    assert_eq!(ring[0].involved_accounts.len(), 3, "still named");
    assert!(with_rule(&flags, "PAIR_STRUCTURING").is_empty());
    // Only eva passed money on directly.
    assert_eq!(quarantined(&econ).await, ["eva"]);
    drop_schema(&econ).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_loop_made_of_auctions_alone_is_flagged_but_freezes_nobody() {
    let url = require_db!();
    let econ = migrated(&url, config("market")).await;
    let engine = quarantining(&econ);
    for (seller, buyer) in [("b", "a"), ("c", "b"), ("a", "c")] {
        sold(&econ, seller, buyer, 60_000).await;
    }
    settle(&econ).await;
    let flags = engine
        .poll_outbox_with_context("c", 500, |_, _| ContextTags {
            min_account_age_days: Some(1),
            ..ContextTags::default()
        })
        .await
        .unwrap();
    let ring = with_rule(&flags, "WASH_CYCLE");
    assert_eq!(ring.len(), 1);
    assert_eq!(ring[0].action_taken.as_deref(), Some("webhook_alert"));
    assert!(quarantined(&econ).await.is_empty());
    drop_schema(&econ).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_regular_customer_is_not_structuring() {
    let url = require_db!();
    let econ = migrated(&url, unscreened("regular")).await;
    let engine = risk(&econ);
    for _ in 0..5 {
        sold(&econ, "shop", "regular", 30_000).await;
    }
    // Neither do purchases add to payments made directly.
    for _ in 0..2 {
        pay(&econ, "regular", "shop", "gold", 30_000).await;
    }
    assert!(drain(&econ, &engine, "c").await.is_empty());
    pay(&econ, "regular", "shop", "gold", 30_000).await;
    let flags = drain(&econ, &engine, "c").await;
    assert_eq!(rules(&flags), ["PAIR_STRUCTURING"]);
    assert_eq!(flags[0].evidence_json["pair_tx_count"], 3);
    assert_eq!(flags[0].evidence_json["pair_net_value"], "90000");
    drop_schema(&econ).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_seller_is_not_frozen_because_somebody_overpaid() {
    let url = require_db!();
    for (screened, payout) in [(true, "payout_held"), (false, "payout_already_settled")] {
        let mut cfg = config("overpaid");
        cfg.payout_screening.enabled = screened;
        let econ = migrated(&url, cfg).await;
        let engine = quarantining(&econ);
        // Accomplices list cheaply so that buying from an honest seller looks absurd.
        for i in 0..3 {
            let accomplice = format!("accomplice{i}");
            let offer = Offer {
                seller: &accomplice,
                tpl: "sword",
                cur: "gold",
                price: 1_000,
                bucket: None,
            };
            list(&econ, &offer, Utc::now()).await;
        }
        sold(&econ, "honest", "attacker", 20_000).await;
        let flags = drain(&econ, &engine, "c").await;
        let sale = with_rule(&flags, "AH_ORDERBOOK_SKIP");
        assert_eq!(sale.len(), 1);
        assert_eq!(sale[0].severity, RiskSeverity::Critical);
        assert_eq!(sale[0].involved_accounts.len(), 2, "the seller is named");
        assert_eq!(
            sale[0].action_taken.as_deref(),
            Some(format!("{payout},account_quarantined").as_str())
        );
        assert_eq!(quarantined(&econ).await, ["attacker"]);
        drop_schema(&econ).await;
    }
}

/// Judges everything as if one party were a newcomer, which makes a loop critical.
async fn poll_newcomers(econ: &PgEconomy, engine: &RiskEngine) -> Vec<trademaster_risk::RiskFlag> {
    settle(econ).await;
    engine
        .poll_outbox_with_context("c", 500, |_, _| ContextTags {
            min_account_age_days: Some(1),
            ..ContextTags::default()
        })
        .await
        .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_victim_who_spends_money_it_was_given_is_not_frozen() {
    let url = require_db!();
    for direct_trade in [false, true] {
        let econ = migrated(&url, unscreened("spender")).await;
        let engine = quarantining(&econ);
        pay(&econ, "eva", "victim", "gold", 20_000).await;
        // The victim buys something from the second accomplice, who returns the money.
        if direct_trade {
            let sword = mint_of(&econ, "evb", "sword").await.instance_id;
            let victim = ("victim", None, &[("gold", 20_000)][..]);
            exchange(&econ, victim, ("evb", Some(sword), &[])).await;
        } else {
            sold(&econ, "evb", "victim", 20_000).await;
        }
        pay(&econ, "evb", "eva", "gold", 18_000).await;
        let flags = poll_newcomers(&econ, &engine).await;
        let ring = with_rule(&flags, "WASH_CYCLE");
        assert_eq!(ring.len(), 1);
        assert_eq!(ring[0].severity, RiskSeverity::Critical);
        assert_eq!(ring[0].involved_accounts.len(), 3, "still named");
        assert_eq!(quarantined(&econ).await, ["eva", "evb"]);
        drop_schema(&econ).await;
    }
}

/// The price of sparing victims: a mule paying out through an auction looks the same.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_mule_paying_out_through_an_auction_is_flagged_but_not_frozen() {
    let url = require_db!();
    let econ = migrated(&url, unscreened("payout")).await;
    let engine = quarantining(&econ);
    pay(&econ, "boss", "mule", "gold", 60_000).await;
    sold(&econ, "boss", "mule", 58_000).await;
    let flags = poll_newcomers(&econ, &engine).await;
    let ring = with_rule(&flags, "WASH_CYCLE");
    assert_eq!(ring.len(), 1);
    assert_eq!(ring[0].involved_accounts.len(), 2);
    assert_eq!(quarantined(&econ).await, ["boss"]);
    drop_schema(&econ).await;
}
