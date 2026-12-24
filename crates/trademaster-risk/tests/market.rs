//! Price baselines, patch-day resets, currencies, and rolled-back sales.
#![allow(clippy::unwrap_used, clippy::expect_used)]

#[path = "../../trademaster-pg/tests/common/mod.rs"]
mod common;
mod support;

use common::*;
use support::*;
use trademaster_risk::{ConfidenceLevel, RiskConfig, RiskEngine};

async fn on_virtual_time(url: &str, prefix: &str) -> (PgEconomy, Arc<VirtualClock>) {
    let clock = Arc::new(VirtualClock::new(Utc::now()));
    let econ = connect(url, unscreened(prefix))
        .await
        .with_clock(clock.clone());
    econ.migrate().await.unwrap();
    (econ, clock)
}

async fn price(risk: &RiskEngine, tpl: &str, bucket: &str, cur: &str) -> Option<ConfidenceLevel> {
    risk.get_baseline(&realm(), &template(tpl), bucket, &currency(cur))
        .await
        .unwrap()
        .map(|b| b.confidence_level)
}

async fn reset(econ: &PgEconomy, tpl: &str, hours: i64) {
    econ.admin()
        .reset_market_baseline(&admin(), &realm(), &[template(tpl)], Duration::hours(hours))
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_reset_covers_every_currency_and_bucket() {
    let url = require_db!();
    let (econ, _clock) = on_virtual_time(&url, "resetcur").await;
    let risk = risk(&econ);
    reset(&econ, "sword", 24).await;
    for (bucket, cur) in [("default", "credits"), ("mythic", "gems")] {
        let base = risk
            .get_baseline(&realm(), &template("sword"), bucket, &currency(cur))
            .await
            .unwrap()
            .expect("a template in its discovery window has a baseline");
        assert_eq!(base.confidence_level, ConfidenceLevel::Unpriced);
        assert!(base.discovery_until.unwrap() > Utc::now() + Duration::hours(23));
    }
    // Sales inside the window do not end it early, whatever their currency.
    for _ in 0..12 {
        sell(&econ, "sword", "credits", 100, Utc::now()).await;
    }
    risk.refresh_baselines().await.unwrap();
    assert_eq!(
        price(&risk, "sword", "default", "credits").await,
        Some(ConfidenceLevel::Unpriced)
    );
    drop_schema(&econ).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn prices_from_before_a_reset_do_not_return_when_the_window_ends() {
    let url = require_db!();
    let (econ, clock) = on_virtual_time(&url, "patch").await;
    let risk = risk(&econ);
    for _ in 0..12 {
        sell(&econ, "sword", "gold", 1_000, clock.now()).await;
    }
    risk.refresh_baselines().await.unwrap();
    assert_eq!(
        price(&risk, "sword", "default", "gold").await,
        Some(ConfidenceLevel::High)
    );
    clock.advance(Duration::hours(1));
    reset(&econ, "sword", 24).await;
    clock.advance(Duration::hours(25));
    risk.refresh_baselines().await.unwrap();
    assert_eq!(
        price(&risk, "sword", "default", "gold").await,
        Some(ConfidenceLevel::Unpriced)
    );

    for _ in 0..12 {
        sell(&econ, "sword", "gold", 50, clock.now()).await;
    }
    risk.refresh_baselines().await.unwrap();
    let base = risk
        .get_baseline(&realm(), &template("sword"), "default", &gold())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(base.med_median_price, Some(50));
    assert_eq!(base.confidence_level, ConfidenceLevel::High);
    drop_schema(&econ).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_baseline_without_recent_sales_becomes_unpriced() {
    let url = require_db!();
    let (econ, clock) = on_virtual_time(&url, "stale").await;
    let risk = risk(&econ);
    for _ in 0..12 {
        sell(&econ, "sword", "gold", 1_000, clock.now()).await;
    }
    risk.refresh_baselines().await.unwrap();
    clock.advance(Duration::days(60));
    risk.refresh_baselines().await.unwrap();
    let base = risk
        .get_baseline(&realm(), &template("sword"), "default", &gold())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(base.confidence_level, ConfidenceLevel::Unpriced);
    assert_eq!((base.med_median_price, base.med_sample_size), (None, 0));
    drop_schema(&econ).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_unfair_item_swap_is_flagged_in_an_economy_without_gold() {
    let url = require_db!();
    let econ = migrated(&url, config("credits")).await;
    let risk = risk(&econ);
    for (tpl, price) in [("sword", 100), ("dragon", 1_000_000)] {
        for _ in 0..10 {
            sell(&econ, tpl, "credits", price, Utc::now()).await;
        }
    }
    risk.refresh_baselines().await.unwrap();
    drain(&econ, &risk, "c").await;

    let dragon = mint_of(&econ, "mark", "dragon").await;
    let sword = mint_of(&econ, "scammer", "sword").await;
    trade(
        &econ,
        "mark",
        Some(dragon.instance_id),
        &[],
        "scammer",
        Some(sword.instance_id),
    )
    .await;
    let flags = drain(&econ, &risk, "c").await;
    assert_eq!(rules(&flags), ["P2P_VALUE_ASYMMETRY"]);
    assert_eq!(flags[0].evidence_json["currency_id"], "credits");
    drop_schema(&econ).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn amounts_in_different_currencies_are_never_added_up() {
    let url = require_db!();
    let econ = migrated(&url, config("mixed")).await;
    let standard = risk(&econ);
    trade(
        &econ,
        "u1",
        None,
        &[("copper", 30_000), ("gems", 30_000)],
        "u2",
        None,
    )
    .await;
    assert!(
        drain(&econ, &standard, "c").await.is_empty(),
        "neither amount reaches 50,000"
    );

    let strict: RiskConfig = serde_json::from_value(json!({
        "currency_overrides": { "gems": { "p2p_pure_currency_threshold": 20_000 } }
    }))
    .unwrap();
    let flags = drain(&econ, &RiskEngine::new(econ.clone(), strict), "strict").await;
    assert_eq!(rules(&flags), ["P2P_PURE_CURRENCY"]);
    assert_eq!(flags[0].evidence_json["pure_currency_amount"], 30_000);
    assert_eq!(flags[0].evidence_json["currency_id"], "gems");
    drop_schema(&econ).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rolled_back_sales_count_neither_for_prices_nor_for_transfer_rules() {
    let url = require_db!();
    let econ = migrated(&url, unscreened("rolled")).await;
    let risk = risk(&econ);
    // Two of the three payments that would amount to structuring are taken back.
    for i in 0..3 {
        let offer = Offer {
            seller: "seller",
            tpl: "sword",
            cur: "gold",
            price: 30_000,
            bucket: None,
        };
        let sold = list(&econ, &offer, Utc::now()).await;
        grant(&econ, "buyer", 30_000).await.unwrap();
        buy(&econ, sold, "buyer").await;
        if i < 2 {
            let tx: Uuid = stmt::query_scalar(&econ.sql(
                "SELECT tx_id FROM {{S}}.economy_event_log WHERE event_type = 'AuctionBuyout' \
                 ORDER BY event_id DESC LIMIT 1",
            ))
            .fetch_one(econ.pool())
            .await
            .unwrap();
            let report = econ
                .admin()
                .rollback_tx(
                    &admin(),
                    &realm(),
                    TxId::from_uuid(tx),
                    RollbackMode::Strict,
                    &key(),
                )
                .await
                .unwrap();
            assert!(report.executed);
        }
    }
    let flags = drain(&econ, &risk, "c").await;
    assert!(
        with_rule(&flags, "PAIR_STRUCTURING").is_empty(),
        "{flags:?}"
    );
    risk.refresh_baselines().await.unwrap();
    let base = risk
        .get_baseline(&realm(), &template("sword"), "default", &gold())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(base.med_sample_size, 1);
    drop_schema(&econ).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn medians_computed_by_the_database_equal_the_trimmed_median() {
    let url = require_db!();
    let econ = migrated(&url, config("median")).await;
    let mut expected = Vec::new();
    // Includes the largest prices, whose sum does not fit into 64 bits.
    for (n, scale) in (1..=45_i64).zip([1, 1_000, i64::MAX / 100].into_iter().cycle()) {
        let mut prices: Vec<i64> = (0..n)
            .map(|i| (1 + (i * 37 + n * 11) % 97) * scale)
            .collect();
        stmt::query(&econ.sql(
            "INSERT INTO {{S}}.auction_sales_history \
             (sale_id, listing_id, realm_id, seller_subject_id, buyer_subject_id, template_id, \
              currency_id, quantity, total_price, unit_price, listing_created_at, sold_at) \
             SELECT gen_random_uuid(), gen_random_uuid(), 'eu', gen_random_uuid(), gen_random_uuid(), \
                    $1, 'gold', 1, p, p, now(), now() - interval '1 hour' FROM UNNEST($2::BIGINT[]) p",
        ))
        .bind(format!("t{n}"))
        .bind(&prices)
        .execute(econ.pool())
        .await
        .unwrap();
        expected.push(trademaster_risk::compute_trimmed_median(&mut prices));
    }
    let risk = risk(&econ);
    assert_eq!(risk.refresh_baselines().await.unwrap(), 45);
    for (n, median) in (1..=45).zip(expected) {
        let base = risk
            .get_baseline(&realm(), &template(&format!("t{n}")), "default", &gold())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            (base.med_median_price, base.short_median_price),
            (median, median)
        );
        assert_eq!((base.med_sample_size, base.short_unique_buyers), (n, n));
    }
    drop_schema(&econ).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_price_computed_before_a_reset_but_stored_after_it_is_not_used() {
    let url = require_db!();
    let econ = migrated(&url, config("race")).await;
    reset(&econ, "sword", 0).await;
    exec(
        &econ,
        "INSERT INTO {{S}}.market_price_baselines \
         (realm_id, template_id, currency_id, med_median_price, med_sample_size, med_unique_buyers, \
          confidence_level, reset_at, updated_at) \
         VALUES ('eu', 'sword', 'gold', 1000, 50, 50, 'high', NULL, now())",
    )
    .await
    .unwrap();
    let base = risk(&econ)
        .get_baseline(&realm(), &template("sword"), "default", &gold())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        base.active_fmv(Utc::now()),
        (None, ConfidenceLevel::Unpriced)
    );
    drop_schema(&econ).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_token_in_return_hides_neither_a_gift_nor_an_unfair_swap() {
    let url = require_db!();
    let econ = migrated(&url, config("token")).await;
    let engine = risk(&econ);
    for (tpl, price) in [("sword", 100), ("dragon", 1_000_000)] {
        for _ in 0..10 {
            sell(&econ, tpl, "gold", price, Utc::now()).await;
        }
    }
    engine.refresh_baselines().await.unwrap();
    drain(&econ, &engine, "c").await;

    exchange(
        &econ,
        ("mule", None, &[("gold", 90_000)]),
        ("rich", None, &[("copper", 1)]),
    )
    .await;
    let flags = drain(&econ, &engine, "c").await;
    assert_eq!(rules(&flags), ["P2P_PURE_CURRENCY"]);

    let dragon = mint_of(&econ, "mark", "dragon").await.instance_id;
    let sword = mint_of(&econ, "scammer", "sword").await.instance_id;
    exchange(
        &econ,
        ("mark", Some(dragon), &[]),
        ("scammer", Some(sword), &[("copper", 1)]),
    )
    .await;
    let flags = drain(&econ, &engine, "c").await;
    assert_eq!(rules(&flags), ["P2P_VALUE_ASYMMETRY"]);

    // 100 gems are worth as much as 50,000 gold here.
    let priced: RiskConfig = serde_json::from_value(json!({
        "currency_overrides": { "gems": {
            "p2p_pure_currency_threshold": 100, "p2p_value_asymmetry_threshold": 100
        } }
    }))
    .unwrap();
    let engine = RiskEngine::new(econ.clone(), priced);
    drain(&econ, &engine, "priced").await;
    exchange(
        &econ,
        ("u1", None, &[("gold", 90_000)]),
        ("u2", None, &[("gems", 180)]),
    )
    .await;
    let dragon = mint_of(&econ, "u3", "dragon").await.instance_id;
    exchange(
        &econ,
        ("u3", Some(dragon), &[]),
        ("u4", None, &[("gems", 2_000)]),
    )
    .await;
    let flags = drain(&econ, &engine, "priced").await;
    assert!(flags.is_empty(), "fair exchanges: {flags:?}");
    drop_schema(&econ).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shopping_at_many_sellers_is_no_fan_out_but_giving_to_many_is() {
    let url = require_db!();
    let econ = migrated(&url, unscreened("fanout")).await;
    let engine = risk(&econ);
    for i in 0..10 {
        let seller = format!("shop{i}");
        let offer = Offer {
            seller: &seller,
            tpl: "sword",
            cur: "gold",
            price: 500,
            bucket: None,
        };
        let sold = list(&econ, &offer, Utc::now()).await;
        grant(&econ, "shopper", 500).await.unwrap();
        buy(&econ, sold, "shopper").await;
    }
    assert!(drain(&econ, &engine, "c").await.is_empty());

    // Half of the receivers return a token.
    for i in 0..8 {
        let receiver = format!("r{i}");
        let token: &[(&str, i64)] = if i % 2 == 0 { &[("gold", 1)] } else { &[] };
        exchange(
            &econ,
            ("mule", None, &[("gold", 6_000)]),
            (&receiver, None, token),
        )
        .await;
    }
    let flags = drain(&econ, &engine, "c").await;
    assert_eq!(rules(&flags), ["MULE_FAN_OUT"]);
    assert_eq!(flags[0].evidence_json["fan_out_counterparties"], 8);

    // The mule going shopping afterwards is not another case.
    let offer = Offer {
        seller: "shop0",
        tpl: "sword",
        cur: "gold",
        price: 500,
        bucket: None,
    };
    let sold = list(&econ, &offer, Utc::now()).await;
    grant(&econ, "mule", 500).await.unwrap();
    buy(&econ, sold, "mule").await;
    assert!(drain(&econ, &engine, "c").await.is_empty());
    drop_schema(&econ).await;
}
