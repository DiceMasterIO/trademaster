//! Pure rule scoring tests and live PostgreSQL outbox anti-RMT integration tests.
#![allow(clippy::unwrap_used, clippy::expect_used)]

#[path = "../../trademaster-pg/tests/common/mod.rs"]
mod common;
mod support;

use chrono::{DateTime, Duration, Utc};
use serde_json::json;
use std::sync::Arc;
use support::settle;
use trademaster_domain::{
    AccountId, AdminContext, BindingPolicy, ContainerId, CurrencyBucket, CurrencyId, EventType,
    IdempotencyKey, OperatorId, PostAuctionRequest, RealmId, SpendPriority, TemplateId,
    TimelineEntry, VirtualClock,
};
use trademaster_pg::{PgConfig, PgEconomy};
use trademaster_risk::{
    AuctionSaleSignal, ConfidenceLevel, ContextTags, GraphSignals, MarketPriceBaseline, RiskAction,
    RiskConfig, RiskEngine, RiskFlagStatus, RiskSeverity, TransferEdge, compute_trimmed_median,
    evaluate_auction_sale, evaluate_graph_signals, evaluate_p2p_transfer,
};
use uuid::Uuid;

fn t0() -> DateTime<Utc> {
    DateTime::parse_from_rfc3339("2026-12-20T12:00:00Z")
        .unwrap()
        .with_timezone(&Utc)
}

#[test]
fn trimmed_median_and_all_seven_anti_rmt_rules() {
    // 1. 10% trimmed median drops RMT outlier spikes at top & bottom!
    let mut prices = vec![1, 98, 99, 100, 100, 101, 102, 100, 100, 999_999];
    assert_eq!(compute_trimmed_median(&mut prices), Some(100));

    let cfg = RiskConfig::default();
    let baseline = MarketPriceBaseline {
        realm_id: RealmId::new("r1").unwrap(),
        template_id: TemplateId::new("iron_sword").unwrap(),
        valuation_bucket: "default".to_string(),
        currency_id: CurrencyId::new("gold").unwrap(),
        short_median_price: Some(100),
        short_sample_size: 20,
        short_unique_buyers: 10,
        med_median_price: Some(100),
        med_sample_size: 40,
        med_unique_buyers: 15,
        confidence_level: ConfidenceLevel::High,
        discovery_until: None,
        updated_at: t0(),
    };
    assert_eq!(
        baseline.active_fmv(t0()),
        (Some(100), ConfidenceLevel::High)
    );

    // Patch-day discovery window suppresses FMV!
    let mut patch_base = baseline.clone();
    patch_base.discovery_until = Some(t0() + Duration::hours(12));
    assert_eq!(
        patch_base.active_fmv(t0()),
        (None, ConfidenceLevel::Unpriced)
    );

    // Rules 1 & 2: AH_ORDERBOOK_SKIP (+85) + AH_FAST_OUTLIER (+40) -> Critical + PayoutHold!
    let ah_eval = evaluate_auction_sale(
        &cfg,
        &AuctionSaleSignal {
            unit_price: 2_500,
            min_active_market_price: Some(100),
            cheaper_active_count: 5,
            sale_age_secs: 90,
            baseline: Some(&baseline),
            appraised_value: None,
            now: t0(),
            context: &ContextTags::default(),
        },
    );
    assert_eq!(ah_eval.score, 125);
    assert_eq!(ah_eval.severity, Some(RiskSeverity::Critical));
    assert_eq!(ah_eval.action, RiskAction::PayoutHold);
    assert!(ah_eval.rule_ids.contains(&"AH_ORDERBOOK_SKIP".to_string()));
    assert!(ah_eval.rule_ids.contains(&"AH_FAST_OUTLIER".to_string()));

    // Rare roll with studio appraised_value hint (2,400g) does NOT false-positive against 100g base!
    let appraised_eval = evaluate_auction_sale(
        &cfg,
        &AuctionSaleSignal {
            unit_price: 2_500,
            min_active_market_price: Some(100),
            cheaper_active_count: 5,
            sale_age_secs: 90,
            baseline: Some(&baseline),
            appraised_value: Some(2_400),
            now: t0(),
            context: &ContextTags::default(),
        },
    );
    assert_eq!(appraised_eval.score, 0);
    assert_eq!(appraised_eval.severity, None);

    // Context dampener (-25 for long-time guildmates) & new-account multiplier (+25).
    let guild_eval = evaluate_p2p_transfer(
        &cfg,
        100_000,
        0,
        0,
        0,
        false,
        0,
        0,
        &ContextTags {
            same_guild: true,
            friend_days: Some(45),
            min_account_age_days: Some(120),
        },
    );
    // 35 - 25 = 10 -> suppressed below 25 threshold!
    assert_eq!(guild_eval.score, 10);
    assert_eq!(guild_eval.severity, None);

    // Rules 3 & 4: P2P_PURE_CURRENCY & P2P_VALUE_ASYMMETRY
    let asym = evaluate_p2p_transfer(
        &cfg,
        0,
        100,
        1,
        0,
        true,
        200_000,
        0,
        &ContextTags {
            same_guild: false,
            friend_days: None,
            min_account_age_days: Some(1), // +25 brand-new account multiplier -> 60 High!
        },
    );
    assert_eq!(asym.score, 60);
    assert_eq!(asym.severity, Some(RiskSeverity::High));
    assert!(asym.rule_ids.contains(&"P2P_VALUE_ASYMMETRY".to_string()));

    // Rules 5, 6, 7: PAIR_STRUCTURING (+45), MULE_FAN_OUT (+65), WASH_CYCLE (+55)
    let gold = CurrencyId::new("gold").unwrap();
    let edge = |from: &str, to: &str, amount: i64, minute: i64| TransferEdge {
        from: from.to_string(),
        to: to.to_string(),
        currency_id: gold.clone(),
        amount,
        occurred_at: t0() + Duration::minutes(minute),
        one_sided: true,
        auction: false,
    };
    let mut edges = vec![
        edge("mule", "buyer1", 20_000, 1),
        edge("mule", "buyer1", 20_000, 2),
        // Money that comes back to the buyer when the mule pays again.
        edge("buyer1", "hop2", 20_000, 3),
        edge("hop2", "mule", 19_000, 4),
    ];
    for i in 2..=9 {
        edges.push(edge("mule", &format!("buyer{i}"), 15_000, 5));
    }
    let focus = edge("mule", "buyer1", 20_000, 6);
    let signals = GraphSignals::from_edges(&cfg, &focus, &edges);
    let g_eval = evaluate_graph_signals(&cfg, &gold, &signals, &ContextTags::default());
    assert!(g_eval.rule_ids.contains(&"PAIR_STRUCTURING".to_string()));
    assert!(g_eval.rule_ids.contains(&"MULE_FAN_OUT".to_string()));
    assert!(g_eval.rule_ids.contains(&"WASH_CYCLE".to_string()));
    assert_eq!(g_eval.severity, Some(RiskSeverity::Critical));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pg_risk_engine_outbox_orderbook_skip_and_gm_triage() {
    let Ok(url) = std::env::var("DATABASE_URL") else {
        if std::env::var("CI").is_ok() {
            panic!("DATABASE_URL must be set in CI");
        }
        return;
    };
    if url.trim().is_empty() {
        return;
    }

    let schema = format!("tm_risk_{}", &Uuid::now_v7().simple().to_string()[..12]);
    let clock = Arc::new(VirtualClock::new(t0()));
    let econ = PgEconomy::connect(&url, PgConfig::with_schema(&schema))
        .await
        .unwrap()
        .with_clock(clock.clone());
    econ.migrate().await.unwrap();

    let realm = RealmId::new("eu-rmt").unwrap();
    let seller = AccountId::new("gold_seller").unwrap();
    let buyer = AccountId::new("rmt_buyer").unwrap();
    let gold = CurrencyId::new("gold").unwrap();
    let bag = ContainerId::new("backpack").unwrap();
    let tpl = TemplateId::new("linen_cloth").unwrap();
    let admin_ctx = AdminContext::new(OperatorId::new("gm_risk").unwrap(), "risk_e2e").unwrap();

    econ.admin()
        .grant_currency(
            &admin_ctx,
            &realm,
            &buyer,
            None,
            &gold,
            CurrencyBucket::Free,
            None,
            100_000,
            &IdempotencyKey::new("rg1").unwrap(),
        )
        .await
        .unwrap();

    // Four honest traders each offer one at 100g; offers of one seller would count once.
    for i in 0..4 {
        let honest = AccountId::new(format!("honest_trader_{i}")).unwrap();
        let it = econ
            .admin()
            .mint_item(
                &admin_ctx,
                &realm,
                &tpl,
                &honest,
                None,
                &bag,
                1,
                BindingPolicy::Unbound,
                json!({}),
                &IdempotencyKey::new(format!("hm_{i}")).unwrap(),
            )
            .await
            .unwrap();
        econ.player()
            .create_auction(
                &PostAuctionRequest {
                    realm_id: realm.clone(),
                    seller_account_id: honest.clone(),
                    seller_character_id: None,
                    instance_id: it.instance_id,
                    valuation_bucket: None,
                    currency_id: gold.clone(),
                    starting_bid: 100,
                    min_increment: 10,
                    buyout_price: Some(100),
                    listing_deposit: 0,
                    deposit_spend_priority: SpendPriority::SoonestExpiringFirst,
                    tax_bps: 0,
                    extend_on_late_bid_secs: 0,
                    expires_at: t0() + Duration::hours(2),
                },
                &IdempotencyKey::new(format!("hp_{i}")).unwrap(),
            )
            .await
            .unwrap();
    }

    // Gold seller posts identical linen_cloth at 2,500g (25x above 4 cheaper active listings!), RMT buyer buys it out!
    let rmt_item = econ
        .admin()
        .mint_item(
            &admin_ctx,
            &realm,
            &tpl,
            &seller,
            None,
            &bag,
            1,
            BindingPolicy::Unbound,
            json!({}),
            &IdempotencyKey::new("rmt_m").unwrap(),
        )
        .await
        .unwrap();
    let rmt_listing = econ
        .player()
        .create_auction(
            &PostAuctionRequest {
                realm_id: realm.clone(),
                seller_account_id: seller.clone(),
                seller_character_id: None,
                instance_id: rmt_item.instance_id,
                valuation_bucket: None,
                currency_id: gold.clone(),
                starting_bid: 2_500,
                min_increment: 100,
                buyout_price: Some(2_500),
                listing_deposit: 0,
                deposit_spend_priority: SpendPriority::SoonestExpiringFirst,
                tax_bps: 0,
                extend_on_late_bid_secs: 0,
                expires_at: t0() + Duration::hours(2),
            },
            &IdempotencyKey::new("rmt_p").unwrap(),
        )
        .await
        .unwrap();
    econ.player()
        .buyout_auction(
            &realm,
            rmt_listing.listing_id,
            &buyer,
            None,
            &bag,
            SpendPriority::SoonestExpiringFirst,
            &IdempotencyKey::new("rmt_buy").unwrap(),
        )
        .await
        .unwrap();

    // RiskEngine consumes outbox off the hot path!
    let risk = RiskEngine::new(econ.clone(), RiskConfig::default());
    let updated_baselines = risk.refresh_baselines().await.unwrap();
    assert_eq!(updated_baselines, 1);

    settle(&econ).await;
    let flags = risk.poll_outbox("test_consumer", 100).await.unwrap();
    assert!(
        !flags.is_empty(),
        "AH_ORDERBOOK_SKIP must flag 25x overpriced buyout"
    );
    let flag = &flags[0];
    assert_eq!(flag.severity, RiskSeverity::Critical);
    assert!(flag.rule_ids.contains(&"AH_ORDERBOOK_SKIP".to_string()));

    // Polling again with the same consumer_id is idempotent (0 new flags).
    assert!(
        risk.poll_outbox("test_consumer", 100)
            .await
            .unwrap()
            .is_empty()
    );

    // GM resolves the flag as Confirmed.
    let resolved = risk
        .resolve_flag(&admin_ctx, &realm, flag.flag_id, RiskFlagStatus::Confirmed)
        .await
        .unwrap();
    assert_eq!(resolved.status, RiskFlagStatus::Confirmed);
    assert_eq!(resolved.resolved_by.as_deref(), Some("gm_risk"));

    // Verify RiskFlagCreated & RiskFlagResolved appear in debug_player & outbox_events!
    let seller_tl = econ
        .debug()
        .debug_player(&realm, &seller, None, None, None, 100)
        .await
        .unwrap();
    assert!(seller_tl.items.iter().any(|e| matches!(
        e,
        TimelineEntry::Committed(ev) if ev.event_type == EventType::RiskFlagCreated
    )));
    assert!(seller_tl.items.iter().any(|e| matches!(
        e,
        TimelineEntry::Committed(ev) if ev.event_type == EventType::RiskFlagResolved
    )));
    let webhook_alerts: i64 = trademaster_pg::stmt::query_scalar(&format!(
        "SELECT COUNT(*) FROM {schema}.outbox_events WHERE event_type = 'RiskFlagCreated'"
    ))
    .fetch_one(econ.pool())
    .await
    .unwrap();
    assert!(
        webhook_alerts >= 1,
        "RiskFlagCreated webhook alert must be emitted to outbox_events"
    );

    // Patch-day reset_market_baseline marks baseline unpriced!
    econ.admin()
        .reset_market_baseline(
            &admin_ctx,
            &realm,
            std::slice::from_ref(&tpl),
            Duration::hours(24),
        )
        .await
        .unwrap();
    let base = risk
        .get_baseline(&realm, &tpl, "default", &gold)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(base.confidence_level, ConfidenceLevel::Unpriced);

    let _ = trademaster_pg::stmt::query(&format!("DROP SCHEMA IF EXISTS {schema} CASCADE"))
        .execute(econ.pool())
        .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pg_risk_p2p_trade_committed_asymmetry_wash_cycle_and_context_tags() {
    let Ok(url) = std::env::var("DATABASE_URL") else {
        if std::env::var("CI").is_ok() {
            panic!("DATABASE_URL must be set in CI");
        }
        return;
    };
    if url.trim().is_empty() {
        return;
    }

    let schema = format!("tm_rp2p_{}", &Uuid::now_v7().simple().to_string()[..12]);
    let clock = Arc::new(VirtualClock::new(t0()));
    let econ = PgEconomy::connect(&url, PgConfig::with_schema(&schema))
        .await
        .unwrap()
        .with_clock(clock.clone());
    econ.migrate().await.unwrap();

    let realm = RealmId::new("p2p-rmt").unwrap();
    let a = AccountId::new("acct_a").unwrap();
    let b = AccountId::new("acct_b").unwrap();
    let c = AccountId::new("acct_c").unwrap();
    let gold = CurrencyId::new("gold").unwrap();
    let bag = ContainerId::new("backpack").unwrap();
    let junk_tpl = TemplateId::new("pebble").unwrap();
    let gm = AdminContext::new(OperatorId::new("gm_p2p").unwrap(), "p2p_risk_test").unwrap();

    for acc in [&a, &b, &c] {
        econ.admin()
            .grant_currency(
                &gm,
                &realm,
                acc,
                None,
                &gold,
                CurrencyBucket::Free,
                None,
                500_000,
                &IdempotencyKey::new(format!("g_{acc}")).unwrap(),
            )
            .await
            .unwrap();
    }

    // 1. P2P_VALUE_ASYMMETRY via TradeCommitted: A gives 100,000g, B gives 1 appraised 10g pebble!
    let pebble = econ
        .admin()
        .mint_item(
            &gm,
            &realm,
            &junk_tpl,
            &b,
            None,
            &bag,
            1,
            BindingPolicy::Unbound,
            json!({ "appraised_value": 10 }),
            &IdempotencyKey::new("m_pebble").unwrap(),
        )
        .await
        .unwrap();
    let tr1 = econ
        .player()
        .open_trade(
            &realm,
            &a,
            None,
            &b,
            None,
            Duration::minutes(5),
            &IdempotencyKey::new("tr1_o").unwrap(),
        )
        .await
        .unwrap();
    let tr1 = econ
        .player()
        .set_trade_currency(
            &realm,
            &a,
            tr1.trade_id,
            &gold,
            100_000,
            SpendPriority::SoonestExpiringFirst,
            &IdempotencyKey::new("tr1_c").unwrap(),
        )
        .await
        .unwrap();
    let tr1 = econ
        .player()
        .add_trade_item(
            &realm,
            &b,
            tr1.trade_id,
            pebble.instance_id,
            &IdempotencyKey::new("tr1_i").unwrap(),
        )
        .await
        .unwrap();
    let tr1 = econ
        .player()
        .confirm_trade(
            &realm,
            &a,
            tr1.trade_id,
            tr1.revision,
            &IdempotencyKey::new("tr1_ca").unwrap(),
        )
        .await
        .unwrap();
    let tr1 = econ
        .player()
        .confirm_trade(
            &realm,
            &b,
            tr1.trade_id,
            tr1.revision,
            &IdempotencyKey::new("tr1_cb").unwrap(),
        )
        .await
        .unwrap();
    econ.player()
        .commit_trade(
            &realm,
            &a,
            tr1.trade_id,
            tr1.revision,
            &IdempotencyKey::new("tr1_cm").unwrap(),
        )
        .await
        .unwrap();

    // Poll with guild/friend dampener FIRST on consumer "guild_view" -> score 35 - 25 = 10 -> 0 flags!
    let risk = RiskEngine::new(econ.clone(), RiskConfig::default());
    settle(&econ).await;
    let dampened = risk
        .poll_outbox_with_context("guild_view", 100, |_, _| ContextTags {
            same_guild: true,
            friend_days: Some(90),
            min_account_age_days: Some(200),
        })
        .await
        .unwrap();
    assert!(
        dampened.is_empty(),
        "long-time guildmate context tag should dampen single 35-pt P2P asymmetry"
    );

    // Poll with new-account multiplier on consumer "live_worker" -> P2P_VALUE_ASYMMETRY (35 + 25 = 60 High)!
    settle(&econ).await;
    let p2p_flags = risk
        .poll_outbox_with_context("live_worker", 100, |_, _| ContextTags {
            same_guild: false,
            friend_days: None,
            min_account_age_days: Some(1),
        })
        .await
        .unwrap();
    assert!(
        p2p_flags
            .iter()
            .any(|f| f.rule_ids.contains(&"P2P_VALUE_ASYMMETRY".to_string())
                && f.severity == RiskSeverity::High),
        "expected High P2P_VALUE_ASYMMETRY flag on TradeCommitted, got: {p2p_flags:?}"
    );

    // 2. Close a 3-party WASH_CYCLE purely via P2P TradeCommitted: B -> C (80,000g), C -> A (80,000g)!
    for (idx, (from, to)) in [(&b, &c), (&c, &a)].into_iter().enumerate() {
        let tr = econ
            .player()
            .open_trade(
                &realm,
                from,
                None,
                to,
                None,
                Duration::minutes(5),
                &IdempotencyKey::new(format!("wc_o_{idx}")).unwrap(),
            )
            .await
            .unwrap();
        let tr = econ
            .player()
            .set_trade_currency(
                &realm,
                from,
                tr.trade_id,
                &gold,
                80_000,
                SpendPriority::SoonestExpiringFirst,
                &IdempotencyKey::new(format!("wc_c_{idx}")).unwrap(),
            )
            .await
            .unwrap();
        let tr = econ
            .player()
            .confirm_trade(
                &realm,
                from,
                tr.trade_id,
                tr.revision,
                &IdempotencyKey::new(format!("wc_ca_{idx}")).unwrap(),
            )
            .await
            .unwrap();
        let tr = econ
            .player()
            .confirm_trade(
                &realm,
                to,
                tr.trade_id,
                tr.revision,
                &IdempotencyKey::new(format!("wc_cb_{idx}")).unwrap(),
            )
            .await
            .unwrap();
        econ.player()
            .commit_trade(
                &realm,
                from,
                tr.trade_id,
                tr.revision,
                &IdempotencyKey::new(format!("wc_cm_{idx}")).unwrap(),
            )
            .await
            .unwrap();
    }

    settle(&econ).await;
    let cycle_flags = risk.poll_outbox("live_worker", 200).await.unwrap();
    assert!(
        cycle_flags
            .iter()
            .any(|f| f.rule_ids.contains(&"P2P_PURE_CURRENCY".to_string())),
        "expected P2P_PURE_CURRENCY on one-sided TradeCommitted, got: {cycle_flags:?}"
    );
    assert!(
        cycle_flags
            .iter()
            .any(|f| f.rule_ids.contains(&"WASH_CYCLE".to_string())),
        "expected WASH_CYCLE across P2P TradeCommitted edges, got: {cycle_flags:?}"
    );

    // Verify debug_player for acct_a surfaces the RiskFlagCreated timeline entries!
    let a_tl = econ
        .debug()
        .debug_player(&realm, &a, None, None, None, 200)
        .await
        .unwrap();
    assert!(a_tl.items.iter().any(|e| matches!(
        e,
        TimelineEntry::Committed(ev) if ev.event_type == EventType::RiskFlagCreated
    )));

    let _ = trademaster_pg::stmt::query(&format!("DROP SCHEMA IF EXISTS {schema} CASCADE"))
        .execute(econ.pool())
        .await;
}
