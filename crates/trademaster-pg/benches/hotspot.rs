//! High-contention PostgreSQL hotspot benchmark.
//!
//! Launches **100 concurrent buyers** contending against:
//! 1. A single hot auction listing (100 simultaneous buyout attempts — proving exactly 1 winner,
//!    99 clean domain rejections, zero double-spends, and p50/p95/p99 latency reporting).
//! 2. A single hot auction bidding war (100 concurrent escalating bids on one listing — measuring
//!    lock-queue throughput, p50/p95/p99 latencies, and full conservation-of-mass verification).
//!
//! Run against PostgreSQL 18:
//! ```bash
//! DATABASE_URL=postgres://trademaster:trademaster_dev_password@127.0.0.1:5439/trademaster \
//!   cargo bench -p trademaster-pg --bench hotspot
//! ```
#![allow(clippy::unwrap_used, clippy::expect_used)]

use chrono::{Duration, Utc};
use serde_json::json;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Instant;
use tokio::sync::Barrier;
use trademaster_domain::{
    AccountId, AdminContext, BindingPolicy, ContainerId, CurrencyBucket, CurrencyId, EconomyError,
    IdempotencyKey, OperatorId, PostAuctionRequest, RealmId, SpendPriority, TemplateId,
};
use trademaster_pg::{PgConfig, PgEconomy};

const BUYER_COUNT: usize = 100;

fn percentile(sorted: &[f64], p: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let idx = ((sorted.len() as f64 - 1.0) * p).round() as usize;
    sorted[idx.min(sorted.len() - 1)]
}

#[tokio::main]
async fn main() {
    let Ok(url) = std::env::var("DATABASE_URL") else {
        eprintln!(
            "Skipping hotspot benchmark: set DATABASE_URL (e.g. postgres://trademaster:trademaster_dev_password@127.0.0.1:5439/trademaster)"
        );
        return;
    };

    let raw = uuid::Uuid::new_v4().simple().to_string();
    let schema = format!("tm_bench_{}", &raw[..10]);
    let mut cfg = PgConfig::with_schema(&schema);
    cfg.max_connections = 64;
    let econ = PgEconomy::connect(&url, cfg)
        .await
        .expect("connect to Postgres");
    econ.migrate().await.expect("run migrations");

    let realm = RealmId::new("hotspot-realm").unwrap();
    let seller = AccountId::new("hot_seller").unwrap();
    let gold = CurrencyId::new("gold").unwrap();
    let bag = ContainerId::new("backpack").unwrap();
    let tpl = TemplateId::new("mythic_mount").unwrap();
    let ctx = AdminContext::new(OperatorId::new("bench_gm").unwrap(), "hotspot_bench").unwrap();

    // Seed seller + 100 buyers.
    econ.admin()
        .grant_currency(
            &ctx,
            &realm,
            &seller,
            None,
            &gold,
            CurrencyBucket::Free,
            None,
            10_000,
            &IdempotencyKey::new("seed_seller").unwrap(),
        )
        .await
        .unwrap();

    let mut buyers = Vec::with_capacity(BUYER_COUNT);
    for i in 0..BUYER_COUNT {
        let acc = AccountId::new(format!("buyer_{i:03}")).unwrap();
        econ.admin()
            .grant_currency(
                &ctx,
                &realm,
                &acc,
                None,
                &gold,
                CurrencyBucket::Free,
                None,
                50_000,
                &IdempotencyKey::new(format!("seed_b_{i}")).unwrap(),
            )
            .await
            .unwrap();
        buyers.push(acc);
    }

    // -------------------------------------------------------------------------
    // Benchmark 1: 100 concurrent buyers racing to buyout ONE hot listing
    // -------------------------------------------------------------------------
    let item1 = econ
        .admin()
        .mint_item(
            &ctx,
            &realm,
            &tpl,
            &seller,
            None,
            &bag,
            1,
            BindingPolicy::Unbound,
            json!({"edition": "first"}),
            &IdempotencyKey::new("mint_hot_1").unwrap(),
        )
        .await
        .unwrap();
    let listing1 = econ
        .player()
        .create_auction(
            &PostAuctionRequest {
                realm_id: realm.clone(),
                seller_account_id: seller.clone(),
                seller_character_id: None,
                instance_id: item1.instance_id,
                valuation_bucket: Some("mythic".to_string()),
                currency_id: gold.clone(),
                starting_bid: 500,
                min_increment: 25,
                buyout_price: Some(1_000),
                listing_deposit: 20,
                deposit_spend_priority: SpendPriority::SoonestExpiringFirst,
                tax_bps: 500,
                extend_on_late_bid_secs: 60,
                expires_at: Utc::now() + Duration::hours(1),
            },
            &IdempotencyKey::new("post_hot_1").unwrap(),
        )
        .await
        .unwrap();

    let barrier = Arc::new(Barrier::new(BUYER_COUNT));
    let wins = Arc::new(AtomicUsize::new(0));
    let rejected = Arc::new(AtomicUsize::new(0));
    let wall_start = Instant::now();
    let mut handles = Vec::with_capacity(BUYER_COUNT);

    for (i, buyer) in buyers.iter().cloned().enumerate() {
        let e = econ.clone();
        let r = realm.clone();
        let b = bag.clone();
        let bar = barrier.clone();
        let w = wins.clone();
        let rej = rejected.clone();
        let lid = listing1.listing_id;
        handles.push(tokio::spawn(async move {
            bar.wait().await;
            let op_start = Instant::now();
            let res = e
                .player()
                .buyout_auction(
                    &r,
                    lid,
                    &buyer,
                    None,
                    &b,
                    SpendPriority::SoonestExpiringFirst,
                    &IdempotencyKey::new(format!("hot_buy_{i}")).unwrap(),
                )
                .await;
            let ms = op_start.elapsed().as_secs_f64() * 1000.0;
            match res {
                Ok(_) => {
                    w.fetch_add(1, Ordering::SeqCst);
                }
                Err(EconomyError::InvalidAuctionState { .. }) => {
                    rej.fetch_add(1, Ordering::SeqCst);
                }
                Err(other) => panic!("unexpected buyout hotspot error: {other:?}"),
            }
            ms
        }));
    }

    let mut buyout_latencies = Vec::with_capacity(BUYER_COUNT);
    for h in handles {
        buyout_latencies.push(h.await.unwrap());
    }
    let buyout_wall_ms = wall_start.elapsed().as_secs_f64() * 1000.0;
    buyout_latencies.sort_by(f64::total_cmp);

    assert_eq!(wins.load(Ordering::SeqCst), 1, "exactly 1 buyer must win");
    assert_eq!(rejected.load(Ordering::SeqCst), BUYER_COUNT - 1);

    println!(
        "[Hotspot 1: 100 Concurrent Buyout Race] wall={buyout_wall_ms:.1}ms throughput={:.1} ops/s p50={:.1}ms p95={:.1}ms p99={:.1}ms wins=1 clean_rejects={}",
        BUYER_COUNT as f64 / (buyout_wall_ms / 1000.0),
        percentile(&buyout_latencies, 0.50),
        percentile(&buyout_latencies, 0.95),
        percentile(&buyout_latencies, 0.99),
        BUYER_COUNT - 1
    );

    // -------------------------------------------------------------------------
    // Benchmark 2: 100 concurrent escalating bids on ONE hot listing
    // -------------------------------------------------------------------------
    let item2 = econ
        .admin()
        .mint_item(
            &ctx,
            &realm,
            &tpl,
            &seller,
            None,
            &bag,
            1,
            BindingPolicy::Unbound,
            json!({"edition": "second"}),
            &IdempotencyKey::new("mint_hot_2").unwrap(),
        )
        .await
        .unwrap();
    let listing2 = econ
        .player()
        .create_auction(
            &PostAuctionRequest {
                realm_id: realm.clone(),
                seller_account_id: seller.clone(),
                seller_character_id: None,
                instance_id: item2.instance_id,
                valuation_bucket: Some("mythic".to_string()),
                currency_id: gold.clone(),
                starting_bid: 100,
                min_increment: 10,
                buyout_price: None,
                listing_deposit: 20,
                deposit_spend_priority: SpendPriority::SoonestExpiringFirst,
                tax_bps: 500,
                extend_on_late_bid_secs: 60,
                expires_at: Utc::now() + Duration::hours(1),
            },
            &IdempotencyKey::new("post_hot_2").unwrap(),
        )
        .await
        .unwrap();

    let barrier2 = Arc::new(Barrier::new(BUYER_COUNT));
    let bid_wins = Arc::new(AtomicUsize::new(0));
    let bid_outbid = Arc::new(AtomicUsize::new(0));
    let wall_start2 = Instant::now();
    let mut handles2 = Vec::with_capacity(BUYER_COUNT);

    for (i, buyer) in buyers.iter().cloned().enumerate() {
        let e = econ.clone();
        let r = realm.clone();
        let b = bag.clone();
        let bar = barrier2.clone();
        let bw = bid_wins.clone();
        let bo = bid_outbid.clone();
        let lid = listing2.listing_id;
        let bid_amount = 100 + (i as i64 + 1) * 20;
        handles2.push(tokio::spawn(async move {
            bar.wait().await;
            let op_start = Instant::now();
            let res = e
                .player()
                .place_bid(
                    &r,
                    lid,
                    &buyer,
                    None,
                    &b,
                    bid_amount,
                    SpendPriority::SoonestExpiringFirst,
                    &IdempotencyKey::new(format!("hot_bid_{i}")).unwrap(),
                )
                .await;
            let ms = op_start.elapsed().as_secs_f64() * 1000.0;
            match res {
                Ok(_) => {
                    bw.fetch_add(1, Ordering::SeqCst);
                }
                Err(EconomyError::BidTooLow { .. }) => {
                    bo.fetch_add(1, Ordering::SeqCst);
                }
                Err(other) => panic!("unexpected bid hotspot error: {other:?}"),
            }
            ms
        }));
    }

    let mut bid_latencies = Vec::with_capacity(BUYER_COUNT);
    for h in handles2 {
        bid_latencies.push(h.await.unwrap());
    }
    let bid_wall_ms = wall_start2.elapsed().as_secs_f64() * 1000.0;
    bid_latencies.sort_by(f64::total_cmp);

    println!(
        "[Hotspot 2: 100 Concurrent Escalating Bids] wall={bid_wall_ms:.1}ms throughput={:.1} ops/s p50={:.1}ms p95={:.1}ms p99={:.1}ms accepted={} outbid_rejects={}",
        BUYER_COUNT as f64 / (bid_wall_ms / 1000.0),
        percentile(&bid_latencies, 0.50),
        percentile(&bid_latencies, 0.95),
        percentile(&bid_latencies, 0.99),
        bid_wins.load(Ordering::SeqCst),
        bid_outbid.load(Ordering::SeqCst)
    );

    // Verify 100% global invariants after maximum hotspot contention!
    let report = econ.admin().verify_invariants().await.unwrap();
    assert!(
        report.is_ok(),
        "invariant violations after hotspot benchmark: {:?}",
        report.violations
    );
    println!(
        "[Invariants Verified] items={} accounts={} ledger_entries={} auctions={} violations=0",
        report.items_checked,
        report.accounts_checked,
        report.ledger_entries_checked,
        report.auctions_checked
    );

    let _ = trademaster_pg::stmt::query(&format!("DROP SCHEMA IF EXISTS {schema} CASCADE"))
        .execute(econ.pool())
        .await;
}
