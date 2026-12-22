//! Criterion micro-benchmarks for the pure Sans-I/O `trademaster-domain` engine.
#![allow(clippy::unwrap_used, clippy::expect_used, missing_docs)]

use chrono::{DateTime, Duration, Utc};
use criterion::{Criterion, criterion_group, criterion_main};
use serde_json::json;
use std::hint::black_box;
use std::sync::Arc;
use trademaster_domain::memory::{MemoryConfig, MemoryEngine};
use trademaster_domain::{
    AccountId, AdminContext, BindingPolicy, ContainerId, CraftCurrencyFee, CraftItemInput,
    CraftOutputSpec, CraftRequest, CurrencyBucket, CurrencyId, IdempotencyKey, OperatorId,
    PostAuctionRequest, RealmId, SpendPriority, TemplateId, VirtualClock,
};

fn t0() -> DateTime<Utc> {
    DateTime::parse_from_rfc3339("2026-12-20T12:00:00Z")
        .unwrap()
        .with_timezone(&Utc)
}

fn bench_currency_transfer(c: &mut Criterion) {
    let clock = Arc::new(VirtualClock::new(t0()));
    let mut eng = MemoryEngine::new(clock, MemoryConfig::default());
    let realm = RealmId::new("bench-realm").unwrap();
    let alice = AccountId::new("alice").unwrap();
    let bob = AccountId::new("bob").unwrap();
    let gold = CurrencyId::new("gold").unwrap();
    let ctx = AdminContext::new(OperatorId::new("gm").unwrap(), "bench").unwrap();
    eng.admin()
        .grant_currency(
            &ctx,
            &realm,
            &alice,
            None,
            &gold,
            CurrencyBucket::Free,
            None,
            1_000_000_000,
            &IdempotencyKey::new("seed_a").unwrap(),
        )
        .unwrap();
    eng.admin()
        .grant_currency(
            &ctx,
            &realm,
            &bob,
            None,
            &gold,
            CurrencyBucket::Free,
            None,
            1_000_000_000,
            &IdempotencyKey::new("seed_b").unwrap(),
        )
        .unwrap();

    let mut seq = 0u64;
    c.bench_function("domain_currency_transfer", |b| {
        b.iter(|| {
            seq += 1;
            let (from, to) = if seq.is_multiple_of(2) {
                (&alice, &bob)
            } else {
                (&bob, &alice)
            };
            let key = IdempotencyKey::new(format!("tx_{seq}")).unwrap();
            let res = eng
                .player()
                .transfer_currency(
                    &realm,
                    from,
                    None,
                    to,
                    None,
                    &gold,
                    10,
                    SpendPriority::SoonestExpiringFirst,
                    &key,
                )
                .unwrap();
            black_box(res);
        });
    });
}

fn bench_multi_stack_craft(c: &mut Criterion) {
    let clock = Arc::new(VirtualClock::new(t0()));
    let mut eng = MemoryEngine::new(clock, MemoryConfig::default());
    let realm = RealmId::new("bench-craft").unwrap();
    let smith = AccountId::new("smith").unwrap();
    let gold = CurrencyId::new("gold").unwrap();
    let bag = ContainerId::new("bag").unwrap();
    let ore_tpl = TemplateId::new("iron_ore").unwrap();
    let bar_tpl = TemplateId::new("iron_bar").unwrap();
    let ctx = AdminContext::new(OperatorId::new("gm").unwrap(), "bench").unwrap();

    eng.admin()
        .grant_currency(
            &ctx,
            &realm,
            &smith,
            None,
            &gold,
            CurrencyBucket::Free,
            None,
            1_000_000_000,
            &IdempotencyKey::new("seed_gold").unwrap(),
        )
        .unwrap();
    let ore = eng
        .admin()
        .mint_item(
            &ctx,
            &realm,
            ore_tpl.clone(),
            smith.clone(),
            None,
            bag.clone(),
            1_000_000_000,
            BindingPolicy::Unbound,
            json!({}),
            &IdempotencyKey::new("seed_ore").unwrap(),
        )
        .unwrap();

    let mut seq = 0u64;
    c.bench_function("domain_atomic_craft", |b| {
        b.iter(|| {
            seq += 1;
            let req = CraftRequest {
                realm_id: realm.clone(),
                account_id: smith.clone(),
                character_id: None,
                recipe_id: "smelt_bar".to_string(),
                inputs: vec![CraftItemInput {
                    template_id: ore_tpl.clone(),
                    instance_ids: vec![ore.instance_id],
                    total_quantity: 5,
                }],
                catalysts: vec![],
                currency_fees: vec![CraftCurrencyFee {
                    currency_id: gold.clone(),
                    amount: 10,
                    priority: SpendPriority::SoonestExpiringFirst,
                }],
                outputs: vec![CraftOutputSpec {
                    template_id: bar_tpl.clone(),
                    container_id: bag.clone(),
                    quantity: 1,
                    binding_policy: BindingPolicy::Unbound,
                    metadata: json!({"seq": seq}),
                }],
                rng_seed: None,
            };
            let key = IdempotencyKey::new(format!("craft_{seq}")).unwrap();
            let res = eng.player().craft(&req, &key).unwrap();
            black_box(res);
        });
    });
}

fn bench_auction_bid_and_buyout(c: &mut Criterion) {
    let clock = Arc::new(VirtualClock::new(t0()));
    let mut eng = MemoryEngine::new(clock, MemoryConfig::default());
    let realm = RealmId::new("bench-ah").unwrap();
    let seller = AccountId::new("seller").unwrap();
    let bidder = AccountId::new("bidder").unwrap();
    let buyer = AccountId::new("buyer").unwrap();
    let gold = CurrencyId::new("gold").unwrap();
    let bag = ContainerId::new("bag").unwrap();
    let tpl = TemplateId::new("relic").unwrap();
    let ctx = AdminContext::new(OperatorId::new("gm").unwrap(), "bench").unwrap();

    for acc in [&seller, &bidder, &buyer] {
        eng.admin()
            .grant_currency(
                &ctx,
                &realm,
                acc,
                None,
                &gold,
                CurrencyBucket::Free,
                None,
                1_000_000_000,
                &IdempotencyKey::new(format!("seed_{acc}")).unwrap(),
            )
            .unwrap();
    }

    let mut seq = 0u64;
    c.bench_function("domain_auction_post_bid_buyout", |b| {
        b.iter(|| {
            seq += 1;
            let item = eng
                .admin()
                .mint_item(
                    &ctx,
                    &realm,
                    tpl.clone(),
                    seller.clone(),
                    None,
                    bag.clone(),
                    1,
                    BindingPolicy::Unbound,
                    json!({}),
                    &IdempotencyKey::new(format!("m_{seq}")).unwrap(),
                )
                .unwrap();
            let listing = eng
                .player()
                .create_auction(
                    &PostAuctionRequest {
                        realm_id: realm.clone(),
                        seller_account_id: seller.clone(),
                        seller_character_id: None,
                        instance_id: item.instance_id,
                        valuation_bucket: None,
                        currency_id: gold.clone(),
                        starting_bid: 100,
                        min_increment: 10,
                        buyout_price: Some(500),
                        listing_deposit: 5,
                        deposit_spend_priority: SpendPriority::SoonestExpiringFirst,
                        tax_bps: 500,
                        extend_on_late_bid_secs: 120,
                        expires_at: t0() + Duration::hours(1),
                    },
                    &IdempotencyKey::new(format!("post_{seq}")).unwrap(),
                )
                .unwrap();
            eng.player()
                .place_bid(
                    &realm,
                    listing.listing_id,
                    &bidder,
                    None,
                    bag.clone(),
                    150,
                    SpendPriority::SoonestExpiringFirst,
                    &IdempotencyKey::new(format!("bid_{seq}")).unwrap(),
                )
                .unwrap();
            let settled = eng
                .player()
                .buyout_auction(
                    &realm,
                    listing.listing_id,
                    &buyer,
                    None,
                    bag.clone(),
                    SpendPriority::SoonestExpiringFirst,
                    &IdempotencyKey::new(format!("buy_{seq}")).unwrap(),
                )
                .unwrap();
            black_box(settled);
        });
    });
}

criterion_group!(
    benches,
    bench_currency_transfer,
    bench_multi_stack_craft,
    bench_auction_bid_and_buyout
);
criterion_main!(benches);
