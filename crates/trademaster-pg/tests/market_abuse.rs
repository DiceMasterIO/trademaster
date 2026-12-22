//! Ways to abuse the market that must not pay off: turning expiring currency into permanent
//! currency, using a prepared token twice, and holding a stranger's payout with fake listings.
#![allow(clippy::unwrap_used, clippy::expect_used)]

mod common;

use common::market::*;
use common::*;

const DEFAULT: SpendPriority = SpendPriority::SoonestExpiringFirst;
const PROMO: CurrencyBucket = CurrencyBucket::PromoExpiring;

/// `(bucket, seconds until it expires, balance)` of every bucket holding money of `who`.
async fn wallet(w: &World, who: &str) -> Vec<(String, Option<i64>, i64)> {
    let rows: Vec<(String, Option<DateTime<Utc>>, i64)> = stmt::query_as(&w.econ.sql(
        "SELECT c.bucket, c.expires_at, c.balance FROM {{S}}.currency_accounts c \
         JOIN {{S}}.subject_identities s ON s.subject_id::TEXT = c.account_id \
         WHERE s.external_account_id = $1 AND c.balance <> 0 ORDER BY 2, 1",
    ))
    .bind(who)
    .fetch_all(w.econ.pool())
    .await
    .unwrap();
    rows.into_iter()
        .map(|(bucket, at, balance)| (bucket, at.map(|t| (t - w.now()).num_seconds()), balance))
        .collect()
}

fn promo(seconds: i64, balance: i64) -> Vec<(String, Option<i64>, i64)> {
    vec![("promo_expiring".to_string(), Some(seconds), balance)]
}

async fn grant_promo(w: &World, who: &str, seconds: i64, amount: i64) {
    let until = w.now() + Duration::seconds(seconds);
    grant_bucket(&w.econ, who, PROMO, Some(until), amount).await;
}

async fn sweep_auctions(w: &World) -> usize {
    w.econ.sweeper().sweep_expired_auctions(10).await.unwrap()
}

async fn release_payouts(w: &World) -> usize {
    w.econ
        .sweeper()
        .sweep_due_auction_payouts(10)
        .await
        .unwrap()
}

// ---- Expiring currency stays expiring ----

#[tokio::test(flavor = "multi_thread")]
async fn a_late_sweep_does_not_turn_expiring_currency_into_permanent() {
    let url = require_db!();
    let w = World::new(&url, "abl").await;
    // One bucket outlives the one hour auction by barely another hour, the other by five.
    grant_promo(&w, "mule1", 2 * 3_600 + 1, 1_000).await;
    grant_promo(&w, "mule2", 6 * 3_600, 1_000).await;
    for (seller, buyer) in [("s1", "mule1"), ("s2", "mule2")] {
        let l = w.list(seller, |_| {}).await;
        bid(&w.econ, l.listing_id, buyer, 1_000).await.unwrap();
    }
    w.clock.advance(Duration::hours(8));
    assert_eq!(sweep_auctions(&w).await, 2);
    assert_eq!(wallet(&w, "s1").await, promo(3_601, 1_000));
    assert_eq!(wallet(&w, "s2").await, promo(5 * 3_600, 1_000));
    transfer(&w.econ, "s1", "friend", 400).await.unwrap();
    w.clock.advance(Duration::seconds(3_601));
    assert_eq!(balance(&w.econ, "s1").await, 0);
    assert_eq!(balance(&w.econ, "friend").await, 0);
    assert_eq!(balance(&w.econ, "s2").await, 1_000);
    w.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_sale_settled_in_time_keeps_the_expiry_of_the_money() {
    let url = require_db!();
    let w = World::new(&url, "abt").await;
    grant_promo(&w, "buyer", 3 * 3_600, 300).await;
    let sold = w.list("s1", |r| r.buyout_price = Some(100)).await;
    w.buyout(sold.listing_id, "buyer").await.unwrap();
    assert_eq!(wallet(&w, "s1").await, promo(3 * 3_600, 100));
    let swept = w.list("s2", |_| {}).await;
    bid(&w.econ, swept.listing_id, "buyer", 100).await.unwrap();
    w.clock.advance(Duration::hours(2));
    assert_eq!(sweep_auctions(&w).await, 1);
    assert_eq!(wallet(&w, "s2").await, promo(3_600, 100));
    w.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_screening_hold_only_stops_the_clock_of_expiring_currency() {
    let url = require_db!();
    let w = World::new(&url, "abh").await;
    for i in 0..3 {
        w.list(&format!("h{i}"), |r| {
            r.starting_bid = 1;
            r.buyout_price = Some(1);
        })
        .await;
    }
    grant_promo(&w, "mule", 3_600, 1_000).await;
    let l = w.list("main", |r| r.buyout_price = Some(1_000)).await;
    let sale = w.buyout(l.listing_id, "mule").await.unwrap();
    assert_eq!(sale.payout_hold_reasons, [PayoutHoldReason::OrderBookSkip]);
    w.clock.advance(Duration::hours(25));
    assert_eq!(release_payouts(&w).await, 1);
    assert_eq!(wallet(&w, "main").await, promo(3_600, 1_000));
    w.clock.advance(Duration::hours(1));
    assert_eq!(balance(&w.econ, "main").await, 0);
    w.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_review_window_only_stops_the_clock_of_expiring_currency() {
    let url = require_db!();
    let mut cfg = config("abr");
    cfg.auction_payout_review_window = Duration::hours(2);
    let w = World::with(&url, cfg).await;
    grant_promo(&w, "short", 1_800, 100).await;
    grant_promo(&w, "long", 48 * 3_600, 100).await;
    grant(&w.econ, "free", 100).await.unwrap();
    for (seller, buyer) in [("s1", "short"), ("s2", "long"), ("s3", "free")] {
        let l = w.list(seller, |r| r.buyout_price = Some(100)).await;
        w.buyout(l.listing_id, buyer).await.unwrap();
    }
    w.clock.advance(Duration::hours(2));
    assert_eq!(release_payouts(&w).await, 3);
    assert_eq!(wallet(&w, "s1").await, promo(1_800, 100));
    // Also money that did not expire in the meantime gets back the time it was held.
    assert_eq!(wallet(&w, "s2").await, promo(48 * 3_600, 100));
    assert_eq!(wallet(&w, "s3").await, [("free".to_string(), None, 100)]);
    w.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_pause_that_outlasts_the_money_does_not_make_it_permanent() {
    let url = require_db!();
    let w = World::new(&url, "abp").await;
    grant_promo(&w, "mule", 2 * 3_600, 100).await;
    let l = w.list("main", |_| {}).await;
    bid(&w.econ, l.listing_id, "mule", 100).await.unwrap();
    w.pause_auctions(true).await;
    w.clock.advance(Duration::hours(72));
    w.pause_auctions(false).await;
    w.clock.advance(Duration::hours(1));
    assert_eq!(sweep_auctions(&w).await, 1);
    assert_eq!(wallet(&w, "main").await, promo(3_600, 100));
    w.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_late_sweep_followed_by_a_hold_does_not_make_money_permanent_and_rolls_back() {
    let url = require_db!();
    let w = World::new(&url, "abc").await;
    grant_promo(&w, "mule", 2 * 3_600, 100).await;
    let l = w.list("main", |_| {}).await;
    w.econ
        .admin()
        .set_auction_payout_hold(&admin(), &realm(), l.listing_id, w.in_hours(10))
        .await
        .unwrap();
    bid(&w.econ, l.listing_id, "mule", 100).await.unwrap();
    w.clock.advance(Duration::hours(5));
    assert_eq!(sweep_auctions(&w).await, 1);
    w.clock.advance(Duration::hours(6));
    assert_eq!(release_payouts(&w).await, 1);
    assert_eq!(wallet(&w, "main").await, promo(3_600, 100));

    let sale: Uuid = stmt::query_scalar(
        &w.econ
            .sql("SELECT tx_id FROM {{S}}.economy_event_log WHERE event_type = 'AuctionExpired'"),
    )
    .fetch_one(w.econ.pool())
    .await
    .unwrap();
    let tx = TxId::from_uuid(sale);
    w.econ
        .admin()
        .rollback_tx(&admin(), &realm(), tx, RollbackMode::Strict, &key())
        .await
        .unwrap();
    assert!(wallet(&w, "main").await.is_empty());
    assert_eq!(wallet(&w, "mule").await, promo(-9 * 3_600, 100));
    w.finish().await;
}

// ---- Money the engine keeps back does not run down ----

#[tokio::test(flavor = "multi_thread")]
async fn expiring_currency_cannot_be_renewed_by_selling_it_back_and_forth() {
    let url = require_db!();
    let w = World::new(&url, "abcy").await;
    grant_promo(&w, "a", 4 * 3_600, 1_000).await;
    let started = w.now();
    let (mut buyer, mut seller) = ("a", "b");
    let mut sales = 0;
    // Every listing ends as late as the money may be bid and is swept half a minute late.
    'cycles: for _ in 0..20 {
        let Some((_, Some(left), _)) = wallet(&w, buyer).await.first().cloned() else {
            break;
        };
        for margin in [1, 3_600] {
            if left <= margin {
                continue;
            }
            let end = w.now() + Duration::seconds(left - margin);
            let l = w.list(seller, |r| r.expires_at = end).await;
            if bid(&w.econ, l.listing_id, buyer, 1_000).await.is_ok() {
                w.clock.advance(end - w.now() + Duration::seconds(30));
                assert_eq!(sweep_auctions(&w).await, 1);
                sales += 1;
                (buyer, seller) = (seller, buyer);
                continue 'cycles;
            }
        }
        break;
    }
    assert!(sales >= 1, "currency with an hour to spare can be bid");
    // Four hours of its own, and the half minutes the engine was late.
    let end = started + Duration::hours(4) + Duration::seconds(30 * sales);
    if w.now() < end {
        w.clock.advance(end - w.now());
    }
    for who in ["a", "b"] {
        assert_eq!(balance(&w.econ, who).await, 0, "after {sales} sales");
    }
    w.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_bid_needs_money_that_outlives_the_deadline_by_an_hour() {
    let url = require_db!();
    let w = World::new(&url, "abhour").await;
    let l = w
        .list("seller", |r| r.extend_on_late_bid_secs = 7_200)
        .await;
    // The bid itself moves the deadline to two hours from now.
    for (who, seconds, accepted) in [("short", 3 * 3_600 - 1, false), ("just", 3 * 3_600, true)] {
        grant_promo(&w, who, seconds, 100).await;
        let placed = bid(&w.econ, l.listing_id, who, 100).await;
        assert_eq!(placed.is_ok(), accepted, "{who}: {placed:?}");
    }
    w.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_pause_extends_the_money_in_bids_and_deposits_like_the_listing() {
    let url = require_db!();
    let w = World::new(&url, "abpx").await;
    for who in ["bidder", "seller"] {
        grant_promo(&w, who, 5 * 3_600, 100).await;
        grant_promo(&w, who, 6 * 3_600, 100).await;
    }
    grant(&w.econ, "rival", 1_000).await.unwrap();
    grant(&w.econ, "buyer", 1_000).await.unwrap();
    // The deposit and the bid each take both buckets, which lie exactly one pause apart.
    let l = w
        .list("seller", |r| {
            r.listing_deposit = 150;
            r.buyout_price = Some(900);
        })
        .await;
    bid(&w.econ, l.listing_id, "bidder", 150).await.unwrap();
    for _ in 0..2 {
        w.pause_auctions(true).await;
        w.clock.advance(Duration::minutes(30));
        w.pause_auctions(false).await;
    }
    let report = w.econ.admin().verify_invariants().await.unwrap();
    assert!(report.is_ok(), "{:?}", report.violations);

    // Outbid: the money has as long to live as when the pauses began, while what stayed in the
    // wallet ran down.
    bid(&w.econ, l.listing_id, "rival", 200).await.unwrap();
    let expiring = |seconds, amount| ("promo_expiring".to_string(), Some(seconds), amount);
    let expected = vec![expiring(5 * 3_600, 150), expiring(6 * 3_600, 50)];
    // 50 stayed behind in the six hour bucket, which now has five hours left.
    assert_eq!(wallet(&w, "bidder").await, expected);
    w.buyout(l.listing_id, "buyer").await.unwrap();
    let seller = wallet(&w, "seller").await;
    assert_eq!(seller[..2], expected[..], "{seller:?}");
    w.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_bid_that_outlasts_a_long_pause_is_returned_usable() {
    let url = require_db!();
    let w = World::new(&url, "abpl").await;
    grant_promo(&w, "a", 5 * 3_600, 1_000).await;
    grant(&w.econ, "c", 5_000).await.unwrap();
    let l = w.list("s", |_| {}).await;
    bid(&w.econ, l.listing_id, "a", 1_000).await.unwrap();
    w.pause_auctions(true).await;
    w.clock.advance(Duration::hours(12));
    w.pause_auctions(false).await;
    bid(&w.econ, l.listing_id, "c", 2_000).await.unwrap();
    assert_eq!(wallet(&w, "a").await, promo(5 * 3_600, 1_000));
    w.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn being_outbid_does_not_stop_the_clock() {
    let url = require_db!();
    let w = World::new(&url, "abob").await;
    grant_promo(&w, "a", 5 * 3_600, 100).await;
    grant(&w.econ, "c", 500).await.unwrap();
    let l = w.list("s", |r| r.expires_at += Duration::hours(2)).await;
    bid(&w.econ, l.listing_id, "a", 100).await.unwrap();
    w.clock.advance(Duration::hours(2));
    bid(&w.econ, l.listing_id, "c", 200).await.unwrap();
    assert_eq!(wallet(&w, "a").await, promo(3 * 3_600, 100));
    w.finish().await;
}

async fn sale_of(w: &World, listing: ListingId) -> TxId {
    let tx: Uuid = stmt::query_scalar(&w.econ.sql(
        "SELECT tx_id FROM {{S}}.economy_event_log \
         WHERE event_type IN ('AuctionBuyout', 'AuctionExpired') \
           AND state_after->'listing'->>'listing_id' = $1",
    ))
    .bind(listing.to_string())
    .fetch_one(w.econ.pool())
    .await
    .unwrap();
    TxId::from_uuid(tx)
}

async fn reverse(w: &World, listing: ListingId, mode: RollbackMode) -> RollbackReport {
    let tx = sale_of(w, listing).await;
    let adm = w.econ.admin();
    adm.rollback_tx(&admin(), &realm(), tx, mode, &key())
        .await
        .unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn reversing_a_held_sale_gives_the_buyer_the_time_it_was_held() {
    let url = require_db!();
    let mut cfg = config("abrh");
    cfg.auction_payout_review_window = Duration::hours(24);
    let w = World::with(&url, cfg).await;
    grant_promo(&w, "buyer", 2 * 3_600, 1_000).await;
    let l = w
        .list("seller", |r| {
            r.buyout_price = Some(1_000);
            r.tax_bps = 1_000;
        })
        .await;
    w.buyout(l.listing_id, "buyer").await.unwrap();
    w.clock.advance(Duration::hours(20));
    let dry = reverse(&w, l.listing_id, RollbackMode::DryRun).await;
    assert!(dry.blocking_reasons.is_empty(), "{dry:?}");
    assert!(
        reverse(&w, l.listing_id, RollbackMode::Strict)
            .await
            .executed
    );
    assert_eq!(wallet(&w, "buyer").await, promo(2 * 3_600, 1_000));
    w.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn reversing_a_paid_sale_says_when_the_buyer_gets_only_expired_money() {
    let url = require_db!();
    let w = World::new(&url, "abrw").await;
    grant_promo(&w, "buyer", 2 * 3_600, 60).await;
    grant(&w.econ, "buyer", 40).await.unwrap();
    grant(&w.econ, "seller", 100).await.unwrap();
    let l = w.list("seller", |r| r.buyout_price = Some(100)).await;
    w.buyout(l.listing_id, "buyer").await.unwrap();
    let early = reverse(&w, l.listing_id, RollbackMode::DryRun).await;
    assert_eq!(early.warnings, Vec::<String>::new());
    w.clock.advance(Duration::hours(3));
    let dry = reverse(&w, l.listing_id, RollbackMode::DryRun).await;
    assert!(
        dry.blocking_reasons.is_empty(),
        "a warning never blocks: {dry:?}"
    );
    let done = reverse(&w, l.listing_id, RollbackMode::Strict).await;
    assert!(done.executed);
    assert_eq!(done.warnings.len(), 1, "{:?}", done.warnings);
    assert!(done.warnings[0].starts_with("60 go back to"));
    assert_eq!(dry.warnings, done.warnings);
    let expected = [
        ("promo_expiring".to_string(), Some(-3_600), 60),
        ("free".to_string(), None, 40),
    ];
    assert_eq!(wallet(&w, "buyer").await, expected);
    w.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn the_audit_notices_escrow_that_could_not_be_returned() {
    let url = require_db!();
    let w = World::new(&url, "abau").await;
    grant_promo(&w, "a", 9 * 3_600, 500).await;
    let l = w.list("s", |_| {}).await;
    bid(&w.econ, l.listing_id, "a", 100).await.unwrap();
    let trade = w.open("a", "b", Duration::hours(1)).await.unwrap();
    w.offer(trade.trade_id, "a", 50, DEFAULT).await.unwrap();
    let audit = async || w.econ.admin().verify_invariants().await.unwrap();
    assert!(audit().await.is_ok());
    let kind = "escrow_leg_mismatch";
    for (damage, violations) in [
        (
            "UPDATE {{S}}.auction_escrow_legs SET amount = amount + 1",
            1,
        ),
        (
            "UPDATE {{S}}.trade_currency_escrow_legs SET amount = amount - 1",
            2,
        ),
        (
            "UPDATE {{S}}.auction_escrow_legs SET expires_at = expires_at + interval '1 hour'",
            3,
        ),
        (
            "UPDATE {{S}}.trade_currency_escrow_legs SET source_account_key = 'player:gone'",
            4,
        ),
    ] {
        exec(&w.econ, damage).await.unwrap();
        let report = audit().await;
        assert_eq!(report.violation_counts[kind], violations, "{damage}");
        assert_eq!(report.violations.len() as u64, violations);
    }
    drop_schema(&w.econ).await;
}

// ---- Prepared tokens work once ----

fn assert_token_refused<T>(result: Result<T>) {
    match result.map(|_| ()) {
        Err(EconomyError::InvalidInput { field, .. }) if field == "token" => {}
        other => panic!("expected the token to be refused, got {other:?}"),
    }
}

fn fee_craft(who: &str) -> CraftRequest {
    CraftRequest {
        realm_id: realm(),
        account_id: account(who),
        character_id: None,
        recipe_id: "ring".to_string(),
        inputs: vec![],
        catalysts: vec![],
        currency_fees: vec![CraftCurrencyFee {
            currency_id: gold(),
            amount: 10,
            priority: DEFAULT,
        }],
        outputs: vec![CraftOutputSpec {
            template_id: TemplateId::new("ring").unwrap(),
            quantity: 1,
            binding_policy: BindingPolicy::Unbound,
            container_id: bag(),
            metadata: json!({}),
        }],
        rng_seed: None,
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_craft_token_commits_once_and_replays_under_its_key() {
    let url = require_db!();
    let w = World::new(&url, "abk").await;
    grant(&w.econ, "a", 100).await.unwrap();
    let p = w.econ.player();
    let token = p.prepare_craft(fee_craft("a")).await.unwrap();
    let k = key();
    let first = p.commit_prepared_craft(&token, &k).await.unwrap();
    for _ in 0..3 {
        assert_token_refused(p.commit_prepared_craft(&token, &key()).await);
    }
    assert_eq!(p.commit_prepared_craft(&token, &k).await.unwrap(), first);
    assert_eq!(balance(&w.econ, "a").await, 90);
    let other = p.prepare_craft(fee_craft("a")).await.unwrap();
    p.commit_prepared_craft(&other, &key()).await.unwrap();

    // Used tokens are forgotten once they could no longer be committed anyway.
    let used = "SELECT count(*) FROM {{S}}.used_prepared_tokens";
    let pruned = async || {
        let report = w.econ.sweeper().maintain_singleton().await.unwrap();
        assert!(report.step_errors.is_empty(), "{:?}", report.step_errors);
        report.used_tokens_pruned
    };
    assert_eq!(pruned().await, 0);
    assert_eq!(count(&w.econ, used).await, 2);
    w.clock.advance(Duration::minutes(62));
    let err = p.commit_prepared_craft(&token, &key()).await.unwrap_err();
    assert_eq!(err.code(), "PreparedTokenExpired");
    assert_eq!(pruned().await, 2);
    assert_eq!(p.commit_prepared_craft(&token, &k).await.unwrap(), first);
    w.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn transfer_trade_and_buyout_tokens_commit_once() {
    let url = require_db!();
    let w = World::new(&url, "abk3").await;
    grant(&w.econ, "a", 500).await.unwrap();
    let p = w.econ.player();
    let (r, a) = (realm(), account("a"));

    let item = mint(&w.econ, "a").await;
    let token = p
        .prepare_transfer_item(&r, &a, item.instance_id, &account("b"), None, &bag())
        .await
        .unwrap();
    p.commit_prepared_transfer(&token, &key()).await.unwrap();
    assert_token_refused(p.commit_prepared_transfer(&token, &key()).await);

    let trade = w.open("a", "b", Duration::hours(1)).await.unwrap();
    for who in ["a", "b"] {
        p.confirm_trade(&r, &account(who), trade.trade_id, 1, &key())
            .await
            .unwrap();
    }
    let token = p.prepare_trade_commit(&r, trade.trade_id, 1).await.unwrap();
    p.commit_prepared_trade(&a, &token, &key()).await.unwrap();
    assert_token_refused(p.commit_prepared_trade(&a, &token, &key()).await);

    let l = w.list("seller", |r| r.buyout_price = Some(100)).await;
    let token = p
        .prepare_auction_buyout(&r, l.listing_id, a.clone(), None, bag())
        .await
        .unwrap();
    p.commit_prepared_auction_buyout(&token, DEFAULT, &key())
        .await
        .unwrap();
    assert_token_refused(
        p.commit_prepared_auction_buyout(&token, DEFAULT, &key())
            .await,
    );
    w.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_token_survives_a_commit_that_failed() {
    let url = require_db!();
    let w = World::new(&url, "abf").await;
    let p = w.econ.player();
    let token = p.prepare_craft(fee_craft("a")).await.unwrap();
    let err = p.commit_prepared_craft(&token, &key()).await.unwrap_err();
    assert_eq!(err.code(), "InsufficientFunds");
    grant(&w.econ, "a", 10).await.unwrap();
    p.commit_prepared_craft(&token, &key()).await.unwrap();
    w.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn one_token_committed_from_many_requests_at_once_works_once() {
    let url = require_db!();
    let w = Arc::new(World::new(&url, "abn").await);
    grant(&w.econ, "a", 1_000).await.unwrap();
    let token = Arc::new(w.econ.player().prepare_craft(fee_craft("a")).await.unwrap());
    let barrier = Arc::new(tokio::sync::Barrier::new(8));
    let mut tasks = tokio::task::JoinSet::new();
    for _ in 0..8 {
        let (w, token, barrier) = (w.clone(), token.clone(), barrier.clone());
        tasks.spawn(async move {
            barrier.wait().await;
            w.econ.player().commit_prepared_craft(&token, &key()).await
        });
    }
    let mut won = 0;
    while let Some(done) = tasks.join_next().await {
        match done.unwrap() {
            Ok(_) => won += 1,
            err => assert_token_refused(err),
        }
    }
    assert_eq!(won, 1);
    assert_eq!(balance(&w.econ, "a").await, 990);
    Arc::into_inner(w).unwrap().finish().await;
}

// ---- Fake listings cannot hold a stranger's payout ----

#[tokio::test(flavor = "multi_thread")]
async fn only_offers_the_buyer_could_have_taken_count_against_a_sale() {
    let url = require_db!();
    let w = World::new(&url, "abo").await;
    grant(&w.econ, "buyer", 10_000).await.unwrap();
    grant(&w.econ, "rival", 10_000).await.unwrap();
    let sell = async || {
        let l = w.list("seller", |r| r.buyout_price = Some(1_000)).await;
        let sale = w.buyout(l.listing_id, "buyer").await.unwrap();
        let recorded: (i32, Option<i64>, i64, bool) = stmt::query_as(&w.econ.sql(
            "SELECT h.cheaper_active_count, h.min_active_market_price, \
                    (e.state_after->>'cheaper_active_count')::BIGINT, \
                    h.min_active_market_price IS NOT DISTINCT FROM \
                        (e.state_after->>'min_active_market_price')::BIGINT \
             FROM {{S}}.auction_sales_history h JOIN {{S}}.economy_event_log e \
               ON e.event_type = 'AuctionBuyout' \
              AND e.state_after->'listing'->>'listing_id' = h.listing_id::TEXT \
             WHERE h.listing_id = $1",
        ))
        .bind(l.listing_id.as_uuid())
        .fetch_one(w.econ.pool())
        .await
        .unwrap();
        assert_eq!(i64::from(recorded.0), recorded.2);
        assert!(recorded.3);
        (sale.payout_held, recorded.0, recorded.1)
    };

    // The seller's own offers, the buyer's own, and bait without a price to buy at.
    for who in ["seller", "buyer"] {
        for _ in 0..4 {
            w.list(who, |r| {
                r.starting_bid = 1;
                r.buyout_price = Some(1);
            })
            .await;
        }
    }
    for i in 0..4 {
        w.list(&format!("bait{i}"), |r| r.starting_bid = 1).await;
    }
    assert_eq!(sell().await, (false, 0, None));

    // Many offers of one stranger count once.
    for _ in 0..4 {
        w.list("griefer", |r| r.buyout_price = Some(100)).await;
    }
    assert_eq!(sell().await, (false, 1, Some(100)));

    // An offer that was already outbid can no longer be bought out.
    w.list("h1", |r| r.buyout_price = Some(100)).await;
    let outbid = w.list("h2", |r| r.buyout_price = Some(100)).await;
    bid(&w.econ, outbid.listing_id, "rival", 500).await.unwrap();
    assert_eq!(sell().await, (false, 2, Some(100)));

    w.list("h3", |r| r.buyout_price = Some(150)).await;
    assert_eq!(sell().await, (true, 3, Some(100)));
    w.finish().await;
}
