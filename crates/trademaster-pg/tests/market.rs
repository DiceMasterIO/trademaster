//! Market rules on PostgreSQL: spending, trades, auctions, pauses, holds, and input limits.
#![allow(clippy::unwrap_used, clippy::expect_used)]

mod common;

use common::market::*;
use common::*;

const DEFAULT: SpendPriority = SpendPriority::SoonestExpiringFirst;

fn field_of(err: &EconomyError) -> &str {
    match err {
        EconomyError::InvalidInput { field, .. } => field,
        other => panic!("expected InvalidInput, got {other}"),
    }
}

// ---- Sweeps ----

/// Empties the escrow behind `listing`, so settling it can never succeed.
async fn poison_bid_escrow(w: &World, listing: ListingId) {
    exec(
        &w.econ,
        &format!(
            "UPDATE {{{{S}}}}.currency_accounts SET balance = 0 WHERE account_key LIKE 'escrow:%:auction_bid:{listing}:%'"
        ),
    )
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_listing_that_cannot_settle_does_not_block_the_others() {
    let url = require_db!();
    let w = World::new(&url, "swa").await;
    grant(&w.econ, "buyer", 1_000).await.unwrap();
    let bad = w.list("seller", |_| {}).await;
    let good = w
        .list("seller", |r| r.expires_at += Duration::minutes(1))
        .await;
    for l in [&bad, &good] {
        bid(&w.econ, l.listing_id, "buyer", 100).await.unwrap();
    }
    poison_bid_escrow(&w, bad.listing_id).await;

    w.clock.advance(Duration::hours(2));
    assert_eq!(
        w.econ.sweeper().sweep_expired_auctions(10).await.unwrap(),
        1
    );
    assert_eq!(w.auction(good.listing_id).await.status, AuctionStatus::Sold);
    assert_eq!(
        w.auction(bad.listing_id).await.status,
        AuctionStatus::Active
    );
    drop_schema(&w.econ).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_trade_that_cannot_expire_does_not_block_the_others() {
    let url = require_db!();
    let w = World::new(&url, "swt").await;
    let mut trades = Vec::new();
    for who in ["a", "b"] {
        grant(&w.econ, who, 50).await.unwrap();
        let t = w.open(who, "other", Duration::hours(1)).await;
        let Ok(t) = t else {
            // One pending invitation per counterparty is a separate defect.
            let t = w.open(who, "other2", Duration::hours(1)).await.unwrap();
            w.offer(t.trade_id, who, 50, DEFAULT).await.unwrap();
            trades.push(t.trade_id);
            continue;
        };
        w.offer(t.trade_id, who, 50, DEFAULT).await.unwrap();
        trades.push(t.trade_id);
    }
    exec(
        &w.econ,
        &format!(
            "UPDATE {{{{S}}}}.currency_accounts SET balance = 0 WHERE account_key LIKE 'escrow:%:trade:{}:%'",
            trades[0]
        ),
    )
    .await
    .unwrap();

    w.clock.advance(Duration::hours(2));
    assert_eq!(w.econ.sweeper().sweep_expired_trades(10).await.unwrap(), 1);
    assert_eq!(balance(&w.econ, "a").await, 0);
    assert_eq!(balance(&w.econ, "b").await, 50);
    drop_schema(&w.econ).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_payout_that_cannot_be_released_does_not_block_the_others() {
    let url = require_db!();
    let w = World::new(&url, "swp").await;
    grant(&w.econ, "buyer", 1_000).await.unwrap();
    let mut sold = Vec::new();
    for seller in ["s1", "s2"] {
        let l = w.list(seller, |r| r.buyout_price = Some(100)).await;
        w.econ
            .admin()
            .set_auction_payout_hold(&admin(), &realm(), l.listing_id, w.in_hours(5))
            .await
            .unwrap();
        w.buyout(l.listing_id, "buyer").await.unwrap();
        sold.push(l.listing_id);
    }
    exec(
        &w.econ,
        &format!(
            "UPDATE {{{{S}}}}.currency_accounts SET balance = 0 WHERE account_key LIKE 'escrow:%:auction_payout:{}:%'",
            sold[0]
        ),
    )
    .await
    .unwrap();

    w.clock.advance(Duration::hours(6));
    assert_eq!(
        w.econ
            .sweeper()
            .sweep_due_auction_payouts(10)
            .await
            .unwrap(),
        1
    );
    assert_eq!(balance(&w.econ, "s1").await, 0);
    assert_eq!(balance(&w.econ, "s2").await, 100);
    drop_schema(&w.econ).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_lock_that_cannot_be_cleared_does_not_block_the_others() {
    let url = require_db!();
    let w = World::new(&url, "swl").await;
    let mut items = Vec::new();
    for _ in 0..3 {
        let item = mint(&w.econ, "p").await;
        w.econ
            .player()
            .lock_item(
                &realm(),
                &account("p"),
                item.instance_id,
                LockKind::Mail,
                &LockRef::new("m").unwrap(),
                Some(w.in_hours(1)),
                &key(),
            )
            .await
            .unwrap();
        items.push(item);
    }
    exec(
        &w.econ,
        &format!(
            "UPDATE {{{{S}}}}.item_instances SET account_id = '' WHERE instance_id = '{}'",
            items[0].instance_id
        ),
    )
    .await
    .unwrap();
    w.clock.advance(Duration::hours(2));
    assert_eq!(w.econ.sweeper().sweep_expired_locks(10).await.unwrap(), 2);
    assert!(w.item(&items[2]).await.lock.is_none());
    drop_schema(&w.econ).await;
}

// ---- Payout holds ----

#[tokio::test(flavor = "multi_thread")]
async fn a_hold_on_a_paid_out_sale_is_an_error() {
    let url = require_db!();
    let w = World::new(&url, "hpaid").await;
    grant(&w.econ, "buyer", 100).await.unwrap();
    let l = w.list("seller", |r| r.buyout_price = Some(100)).await;
    w.buyout(l.listing_id, "buyer").await.unwrap();
    assert_eq!(balance(&w.econ, "seller").await, 100);

    let err = w
        .econ
        .admin()
        .set_auction_payout_hold(&admin(), &realm(), l.listing_id, w.in_hours(24))
        .await
        .unwrap_err();
    assert_eq!(err.code(), "InvalidAuctionState");
    assert_eq!(w.auction(l.listing_id).await.payout_hold_until, None);
    w.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_sale_far_above_cheaper_listings_is_escrowed_in_the_same_transaction() {
    let url = require_db!();
    let w = World::new(&url, "skip").await;
    grant(&w.econ, "buyer", 10_000).await.unwrap();
    for i in 0..3 {
        w.list(&format!("honest{i}"), |r| r.buyout_price = Some(100))
            .await;
    }
    let l = w.list("mule", |r| r.buyout_price = Some(500)).await;
    let sale = w.buyout(l.listing_id, "buyer").await.unwrap();
    assert!(sale.payout_held);
    assert_eq!(sale.listing.payout_status, PayoutStatus::Held);
    assert_eq!(sale.listing.payout_hold_until, Some(w.in_hours(24)));
    assert_eq!(balance(&w.econ, "mule").await, 0);

    w.clock.advance(Duration::hours(24));
    assert_eq!(
        w.econ
            .sweeper()
            .sweep_due_auction_payouts(10)
            .await
            .unwrap(),
        1
    );
    assert_eq!(balance(&w.econ, "mule").await, 500);
    w.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn the_longest_of_review_window_screening_and_operator_hold_applies() {
    let url = require_db!();
    let mut cfg = config("hmax");
    cfg.auction_payout_review_window = Duration::hours(48);
    let w = World::with(&url, cfg).await;
    grant(&w.econ, "buyer", 10_000).await.unwrap();
    for i in 0..3 {
        w.list(&format!("honest{i}"), |r| r.buyout_price = Some(100))
            .await;
    }
    for (operator_hold, expected) in [(None, 48), (Some(24), 48), (Some(24 * 30), 24 * 30)] {
        let l = w.list("mule", |r| r.buyout_price = Some(500)).await;
        if let Some(hours) = operator_hold {
            w.econ
                .admin()
                .set_auction_payout_hold(&admin(), &realm(), l.listing_id, w.in_hours(hours))
                .await
                .unwrap();
        }
        let sale = w.buyout(l.listing_id, "buyer").await.unwrap();
        assert!(sale.payout_held);
        assert_eq!(sale.listing.payout_hold_until, Some(w.in_hours(expected)));
        assert_eq!(
            w.auction(l.listing_id).await.payout_hold_until,
            Some(w.in_hours(expected))
        );
    }
    w.finish().await;
}

// ---- Expiring currency ----

#[tokio::test(flavor = "multi_thread")]
async fn currency_that_would_expire_in_escrow_cannot_fund_bids_deposits_or_offers() {
    let url = require_db!();
    let w = World::new(&url, "promo").await;
    for who in ["p", "seller"] {
        let promo = CurrencyBucket::PromoExpiring;
        grant_bucket(&w.econ, who, promo, Some(w.in_hours(1)), 1_000).await;
    }
    let listing = w
        .list("other", |r| r.expires_at += Duration::hours(23))
        .await;
    let err = bid(&w.econ, listing.listing_id, "p", 100)
        .await
        .unwrap_err();
    assert_eq!(err.code(), "InsufficientFunds");

    let item = mint(&w.econ, "seller").await;
    let mut request = w.listing("seller", &item);
    request.listing_deposit = 10;
    request.expires_at += Duration::hours(1);
    let err = w.post(&request).await.unwrap_err();
    assert_eq!(err.code(), "InsufficientFunds");

    let trade = w.open("p", "q", Duration::hours(2)).await.unwrap();
    let err = w.offer(trade.trade_id, "p", 10, DEFAULT).await.unwrap_err();
    assert_eq!(err.code(), "InsufficientFunds");
    w.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_bid_must_be_funded_past_the_soft_close_extension_it_causes() {
    let url = require_db!();
    let w = World::new(&url, "promosoft").await;
    let listing = w
        .list("seller", |r| r.extend_on_late_bid_secs = 7_200)
        .await;
    let promo = CurrencyBucket::PromoExpiring;
    grant_bucket(
        &w.econ,
        "p",
        promo,
        Some(w.now() + Duration::minutes(90)),
        500,
    )
    .await;
    let err = bid(&w.econ, listing.listing_id, "p", 100)
        .await
        .unwrap_err();
    assert_eq!(err.code(), "InsufficientFunds");
    w.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn proceeds_settled_after_their_bucket_expired_are_still_worth_something() {
    let url = require_db!();
    let w = World::new(&url, "late").await;
    let promo = CurrencyBucket::PromoExpiring;
    grant_bucket(&w.econ, "buyer", promo, Some(w.in_hours(3)), 300).await;

    // A late sweep, and a hold that outlasts the bucket.
    let late = w.list("late", |_| {}).await;
    let held = w.list("held", |_| {}).await;
    w.econ
        .admin()
        .set_auction_payout_hold(&admin(), &realm(), held.listing_id, w.in_hours(5))
        .await
        .unwrap();
    for l in [&late, &held] {
        bid(&w.econ, l.listing_id, "buyer", 100).await.unwrap();
    }
    w.clock.advance(Duration::hours(4));
    assert_eq!(
        w.econ.sweeper().sweep_expired_auctions(10).await.unwrap(),
        2
    );
    assert_eq!(balance(&w.econ, "late").await, 100);
    assert_eq!(balance(&w.econ, "held").await, 0);
    w.clock.advance(Duration::hours(1));
    assert_eq!(
        w.econ
            .sweeper()
            .sweep_due_auction_payouts(10)
            .await
            .unwrap(),
        1
    );
    assert_eq!(balance(&w.econ, "held").await, 100);
    assert_eq!(bucket_balance(&w.econ, "held", promo).await, 100);
    w.finish().await;
}

// ---- Buyout ----

#[tokio::test(flavor = "multi_thread")]
async fn a_buyout_cannot_undercut_a_standing_bid() {
    let url = require_db!();
    let w = World::new(&url, "under").await;
    grant(&w.econ, "bidder", 9_000).await.unwrap();
    grant(&w.econ, "sniper", 500).await.unwrap();
    let l = w.list("seller", |r| r.buyout_price = Some(500)).await;
    let id = l.listing_id;
    bid(&w.econ, id, "bidder", 9_000).await.unwrap();

    assert_eq!(
        w.buyout(id, "sniper").await.unwrap_err().code(),
        "BidTooLow"
    );
    let prepared = w
        .econ
        .player()
        .prepare_auction_buyout(&realm(), id, account("sniper"), None, bag())
        .await;
    assert_eq!(prepared.unwrap_err().code(), "BidTooLow");
    w.clock.advance(Duration::hours(1));
    assert_eq!(
        w.econ.sweeper().sweep_expired_auctions(10).await.unwrap(),
        1
    );
    assert_eq!(balance(&w.econ, "seller").await, 9_000);
    w.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn preparing_a_buyout_checks_pauses_quarantine_and_frozen_templates() {
    let url = require_db!();
    let w = World::new(&url, "prep").await;
    let l = w.list("seller", |r| r.buyout_price = Some(500)).await;
    let prepare = async || {
        w.econ
            .player()
            .prepare_auction_buyout(&realm(), l.listing_id, account("b"), None, bag())
            .await
            .map(|_| ())
            .map_err(|e| e.code().to_string())
    };
    prepare().await.unwrap();
    w.pause_auctions(true).await;
    assert_eq!(prepare().await.unwrap_err(), "CircuitBreakerActive");
    w.pause_auctions(false).await;
    let adm = w.econ.admin();
    adm.set_account_quarantine(&admin(), &realm(), &account("b"), true)
        .await
        .unwrap();
    assert_eq!(prepare().await.unwrap_err(), "AccountFrozen");
    w.finish().await;
}

// ---- Debt ----

#[tokio::test(flavor = "multi_thread")]
async fn debt_reduces_what_can_be_spent_everywhere() {
    let url = require_db!();
    let w = World::new(&url, "debt").await;
    let listing = w
        .list("seller", |r| {
            r.starting_bid = 60;
            r.buyout_price = Some(60);
        })
        .await;
    let item = mint(&w.econ, "debtor").await;
    put_in_debt(&w.econ, "debtor", 50).await;
    assert_eq!(balance(&w.econ, "debtor").await, -50);
    grant(&w.econ, "debtor", 100).await.unwrap();
    assert_eq!(balance(&w.econ, "debtor").await, 50);

    let mut request = w.listing("debtor", &item);
    request.listing_deposit = 60;
    let trade = w.open("debtor", "q", Duration::hours(1)).await.unwrap();
    for (what, err) in [
        (
            "transfer",
            transfer(&w.econ, "debtor", "q", 60).await.unwrap_err(),
        ),
        (
            "bid",
            bid(&w.econ, listing.listing_id, "debtor", 60)
                .await
                .unwrap_err(),
        ),
        (
            "buyout",
            w.buyout(listing.listing_id, "debtor").await.unwrap_err(),
        ),
        ("deposit", w.post(&request).await.unwrap_err()),
        (
            "offer",
            w.offer(trade.trade_id, "debtor", 60, DEFAULT)
                .await
                .unwrap_err(),
        ),
    ] {
        assert!(
            matches!(err, EconomyError::InsufficientFunds { available: 50, .. }),
            "{what}: {err}"
        );
    }
    transfer(&w.econ, "debtor", "q", 50).await.unwrap();
    assert_eq!(balance(&w.econ, "debtor").await, 0);
    w.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_debt_in_an_expired_bucket_still_shows_in_the_balance() {
    let url = require_db!();
    let w = World::new(&url, "debtexp").await;
    let provider = ProviderTxId::new("p1").unwrap();
    let adm = w.econ.admin();
    adm.grant_currency_with_provider(
        &admin(),
        &realm(),
        &provider,
        &account("p"),
        None,
        &gold(),
        CurrencyBucket::PromoExpiring,
        Some(w.in_hours(1)),
        40,
        &key(),
    )
    .await
    .unwrap();
    transfer(&w.econ, "p", "q", 40).await.unwrap();
    adm.execute_chargeback_clawback(&admin(), &realm(), &provider, false, &key())
        .await
        .unwrap();
    grant(&w.econ, "p", 100).await.unwrap();
    w.clock.advance(Duration::hours(2));
    assert_eq!(balance(&w.econ, "p").await, 60);
    let err = transfer(&w.econ, "p", "q", 61).await.unwrap_err();
    assert_eq!(err.code(), "InsufficientFunds");
    w.finish().await;
}

// ---- Pauses ----

#[tokio::test(flavor = "multi_thread")]
async fn a_pause_neither_settles_listings_nor_burns_deposits_and_extends_them_on_resume() {
    let url = require_db!();
    let w = World::new(&url, "pause").await;
    grant(&w.econ, "seller", 50).await.unwrap();
    grant(&w.econ, "buyer", 500).await.unwrap();
    let ended = w
        .list("early", |r| r.expires_at = w.now() + Duration::minutes(5))
        .await;
    let l = w.list("seller", |r| r.listing_deposit = 50).await;
    let held = w.list("held", |r| r.buyout_price = Some(100)).await;
    w.econ
        .admin()
        .set_auction_payout_hold(&admin(), &realm(), held.listing_id, w.in_hours(1))
        .await
        .unwrap();
    w.buyout(held.listing_id, "buyer").await.unwrap();

    w.clock.advance(Duration::minutes(10));
    w.pause_auctions(true).await;
    w.clock.advance(Duration::hours(1));
    // Pausing again must not restart the clock of the pause.
    w.pause_auctions(true).await;
    w.clock.advance(Duration::hours(2));
    assert_eq!(
        w.econ.sweeper().sweep_expired_auctions(10).await.unwrap(),
        0
    );
    assert_eq!(
        w.econ
            .sweeper()
            .sweep_due_auction_payouts(10)
            .await
            .unwrap(),
        0
    );

    w.pause_auctions(false).await;
    let resumed = w.auction(l.listing_id).await;
    assert_eq!(resumed.expires_at, l.expires_at + Duration::hours(3));
    assert_eq!(resumed.version, l.version + 1);
    let found = w
        .econ
        .player()
        .search_auctions(&AuctionSearchFilter::new(realm()))
        .await
        .unwrap();
    assert_eq!(found.len(), 1);
    assert_eq!(found[0].expires_at, resumed.expires_at);
    assert_eq!(
        w.auction(ended.listing_id).await.expires_at,
        ended.expires_at
    );

    // Only the listing that was over before the pause is settled now.
    assert_eq!(
        w.econ.sweeper().sweep_expired_auctions(10).await.unwrap(),
        1
    );
    assert_eq!(
        w.auction(ended.listing_id).await.status,
        AuctionStatus::Expired
    );
    assert_eq!(
        w.econ
            .sweeper()
            .sweep_due_auction_payouts(10)
            .await
            .unwrap(),
        1
    );
    // Resuming twice extends once.
    w.pause_auctions(false).await;
    assert_eq!(w.auction(l.listing_id).await.expires_at, resumed.expires_at);

    let timeline = w
        .econ
        .debug()
        .debug_listing(&realm(), l.listing_id, None, 50)
        .await
        .unwrap();
    assert!(timeline.items.iter().any(|e| matches!(
        e,
        TimelineEntry::Committed(ev) if ev.event_type == EventType::AuctionSoftCloseExtended
            && ev.reason_code.as_deref() == Some("auctions_resumed")
    )));
    w.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn auctions_resume_when_two_expiries_of_one_bid_become_the_same() {
    let url = require_db!();
    let w = World::new(&url, "merge").await;
    let promo = CurrencyBucket::PromoExpiring;
    // In two buckets, because account keys count whole milliseconds. Half a millisecond later
    // both fall into the same one.
    let whole = DateTime::from_timestamp_millis(w.in_hours(480).timestamp_millis()).unwrap();
    for (micros, amount) in [(900, 40), (1_000, 60)] {
        let expiry = Some(whole + Duration::microseconds(micros));
        grant_bucket(&w.econ, "b", promo, expiry, amount).await;
    }
    let listing = w.list("seller", |r| r.expires_at = w.in_hours(5)).await;
    bid(&w.econ, listing.listing_id, "b", 100).await.unwrap();
    let pause = async |on| {
        w.econ
            .admin()
            .set_auctions_paused(&admin(), &realm(), on)
            .await
    };
    pause(true).await.unwrap();
    w.clock
        .advance(Duration::hours(1) + Duration::microseconds(500));
    pause(false).await.unwrap();

    let legs = "SELECT amount FROM {{S}}.auction_escrow_legs WHERE escrow_kind = 'bid'";
    assert_eq!(count(&w.econ, legs).await, 100);
    w.clock.advance(Duration::hours(6));
    assert!(w.econ.sweeper().sweep_all(10).await.is_ok());
    assert_eq!(bucket_balance(&w.econ, "seller", promo).await, 100);
    w.finish().await;
}

/// 1.0.0 stored ids from JSON requests as they came, with whitespace around them.
#[tokio::test(flavor = "multi_thread")]
async fn what_an_earlier_release_stored_with_padded_ids_can_still_be_sold_and_replayed() {
    let url = require_db!();
    let w = World::new(&url, "padded").await;
    grant(&w.econ, "b", 100).await.unwrap();
    let k = key();
    let mint = async || {
        let (admin_ctx, template) = (admin(), TemplateId::new("sword").unwrap());
        (w.econ.admin())
            .mint_item(
                &admin_ctx,
                &realm(),
                &template,
                &account("seller"),
                None,
                &bag(),
                1,
                BindingPolicy::Unbound,
                json!({}),
                &k,
            )
            .await
    };
    let item = mint().await.unwrap();
    let listing = w.post(&w.listing("seller", &item)).await.unwrap();
    bid(&w.econ, listing.listing_id, "b", 100).await.unwrap();
    exec(
        &w.econ,
        "UPDATE {{S}}.item_instances SET container_id = container_id || ' ', template_id = template_id || ' '; \
         UPDATE {{S}}.auction_listings SET template_id = template_id || ' '; \
         UPDATE {{S}}.idempotency_keys SET response_json = \
             jsonb_set(response_json, '{container_id}', to_jsonb(response_json->>'container_id' || ' ')) \
             WHERE response_json ? 'container_id'",
    )
    .await
    .unwrap();

    assert_eq!(mint().await.unwrap().instance_id, item.instance_id);
    let read = w.econ.player().get_item(&realm(), item.instance_id).await;
    assert_eq!(read.unwrap().unwrap().container_id, bag());

    let locked = crate::common::mint(&w.econ, "seller").await.instance_id;
    exec(
        &w.econ,
        &format!(
            "UPDATE {{{{S}}}}.item_instances SET lock_kind = 'mail', lock_ref = ' mail-1' \
             WHERE instance_id = '{locked}'"
        ),
    )
    .await
    .unwrap();
    let read = w.econ.player().get_item(&realm(), locked).await.unwrap();
    assert_eq!(read.unwrap().lock.unwrap().lock_ref.as_str(), "mail-1");
    w.clock.advance(Duration::days(2));
    assert!(w.econ.sweeper().sweep_all(10).await.is_ok());
    let escrow = "SELECT COALESCE(sum(balance), 0)::BIGINT FROM {{S}}.currency_accounts WHERE account_id = 'escrow'";
    assert_eq!(count(&w.econ, escrow).await, 0);
    let read = w.econ.player().get_item(&realm(), item.instance_id).await;
    assert_eq!(read.unwrap().unwrap().account_id, account("b"));
    w.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_trading_pause_stops_transfers_between_accounts_but_not_within_one() {
    let url = require_db!();
    let w = World::new(&url, "tpause").await;
    grant(&w.econ, "p", 100).await.unwrap();
    let item = mint(&w.econ, "p").await;
    let knight = CharacterId::new("knight").unwrap();
    let p = w.econ.player();
    let token = p
        .prepare_transfer_item(
            &realm(),
            &account("p"),
            item.instance_id,
            &account("q"),
            None,
            &bag(),
        )
        .await
        .unwrap();
    w.pause_trading(true).await;

    let paused = "CircuitBreakerActive";
    assert_eq!(
        transfer(&w.econ, "p", "q", 1).await.unwrap_err().code(),
        paused
    );
    let move_to = async |to: &str, character: Option<&CharacterId>| {
        p.transfer_item(
            &realm(),
            &account("p"),
            item.instance_id,
            &account(to),
            character,
            &bag(),
            None,
            &key(),
        )
        .await
    };
    assert_eq!(move_to("q", None).await.unwrap_err().code(), paused);
    let err = p
        .commit_prepared_transfer(&token, &key())
        .await
        .unwrap_err();
    assert_eq!(err.code(), paused);
    let err = p
        .prepare_transfer_item(
            &realm(),
            &account("p"),
            item.instance_id,
            &account("q"),
            None,
            &bag(),
        )
        .await
        .unwrap_err();
    assert_eq!(err.code(), paused);

    move_to("p", Some(&knight)).await.unwrap();
    p.transfer_currency(
        &realm(),
        &account("p"),
        None,
        &account("p"),
        Some(&knight),
        &gold(),
        40,
        DEFAULT,
        &key(),
    )
    .await
    .unwrap();
    w.pause_trading(false).await;
    transfer(&w.econ, "p", "q", 1).await.unwrap();
    w.finish().await;
}

// ---- Trades ----

#[tokio::test(flavor = "multi_thread")]
async fn uninvited_trades_do_not_use_up_the_counterpartys_slot() {
    let url = require_db!();
    let w = World::new(&url, "invite").await;
    let hour = Duration::hours(1);
    let spam = w.open("stranger", "victim", hour).await.unwrap();
    w.open("stranger2", "victim", hour).await.unwrap();
    let own = w.open("victim", "friend", hour).await.unwrap();

    // Taking part in a second trade is where the cap applies.
    grant(&w.econ, "victim", 10).await.unwrap();
    let p = w.econ.player();
    let err = w
        .offer(spam.trade_id, "victim", 5, DEFAULT)
        .await
        .unwrap_err();
    assert_eq!(err.code(), "CapExceeded");
    let err = p
        .confirm_trade(&realm(), &account("victim"), spam.trade_id, 1, &key())
        .await
        .unwrap_err();
    assert_eq!(err.code(), "CapExceeded");
    let item = mint(&w.econ, "victim").await;
    let err = p
        .add_trade_item(
            &realm(),
            &account("victim"),
            spam.trade_id,
            item.instance_id,
            &key(),
        )
        .await
        .unwrap_err();
    assert_eq!(err.code(), "CapExceeded");

    p.cancel_trade(&realm(), &account("victim"), own.trade_id, &key())
        .await
        .unwrap();
    w.offer(spam.trade_id, "victim", 5, DEFAULT).await.unwrap();
    // Withdrawing the offer does not free the slot again.
    w.offer(spam.trade_id, "victim", 0, DEFAULT).await.unwrap();
    let err = w.open("victim", "friend", hour).await.unwrap_err();
    assert_eq!(err.code(), "CapExceeded");
    w.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_trade_lives_at_most_the_configured_ttl() {
    let url = require_db!();
    let w = World::new(&url, "ttl").await;
    for ttl in [
        Duration::days(3_650),
        Duration::hours(24) + Duration::seconds(1),
        Duration::MAX,
    ] {
        let err = w.open("a", "b", ttl).await.unwrap_err();
        assert_eq!(field_of(&err), "ttl");
    }
    w.open("a", "b", Duration::hours(24)).await.unwrap();
    w.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_trade_within_one_account_is_refused_with_a_pointer_to_transfers() {
    let url = require_db!();
    let w = World::new(&url, "self").await;
    let err = w.open("a", "a", Duration::hours(1)).await.unwrap_err();
    assert_eq!(field_of(&err), "counterparty");
    assert!(err.to_string().contains("transfer_item"));
    w.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn lowering_an_offer_returns_the_last_spent_bucket_first() {
    let url = require_db!();
    let w = World::new(&url, "lower").await;
    let promo = CurrencyBucket::PromoExpiring;
    grant_bucket(&w.econ, "p", promo, Some(w.in_hours(72)), 60).await;
    grant_bucket(&w.econ, "p", CurrencyBucket::Paid, None, 100).await;
    let trade = w.open("p", "q", Duration::hours(1)).await.unwrap();
    // Uses 60 promo, then 40 paid.
    w.offer(trade.trade_id, "p", 100, DEFAULT).await.unwrap();
    w.offer(trade.trade_id, "p", 70, DEFAULT).await.unwrap();
    assert_eq!(bucket_balance(&w.econ, "p", CurrencyBucket::Paid).await, 90);
    assert_eq!(bucket_balance(&w.econ, "p", promo).await, 0);
    w.offer(trade.trade_id, "p", 50, DEFAULT).await.unwrap();
    assert_eq!(
        bucket_balance(&w.econ, "p", CurrencyBucket::Paid).await,
        100
    );
    assert_eq!(bucket_balance(&w.econ, "p", promo).await, 10);
    w.finish().await;
}

// ---- Limits and malformed input ----

#[tokio::test(flavor = "multi_thread")]
async fn listing_windows_are_bounded_and_oversized_stored_ones_cannot_break_bids() {
    let url = require_db!();
    let w = World::new(&url, "limits").await;
    let item = mint(&w.econ, "seller").await;
    let mut request = w.listing("seller", &item);
    request.extend_on_late_bid_secs = 86_401;
    let err = w.post(&request).await.unwrap_err();
    assert_eq!(field_of(&err), "extend_on_late_bid_secs");
    request.extend_on_late_bid_secs = 0;
    request.expires_at = w.now() + Duration::days(31);
    assert_eq!(field_of(&w.post(&request).await.unwrap_err()), "expires_at");

    let listing = w.list("seller", |_| {}).await;
    exec(
        &w.econ,
        "UPDATE {{S}}.auction_listings SET extend_on_late_bid_secs = 9223372036854775807",
    )
    .await
    .unwrap();
    grant(&w.econ, "b", 100).await.unwrap();
    let placed = bid(&w.econ, listing.listing_id, "b", 100).await.unwrap();
    assert_eq!(placed.listing.expires_at, w.in_hours(24));
    w.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn nul_and_deep_metadata_are_invalid_input() {
    let url = require_db!();
    let w = World::new(&url, "nul").await;
    let item = mint(&w.econ, "p").await;
    let mut deep = json!(1);
    for _ in 0..80 {
        deep = json!([deep]);
    }
    for metadata in [json!({ "a": "x\0y" }), json!({ "x\0y": 1 }), deep] {
        for patch in [
            MetadataPatch::Replace(metadata.clone()),
            MetadataPatch::MergePatch(metadata.clone()),
        ] {
            let err = w
                .econ
                .player()
                .update_metadata(
                    &realm(),
                    &account("p"),
                    item.instance_id,
                    1,
                    None,
                    patch,
                    &key(),
                )
                .await
                .unwrap_err();
            assert_eq!(field_of(&err), "metadata");
        }
        let err = w
            .econ
            .admin()
            .mint_item(
                &admin(),
                &realm(),
                &TemplateId::new("sword").unwrap(),
                &account("p"),
                None,
                &bag(),
                1,
                BindingPolicy::Unbound,
                metadata.clone(),
                &key(),
            )
            .await
            .unwrap_err();
        assert_eq!(field_of(&err), "metadata");
        let mut filter = AuctionSearchFilter::new(realm());
        filter.metadata_contains = Some(metadata);
        let err = w.econ.player().search_auctions(&filter).await.unwrap_err();
        assert_eq!(field_of(&err), "metadata_contains");
    }
    w.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_custom_lock_needs_a_tag() {
    let url = require_db!();
    let w = World::new(&url, "tag").await;
    let item = mint(&w.econ, "p").await;
    let lock = async |tag: &str| {
        w.econ
            .player()
            .lock_item(
                &realm(),
                &account("p"),
                item.instance_id,
                LockKind::Custom(tag.to_string()),
                &LockRef::new("r").unwrap(),
                None,
                &key(),
            )
            .await
    };
    for tag in ["", "  "] {
        assert_eq!(field_of(&lock(tag).await.unwrap_err()), "lock_kind");
    }
    assert!(w.item(&item).await.lock.is_none());
    let locked = lock(" quest ").await.unwrap();
    assert_eq!(locked.lock.unwrap().kind, LockKind::Custom("quest".into()));
    w.finish().await;
}

// ---- Search ----

#[tokio::test(flavor = "multi_thread")]
async fn search_pages_through_every_listing_once() {
    let url = require_db!();
    let w = World::new(&url, "search").await;
    exec(
        &w.econ,
        "INSERT INTO {{S}}.auction_search_projection \
         (listing_id, realm_id, template_id, quantity, currency_id, current_price, expires_at) \
         SELECT gen_random_uuid(), 'eu', 'ore', 1, 'gold', 1 + i % 7, now() + interval '1 day' * (1 + i % 3) \
         FROM generate_series(1, 450) i",
    )
    .await
    .unwrap();
    for (limit, pages) in [(200, 3), (1_000, 3), (50, 9)] {
        let mut filter = AuctionSearchFilter::new(realm());
        filter.limit = limit;
        let mut seen = Vec::new();
        let mut turns = 0;
        loop {
            let rows = w.econ.player().search_auctions(&filter).await.unwrap();
            let Some(last) = rows.last() else { break };
            filter.after = Some(last.cursor());
            seen.extend(rows.iter().map(AuctionSearchRow::cursor));
            turns += 1;
            assert!(turns <= 10, "the cursor does not advance");
        }
        assert_eq!(turns, pages);
        assert_eq!(seen.len(), 450);
        assert!(seen.is_sorted_by(|a, b| a < b), "in order without repeats");
    }
    drop_schema(&w.econ).await;
}

// ---- Accounts erased while they still have assets in play ----

#[tokio::test(flavor = "multi_thread")]
async fn assets_of_erased_accounts_still_settle_to_the_same_subjects() {
    let url = require_db!();
    let w = World::new(&url, "erased").await;
    grant(&w.econ, "seller", 5).await.unwrap();
    grant(&w.econ, "buyer", 300).await.unwrap();
    grant(&w.econ, "rival", 500).await.unwrap();
    let sold = w.list("seller", |r| r.listing_deposit = 5).await;
    bid(&w.econ, sold.listing_id, "buyer", 100).await.unwrap();
    let outbid = w.list("seller", |_| {}).await;
    bid(&w.econ, outbid.listing_id, "buyer", 50 + 50)
        .await
        .unwrap();
    let unsold = w.list("seller", |_| {}).await;
    let held = w.list("seller", |r| r.buyout_price = Some(100)).await;
    w.econ
        .admin()
        .set_auction_payout_hold(&admin(), &realm(), held.listing_id, w.in_hours(1))
        .await
        .unwrap();
    w.buyout(held.listing_id, "buyer").await.unwrap();
    let trade = w.open("rival", "seller", Duration::hours(1)).await.unwrap();
    w.offer(trade.trade_id, "rival", 100, DEFAULT)
        .await
        .unwrap();

    let mut aliases = Vec::new();
    for who in ["seller", "buyer"] {
        let erased = w
            .econ
            .admin()
            .anonymize_subject(&admin(), &realm(), &account(who))
            .await
            .unwrap();
        aliases.push(format!("erased:{}", erased.subject_id));
    }
    let [seller, buyer] = aliases.as_slice() else {
        unreachable!()
    };
    let subjects = count(&w.econ, "SELECT count(*) FROM {{S}}.subject_identities").await;

    // Outbidding an erased bidder refunds them, and an extended hold still ends in a payout.
    bid(&w.econ, outbid.listing_id, "rival", 200).await.unwrap();
    assert_eq!(balance(&w.econ, buyer).await, 100);
    w.pause_auctions(true).await;
    w.pause_auctions(false).await;

    w.clock.advance(Duration::hours(2));
    let summary = w.econ.sweeper().sweep_all(9).await;
    assert!(summary.is_ok(), "{summary:?}");
    assert_eq!(summary.auctions.completed, 3);
    assert_eq!(summary.payouts.completed, 1);
    assert_eq!(summary.trades.completed, 1);
    assert_eq!(
        count(&w.econ, "SELECT count(*) FROM {{S}}.subject_identities").await,
        subjects,
        "no identity is recreated"
    );
    // 100 + 200 from sales, 100 from the released payout, and the deposit back.
    assert_eq!(balance(&w.econ, seller).await, 405);
    assert_eq!(balance(&w.econ, buyer).await, 100);
    assert_eq!(balance(&w.econ, "rival").await, 300);
    let sale = w.auction(sold.listing_id).await;
    assert_eq!(sale.highest_bidder_account_id.unwrap().as_str(), buyer);
    assert_eq!(
        w.auction(unsold.listing_id).await.status,
        AuctionStatus::Expired
    );
    w.finish().await;
}

// ---- Rolling back sales whose payout was held ----

async fn sale_tx(econ: &PgEconomy, listing: ListingId) -> TxId {
    texts(
        econ,
        &format!(
            "SELECT tx_id::TEXT FROM {{{{S}}}}.economy_event_log \
             WHERE event_type IN ('AuctionBuyout', 'AuctionExpired') \
               AND state_after->'listing'->>'listing_id' = '{listing}'"
        ),
    )
    .await
    .remove(0)
    .parse()
    .unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_sale_is_rolled_back_after_its_held_payout_was_released() {
    let url = require_db!();
    let w = World::new(&url, "rbheld").await;
    let promo = CurrencyBucket::PromoExpiring;
    grant_bucket(&w.econ, "buyer", CurrencyBucket::Paid, None, 100).await;
    grant_bucket(&w.econ, "promo", promo, Some(w.in_hours(3)), 100).await;
    // The second payout is released only after the money it came from has expired.
    for (buyer, seller, hold, bucket) in [
        ("buyer", "s1", 1, CurrencyBucket::Paid),
        ("promo", "s2", 5, promo),
    ] {
        let l = w.list(seller, |r| r.buyout_price = Some(100)).await;
        w.econ
            .admin()
            .set_auction_payout_hold(&admin(), &realm(), l.listing_id, w.in_hours(hold))
            .await
            .unwrap();
        assert!(w.buyout(l.listing_id, buyer).await.unwrap().payout_held);
        w.clock.advance(Duration::hours(hold));
        let sweeper = w.econ.sweeper();
        assert_eq!(sweeper.sweep_due_auction_payouts(5).await.unwrap(), 1);
        assert_eq!(bucket_balance(&w.econ, seller, bucket).await, 100);

        let tx = sale_tx(&w.econ, l.listing_id).await;
        let report = w
            .econ
            .admin()
            .rollback_tx(&admin(), &realm(), tx, RollbackMode::Strict, &key())
            .await
            .unwrap();
        assert!(report.executed, "{report:?}");
        assert_eq!(balance(&w.econ, seller).await, 0);
        let item = w
            .econ
            .player()
            .get_item(&realm(), l.instance_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(item.account_id.as_str(), seller);
        assert_eq!(
            count(
                &w.econ,
                &format!(
                    "SELECT count(*) FROM {{{{S}}}}.auction_sales_history h \
                     JOIN {{{{S}}}}.auction_listings a ON a.listing_id = h.listing_id AND a.closed_at = h.sold_at \
                     WHERE h.rolled_back_at IS NOT NULL AND h.listing_id = '{}'",
                    l.listing_id
                )
            )
            .await,
            1
        );
    }
    // The buyers have their own money back, the expired one in its expired bucket.
    assert_eq!(
        bucket_balance(&w.econ, "buyer", CurrencyBucket::Paid).await,
        100
    );
    assert_eq!(bucket_balance(&w.econ, "promo", promo).await, 100);
    w.finish().await;
}

// ---- Sweep results and retries ----

#[tokio::test(flavor = "multi_thread")]
async fn sweep_all_runs_every_step_and_reports_what_failed() {
    let url = require_db!();
    let w = World::new(&url, "swall").await;
    grant(&w.econ, "buyer", 1_000).await.unwrap();
    let bad = w.list("seller", |_| {}).await;
    bid(&w.econ, bad.listing_id, "buyer", 100).await.unwrap();
    poison_bid_escrow(&w, bad.listing_id).await;
    w.list("seller", |_| {}).await;
    let held = w.list("s2", |r| r.buyout_price = Some(100)).await;
    w.econ
        .admin()
        .set_auction_payout_hold(&admin(), &realm(), held.listing_id, w.in_hours(1))
        .await
        .unwrap();
    w.buyout(held.listing_id, "buyer").await.unwrap();
    w.open("a", "b", Duration::hours(1)).await.unwrap();
    let locked = mint(&w.econ, "p").await;
    w.econ
        .player()
        .lock_item(
            &realm(),
            &account("p"),
            locked.instance_id,
            LockKind::Mail,
            &LockRef::new("m").unwrap(),
            Some(w.in_hours(1)),
            &key(),
        )
        .await
        .unwrap();

    w.clock.advance(Duration::hours(1));
    let summary = w.econ.sweeper().sweep_all(100).await;
    assert!(!summary.is_ok());
    assert_eq!(summary.trades.completed, 1);
    assert_eq!(summary.auctions.completed, 1);
    assert_eq!(summary.payouts.completed, 1);
    assert_eq!(summary.locks.completed, 1);
    assert!(summary.trades.is_ok() && summary.payouts.is_ok() && summary.locks.is_ok());
    assert!(summary.maintenance.acquired_lock);
    assert_eq!(summary.maintenance_error, None);
    let [failure] = summary.auctions.failures.as_slice() else {
        panic!("{:?}", summary.auctions);
    };
    assert_eq!(failure.realm_id, "eu");
    assert_eq!(failure.entity_id, bad.listing_id.to_string());
    assert_eq!(failure.error.code(), "InsufficientFunds");
    assert_eq!(failure.attempts, 1);
    assert_eq!(failure.next_attempt_at, w.now() + Duration::seconds(30));

    // The failure is on the listing's timeline too.
    let timeline = w
        .econ
        .debug()
        .debug_listing(&realm(), bad.listing_id, None, 50)
        .await
        .unwrap();
    assert!(timeline.items.iter().any(|e| matches!(
        e,
        TimelineEntry::Rejected(r) if r.action == "sweep_expired_auctions"
    )));
    drop_schema(&w.econ).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failing_row_is_retried_less_and_less_often_until_it_works() {
    let url = require_db!();
    let w = World::new(&url, "retry").await;
    grant(&w.econ, "buyer", 100).await.unwrap();
    let l = w.list("seller", |_| {}).await;
    bid(&w.econ, l.listing_id, "buyer", 100).await.unwrap();
    poison_bid_escrow(&w, l.listing_id).await;
    w.clock.advance(Duration::hours(1));

    let mut delay = 30;
    for attempt in 1..=14 {
        let auctions = w.econ.sweeper().sweep_all(10).await.auctions;
        assert_eq!(auctions.failures.len(), 1, "attempt {attempt}");
        assert_eq!(auctions.failures[0].attempts, attempt);
        let next = auctions.failures[0].next_attempt_at;
        assert_eq!(next, w.now() + Duration::seconds(delay));
        w.clock.advance(Duration::seconds(delay - 1));
        let auctions = w.econ.sweeper().sweep_all(10).await.auctions;
        assert!(auctions.is_ok(), "not yet due: {auctions:?}");
        w.clock.advance(Duration::seconds(1));
        delay = (delay * 2).min(6 * 3_600);
    }

    exec(
        &w.econ,
        "UPDATE {{S}}.currency_accounts SET balance = 100 WHERE account_key LIKE '%:auction_bid:%'",
    )
    .await
    .unwrap();
    assert_eq!(
        w.econ.sweeper().sweep_expired_auctions(10).await.unwrap(),
        1
    );
    assert_eq!(
        count(&w.econ, "SELECT count(*) FROM {{S}}.sweep_failures").await,
        0
    );
    w.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_batch_counts_completed_rows_only() {
    let url = require_db!();
    let w = World::new(&url, "swbatch").await;
    grant(&w.econ, "buyer", 1_000).await.unwrap();
    for i in 0..6 {
        let l = w
            .list("seller", |r| r.expires_at += Duration::seconds(i))
            .await;
        bid(&w.econ, l.listing_id, "buyer", 100).await.unwrap();
        if i < 3 {
            poison_bid_escrow(&w, l.listing_id).await;
        }
    }
    w.clock.advance(Duration::hours(2));
    assert_eq!(w.econ.sweeper().sweep_expired_auctions(2).await.unwrap(), 2);
    assert_eq!(w.econ.sweeper().sweep_expired_auctions(2).await.unwrap(), 1);
    drop_schema(&w.econ).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn an_unreachable_database_is_an_error_not_an_empty_sweep() {
    let url = require_db!();
    let w = World::new(&url, "swdown").await;
    let other = connect(&url, w.econ.config().clone()).await;
    drop_schema(&w.econ).await;
    assert!(other.sweeper().sweep_expired_trades(5).await.is_err());
    assert!(other.sweeper().sweep_expired_locks(5).await.is_err());
    let summary = other.sweeper().sweep_all(5).await;
    assert!(summary.auctions.error.is_some());
    assert!(!summary.maintenance.step_errors.is_empty());
    assert!(!summary.is_ok());
}

#[tokio::test(flavor = "multi_thread")]
async fn sweep_all_surfaces_maintenance_steps_that_failed() {
    let url = require_db!();
    let w = World::new(&url, "swmaint").await;
    w.open("a", "b", Duration::hours(1)).await.unwrap();
    exec(
        &w.econ,
        "ALTER TABLE {{S}}.sweep_failures RENAME COLUMN next_attempt_at TO hidden",
    )
    .await
    .unwrap();
    let steps = |s: &trademaster_pg::SweepSummary| -> Vec<String> {
        let errors = &s.maintenance.step_errors;
        errors.iter().map(|e| e.step.clone()).collect()
    };
    let summary = w.econ.sweeper().sweep_all(5).await;
    assert!(!summary.is_ok());
    assert_eq!(steps(&summary), ["prune_sweep_failures"]);
    exec(
        &w.econ,
        "ALTER TABLE {{S}}.sweep_failures RENAME COLUMN hidden TO next_attempt_at",
    )
    .await
    .unwrap();
    assert!(w.econ.sweeper().sweep_all(5).await.is_ok());
    w.finish().await;
}

// ---- Holds: operator versus rule ----

#[tokio::test(flavor = "multi_thread")]
async fn a_rule_only_extends_holds_and_an_operator_sets_any_time() {
    let url = require_db!();
    let w = World::new(&url, "extend").await;
    grant(&w.econ, "buyer", 100).await.unwrap();
    let l = w.list("seller", |r| r.buyout_price = Some(100)).await;
    let (id, adm, r, ctx) = (l.listing_id, w.econ.admin(), realm(), admin());
    let month = w.in_hours(24 * 30);
    adm.set_auction_payout_hold(&ctx, &r, id, month)
        .await
        .unwrap();
    let same = adm
        .extend_auction_payout_hold(&ctx, &r, id, w.in_hours(24))
        .await
        .unwrap();
    assert_eq!(same.payout_hold_until, Some(month));
    assert_eq!(same.version, l.version + 1, "nothing was written");

    let sale = w.buyout(id, "buyer").await.unwrap();
    assert_eq!(sale.payout_hold_reasons, [PayoutHoldReason::ListingHold]);
    let longer = month + Duration::hours(1);
    let held = adm
        .extend_auction_payout_hold(&ctx, &r, id, longer)
        .await
        .unwrap();
    assert_eq!(held.payout_hold_until, Some(longer));

    adm.set_auction_payout_hold(&ctx, &r, id, w.in_hours(1))
        .await
        .unwrap();
    w.clock.advance(Duration::hours(1));
    let sweeper = w.econ.sweeper();
    assert_eq!(sweeper.sweep_due_auction_payouts(5).await.unwrap(), 1);
    assert_eq!(balance(&w.econ, "seller").await, 100);
    let err = adm
        .extend_auction_payout_hold(&ctx, &r, id, w.in_hours(1))
        .await
        .unwrap_err();
    assert_eq!(err.code(), "InvalidAuctionState");

    // The release says which wallet was credited.
    let legs = texts(
        &w.econ,
        "SELECT state_after->'seller_payout_legs'->0->>'amount' FROM {{S}}.economy_event_log \
         WHERE event_type = 'AuctionPayoutSettled'",
    )
    .await;
    assert_eq!(legs, ["100"]);
    w.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn the_sale_says_why_its_payout_is_held() {
    use PayoutHoldReason::{ListingHold, OrderBookSkip, ReviewWindow};
    let url = require_db!();
    let mut cfg = config("why");
    cfg.auction_payout_review_window = Duration::hours(2);
    let w = World::with(&url, cfg).await;
    grant(&w.econ, "buyer", 10_000).await.unwrap();
    let mut honest = Vec::new();
    for i in 0..3 {
        honest.push(
            w.list(&format!("h{i}"), |r| r.buyout_price = Some(100))
                .await,
        );
    }
    let l = w.list("mule", |r| r.buyout_price = Some(500)).await;
    w.econ
        .admin()
        .set_auction_payout_hold(&admin(), &realm(), l.listing_id, w.in_hours(1))
        .await
        .unwrap();
    let sale = w.buyout(l.listing_id, "buyer").await.unwrap();
    assert_eq!(
        sale.payout_hold_reasons,
        [ListingHold, ReviewWindow, OrderBookSkip]
    );
    assert_eq!(sale.listing.payout_hold_until, Some(w.in_hours(24)));
    let sale = w.buyout(honest[0].listing_id, "buyer").await.unwrap();
    assert_eq!(sale.payout_hold_reasons, [ReviewWindow]);
    w.finish().await;
}

// ---- Prepared buyouts ----

#[tokio::test(flavor = "multi_thread")]
async fn a_committed_buyout_replays_after_its_token_expired() {
    let url = require_db!();
    let w = World::new(&url, "replay").await;
    grant(&w.econ, "buyer", 100).await.unwrap();
    let l = w.list("seller", |r| r.buyout_price = Some(100)).await;
    let p = w.econ.player();
    let token = p
        .prepare_auction_buyout(&realm(), l.listing_id, account("buyer"), None, bag())
        .await
        .unwrap();
    let k = key();
    let first = p
        .commit_prepared_auction_buyout(&token, DEFAULT, &k)
        .await
        .unwrap();
    w.clock.advance(Duration::minutes(5));
    let again = p
        .commit_prepared_auction_buyout(&token, DEFAULT, &k)
        .await
        .unwrap();
    assert_eq!(again, first);
    let direct = p
        .buyout_auction(
            &realm(),
            l.listing_id,
            &account("buyer"),
            None,
            &bag(),
            DEFAULT,
            &k,
        )
        .await
        .unwrap();
    assert_eq!(direct, first);
    let err = p
        .commit_prepared_auction_buyout(&token, DEFAULT, &key())
        .await
        .unwrap_err();
    assert_eq!(err.code(), "PreparedTokenExpired");
    w.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_token_does_not_buy_at_a_price_the_listing_no_longer_has() {
    let url = require_db!();
    let w = World::new(&url, "price").await;
    grant(&w.econ, "buyer", 1_000).await.unwrap();
    let l = w.list("seller", |r| r.buyout_price = Some(100)).await;
    let p = w.econ.player();
    let token = p
        .prepare_auction_buyout(&realm(), l.listing_id, account("buyer"), None, bag())
        .await
        .unwrap();
    exec(
        &w.econ,
        "UPDATE {{S}}.auction_listings SET buyout_price = 200",
    )
    .await
    .unwrap();
    let err = p
        .commit_prepared_auction_buyout(&token, DEFAULT, &key())
        .await
        .unwrap_err();
    assert_eq!(field_of(&err), "token");
    w.finish().await;
}

// ---- Binding ----

#[tokio::test(flavor = "multi_thread")]
async fn equipping_binds_the_item_to_the_character() {
    let url = require_db!();
    let w = World::new(&url, "bind").await;
    let p = w.econ.player();
    let mint_with = async |policy: BindingPolicy| {
        w.econ
            .admin()
            .mint_item(
                &admin(),
                &realm(),
                &TemplateId::new("ring").unwrap(),
                &account("p"),
                None,
                &bag(),
                1,
                policy,
                json!({}),
                &key(),
            )
            .await
            .unwrap()
    };
    let ring = mint_with(BindingPolicy::BindOnEquip).await;
    let (knight, mage) = (
        CharacterId::new("knight").unwrap(),
        CharacterId::new("mage").unwrap(),
    );
    let bind = async |who: &str, item: &ItemInstance, character: &CharacterId| {
        p.bind_item(&realm(), &account(who), item.instance_id, character, &key())
            .await
    };
    let err = bind("thief", &ring, &knight).await.unwrap_err();
    assert_eq!(err.code(), "UnauthorizedOwner");

    let lock = LockRef::new("l").unwrap();
    p.lock_item(
        &realm(),
        &account("p"),
        ring.instance_id,
        LockKind::Mail,
        &lock,
        None,
        &key(),
    )
    .await
    .unwrap();
    let err = bind("p", &ring, &knight).await.unwrap_err();
    assert_eq!(err.code(), "ItemAlreadyLocked");
    p.unlock_item(&realm(), &account("p"), ring.instance_id, &lock, &key())
        .await
        .unwrap();

    let k = key();
    let bound = p
        .bind_item(&realm(), &account("p"), ring.instance_id, &knight, &k)
        .await
        .unwrap();
    assert_eq!(bound.binding_policy, BindingPolicy::CharacterBound);
    assert_eq!(bound.character_id, Some(knight.clone()));
    assert_eq!(w.item(&ring).await, bound);
    let replay = p
        .bind_item(&realm(), &account("p"), ring.instance_id, &knight, &k)
        .await
        .unwrap();
    assert_eq!(replay, bound);
    assert_eq!(
        bind("p", &ring, &knight).await.unwrap(),
        bound,
        "no new version"
    );
    assert_eq!(
        bind("p", &ring, &mage).await.unwrap_err().code(),
        "ItemBound"
    );
    let err = p
        .transfer_item(
            &realm(),
            &account("p"),
            ring.instance_id,
            &account("q"),
            None,
            &bag(),
            None,
            &key(),
        )
        .await
        .unwrap_err();
    assert_eq!(err.code(), "ItemBound");

    let plain = mint_with(BindingPolicy::Unbound).await;
    assert_eq!(
        field_of(&bind("p", &plain, &knight).await.unwrap_err()),
        "binding_policy"
    );
    assert_eq!(
        count(
            &w.econ,
            "SELECT count(*) FROM {{S}}.economy_event_log WHERE event_type = 'ItemBound'"
        )
        .await,
        1
    );
    w.finish().await;
}

// ---- Resuming a large realm ----

#[tokio::test(flavor = "multi_thread")]
async fn resuming_extends_thousands_of_listings_with_one_event_each() {
    let url = require_db!();
    let w = World::new(&url, "many").await;
    exec(
        &w.econ,
        "INSERT INTO {{S}}.auction_listings \
            (listing_id, realm_id, seller_account_id, instance_id, template_id, quantity, currency_id, \
             starting_bid, min_increment, status, created_at, expires_at) \
            SELECT gen_random_uuid(), 'eu', 's' || i, gen_random_uuid(), 'ore', 1, 'gold', 1, 1, 'active', \
                   now(), now() + interval '1 day' \
            FROM generate_series(1, 2500) i; \
         INSERT INTO {{S}}.auction_search_projection \
            (listing_id, realm_id, template_id, quantity, currency_id, current_price, expires_at) \
            SELECT listing_id, realm_id, template_id, 1, currency_id, 1, expires_at FROM {{S}}.auction_listings",
    )
    .await
    .unwrap();
    w.pause_auctions(true).await;
    w.clock.advance(Duration::hours(1));
    w.pause_auctions(false).await;
    for sql in [
        "SELECT count(*) FROM {{S}}.auction_listings a JOIN {{S}}.auction_search_projection p USING (listing_id) \
         WHERE a.version = 2 AND a.expires_at = p.expires_at AND a.expires_at > now() + interval '1 day 50 minutes'",
        "SELECT count(DISTINCT r.entity_id) FROM {{S}}.economy_event_log e \
         JOIN {{S}}.event_entity_refs r USING (event_id) WHERE e.reason_code = 'auctions_resumed'",
        "SELECT count(DISTINCT aggregate_id) FROM {{S}}.outbox_events \
         WHERE payload->>'reason_code' = 'auctions_resumed' AND payload->'state_before'->>'expires_at' IS NOT NULL",
        "SELECT count(*) FROM {{S}}.entity_activity_bounds WHERE entity_type = 'listing'",
    ] {
        assert_eq!(count(&w.econ, sql).await, 2_500, "{sql}");
    }
    drop_schema(&w.econ).await;
}
