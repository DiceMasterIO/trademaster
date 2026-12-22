//! Taking promotional currency back, after its bucket was renewed or while it is in escrow, must
//! never cost a player more than what was taken back, nor any other kind of currency.
#![allow(clippy::unwrap_used, clippy::expect_used)]

mod common;

use common::market::*;
use common::*;

const DEFAULT: SpendPriority = SpendPriority::SoonestExpiringFirst;
const PROMO: CurrencyBucket = CurrencyBucket::PromoExpiring;

/// `(bucket, minutes until it expires, balance)` of every bucket of `who` that is not empty.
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
        .map(|(bucket, at, n)| (bucket, at.map(|t| (t - w.now()).num_minutes()), n))
        .collect()
}

fn promo(minutes: i64, balance: i64) -> (String, Option<i64>, i64) {
    ("promo_expiring".to_string(), Some(minutes), balance)
}

/// A purchase that included promotional currency.
async fn purchase(w: &World, who: &str, minutes: i64, amount: i64) -> ProviderTxId {
    let receipt = ProviderTxId::new(Uuid::new_v4().to_string()).unwrap();
    let until = w.now() + Duration::minutes(minutes);
    let adm = w.econ.admin();
    adm.grant_currency_with_provider(
        &admin(),
        &realm(),
        &receipt,
        &account(who),
        None,
        &gold(),
        PROMO,
        Some(until),
        amount,
        &key(),
    )
    .await
    .unwrap();
    receipt
}

async fn charge_back(w: &World, receipt: &ProviderTxId) -> ChargebackResult {
    let adm = w.econ.admin();
    adm.execute_chargeback_clawback(&admin(), &realm(), receipt, false, &key())
        .await
        .unwrap()
}

async fn latest(w: &World, event: EventType) -> TxId {
    let tx: Uuid = stmt::query_scalar(&w.econ.sql(
        "SELECT tx_id FROM {{S}}.economy_event_log WHERE event_type = $1 \
         ORDER BY occurred_at DESC, event_id DESC LIMIT 1",
    ))
    .bind(event.as_str())
    .fetch_one(w.econ.pool())
    .await
    .unwrap();
    TxId::from_uuid(tx)
}

async fn undo(w: &World, tx: TxId, mode: RollbackMode) -> Result<RollbackReport> {
    let adm = w.econ.admin();
    adm.rollback_tx(&admin(), &realm(), tx, mode, &key()).await
}

async fn pause_for(w: &World, minutes: i64) {
    w.pause_auctions(true).await;
    w.clock.advance(Duration::minutes(minutes));
    w.pause_auctions(false).await;
}

/// Bids the promo money of `who` across a pause and gets it back, renewed.
async fn renew(w: &World, who: &str, amount: i64, minutes: i64) {
    grant(&w.econ, "rival", 10 * amount).await.unwrap();
    let l = w.list("seller", |_| {}).await;
    bid(&w.econ, l.listing_id, who, amount).await.unwrap();
    pause_for(w, minutes).await;
    bid(&w.econ, l.listing_id, "rival", 2 * amount)
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_chargeback_finds_the_money_that_a_pause_moved() {
    let url = require_db!();
    // Taken back while the renewed money lives, and long after it expired unused.
    for wait in [0, 24 * 60] {
        let w = World::new(&url, "pdp").await;
        let receipt = purchase(&w, "a", 300, 1_000).await;
        renew(&w, "a", 1_000, 30).await;
        w.clock.advance(Duration::minutes(wait));
        let taken = charge_back(&w, &receipt).await;
        assert_eq!(taken.clawed_back_amount, 1_000);
        assert_eq!(wallet(&w, "a").await, [], "after {wait} minutes");
        grant(&w.econ, "a", 1_500).await.unwrap();
        w.clock.advance(Duration::hours(24));
        assert_eq!(balance(&w.econ, "a").await, 1_500);
        w.finish().await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_shortfall_comes_from_live_promos_soonest_first_and_never_from_other_buckets() {
    let url = require_db!();
    let w = World::new(&url, "pds").await;
    let receipt = purchase(&w, "a", 300, 1_000).await;
    transfer(&w.econ, "a", "shop", 1_000).await.unwrap();
    // An unrelated promo that expired unused does not pay for what was spent.
    for (minutes, amount) in [(10, 500), (200, 100), (900, 250), (600, 300)] {
        let until = w.now() + Duration::minutes(minutes);
        grant_bucket(&w.econ, "a", PROMO, Some(until), amount).await;
    }
    grant_bucket(&w.econ, "a", CurrencyBucket::Paid, None, 70).await;
    grant(&w.econ, "a", 80).await.unwrap();
    w.clock.advance(Duration::minutes(20));
    let taken = charge_back(&w, &receipt).await;
    let expected = vec![
        promo(-10, 500),
        promo(280, -350),
        ("free".to_string(), None, 80),
        ("paid".to_string(), None, 70),
    ];
    assert_eq!(wallet(&w, "a").await, expected);
    assert_eq!(taken.resulting_balance, -350);
    let from_player: Vec<i64> = (taken.postings.iter())
        .map(|p| p.delta)
        .filter(|d| *d < 0)
        .collect();
    assert_eq!(from_player.iter().sum::<i64>(), -1_000);
    assert_eq!(from_player.len(), 4, "{:?}", taken.postings);
    w.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_paid_purchase_is_not_taken_from_promos() {
    let url = require_db!();
    let w = World::new(&url, "pdo").await;
    grant_bucket(&w.econ, "a", PROMO, Some(w.in_hours(5)), 400).await;
    let receipt = ProviderTxId::new("paid").unwrap();
    let adm = w.econ.admin();
    adm.grant_currency_with_provider(
        &admin(),
        &realm(),
        &receipt,
        &account("a"),
        None,
        &gold(),
        CurrencyBucket::Paid,
        None,
        100,
        &key(),
    )
    .await
    .unwrap();
    let p = w.econ.player();
    let first = SpendPriority::PaidBeforeFree;
    p.transfer_currency(
        &realm(),
        &account("a"),
        None,
        &account("shop"),
        None,
        &gold(),
        100,
        first,
        &key(),
    )
    .await
    .unwrap();
    charge_back(&w, &receipt).await;
    let expected = vec![promo(300, 400), ("paid".to_string(), None, -100)];
    assert_eq!(wallet(&w, "a").await, expected);
    w.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn refunds_repay_a_debt_that_arose_while_the_money_was_in_escrow() {
    let url = require_db!();
    let w = World::new(&url, "pde").await;
    grant(&w.econ, "rival", 5_000).await.unwrap();
    for (n, how) in ["outbid", "buyout", "cancel", "lower", "expire"]
        .iter()
        .enumerate()
    {
        let who = format!("a{n}");
        // The money bid comes from a renewed bucket, so the debt is in another one.
        let receipt = purchase(&w, &who, 600, 1_000).await;
        renew(&w, &who, 1_000, 30).await;
        let trade = w.open(&who, "shop", Duration::hours(1)).await.unwrap();
        let l = w.list("seller", |r| r.buyout_price = Some(3_000)).await;
        if n < 2 {
            bid(&w.econ, l.listing_id, &who, 1_000).await.unwrap();
        } else {
            w.offer(trade.trade_id, &who, 1_000, DEFAULT).await.unwrap();
        }
        charge_back(&w, &receipt).await;
        assert_eq!(
            wallet(&w, &who).await.iter().map(|b| b.2).sum::<i64>(),
            -1_000
        );
        match *how {
            "outbid" => drop(bid(&w.econ, l.listing_id, "rival", 1_100).await.unwrap()),
            "buyout" => drop(w.buyout(l.listing_id, "rival").await.unwrap()),
            "lower" => drop(w.offer(trade.trade_id, &who, 0, DEFAULT).await.unwrap()),
            "cancel" => {
                let p = w.econ.player();
                p.cancel_trade(&realm(), &account(&who), trade.trade_id, &key())
                    .await
                    .unwrap();
            }
            _ => {
                w.clock.advance(Duration::minutes(61));
                assert!(w.econ.sweeper().sweep_expired_trades(9).await.unwrap() >= 1);
            }
        }
        assert_eq!(wallet(&w, &who).await, [], "{how}");
        grant(&w.econ, "rival", 4_000).await.unwrap();
    }
    w.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_deposit_that_comes_back_repays_a_promo_debt() {
    let url = require_db!();
    let w = World::new(&url, "pdd").await;
    let receipt = purchase(&w, "seller", 300, 100).await;
    grant(&w.econ, "buyer", 500).await.unwrap();
    let l = w
        .list("seller", |r| {
            r.listing_deposit = 100;
            r.buyout_price = Some(500);
        })
        .await;
    pause_for(&w, 30).await;
    charge_back(&w, &receipt).await;
    w.buyout(l.listing_id, "buyer").await.unwrap();
    assert_eq!(
        wallet(&w, "seller").await,
        [("free".to_string(), None, 500)]
    );
    w.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_held_sale_and_the_grant_behind_it_can_be_unwound() {
    let url = require_db!();
    let mut cfg = config("pdu");
    cfg.auction_payout_review_window = Duration::hours(24);
    let w = World::with(&url, cfg).await;
    grant_bucket(&w.econ, "a", PROMO, Some(w.in_hours(10)), 1_000).await;
    let granted = latest(&w, EventType::CurrencyGranted).await;
    let l = w.list("s", |r| r.buyout_price = Some(1_000)).await;
    w.buyout(l.listing_id, "a").await.unwrap();
    let sold = latest(&w, EventType::AuctionBuyout).await;
    w.clock.advance(Duration::minutes(30));
    undo(&w, sold, RollbackMode::Strict).await.unwrap();
    let dry = undo(&w, granted, RollbackMode::DryRun).await.unwrap();
    assert_eq!(dry.blocking_reasons, Vec::<String>::new());
    let done = undo(&w, granted, RollbackMode::Strict).await.unwrap();
    assert!(done.executed);
    // The report names the bucket the money was in, not the one it was granted to.
    assert_eq!(done.currency_reversals, dry.currency_reversals);
    let taken: Vec<_> = (done.currency_reversals.iter())
        .filter(|d| d.reversal_delta < 0)
        .collect();
    assert_eq!(taken.len(), 1, "{taken:?}");
    let expiry = account_key_expiry(&taken[0].account_key);
    assert_eq!(expiry, Some(w.now() + Duration::hours(10)));
    assert_eq!(wallet(&w, "a").await, []);
    w.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn transfers_and_sales_are_taken_back_from_renewed_money_too() {
    let url = require_db!();
    let w = World::new(&url, "pdt").await;
    grant_bucket(&w.econ, "a", PROMO, Some(w.in_hours(10)), 1_000).await;
    // `b` got promo money by a transfer and `c` by a sale. Both renewed it since.
    transfer(&w.econ, "a", "b", 400).await.unwrap();
    let paid = latest(&w, EventType::CurrencyTransferred).await;
    let l = w.list("c", |r| r.buyout_price = Some(600)).await;
    w.buyout(l.listing_id, "a").await.unwrap();
    let sold = latest(&w, EventType::AuctionBuyout).await;
    renew(&w, "b", 400, 30).await;
    renew(&w, "c", 600, 30).await;
    for (tx, who) in [(sold, "c"), (paid, "b")] {
        let done = undo(&w, tx, RollbackMode::Strict).await.unwrap();
        assert!(done.executed);
        assert_eq!(wallet(&w, who).await, [], "{who}");
    }
    assert_eq!(wallet(&w, "a").await, [promo(540, 1_000)]);
    w.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn money_of_a_listing_that_ended_before_a_pause_is_not_burnt_by_it() {
    let url = require_db!();
    let w = World::new(&url, "pdl").await;
    grant_bucket(&w.econ, "s", PROMO, Some(w.in_hours(5)), 100).await;
    grant_bucket(&w.econ, "a", PROMO, Some(w.in_hours(13)), 1_000).await;
    let l = w.list("s", |r| r.listing_deposit = 100).await;
    bid(&w.econ, l.listing_id, "a", 1_000).await.unwrap();
    w.clock.advance(Duration::minutes(61));
    pause_for(&w, 12 * 60).await;
    assert_eq!(w.auction(l.listing_id).await.expires_at, l.expires_at);
    assert_eq!(w.econ.sweeper().sweep_expired_auctions(9).await.unwrap(), 1);
    assert_eq!(wallet(&w, "s").await, [promo(239, 100), promo(719, 1_000)]);
    w.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_pause_and_a_very_late_sweep_do_not_add_the_pause_twice() {
    let url = require_db!();
    let mut cfg = config("pdv");
    cfg.auction_payout_review_window = Duration::hours(1);
    let w = World::with(&url, cfg).await;
    for (who, seller) in [("a", "s"), ("b", "t")] {
        grant_bucket(&w.econ, who, PROMO, Some(w.in_hours(3)), 1_000).await;
        let l = w.list(seller, |_| {}).await;
        bid(&w.econ, l.listing_id, who, 1_000).await.unwrap();
    }
    w.clock.advance(Duration::hours(1));
    pause_for(&w, 10 * 60).await;
    // The sweeper was down for another day. The money had two hours left at the deadline.
    w.clock.advance(Duration::hours(24));
    assert_eq!(w.econ.sweeper().sweep_expired_auctions(1).await.unwrap(), 1);
    let reversed = latest(&w, EventType::AuctionExpired).await;
    undo(&w, reversed, RollbackMode::Strict).await.unwrap();
    assert_eq!(w.econ.sweeper().sweep_expired_auctions(1).await.unwrap(), 1);
    w.clock.advance(Duration::hours(1));
    assert_eq!(
        w.econ.sweeper().sweep_due_auction_payouts(9).await.unwrap(),
        1
    );
    let mut credited = Vec::new();
    for who in ["a", "b", "s", "t"] {
        credited.extend(wallet(&w, who).await);
    }
    credited.sort();
    assert_eq!(credited, [promo(60, 1_000), promo(120, 1_000)]);
    w.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn money_taken_instead_of_escrowed_money_is_replaced_by_it() {
    let url = require_db!();
    let w = World::new(&url, "pdr").await;
    grant_bucket(&w.econ, "a", PROMO, Some(w.in_hours(2)), 200).await;
    transfer(&w.econ, "a", "b", 200).await.unwrap();
    let paid = latest(&w, EventType::CurrencyTransferred).await;
    let receipt = purchase(&w, "b", 300, 200).await;
    let trade = w.open("b", "shop", Duration::hours(1)).await.unwrap();
    w.offer(trade.trade_id, "b", 200, DEFAULT).await.unwrap();
    // The money received is in the trade, so undoing the transfer takes the purchase instead.
    undo(&w, paid, RollbackMode::Strict).await.unwrap();
    assert_eq!(wallet(&w, "b").await, []);
    w.clock.advance(Duration::hours(3));
    assert_eq!(w.econ.sweeper().sweep_expired_trades(9).await.unwrap(), 1);
    assert_eq!(wallet(&w, "b").await, [promo(-60, 200)]);
    charge_back(&w, &receipt).await;
    assert_eq!(wallet(&w, "b").await, []);
    w.finish().await;
}
