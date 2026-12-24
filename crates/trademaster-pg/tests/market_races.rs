//! Races between players, operators, and sweepers.
#![allow(clippy::unwrap_used, clippy::expect_used)]

mod common;

use common::market::*;
use common::*;
use std::time::Duration as StdDuration;
use tokio::sync::Barrier;
use tokio::task::JoinSet;

const DEFAULT: SpendPriority = SpendPriority::SoonestExpiringFirst;

/// Waits until some session of this schema waits for an advisory lock.
async fn until_someone_waits_for_a_gate(econ: &PgEconomy) {
    for _ in 0..200 {
        let waiting = count(
            econ,
            "SELECT count(*) FROM pg_locks l JOIN pg_stat_activity a USING (pid) \
             WHERE l.locktype = 'advisory' AND NOT l.granted AND a.datname = current_database()",
        )
        .await;
        if waiting > 0 {
            return;
        }
        tokio::time::sleep(StdDuration::from_millis(10)).await;
    }
    panic!("nothing ever waited");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn engaging_in_many_trades_at_once_uses_one_slot() {
    let url = require_db!();
    let w = Arc::new(World::new(&url, "rengage").await);
    for round in 0..8 {
        let victim = format!("victim{round}");
        grant(&w.econ, &victim, 100).await.unwrap();
        let mut invitations = Vec::new();
        for i in 0..6 {
            let from = format!("stranger{round}_{i}");
            let trade = w.open(&from, &victim, Duration::hours(1)).await.unwrap();
            invitations.push(trade.trade_id);
        }
        let barrier = Arc::new(Barrier::new(7));
        let mut tasks = JoinSet::new();
        for (i, trade) in invitations.into_iter().enumerate() {
            let (w, barrier, victim) = (w.clone(), barrier.clone(), victim.clone());
            let item = mint(&w.econ, &victim).await;
            tasks.spawn(async move {
                barrier.wait().await;
                let (p, r, who) = (w.econ.player(), realm(), account(&victim));
                match i % 3 {
                    0 => w.offer(trade, &victim, 5, DEFAULT).await,
                    1 => p.confirm_trade(&r, &who, trade, 1, &key()).await,
                    _ => {
                        p.add_trade_item(&r, &who, trade, item.instance_id, &key())
                            .await
                    }
                }
            });
        }
        let (w2, b2, v2) = (w.clone(), barrier.clone(), victim.clone());
        tasks.spawn(async move {
            b2.wait().await;
            w2.open(&v2, "friend", Duration::hours(1)).await
        });
        let mut won = 0;
        while let Some(result) = tasks.join_next().await {
            match result.unwrap() {
                Ok(_) => won += 1,
                Err(err) => assert_eq!(err.code(), "CapExceeded", "{err}"),
            }
        }
        assert_eq!(won, 1, "round {round}");
    }
    let w = Arc::into_inner(w).unwrap();
    w.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_pause_waits_for_bids_in_flight_and_admits_none_after_it() {
    let url = require_db!();
    let w = Arc::new(World::new(&url, "rpause").await);
    for who in ["a", "b"] {
        grant(&w.econ, who, 1_000).await.unwrap();
    }
    let listing = w.list("seller", |_| {}).await.listing_id;

    // The first bid has passed the pause check and waits for the listing.
    let mut row = w.econ.pool().begin().await.unwrap();
    stmt::query(
        &w.econ
            .sql("SELECT 1 FROM {{S}}.auction_listings FOR UPDATE"),
    )
    .execute(&mut *row)
    .await
    .unwrap();
    let e = w.econ.clone();
    let first = tokio::spawn(async move { bid(&e, listing, "a", 100).await });
    tokio::time::sleep(StdDuration::from_millis(300)).await;
    let e = w.econ.clone();
    let pause = tokio::spawn(async move {
        e.admin()
            .set_auctions_paused(&admin(), &realm(), true)
            .await
    });
    until_someone_waits_for_a_gate(&w.econ).await;
    let e = w.econ.clone();
    let second = tokio::spawn(async move { bid(&e, listing, "b", 200).await });
    tokio::time::sleep(StdDuration::from_millis(300)).await;
    assert!(
        !pause.is_finished(),
        "a bid that may still commit is in flight"
    );

    row.rollback().await.unwrap();
    first.await.unwrap().unwrap();
    pause.await.unwrap().unwrap();
    assert_eq!(
        second.await.unwrap().unwrap_err().code(),
        "CircuitBreakerActive"
    );
    assert_eq!(w.auction(listing).await.highest_bid, Some(100));
    Arc::into_inner(w).unwrap().finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn nothing_commits_after_a_pause_returned() {
    let url = require_db!();
    let w = Arc::new(World::new(&url, "rafter").await);
    let events = "SELECT count(*) FROM {{S}}.economy_event_log \
                  WHERE event_type IN ('AuctionBidPlaced', 'CurrencyTransferred')";
    for i in 0..8 {
        grant(&w.econ, &format!("p{i}"), 100_000).await.unwrap();
    }
    for round in 0..5 {
        let listing = w.list("seller", |_| {}).await.listing_id;
        let mut tasks = JoinSet::new();
        for i in 0..8 {
            let w = w.clone();
            tasks.spawn(async move {
                let who = format!("p{i}");
                for step in 0..40_i64 {
                    let err = if i % 2 == 0 {
                        bid(&w.econ, listing, &who, 100 + step * 8 + i).await.err()
                    } else {
                        transfer(&w.econ, &who, "q", 1).await.err()
                    };
                    match err.as_ref().map(EconomyError::code) {
                        None | Some("BidTooLow") => {}
                        Some("CircuitBreakerActive") => return,
                        Some(code) => panic!("{code}: {err:?}"),
                    }
                }
            });
        }
        tokio::time::sleep(StdDuration::from_millis(20 + round * 25)).await;
        tokio::join!(w.pause_auctions(true), w.pause_trading(true));
        let at_pause = count(&w.econ, events).await;
        while let Some(done) = tasks.join_next().await {
            done.unwrap();
        }
        assert_eq!(count(&w.econ, events).await, at_pause, "round {round}");
        tokio::join!(w.pause_auctions(false), w.pause_trading(false));
    }
    Arc::into_inner(w).unwrap().finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn pausing_and_resuming_under_bids_cancels_and_sweeps_loses_nothing() {
    let url = require_db!();
    let w = Arc::new(World::new(&url, "rstorm").await);
    for i in 0..6 {
        let who = format!("p{i}");
        grant(&w.econ, &who, 100_000).await.unwrap();
        // Buckets that pauses move around while they are bid.
        for hours in 50..56 {
            let promo = CurrencyBucket::PromoExpiring;
            grant_bucket(&w.econ, &who, promo, Some(w.in_hours(hours)), 150).await;
        }
    }
    for i in 0..30 {
        let seller = format!("p{}", i % 6);
        w.list(&seller, |r| {
            r.listing_deposit = 5;
            r.expires_at = w.now() + Duration::seconds(20 + i * 7);
            r.extend_on_late_bid_secs = 10;
        })
        .await;
    }
    let ids: Arc<Vec<(ListingId, String)>> = Arc::new(
        texts(
            &w.econ,
            "SELECT listing_id || ' ' || seller_account_id FROM {{S}}.auction_listings",
        )
        .await
        .iter()
        .map(|row| {
            let (id, seller) = row.split_once(' ').unwrap();
            (id.parse().unwrap(), seller.to_string())
        })
        .collect(),
    );
    let mut tasks = JoinSet::new();
    for i in 0..6_usize {
        let (w, ids) = (w.clone(), ids.clone());
        tasks.spawn(async move {
            for step in 0..60_usize {
                let (id, seller) = &ids[(step * 7 + i * 5) % ids.len()];
                let result = if step % 9 == 0 {
                    w.econ
                        .player()
                        .cancel_auction(&realm(), *id, &account(seller), &key())
                        .await
                        .map(|_| ())
                } else {
                    let amount = 100 + (step as i64) * 3;
                    bid(&w.econ, *id, &format!("p{i}"), amount)
                        .await
                        .map(|_| ())
                };
                if let Err(err) = result {
                    assert!(
                        [
                            "BidTooLow",
                            "InvalidAuctionState",
                            "InvalidInput",
                            "CircuitBreakerActive"
                        ]
                        .contains(&err.code()),
                        "{err}"
                    );
                }
            }
        });
    }
    for _ in 0..2 {
        let w = w.clone();
        tasks.spawn(async move {
            for _ in 0..40 {
                w.clock.advance(Duration::seconds(3));
                let summary = w.econ.sweeper().sweep_all(5).await;
                assert!(summary.is_ok(), "{summary:?}");
            }
        });
    }
    let w2 = w.clone();
    tasks.spawn(async move {
        for _ in 0..15 {
            w2.pause_auctions(true).await;
            tokio::time::sleep(StdDuration::from_millis(15)).await;
            w2.pause_auctions(false).await;
            tokio::time::sleep(StdDuration::from_millis(15)).await;
        }
    });
    while let Some(done) = tasks.join_next().await {
        done.unwrap();
    }

    w.clock.advance(Duration::days(2));
    assert!(w.econ.sweeper().sweep_all(100).await.is_ok());
    assert_eq!(
        count(
            &w.econ,
            "SELECT count(*) FROM {{S}}.auction_listings WHERE status = 'active'"
        )
        .await,
        0
    );
    assert_eq!(
        count(
            &w.econ,
            "SELECT count(*) FROM {{S}}.currency_accounts WHERE account_id = 'escrow' AND balance <> 0"
        )
        .await,
        0
    );
    Arc::into_inner(w).unwrap().finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn several_sweepers_complete_each_row_once_around_a_broken_one() {
    let url = require_db!();
    let w = Arc::new(World::new(&url, "rsweep").await);
    grant(&w.econ, "buyer", 10_000).await.unwrap();
    for i in 0..24 {
        let l = w.list(&format!("s{i}"), |_| {}).await;
        bid(&w.econ, l.listing_id, "buyer", 100).await.unwrap();
        if i == 0 {
            exec(
                &w.econ,
                &format!(
                    "UPDATE {{{{S}}}}.currency_accounts SET balance = 0 WHERE account_key LIKE '%:{}:%'",
                    l.listing_id
                ),
            )
            .await
            .unwrap();
        }
    }
    w.clock.advance(Duration::hours(2));
    let mut tasks = JoinSet::new();
    for _ in 0..6 {
        let w = w.clone();
        tasks.spawn(async move { w.econ.sweeper().sweep_expired_auctions(100).await.unwrap() });
    }
    let mut settled = 0;
    while let Some(done) = tasks.join_next().await {
        settled += done.unwrap();
    }
    // Workers skip rows another one holds, so one more run may be needed.
    settled += w.econ.sweeper().sweep_expired_auctions(100).await.unwrap();
    assert_eq!(settled, 23);
    for i in 1..24 {
        assert_eq!(balance(&w.econ, &format!("s{i}")).await, 100);
    }
    drop_schema(&w.econ).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_hold_racing_the_release_either_holds_or_reports_that_it_came_too_late() {
    let url = require_db!();
    let w = Arc::new(World::new(&url, "rhold").await);
    grant(&w.econ, "buyer", 10_000).await.unwrap();
    let mut sold = Vec::new();
    for i in 0..20 {
        let seller = format!("s{i}");
        let l = w.list(&seller, |r| r.buyout_price = Some(100)).await;
        w.econ
            .admin()
            .set_auction_payout_hold(&admin(), &realm(), l.listing_id, w.in_hours(1))
            .await
            .unwrap();
        w.buyout(l.listing_id, "buyer").await.unwrap();
        sold.push((seller, l.listing_id));
    }
    w.clock.advance(Duration::hours(1));
    let later = w.in_hours(24);
    let mut tasks = JoinSet::new();
    for (seller, id) in sold {
        let w = w.clone();
        tasks.spawn(async move {
            let held = w
                .econ
                .admin()
                .extend_auction_payout_hold(&admin(), &realm(), id, later)
                .await;
            (seller, held)
        });
    }
    let e = w.econ.clone();
    let sweeper =
        tokio::spawn(async move { e.sweeper().sweep_due_auction_payouts(100).await.unwrap() });
    let mut results = Vec::new();
    while let Some(done) = tasks.join_next().await {
        results.push(done.unwrap());
    }
    sweeper.await.unwrap();
    for (seller, held) in results {
        let paid = balance(&w.econ, &seller).await;
        match held {
            Ok(_) => assert_eq!(paid, 0, "{seller} was paid although the hold was accepted"),
            Err(err) => {
                assert_eq!(err.code(), "InvalidAuctionState");
                assert_eq!(paid, 100);
            }
        }
    }
    Arc::into_inner(w).unwrap().finish().await;
}
