//! Rollbacks racing each other, chargebacks, and players using the same assets.
#![allow(clippy::unwrap_used, clippy::expect_used)]

mod common;

use common::rollback::{World, craft_request};
use common::*;
use std::future::Future;
use tokio::sync::Barrier;

const ROUNDS: usize = 40;
const STRICT: RollbackMode = RollbackMode::Strict;
const COMPENSATING: RollbackMode = RollbackMode::Compensating;

/// Runs both operations from the same instant on different tasks.
async fn race<A, B>(
    a: impl Future<Output = A> + Send + 'static,
    b: impl Future<Output = B> + Send + 'static,
) -> (A, B)
where
    A: Send + 'static,
    B: Send + 'static,
{
    let gate = Arc::new(Barrier::new(2));
    let other = gate.clone();
    let first = tokio::spawn(async move {
        gate.wait().await;
        a.await
    });
    let second = tokio::spawn(async move {
        other.wait().await;
        b.await
    });
    (first.await.unwrap(), second.await.unwrap())
}

fn rollback(
    w: &World,
    tx: TxId,
    mode: RollbackMode,
) -> impl Future<Output = Result<RollbackReport>> + Send + 'static {
    let econ = w.econ.clone();
    async move {
        econ.admin()
            .rollback_tx(&admin(), &realm(), tx, mode, &key())
            .await
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn two_rollbacks_of_one_transaction_apply_once() {
    let url = require_db!();
    let w = World::new(&url, "racetwo").await;
    w.grant("a", 100_000).await;
    w.grant("smith", 100_000).await;
    for round in 0..ROUNDS {
        let paid = w.pay("a", "b", 10).await.unwrap();
        w.grant("b", 10).await;
        let ore = w.mint("smith", "ore", 2).await;
        let crafted = w.craft(ore, 2, 5).await.unwrap().tx_id;
        for tx in [paid, crafted] {
            let before = (w.balance("a").await, w.balance("smith").await);
            let (x, y) = race(rollback(&w, tx, COMPENSATING), rollback(&w, tx, STRICT)).await;
            let ok = usize::from(x.is_ok()) + usize::from(y.is_ok());
            assert_eq!(ok, 1, "round {round}: {x:?} {y:?}");
            let err = x.err().or(y.err()).unwrap();
            assert_eq!(err.code(), "RollbackBlocked", "{err}");
            let refunded = w.balance("a").await - before.0 + w.balance("smith").await - before.1;
            assert_eq!(refunded, if tx == paid { 10 } else { 5 });
        }
        assert_eq!(w.item(ore).await.unwrap().quantity, 2);
    }
    let claimed = count(&w.econ, "SELECT count(*) FROM {{S}}.rolled_back_txs").await;
    assert_eq!(claimed, 2 * ROUNDS as i64);
    w.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn rollback_and_chargeback_of_one_grant_take_the_money_once() {
    let url = require_db!();
    let w = World::new(&url, "raceiap").await;
    let mut rollbacks_won = 0;
    for round in 0..ROUNDS {
        let provider = format!("steam{round}");
        let player = format!("p{round}");
        let tx = w.provider_grant(&provider, &player, 100).await;
        let econ = w.econ.clone();
        let claw = async move {
            econ.admin()
                .execute_chargeback_clawback(
                    &admin(),
                    &realm(),
                    &ProviderTxId::new(provider).unwrap(),
                    false,
                    &key(),
                )
                .await
        };
        let (x, y) = race(rollback(&w, tx, COMPENSATING), claw).await;
        assert_ne!(x.is_ok(), y.is_ok(), "round {round}: {x:?} {y:?}");
        rollbacks_won += usize::from(x.is_ok());
        let err = x.err().or(y.err()).unwrap();
        assert_eq!(err.code(), "AlreadyClawedBack", "{err}");
        assert_eq!(w.balance(&player).await, 0, "round {round}");
    }
    eprintln!("rollback won {rollbacks_won} of {ROUNDS} races");
    w.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn rollback_racing_a_transfer_of_the_same_item_never_moves_it_twice() {
    let url = require_db!();
    let w = World::new(&url, "raceitem").await;
    for round in 0..ROUNDS {
        let item = w.mint("a", "sword", 1).await;
        let tx = w.move_item("a", item, "b").await.unwrap();
        let econ = w.econ.clone();
        let onward = async move {
            econ.player()
                .transfer_item(
                    &realm(),
                    &account("b"),
                    item,
                    &account("c"),
                    None,
                    &bag(),
                    None,
                    &key(),
                )
                .await
        };
        let mode = if round % 2 == 0 { STRICT } else { COMPENSATING };
        let (x, y) = race(rollback(&w, tx, mode), onward).await;
        let live = w.item(item).await.unwrap();
        match (x, y) {
            // The rollback came first, so `b` no longer had the item to give away.
            (Ok(report), Err(err)) => {
                assert_eq!(err.code(), "UnauthorizedOwner", "{err}");
                assert!(report.tainted_items.is_empty());
                assert_eq!(live.account_id, account("a"));
            }
            (Err(err), Ok(_)) => {
                assert_eq!((err.code(), mode), ("RollbackBlocked", STRICT), "{err}");
                assert_eq!(live.account_id, account("c"));
            }
            (Ok(report), Ok(_)) => {
                assert_eq!(mode, COMPENSATING);
                assert_eq!(report.tainted_items, [item]);
                assert_eq!(live.account_id, account("c"));
            }
            other => panic!("round {round}: {other:?}"),
        }
    }
    w.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn rollback_racing_trades_and_payouts_keeps_every_coin_and_item() {
    let url = require_db!();
    let w = World::new(&url, "racetrade").await;
    for who in ["a", "b", "c", "seller", "buyer"] {
        w.grant(who, 100_000).await;
    }
    for round in 0..ROUNDS {
        // The item given in a trade is offered onward while the trade is rolled back.
        let item = w.mint("a", "sword", 1).await;
        let (trade, _) = w.open_trade("a", "b").await;
        w.offer_item(trade.trade_id, "a", item).await;
        w.offer_gold(trade.trade_id, "b", 50).await;
        let tx = w.commit_trade(trade.trade_id, "a", "b").await;
        let (next, _) = w.open_trade("b", "c").await;
        let econ = w.econ.clone();
        let offer = async move {
            econ.player()
                .add_trade_item(&realm(), &account("b"), next.trade_id, item, &key())
                .await
        };
        let (x, y) = race(rollback(&w, tx, STRICT), offer).await;
        assert_ne!(x.is_ok(), y.is_ok(), "round {round}: {x:?} {y:?}");
        w.econ
            .player()
            .cancel_trade(&realm(), &account("b"), next.trade_id, &key())
            .await
            .unwrap();
        let live = w.item(item).await.unwrap();
        let owner = if x.is_ok() { "a" } else { "b" };
        assert_eq!(live.account_id, account(owner));
        assert!(live.lock.is_none());

        // A held payout is released while its sale is rolled back.
        let listing = w.list("seller", 100).await.listing_id;
        w.hold_payout(listing, 1).await;
        let before = (w.balance("seller").await, w.balance("buyer").await);
        let sale = w.buyout(listing, "buyer").await;
        w.clock.advance(Duration::hours(2));
        let econ = w.econ.clone();
        let release = async move { econ.sweeper().sweep_due_auction_payouts(5).await };
        let (x, y) = race(rollback(&w, sale, STRICT), release).await;
        x.unwrap();
        y.unwrap();
        // The refundable deposit of 5 is with the seller either way.
        assert_eq!(w.balance("seller").await, before.0 + 5);
        assert_eq!(w.balance("buyer").await, before.1);
    }
    w.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn many_rollbacks_and_payments_between_the_same_wallets_do_not_deadlock() {
    let url = require_db!();
    let w = World::new(&url, "racemesh").await;
    let players = ["a", "b", "c", "d"];
    for who in players {
        w.grant(who, 10_000).await;
    }
    let mut targets = Vec::new();
    for i in 0..24 {
        targets.push(
            w.pay(players[i % 4], players[(i + 1) % 4], 10)
                .await
                .unwrap(),
        );
    }
    let mut tasks = tokio::task::JoinSet::new();
    for (i, tx) in targets.into_iter().enumerate() {
        let undo = rollback(&w, tx, STRICT);
        tasks.spawn(async move { undo.await.map(|_| ()) });
        let econ = w.econ.clone();
        tasks.spawn(async move { transfer(&econ, players[(i + 2) % 4], players[i % 4], 1).await });
    }
    while let Some(result) = tasks.join_next().await {
        result.unwrap().unwrap();
    }
    let mut total = 0;
    for who in players {
        total += w.balance(who).await;
    }
    assert_eq!(total, 40_000);
    w.finish().await;
}

/// Whoever comes first, the item has exactly one owner and the erased id is gone: either the
/// item came back in time and was erased with the player, or it can no longer be returned.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn rollback_racing_the_erasure_of_the_previous_owner_does_not_bring_the_id_back() {
    let url = require_db!();
    let w = World::new(&url, "raceerase").await;
    let (mut returned, mut refused) = (0, 0);
    // Head start of the rollback in milliseconds: raised when it lost and lowered when it won,
    // so that both orders occur however slow the server is.
    let mut head_start = 0u64;
    for round in 0..ROUNDS {
        let who = format!("pii-{round}-owner");
        // A returned item, and a consumed input that the rollback inserts again.
        let (target, item) = if round % 2 == 0 {
            let item = w.mint(&who, "sword", 1).await;
            (w.move_item(&who, item, "b").await.unwrap(), item)
        } else {
            w.grant(&who, 10).await;
            let ore = w.mint(&who, "ore", 2).await;
            let mut request = craft_request(ore, 2, 5);
            request.account_id = account(&who);
            let crafted = w.econ.player().craft(&request, &key()).await.unwrap();
            (crafted.tx_id, ore)
        };
        let econ = w.econ.clone();
        let player = account(&who);
        let erase = async move {
            tokio::time::sleep(std::time::Duration::from_millis(head_start)).await;
            econ.admin()
                .anonymize_subject(&admin(), &realm(), &player)
                .await
        };
        let (rolled_back, erased) = race(rollback(&w, target, STRICT), erase).await;
        let alias = format!("erased:{}", erased.unwrap().subject_id);
        let owner = w.item(item).await.map(|i| i.account_id.to_string());
        match rolled_back {
            Ok(report) => {
                assert!(report.executed);
                assert_eq!(owner, Some(alias), "round {round}");
                returned += 1;
                head_start /= 2;
            }
            Err(e) => {
                assert_eq!(e.code(), "RollbackBlocked", "{e}");
                let kept = (round % 2 == 0).then(|| "b".to_string());
                assert_eq!(owner, kept, "round {round}");
                refused += 1;
                head_start = head_start * 3 / 2 + 2;
            }
        }
        assert_eq!(
            columns_containing(&w.econ, &who).await,
            Vec::<String>::new(),
            "round {round}"
        );
    }
    eprintln!("{returned} returned, {refused} refused");
    assert!(
        returned > 0 && refused > 0,
        "both orders must occur: {returned} returned, {refused} refused"
    );
    w.finish().await;
}
