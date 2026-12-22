//! LiveOps rollback: what is reversed is reversed completely, everything else is refused.
#![allow(clippy::unwrap_used, clippy::expect_used)]

mod common;

use common::rollback::{World, craft_request, tpl};
use common::*;
use std::collections::BTreeMap;

const STRICT: RollbackMode = RollbackMode::Strict;
const COMPENSATING: RollbackMode = RollbackMode::Compensating;
const DRY: RollbackMode = RollbackMode::DryRun;

// --- Defects ------------------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn craft_rollback_restores_inputs_and_fee_and_removes_outputs() {
    let url = require_db!();
    let w = World::new(&url, "rbcraft").await;
    w.grant("smith", 100).await;
    let ore = w.mint_with("smith", "ore", 4, json!({"purity": 9})).await;
    let before = w.assets().await;
    let original = w.item(ore).await.unwrap();

    let craft = w.craft(ore, 4, 30).await.unwrap();
    assert!(w.item(ore).await.is_none());
    let report = w.rollback(craft.tx_id, STRICT).await.unwrap();

    assert!(report.executed);
    assert_eq!(report.restored_items, [ore]);
    assert_eq!(report.removed_items, [craft.minted_outputs[0].instance_id]);
    assert_eq!(w.assets().await, before);
    assert_eq!(
        w.item(ore).await.unwrap(),
        ItemInstance {
            version: original.version + 1,
            ..original
        }
    );
    w.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn craft_rollback_returns_units_to_a_partly_consumed_stack() {
    let url = require_db!();
    let w = World::new(&url, "rbpart").await;
    w.grant("smith", 100).await;
    let ore = w.mint("smith", "ore", 10).await;
    let first = w.craft(ore, 4, 1).await.unwrap();
    w.craft(ore, 5, 1).await.unwrap();
    w.rollback(first.tx_id, STRICT).await.unwrap();
    assert_eq!(w.item(ore).await.unwrap().quantity, 5);
    assert_eq!(w.balance("smith").await, 99);
    w.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn craft_rollback_is_refused_once_the_output_left_or_the_event_lacks_snapshots() {
    let url = require_db!();
    let w = World::new(&url, "rbcgone").await;
    w.grant("smith", 100).await;
    let ore = w.mint("smith", "ore", 4).await;
    let craft = w.craft(ore, 4, 30).await.unwrap();
    let output = craft.minted_outputs[0].instance_id;
    w.move_item("smith", output, "friend").await.unwrap();
    w.assert_refused(craft.tx_id, "output moved").await;

    let ore = w.mint("smith", "ore", 4).await;
    let old = w.craft(ore, 4, 30).await.unwrap().tx_id;
    strip_event_fields(&w, old, &["consumed_items", "currency_fees"]).await;
    w.assert_refused(old, "craft recorded without snapshots")
        .await;
    w.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn mint_rollback_removes_an_untouched_stack_and_taints_a_touched_one() {
    let url = require_db!();
    let w = World::new(&url, "rbmint").await;
    let clean = w.mint("p", "sword", 3).await;
    let tx = w.last_tx(EventType::ItemMinted).await;
    let report = w.rollback(tx, STRICT).await.unwrap();
    assert_eq!(report.removed_items, [clean]);
    assert!(w.item(clean).await.is_none());

    let touched = w.mint("p", "sword", 3).await;
    let tx = w.last_tx(EventType::ItemMinted).await;
    w.move_item("p", touched, "p").await.unwrap();
    let dry = w.rollback(tx, DRY).await.unwrap();
    assert_eq!(dry.items[0].status, RollbackItemStatus::StateModified);
    assert!(dry.hard_blocking_reasons.is_empty());
    let err = w.rollback(tx, STRICT).await.unwrap_err();
    assert_eq!(err.code(), "RollbackBlocked");
    let report = w.rollback(tx, COMPENSATING).await.unwrap();
    assert_eq!(report.tainted_items, [touched]);
    assert_eq!(w.item(touched).await.unwrap().metadata["tainted"], true);
    w.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn refused_bid_rollback_leaves_the_listing_settleable() {
    let url = require_db!();
    let w = World::new(&url, "rbbid").await;
    w.grant("seller", 5).await;
    w.grant("bidder", 100).await;
    let listing = w.list("seller", 100).await;
    let bid = w.bid(listing.listing_id, "bidder", 100).await;
    w.assert_refused(bid, "bid").await;

    w.clock.advance(Duration::hours(2));
    let settled = w.econ.sweeper().sweep_expired_auctions(10).await.unwrap();
    assert_eq!(settled, 1);
    assert_eq!(w.balance("bidder").await, 0);
    assert_eq!(w.balance("seller").await, 95);
    w.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn refused_trade_deposit_rollback_leaves_the_trade_expirable() {
    let url = require_db!();
    let w = World::new(&url, "rbdep").await;
    w.grant("a", 100).await;
    let (trade, _) = w.open_trade("a", "b").await;
    let deposit = w.offer_gold(trade.trade_id, "a", 60).await;
    w.assert_refused(deposit, "trade deposit").await;
    w.clock.advance(Duration::hours(2));
    let swept = w.econ.sweeper().sweep_expired_trades(10).await.unwrap();
    assert_eq!(swept, 1);
    assert_eq!(w.balance("a").await, 100);
    w.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn provider_grant_is_taken_back_only_once() {
    let url = require_db!();
    let w = World::new(&url, "rbiap").await;
    let tx = w.provider_grant("a", "p", 100).await;
    w.rollback(tx, STRICT).await.unwrap();
    assert_eq!(w.balance("p").await, 0);
    assert_eq!(
        w.chargeback("a").await.unwrap_err().code(),
        "AlreadyClawedBack"
    );
    assert_eq!(w.balance("p").await, 0);

    let tx = w.provider_grant("b", "p", 100).await;
    w.chargeback("b").await.unwrap();
    let dry = w.rollback(tx, DRY).await.unwrap();
    assert!(!dry.hard_blocking_reasons.is_empty());
    for mode in [STRICT, COMPENSATING] {
        assert_eq!(
            w.rollback(tx, mode).await.unwrap_err().code(),
            "AlreadyClawedBack"
        );
    }
    assert_eq!(w.balance("p").await, 0);
    w.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn strict_rollback_refuses_debt_even_where_debt_is_already_allowed() {
    let url = require_db!();
    let w = World::new(&url, "rbdebt").await;
    w.provider_grant("tx", "p", 100).await;
    let spent = w.pay("p", "q", 100).await.unwrap();
    w.chargeback("tx").await.unwrap();
    let grant = w.grant_in("p", CurrencyBucket::Paid, 150).await;
    assert_eq!(w.balance("p").await, 50);

    let before = w.digest().await;
    let dry = w.rollback(grant, DRY).await.unwrap();
    assert!(dry.currency_reversals.iter().any(|d| d.would_go_negative));
    let err = w.rollback(grant, STRICT).await.unwrap_err();
    assert_eq!(err.code(), "RollbackBlocked");
    assert_eq!(w.digest().await, before);

    w.rollback(grant, COMPENSATING).await.unwrap();
    assert_eq!(w.balance("p").await, -100);
    // Paying an indebted player back only shrinks the debt.
    w.rollback(spent, STRICT).await.unwrap();
    assert_eq!(w.balance("p").await, 0);
    w.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn dry_run_writes_nothing_even_for_owners_without_an_identity() {
    let url = require_db!();
    let w = World::new(&url, "rbdry").await;
    let item = w.mint("a", "sword", 1).await;
    let tx = w.move_item("a", item, "b").await.unwrap();
    // Owner known to the item table only, as after an import from another system.
    exec(
        &w.econ,
        "UPDATE {{S}}.item_instances SET account_id = 'stranger'",
    )
    .await
    .unwrap();
    let before = w.digest().await;
    let dry = w.rollback(tx, DRY).await.unwrap();
    assert_eq!(dry.items[0].status, RollbackItemStatus::MovedDownstream);
    assert_eq!(dry.items[0].current_owner_subject, None);
    assert_eq!(w.digest().await, before);
    w.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn repeated_rollback_replays_under_its_key_and_is_refused_under_another() {
    let url = require_db!();
    let w = World::new(&url, "rbtwice").await;
    w.grant("a", 100).await;
    let tx = w.pay("a", "b", 40).await.unwrap();
    let k = key();
    let first = w.rollback_as(tx, STRICT, &k).await.unwrap();
    let after = w.digest().await;
    assert_eq!(w.rollback_as(tx, STRICT, &k).await.unwrap(), first);
    assert_eq!(w.digest().await, after);
    assert_eq!(w.balance("a").await, 100);
    w.assert_refused(tx, "second rollback").await;
    w.assert_refused(first.rollback_tx_id.unwrap(), "rollback of a rollback")
        .await;
    w.finish().await;
}

// --- Every event type ---------------------------------------------------------------------------

/// What must happen when the transaction containing an event is rolled back.
enum Expect {
    /// Every asset is back where it was in the captured state.
    Reversed(BTreeMap<String, String>),
    Refused,
}

/// Writes an event no Postgres operation emits on its own, in its own transaction.
async fn bare_event(w: &World, event_type: EventType) -> TxId {
    let tx = TxId::new_v7(w.now());
    let (mut conn, _) = w.econ.begin_tx().await.unwrap();
    stmt::query(&w.econ.sql(
        "INSERT INTO {{S}}.economy_event_log \
         (event_id, occurred_at, realm_id, tx_id, correlation_id, source, event_type, state_after) \
         VALUES (gen_random_uuid(), $1, 'eu', $2, gen_random_uuid(), 'risk_engine', $3, '{}')",
    ))
    .bind(w.now())
    .bind(tx.as_uuid())
    .bind(event_type.as_str())
    .execute(&mut *conn)
    .await
    .unwrap();
    conn.commit().await.unwrap();
    tx
}

/// Removes fields from the `state_after` of a stored event, as if an older release wrote it.
async fn strip_event_fields(w: &World, tx: TxId, fields: &[&str]) {
    let removal: String = fields.iter().map(|f| format!(" - '{f}'")).collect();
    exec(
        &w.econ,
        &format!(
            "SET LOCAL session_replication_role = replica; \
             UPDATE {{{{S}}}}.economy_event_log SET state_after = state_after{removal} \
             WHERE tx_id = '{tx}'"
        ),
    )
    .await
    .unwrap();
}

/// Runs an operation that records `event_type` and returns its transaction.
async fn transaction_with(w: &World, event_type: EventType) -> (TxId, Expect) {
    use EventType as E;
    for who in ["alice", "bob", "carol", "smith"] {
        w.grant(who, 1_000).await;
    }
    let gm = admin();
    let (r, alice) = (realm(), account("alice"));
    let player = w.econ.player();
    let ops = w.econ.admin();
    let lock = LockRef::new("quest").unwrap();
    let item = w.mint_with("alice", "sword", 6, json!({"gem": 1})).await;
    let before = w.assets().await;
    let refused = |tx| (tx, Expect::Refused);
    match event_type {
        E::ItemMinted => {
            w.mint("alice", "shield", 2).await;
            (w.last_tx(event_type).await, Expect::Reversed(before))
        }
        E::ItemMovedContainer => {
            let tx = w.move_item("alice", item, "bob").await.unwrap();
            (tx, Expect::Reversed(before))
        }
        E::CurrencyGranted => (w.grant("alice", 7).await, Expect::Reversed(before)),
        E::CurrencyTransferred => {
            let tx = w.pay("alice", "bob", 7).await.unwrap();
            (tx, Expect::Reversed(before))
        }
        E::ItemCrafted => {
            let ore = w.mint_with("smith", "ore", 4, json!({"purity": 2})).await;
            let before = w.assets().await;
            let tx = w.craft(ore, 4, 30).await.unwrap().tx_id;
            (tx, Expect::Reversed(before))
        }
        E::TradeCommitted => {
            let shield = w.mint("bob", "shield", 1).await;
            let before = w.assets().await;
            let (trade, _) = w.open_trade("alice", "bob").await;
            w.offer_item(trade.trade_id, "alice", item).await;
            w.offer_item(trade.trade_id, "bob", shield).await;
            w.offer_gold(trade.trade_id, "alice", 30).await;
            w.offer_gold(trade.trade_id, "bob", 200).await;
            let tx = w.commit_trade(trade.trade_id, "alice", "bob").await;
            (tx, Expect::Reversed(before))
        }
        E::AuctionBuyout | E::AuctionPayoutHeld => {
            let listing = w.list_item("alice", item, 100).await;
            if event_type == E::AuctionPayoutHeld {
                w.hold_payout(listing.listing_id, 48).await;
            }
            w.bid(listing.listing_id, "carol", 120).await;
            let tx = w.buyout(listing.listing_id, "bob").await;
            (tx, Expect::Reversed(before))
        }
        E::AuctionExpired => {
            let listing = w.list_item("alice", item, 100).await;
            w.bid(listing.listing_id, "bob", 120).await;
            w.clock.advance(Duration::hours(2));
            w.econ.sweeper().sweep_expired_auctions(9).await.unwrap();
            (w.last_tx(event_type).await, Expect::Reversed(before))
        }
        E::ItemSplit => {
            player
                .split_item(&r, &alice, item, 2, &key())
                .await
                .unwrap();
            refused(w.last_tx(event_type).await)
        }
        E::ItemMerged => {
            let part = player
                .split_item(&r, &alice, item, 2, &key())
                .await
                .unwrap();
            player
                .merge_items(&r, &alice, part.child.instance_id, item, &key())
                .await
                .unwrap();
            refused(w.last_tx(event_type).await)
        }
        E::ItemMetadataPatched => {
            let patch = MetadataPatch::MergePatch(json!({"gem": 2}));
            player
                .update_metadata(&r, &alice, item, 1, None, patch, &key())
                .await
                .unwrap();
            refused(w.last_tx(event_type).await)
        }
        E::ItemLocked | E::ItemUnlocked => {
            let kind = LockKind::Custom("quest".to_string());
            player
                .lock_item(&r, &alice, item, kind, &lock, None, &key())
                .await
                .unwrap();
            if event_type == E::ItemUnlocked {
                player
                    .unlock_item(&r, &alice, item, &lock, &key())
                    .await
                    .unwrap();
            }
            refused(w.last_tx(event_type).await)
        }
        E::ItemBurned => {
            ops.burn_item(&gm, &r, item, 1, &key()).await.unwrap();
            refused(w.last_tx(event_type).await)
        }
        E::TradeOpened => refused(w.open_trade("alice", "bob").await.1),
        E::TradeItemAdded => {
            let (trade, _) = w.open_trade("alice", "bob").await;
            refused(w.offer_item(trade.trade_id, "alice", item).await)
        }
        E::TradeItemRemoved => {
            let (trade, _) = w.open_trade("alice", "bob").await;
            w.offer_item(trade.trade_id, "alice", item).await;
            player
                .remove_trade_item(&r, &alice, trade.trade_id, item, &key())
                .await
                .unwrap();
            refused(w.last_tx(event_type).await)
        }
        E::TradeCurrencySet | E::TradeRevisionBumped => {
            let (trade, _) = w.open_trade("alice", "bob").await;
            refused(w.offer_gold(trade.trade_id, "alice", 5).await)
        }
        E::TradeConfirmed | E::TradeUnconfirmed => {
            let (trade, _) = w.open_trade("alice", "bob").await;
            w.confirm(trade.trade_id, "alice").await;
            if event_type == E::TradeUnconfirmed {
                w.offer_gold(trade.trade_id, "bob", 5).await;
            }
            refused(w.last_tx(event_type).await)
        }
        E::TradeCancelled => {
            let (trade, _) = w.open_trade("alice", "bob").await;
            w.offer_gold(trade.trade_id, "alice", 5).await;
            player
                .cancel_trade(&r, &alice, trade.trade_id, &key())
                .await
                .unwrap();
            refused(w.last_tx(event_type).await)
        }
        E::TradeExpired => {
            let (trade, _) = w.open_trade("alice", "bob").await;
            w.offer_gold(trade.trade_id, "alice", 5).await;
            w.clock.advance(Duration::hours(2));
            w.econ.sweeper().sweep_expired_trades(9).await.unwrap();
            refused(w.last_tx(event_type).await)
        }
        E::AuctionPosted => {
            w.list_item("alice", item, 100).await;
            refused(w.last_tx(event_type).await)
        }
        E::AuctionBidPlaced | E::AuctionOutbidRefunded => {
            let listing = w.list_item("alice", item, 100).await;
            w.bid(listing.listing_id, "bob", 100).await;
            refused(w.bid(listing.listing_id, "carol", 120).await)
        }
        E::AuctionSoftCloseExtended => {
            let listing = w.list_item("alice", item, 100).await;
            w.clock.advance(Duration::seconds(3_590));
            w.bid(listing.listing_id, "bob", 100).await;
            refused(w.last_tx(event_type).await)
        }
        E::AuctionCancelled => {
            let listing = w.list_item("alice", item, 100).await;
            player
                .cancel_auction(&r, listing.listing_id, &alice, &key())
                .await
                .unwrap();
            refused(w.last_tx(event_type).await)
        }
        E::AuctionPayoutSettled => {
            let listing = w.list_item("alice", item, 100).await;
            w.hold_payout(listing.listing_id, 1).await;
            w.buyout(listing.listing_id, "bob").await;
            w.clock.advance(Duration::hours(2));
            w.econ.sweeper().sweep_due_auction_payouts(9).await.unwrap();
            refused(w.last_tx(event_type).await)
        }
        E::RollbackExecuted => {
            let tx = w.pay("alice", "bob", 7).await.unwrap();
            let report = w.rollback(tx, STRICT).await.unwrap();
            refused(report.rollback_tx_id.unwrap())
        }
        E::ChargebackClawback => {
            w.provider_grant("steam", "alice", 50).await;
            refused(w.chargeback("steam").await.unwrap().tx_id)
        }
        E::CircuitBreakerUpdated => {
            ops.set_trading_paused(&gm, &r, false).await.unwrap();
            refused(w.last_tx(event_type).await)
        }
        E::TemplateRuleUpdated => {
            let rule = TemplateRule {
                realm_id: realm(),
                template_id: tpl("sword"),
                max_stack_size: 9,
                binding_policy: BindingPolicy::Unbound,
                retired: false,
                frozen: false,
            };
            ops.set_template_rule(&gm, &rule).await.unwrap();
            refused(w.last_tx(event_type).await)
        }
        E::AccountQuarantined => {
            ops.set_account_quarantine(&gm, &r, &alice, true)
                .await
                .unwrap();
            refused(w.last_tx(event_type).await)
        }
        E::SubjectAnonymized => {
            ops.anonymize_subject(&gm, &r, &alice).await.unwrap();
            refused(w.last_tx(event_type).await)
        }
        E::MarketBaselineReset => {
            ops.reset_market_baseline(&gm, &r, &[tpl("sword")], Duration::hours(1))
                .await
                .unwrap();
            refused(w.last_tx(event_type).await)
        }
        E::ItemBound
        | E::LedgerTotalsRebased
        | E::RiskFlagCreated
        | E::RiskFlagEscalated
        | E::RiskFlagResolved => refused(bare_event(w, event_type).await),
    }
}

async fn check_event_type(url: &str, event_type: EventType, mode: RollbackMode) {
    let w = World::new(url, "rbevery").await;
    let (tx, expect) = transaction_with(&w, event_type).await;
    let context = format!("{event_type:?} {mode}");
    let recorded = count(
        &w.econ,
        &format!(
            "SELECT count(*) FROM {{{{S}}}}.economy_event_log \
             WHERE tx_id = '{tx}' AND event_type = '{}'",
            event_type.as_str()
        ),
    )
    .await;
    assert!(recorded > 0, "{context}: the scenario missed its event");
    match expect {
        // Tries both modes itself.
        Expect::Refused => {
            assert!(!event_type.is_reversible(), "{context}");
            w.assert_refused(tx, &context).await;
        }
        Expect::Reversed(before) => {
            let digest = w.digest().await;
            let dry = w.rollback(tx, DRY).await.unwrap();
            assert!(dry.blocking_reasons.is_empty(), "{context}: {dry:?}");
            assert_eq!(w.digest().await, digest, "{context}: dry run wrote");
            let report = w.rollback(tx, mode).await.unwrap();
            assert!(report.executed && report.tainted_items.is_empty());
            assert_eq!(report.currency_reversals, dry.currency_reversals);
            assert_eq!(report.items, dry.items);
            assert_eq!(w.assets().await, before, "{context}");
        }
    }
    w.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn every_event_type_is_fully_reversed_or_refused_without_a_write() {
    let url = require_db!();
    let permits = Arc::new(tokio::sync::Semaphore::new(6));
    let mut checks = tokio::task::JoinSet::new();
    for &event_type in EventType::ALL {
        let modes: &[RollbackMode] = match event_type.rollback_support() {
            RollbackSupport::Unsupported(_) => &[STRICT],
            RollbackSupport::Reversible | RollbackSupport::Companion => &[STRICT, COMPENSATING],
        };
        for &mode in modes {
            let (url, permits) = (url.clone(), permits.clone());
            checks.spawn(async move {
                let _permit = permits.acquire().await.unwrap();
                check_event_type(&url, event_type, mode).await;
            });
        }
    }
    while let Some(check) = checks.join_next().await {
        check.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn auction_that_ended_without_a_sale_is_refused() {
    let url = require_db!();
    let w = World::new(&url, "rbunsold").await;
    w.grant("seller", 5).await;
    w.list("seller", 100).await;
    w.clock.advance(Duration::hours(2));
    w.econ.sweeper().sweep_expired_auctions(9).await.unwrap();
    w.assert_refused(w.last_tx(EventType::AuctionExpired).await, "unsold")
        .await;
    w.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn transaction_mixing_supported_and_unsupported_events_is_refused() {
    let url = require_db!();
    let w = World::new(&url, "rbmixed").await;
    w.grant("a", 100).await;
    let tx = w.pay("a", "b", 40).await.unwrap();
    exec(
        &w.econ,
        &format!(
            "INSERT INTO {{{{S}}}}.economy_event_log \
             (event_id, occurred_at, realm_id, tx_id, correlation_id, source, event_type) \
             SELECT gen_random_uuid(), occurred_at, realm_id, tx_id, correlation_id, source, 'ItemBurned' \
             FROM {{{{S}}}}.economy_event_log WHERE tx_id = '{tx}'"
        ),
    )
    .await
    .unwrap();
    w.assert_refused(tx, "mixed").await;
    w.finish().await;
}

// --- Sales --------------------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn sale_rollback_finds_the_proceeds_held_or_released_and_marks_the_sale() {
    let url = require_db!();
    let w = World::new(&url, "rbsale").await;
    for who in ["seller", "buyer"] {
        w.grant(who, 1_000).await;
    }
    let marked =
        "SELECT count(*) FROM {{S}}.auction_sales_history WHERE rolled_back_at IS NOT NULL";
    for (release, expected_marks) in [(false, 1), (true, 2)] {
        let listing = w.list("seller", 100).await.listing_id;
        w.hold_payout(listing, 1).await;
        let sale = w.buyout(listing, "buyer").await;
        // A sale that stands must stay in the price baselines.
        let other = w.list("seller", 100).await.listing_id;
        w.buyout(other, "buyer").await;
        if release {
            w.clock.advance(Duration::hours(2));
            let released = w.econ.sweeper().sweep_due_auction_payouts(9).await;
            assert_eq!(released.unwrap(), 1);
        }
        w.rollback(sale, STRICT).await.unwrap();
        assert_eq!(count(&w.econ, marked).await, expected_marks);
        let live = w.econ.player().get_auction(&realm(), listing).await;
        let live = live.unwrap().unwrap();
        if !release {
            assert_eq!(live.payout_status, PayoutStatus::None);
            assert_eq!(live.payout_amount, 0);
            assert!(live.payout_escrow_legs.is_empty());
        }
        w.clock.advance(Duration::hours(2));
        let released = w.econ.sweeper().sweep_due_auction_payouts(9).await;
        assert_eq!(
            released.unwrap(),
            0,
            "a reversed payout must never be released"
        );
        w.assert_ok().await;
    }
    // Two standing sales of 200 at 10% tax.
    assert_eq!(w.balance("seller").await, 1_360);
    assert_eq!(w.balance("buyer").await, 600);
    w.finish().await;
}

// --- Owners who can no longer receive anything --------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn item_of_an_erased_owner_is_not_returned() {
    let url = require_db!();
    let w = World::new(&url, "rberased").await;
    let item = w.mint("a", "sword", 1).await;
    let tx = w.move_item("a", item, "b").await.unwrap();
    w.econ
        .admin()
        .anonymize_subject(&admin(), &realm(), &account("a"))
        .await
        .unwrap();
    let err = w.rollback(tx, STRICT).await.unwrap_err();
    assert_eq!(err.code(), "RollbackBlocked");
    let report = w.rollback(tx, COMPENSATING).await.unwrap();
    assert_eq!(report.tainted_items, [item]);
    assert_eq!(w.item(item).await.unwrap().account_id, account("b"));
    w.finish().await;
}

// --- Archived history ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn transaction_with_archived_records_is_refused() {
    let url = require_db!();
    for detached in [
        &["ledger_entries"][..],
        &["economy_event_log"],
        &["ledger_entries", "economy_event_log"],
    ] {
        let w = World::new(&url, "rbarch").await;
        w.grant("a", 100).await;
        let pay = w.pay("a", "b", 40).await.unwrap();
        let item = w.mint("a", "sword", 1).await;
        let moved = w.move_item("a", item, "b").await.unwrap();
        let week = texts(
            &w.econ,
            "SELECT DISTINCT to_char(date_trunc('week', occurred_at AT TIME ZONE 'UTC'), 'IYYY\"w\"IW') \
             FROM {{S}}.ledger_entries",
        )
        .await;
        for parent in detached {
            exec(
                &w.econ,
                &format!(
                    "ALTER TABLE {{{{S}}}}.{parent} DETACH PARTITION {{{{S}}}}.{parent}_{}",
                    week[0]
                ),
            )
            .await
            .unwrap();
        }
        w.assert_refused(pay, &format!("payment, {detached:?} detached"))
            .await;
        w.assert_refused(moved, &format!("move, {detached:?} detached"))
            .await;
        // A transaction that never existed is still simply not found.
        let unknown = TxId::from_uuid(Uuid::new_v4());
        let err = w.rollback(unknown, STRICT).await.unwrap_err();
        assert_eq!(err.code(), "NotFound");
        drop_schema(&w.econ).await;
    }
}

// --- Crafting -----------------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn craft_refuses_shared_catalysts_bad_metadata_and_spending_past_debt() {
    let url = require_db!();
    let w = World::new(&url, "craftrules").await;
    let ore = w.mint("smith", "ore", 4).await;
    let hammer = w.mint("smith", "hammer", 1).await;
    w.provider_grant("tx", "smith", 100).await;
    w.pay("smith", "q", 100).await.unwrap();
    w.chargeback("tx").await.unwrap();
    w.grant("smith", 120).await;
    let before = w.assets().await;

    let mut shared = craft_request(ore, 1, 1);
    let tool = CraftCatalyst {
        instance_id: hammer,
        required_template_id: tpl("hammer"),
    };
    shared.catalysts = vec![tool.clone(), tool];
    let mut deep = json!(1);
    for _ in 0..=MAX_METADATA_DEPTH {
        deep = json!([deep]);
    }
    let mut nested = craft_request(ore, 1, 1);
    nested.outputs[0].metadata = json!({ "x": deep });
    let mut nul = craft_request(ore, 1, 1);
    nul.outputs[0].metadata = json!({ "x": "\0" });
    for bad in [shared, nested, nul] {
        let err = w.econ.player().craft(&bad, &key()).await.unwrap_err();
        assert_eq!(err.code(), "InvalidInput");
    }
    // 120 held, 100 owed.
    let err = w.craft(ore, 1, 21).await.unwrap_err();
    assert_eq!(err.code(), "InsufficientFunds");
    assert_eq!(w.assets().await, before);
    w.craft(ore, 1, 20).await.unwrap();
    assert_eq!(w.balance("smith").await, 0);
    w.finish().await;
}
