//! Rolling back transactions whose items changed owner again, even if they came back.
//!
//! In a file of its own because these tests move their clocks by weeks, and the IDs of one
//! process, which carry a time, never go back.
#![allow(clippy::unwrap_used, clippy::expect_used)]

mod common;

use common::rollback::World;
use common::*;
use trademaster_pg::ITEM_HISTORY_SQL;

const STRICT: RollbackMode = RollbackMode::Strict;
const COMPENSATING: RollbackMode = RollbackMode::Compensating;
const DRY: RollbackMode = RollbackMode::DryRun;

/// Ways an item can go from one player to another.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Handover {
    Transfer,
    Trade,
    Auction,
}

const HANDOVERS: [Handover; 3] = [Handover::Transfer, Handover::Trade, Handover::Auction];

async fn hand_over(w: &World, how: Handover, item: InstanceId, from: &str, to: &str) -> TxId {
    match how {
        Handover::Transfer => w.move_item(from, item, to).await.unwrap(),
        Handover::Trade => {
            let (trade, _) = w.open_trade(from, to).await;
            w.offer_item(trade.trade_id, from, item).await;
            w.offer_gold(trade.trade_id, to, 40).await;
            w.commit_trade(trade.trade_id, from, to).await
        }
        Handover::Auction => {
            let listing = w.list_item(from, item, 20).await;
            w.buyout(listing.listing_id, to).await
        }
    }
}

/// Strict refuses without a write, compensating leaves the item where it is and marks it.
async fn assert_moved_on(w: &World, tx: TxId, item: InstanceId, context: &str) {
    let digest = w.digest().await;
    let owner = w.item(item).await.unwrap().account_id;
    let dry = w.rollback(tx, DRY).await.unwrap();
    assert_eq!(
        dry.items[0].status,
        RollbackItemStatus::MovedDownstream,
        "{context}"
    );
    let strict = w.rollback(tx, STRICT).await;
    assert!(
        matches!(&strict, Err(e) if e.code() == "RollbackBlocked"),
        "{context}: {strict:?}"
    );
    assert_eq!(w.digest().await, digest, "{context}");
    let report = w.rollback(tx, COMPENSATING).await.unwrap();
    assert_eq!(report.tainted_items, [item], "{context}");
    let live = w.item(item).await.unwrap();
    assert_eq!(live.account_id, owner, "{context}");
    assert_eq!(live.metadata["tainted"], true, "{context}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn item_that_moved_on_and_came_back_is_not_returned() {
    let url = require_db!();
    let w = World::new(&url, "rbaba").await;
    for who in ["a", "b", "c"] {
        w.grant(who, 100_000).await;
    }
    for first in HANDOVERS {
        for back in HANDOVERS {
            let item = w.mint("a", "sword", 1).await;
            let minted = w.last_tx(EventType::ItemMinted).await;
            let tx = hand_over(&w, first, item, "a", "b").await;
            hand_over(&w, back, item, "b", "c").await;
            hand_over(&w, back, item, "c", "b").await;
            assert_moved_on(&w, tx, item, &format!("{first:?}, {back:?}")).await;
            // The mint is as far from being undone when the item is with its first owner.
            hand_over(&w, back, item, "b", "a").await;
            assert_moved_on(&w, minted, item, &format!("mint, {back:?}")).await;
        }
    }

    // In a later week, whose events are in another partition.
    let item = w.mint("a", "sword", 1).await;
    let tx = w.move_item("a", item, "b").await.unwrap();
    w.clock.advance(Duration::weeks(3));
    w.move_item("b", item, "c").await.unwrap();
    w.clock.advance(Duration::weeks(2));
    w.move_item("c", item, "b").await.unwrap();
    assert_moved_on(&w, tx, item, "weeks later").await;
    w.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn chain_of_moves_is_unwound_newest_first_down_to_the_mint() {
    let url = require_db!();
    let w = World::new(&url, "rbchain").await;
    for who in ["a", "b", "c", "d"] {
        w.grant(who, 1_000).await;
    }
    for how in HANDOVERS {
        let empty = w.assets().await;
        let item = w.mint_with("a", "sword", 1, json!({"gem": [1, "x"]})).await;
        let minted = w.last_tx(EventType::ItemMinted).await;
        let start = w.assets().await;
        let mut chain = Vec::new();
        for (from, to) in [("a", "b"), ("b", "c"), ("c", "b"), ("b", "d")] {
            chain.push((hand_over(&w, how, item, from, to).await, from));
        }
        // Out of order stays refused.
        for (tx, _) in &chain[..3] {
            let err = w.rollback(*tx, STRICT).await.unwrap_err();
            assert_eq!(err.code(), "RollbackBlocked", "{how:?}");
        }
        for (tx, giver) in chain.into_iter().rev() {
            w.rollback(tx, STRICT).await.unwrap();
            assert_eq!(w.item(item).await.unwrap().account_id, account(giver));
        }
        assert_eq!(w.assets().await, start, "{how:?}");
        w.rollback(minted, STRICT).await.unwrap();
        assert_eq!(w.assets().await, empty, "{how:?}");
    }
    w.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn only_a_rollback_that_returned_the_item_cancels_a_move() {
    let url = require_db!();
    let w = World::new(&url, "rbcancel").await;
    // Rolled back while the item was elsewhere: tainted, not returned.
    let item = w.mint("a", "sword", 1).await;
    let tx = w.move_item("a", item, "b").await.unwrap();
    let onward = w.move_item("b", item, "c").await.unwrap();
    w.move_item("c", item, "b").await.unwrap();
    let report = w.rollback(onward, COMPENSATING).await.unwrap();
    assert_eq!(report.tainted_items, [item]);
    assert_moved_on(&w, tx, item, "tainted by the later rollback").await;

    // Rolled back, then moved for real.
    let item = w.mint("a", "sword", 1).await;
    let minted = w.last_tx(EventType::ItemMinted).await;
    let tx = w.move_item("a", item, "b").await.unwrap();
    let onward = w.move_item("b", item, "c").await.unwrap();
    w.rollback(onward, STRICT).await.unwrap();
    w.move_item("b", item, "d").await.unwrap();
    w.move_item("d", item, "b").await.unwrap();
    assert_moved_on(&w, tx, item, "moved again after the rollback").await;
    w.move_item("b", item, "a").await.unwrap();
    assert_moved_on(&w, minted, item, "mint, moved again").await;
    w.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn chain_of_crafts_and_moves_is_unwound_newest_first() {
    let url = require_db!();
    let w = World::new(&url, "rbcraftchain").await;
    w.grant("smith", 1_000).await;
    let empty = w.assets().await;
    let ore = w.mint("smith", "ore", 5).await;
    let minted = w.last_tx(EventType::ItemMinted).await;
    let first = w.craft(ore, 2, 3).await.unwrap();
    let output = first.minted_outputs[0].instance_id;
    let sold_output = hand_over(&w, Handover::Transfer, output, "smith", "c").await;
    let sold_ore = hand_over(&w, Handover::Transfer, ore, "smith", "c").await;
    w.assert_refused(first.tx_id, "both parts are away").await;
    w.rollback(sold_ore, STRICT).await.unwrap();
    // The rest of the ore is used up, which deletes the stack.
    let second = w.craft(ore, 3, 3).await.unwrap().tx_id;
    assert!(w.item(ore).await.is_none());
    w.assert_refused(first.tx_id, "output away, ore used up")
        .await;
    for tx in [second, sold_output, first.tx_id, minted] {
        w.rollback(tx, STRICT).await.unwrap();
    }
    assert_eq!(w.assets().await, empty);
    w.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn mint_with_a_cancelled_move_is_still_refused_once_changed() {
    let url = require_db!();
    let w = World::new(&url, "rbchanged").await;
    let player = w.econ.player();
    let a = account("a");
    for change in ["container", "metadata", "swapped units"] {
        let item = w.mint("a", "ore", 5).await;
        let minted = w.last_tx(EventType::ItemMinted).await;
        let spare = w.mint("a", "ore", 2).await;
        let moved = w.move_item("a", item, "b").await.unwrap();
        w.rollback(moved, STRICT).await.unwrap();
        let version = w.item(item).await.unwrap().version;
        match change {
            "container" => {
                w.move_item("a", item, "a").await.unwrap();
            }
            "metadata" => {
                let patch = MetadataPatch::MergePatch(json!({"x": 1}));
                player
                    .update_metadata(&realm(), &a, item, version, None, patch, &key())
                    .await
                    .unwrap();
            }
            _ => {
                let part = player
                    .split_item(&realm(), &a, item, 2, &key())
                    .await
                    .unwrap();
                w.move_item("a", part.child.instance_id, "c").await.unwrap();
                player
                    .merge_items(&realm(), &a, spare, item, &key())
                    .await
                    .unwrap();
            }
        }
        let dry = w.rollback(minted, DRY).await.unwrap();
        assert_eq!(
            dry.items[0].status,
            RollbackItemStatus::StateModified,
            "{change}"
        );
        let err = w.rollback(minted, STRICT).await.unwrap_err();
        assert_eq!(err.code(), "RollbackBlocked", "{change}");
    }
    w.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn latest_owner_change_and_harmless_changes_after_it_stay_reversible() {
    let url = require_db!();
    let w = World::new(&url, "rblast").await;
    let item = w.mint("a", "sword", 1).await;
    w.move_item("a", item, "b").await.unwrap();
    w.move_item("b", item, "a").await.unwrap();
    let last = w.move_item("a", item, "b").await.unwrap();
    // The same owner reorganises, edits, locks and unlocks.
    w.move_item("b", item, "b").await.unwrap();
    let player = w.econ.player();
    let (b, quest) = (account("b"), LockRef::new("q").unwrap());
    let version = w.item(item).await.unwrap().version;
    let patch = MetadataPatch::MergePatch(json!({"gem": 1}));
    player
        .update_metadata(&realm(), &b, item, version, None, patch, &key())
        .await
        .unwrap();
    let kind = LockKind::Custom("q".to_string());
    player
        .lock_item(&realm(), &b, item, kind, &quest, None, &key())
        .await
        .unwrap();
    player
        .unlock_item(&realm(), &b, item, &quest, &key())
        .await
        .unwrap();
    w.rollback(last, STRICT).await.unwrap();
    assert_eq!(w.item(item).await.unwrap().account_id, account("a"));
    w.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn craft_is_not_reversed_once_its_output_or_leftover_input_went_there_and_back() {
    let url = require_db!();
    let w = World::new(&url, "rbabacraft").await;
    w.grant("smith", 1_000).await;
    for leftover in [false, true] {
        let ore = w.mint("smith", "ore", 5).await;
        let craft = w.craft(ore, 2, 3).await.unwrap();
        let travelled = if leftover {
            ore
        } else {
            craft.minted_outputs[0].instance_id
        };
        // Back in the very same place, so only its history tells.
        let origin = w.item(travelled).await.unwrap().container_id;
        for (from, to) in [("smith", "c"), ("c", "smith")] {
            w.econ
                .player()
                .transfer_item(
                    &realm(),
                    &account(from),
                    travelled,
                    &account(to),
                    None,
                    &origin,
                    None,
                    &key(),
                )
                .await
                .unwrap();
        }
        w.assert_refused(craft.tx_id, &format!("leftover={leftover}"))
            .await;
    }
    w.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn owner_changes_are_ordered_by_item_version_not_by_clock() {
    let url = require_db!();
    let w = World::new(&url, "rbclock").await;
    let item = w.mint("a", "sword", 1).await;
    let tx = w.move_item("a", item, "b").await.unwrap();
    // Requests that began earlier but waited for the item, or a server whose clock is behind.
    w.clock.set(w.now() - Duration::seconds(5));
    w.move_item("b", item, "c").await.unwrap();
    let back = w.move_item("c", item, "b").await.unwrap();
    w.clock.advance(Duration::seconds(10));
    assert_moved_on(&w, tx, item, "earlier timestamps").await;
    // Conversely the last change is not held against itself by the one recorded after it.
    w.rollback(back, STRICT).await.unwrap();
    assert_eq!(w.item(item).await.unwrap().account_id, account("c"));
    w.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn events_without_versions_are_ordered_by_time() {
    let url = require_db!();
    let w = World::new(&url, "rbabaold").await;
    for who in ["a", "b", "c"] {
        w.grant(who, 1_000).await;
    }
    let item = w.mint("a", "sword", 1).await;
    let mut txs = Vec::new();
    for (from, to) in [("a", "b"), ("b", "c"), ("c", "b")] {
        w.clock.advance(Duration::seconds(1));
        txs.push(hand_over(&w, Handover::Trade, item, from, to).await);
    }
    exec(
        &w.econ,
        "SET LOCAL session_replication_role = replica; \
         UPDATE {{S}}.economy_event_log SET state_after = state_after #- '{item_moves,0,before_version}' \
         WHERE event_type = 'TradeCommitted'",
    )
    .await
    .unwrap();
    assert_moved_on(&w, txs[0], item, "old events").await;
    w.rollback(txs[2], STRICT).await.unwrap();
    assert_eq!(w.item(item).await.unwrap().account_id, account("c"));
    w.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn item_history_with_an_archived_week_is_refused() {
    let url = require_db!();
    let w = World::new(&url, "rbabaarch").await;
    let item = w.mint("a", "sword", 1).await;
    let tx = w.move_item("a", item, "b").await.unwrap();
    w.clock.advance(Duration::weeks(1));
    w.move_item("b", item, "c").await.unwrap();
    w.move_item("c", item, "b").await.unwrap();
    let week = w.now().format("%Gw%V").to_string();
    w.clock.advance(Duration::weeks(1));
    // Only the middle week is gone: the target itself is still complete.
    exec(
        &w.econ,
        &format!(
            "ALTER TABLE {{{{S}}}}.event_entity_refs DETACH PARTITION {{{{S}}}}.event_entity_refs_{week}; \
             INSERT INTO {{{{S}}}}.archived_partitions (partition_name, parent_table, row_count, detached_at) \
             VALUES ('event_entity_refs_{week}', 'event_entity_refs', 1, now())"
        ),
    )
    .await
    .unwrap();
    w.assert_refused(tx, "history archived").await;
    w.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn item_history_is_found_by_index_across_populated_weeks() {
    let url = require_db!();
    let w = World::new(&url, "rbhist").await;
    let item = w.mint("a", "sword", 1).await;
    let tx = w.move_item("a", item, "b").await.unwrap();
    w.move_item("b", item, "c").await.unwrap();
    w.move_item("c", item, "b").await.unwrap();
    // A busy game: this week and the next one.
    exec(
        &w.econ,
        "CREATE TEMP TABLE noise AS \
         SELECT gen_random_uuid() AS id, now() + (n % 2) * INTERVAL '7 days' AS at, n \
         FROM generate_series(1, 200000) n; \
         INSERT INTO {{S}}.economy_event_log \
         (event_id, occurred_at, realm_id, tx_id, correlation_id, source, event_type) \
         SELECT id, at, 'eu', gen_random_uuid(), gen_random_uuid(), 'player_rpc', 'ItemMovedContainer' FROM noise; \
         INSERT INTO {{S}}.event_entity_refs (realm_id, entity_type, entity_id, occurred_at, event_id) \
         SELECT 'eu', 'item', md5((n / 4)::TEXT), at, id FROM noise; \
         ANALYZE {{S}}.economy_event_log, {{S}}.event_entity_refs",
    )
    .await
    .unwrap();
    let explain = format!("EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF) {ITEM_HISTORY_SQL}");
    let plan: Vec<String> = stmt::query_scalar(&w.econ.sql(&explain))
        .bind("eu")
        .bind(vec![item.to_string()])
        .bind(w.now() - Duration::days(1))
        .bind(tx.as_uuid())
        .bind(vec!["ItemMovedContainer"])
        .fetch_all(w.econ.pool())
        .await
        .unwrap();
    let plan = plan.join("\n");
    for table in ["economy_event_log", "event_entity_refs"] {
        for week in [w.now(), w.now() + Duration::weeks(1)] {
            let partition = format!("{table}_{}", week.format("%Gw%V"));
            assert!(plan.contains(&format!("{partition}_pkey")), "{plan}");
            assert!(
                !plan.contains(&format!("Seq Scan on {partition}")),
                "{plan}"
            );
        }
    }
    assert!(!plan.contains("Rows Removed by Filter: 1000"), "{plan}");
    let started = std::time::Instant::now();
    assert_moved_on(&w, tx, item, "among many events").await;
    eprintln!(
        "three rollback calls and digests took {:?}",
        started.elapsed()
    );
    drop_schema(&w.econ).await;
}
