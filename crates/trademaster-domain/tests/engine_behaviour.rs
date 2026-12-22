//! Behaviour of the in-memory engine: rollbacks, payout holds, pauses, trade caps, and binding.

#![allow(clippy::unwrap_used, clippy::expect_used)]

mod common;

use chrono::{DateTime, Duration, Utc};
use common::*;
use serde_json::{Value, json};
use trademaster_domain::memory::MemoryConfig;
use trademaster_domain::*;

impl World {
    fn rollback(&mut self, tx: TxId, mode: RollbackMode) -> Result<RollbackReport> {
        let k = self.k();
        self.engine
            .admin()
            .rollback_tx(&gm(), &realm(), tx, mode, &k)
    }

    /// Asserts both executing modes refuse `tx` without effect and the dry run explains why.
    fn assert_never_reversible(&mut self, tx: TxId) {
        let before = self.engine.core_state();
        let dry = self.rollback(tx, RollbackMode::DryRun).unwrap();
        assert!(!dry.executed && !dry.hard_blocking_reasons.is_empty());
        for mode in [RollbackMode::Strict, RollbackMode::Compensating] {
            let err = self.rollback(tx, mode).unwrap_err();
            assert_eq!(err.code(), "RollbackBlocked", "{err}");
        }
        assert_eq!(self.engine.core_state(), before);
    }

    fn move_item(&mut self, from: &str, item: InstanceId, to: &str) -> Result<ItemInstance> {
        let k = self.k();
        self.engine.player().transfer_item(
            &realm(),
            &acct(from),
            item,
            &acct(to),
            None,
            bag(),
            None,
            &k,
        )
    }

    fn bid(&mut self, listing: ListingId, who: &str, amount: i64) -> Result<AuctionBidResult> {
        let k = self.k();
        self.engine.player().place_bid(
            &realm(),
            listing,
            &acct(who),
            None,
            bag(),
            amount,
            SpendPriority::default(),
            &k,
        )
    }

    fn buyout(&mut self, listing: ListingId, who: &str) -> Result<AuctionSettlementResult> {
        let k = self.k();
        self.engine.player().buyout_auction(
            &realm(),
            listing,
            &acct(who),
            None,
            bag(),
            SpendPriority::default(),
            &k,
        )
    }

    fn sell_for(&mut self, price: i64) -> ListingId {
        let item = self.mint("seller", "sword", 1);
        let request = self.auction_request("seller", item, price, Some(price));
        self.post(&request).unwrap().listing_id
    }

    fn open(&mut self, from: &str, to: &str) -> Result<TradeSession> {
        let k = self.k();
        self.engine.player().open_trade(
            &realm(),
            &acct(from),
            None,
            &acct(to),
            None,
            Duration::minutes(5),
            &k,
        )
    }

    fn offer(&mut self, trade: TradeId, who: &str, amount: i64) -> Result<TradeSession> {
        let k = self.k();
        self.engine.player().set_trade_currency(
            &realm(),
            &acct(who),
            trade,
            &gold(),
            amount,
            SpendPriority::default(),
            &k,
        )
    }

    fn confirm(&mut self, trade: TradeId, who: &str, revision: i64) -> Result<TradeSession> {
        let k = self.k();
        self.engine
            .player()
            .confirm_trade(&realm(), &acct(who), trade, revision, &k)
    }

    fn craft_request(&self, ore: InstanceId, units: i64, fee: i64) -> CraftRequest {
        CraftRequest {
            realm_id: realm(),
            account_id: acct("smith"),
            character_id: None,
            recipe_id: "sword".to_string(),
            inputs: vec![CraftItemInput {
                template_id: tpl("ore"),
                instance_ids: vec![ore],
                total_quantity: units,
            }],
            catalysts: vec![],
            currency_fees: vec![CraftCurrencyFee {
                currency_id: gold(),
                amount: fee,
                priority: SpendPriority::default(),
            }],
            outputs: vec![CraftOutputSpec {
                template_id: tpl("sword"),
                quantity: 1,
                binding_policy: BindingPolicy::Unbound,
                container_id: bag(),
                metadata: json!({}),
            }],
            rng_seed: None,
        }
    }

    fn craft(&mut self, ore: InstanceId, units: i64, fee: i64) -> CraftResult {
        let request = self.craft_request(ore, units, fee);
        let k = self.k();
        self.engine.player().craft(&request, &k).unwrap()
    }

    fn provider_grant(&mut self, provider: &str, who: &str, amount: i64) -> Result<TxId> {
        let k = self.k();
        self.engine
            .admin()
            .grant_currency_with_provider(
                &gm(),
                &realm(),
                ProviderTxId::new(provider).unwrap(),
                &acct(who),
                None,
                &gold(),
                CurrencyBucket::Paid,
                None,
                amount,
                &k,
            )
            .map(|r| r.tx_id)
    }

    fn chargeback(&mut self, provider: &str) -> Result<ChargebackResult> {
        let k = self.k();
        self.engine.admin().execute_chargeback_clawback(
            &gm(),
            &realm(),
            &ProviderTxId::new(provider).unwrap(),
            false,
            &k,
        )
    }

    fn pause_auctions(&mut self, paused: bool) {
        self.engine
            .admin()
            .set_auctions_paused(&gm(), &realm(), paused);
    }

    fn listing(&self, id: ListingId) -> AuctionListing {
        self.engine.auctions()[&id].clone()
    }
}

use trademaster_domain::Result;

// --- Rollback -----------------------------------------------------------------------------------

#[test]
fn craft_rollback_restores_inputs_fee_and_removes_outputs() {
    let mut w = World::new();
    w.grant("smith", 100);
    let whole = w.mint_with(
        "smith",
        None,
        "ore",
        4,
        BindingPolicy::AccountBound,
        json!({ "purity": 9 }),
    );
    let original = w.engine.items()[&whole].clone();
    let craft = w.craft(whole, 4, 30);
    assert!(!w.engine.items().contains_key(&whole));
    let report = w.rollback(craft.tx_id, RollbackMode::Strict).unwrap();
    assert_eq!(report.restored_items, [whole]);
    assert_eq!(report.removed_items, [craft.minted_outputs[0].instance_id]);
    let restored = &w.engine.items()[&whole];
    assert_eq!(restored.version, original.version + 1);
    assert_eq!(
        ItemInstance {
            version: original.version,
            ..restored.clone()
        },
        original
    );
    assert_eq!(w.engine.items().len(), 1);
    assert_eq!(w.balance("smith"), 100);
    w.assert_ok();
}

#[test]
fn craft_rollback_returns_units_to_a_partly_consumed_stack() {
    let mut w = World::new();
    w.grant("smith", 100);
    let ore = w.mint("smith", "ore", 10);
    let first = w.craft(ore, 4, 1);
    w.craft(ore, 5, 1);
    w.rollback(first.tx_id, RollbackMode::Strict).unwrap();
    assert_eq!(w.engine.items()[&ore].quantity, 5);
    w.assert_ok();
}

#[test]
fn craft_rollback_is_blocked_in_every_mode_once_the_output_left() {
    let mut w = World::new();
    w.grant("smith", 100);
    let ore = w.mint("smith", "ore", 4);
    let craft = w.craft(ore, 4, 30);
    w.move_item("smith", craft.minted_outputs[0].instance_id, "friend")
        .unwrap();
    w.assert_never_reversible(craft.tx_id);
}

#[test]
fn mint_rollback_burns_only_an_untouched_stack() {
    let mut w = World::new();
    let clean = w.mint("p", "sword", 3);
    let tx = w.last_tx(EventType::ItemMinted);
    let report = w.rollback(tx, RollbackMode::Strict).unwrap();
    assert_eq!(report.removed_items, [clean]);
    assert!(w.engine.items().is_empty());

    let touched = w.mint("p", "sword", 3);
    let tx = w.last_tx(EventType::ItemMinted);
    let k = w.k();
    w.engine
        .player()
        .update_metadata(
            &realm(),
            &acct("p"),
            touched,
            1,
            None,
            MetadataPatch::MergePatch(json!({ "gem": "ruby" })),
            &k,
        )
        .unwrap();
    let dry = w.rollback(tx, RollbackMode::DryRun).unwrap();
    assert_eq!(dry.items[0].status, RollbackItemStatus::StateModified);
    assert!(dry.hard_blocking_reasons.is_empty());
    assert_eq!(
        w.rollback(tx, RollbackMode::Strict).unwrap_err().code(),
        "RollbackBlocked"
    );
    let report = w.rollback(tx, RollbackMode::Compensating).unwrap();
    assert_eq!(report.tainted_items, [touched]);
    assert_eq!(w.engine.items()[&touched].metadata["tainted"], true);
}

#[test]
fn rollback_that_can_no_longer_do_anything_is_refused() {
    let mut w = World::new();
    let item = w.mint("p", "sword", 1);
    let tx = w.last_tx(EventType::ItemMinted);
    let k = w.k();
    w.engine
        .admin()
        .burn_item(&gm(), &realm(), item, 1, &k)
        .unwrap();
    w.assert_never_reversible(tx);
}

#[test]
fn unsupported_transactions_are_refused_in_every_mode() {
    let mut w = World::new();
    w.grant("p", 1_000);
    w.grant("q", 1_000);
    let stack = w.mint("p", "ore", 5);
    let k = w.k();
    let split = w
        .engine
        .player()
        .split_item(&realm(), &acct("p"), stack, 2, &k)
        .unwrap();
    w.assert_never_reversible(w.last_tx(EventType::ItemSplit));
    let k = w.k();
    w.engine
        .player()
        .merge_items(&realm(), &acct("p"), split.child.instance_id, stack, &k)
        .unwrap();
    w.assert_never_reversible(w.last_tx(EventType::ItemMerged));
    let k = w.k();
    w.engine
        .admin()
        .burn_item(&gm(), &realm(), stack, 1, &k)
        .unwrap();
    w.assert_never_reversible(w.last_tx(EventType::ItemBurned));

    let sword = w.mint("p", "sword", 1);
    let mut request = w.auction_request("p", sword, 10, None);
    request.listing_deposit = 5;
    let listing = w.post(&request).unwrap().listing_id;
    w.assert_never_reversible(w.last_tx(EventType::AuctionPosted));
    w.bid(listing, "q", 10).unwrap();
    w.assert_never_reversible(w.last_tx(EventType::AuctionBidPlaced));

    let trade = w.open("p", "q").unwrap().trade_id;
    w.offer(trade, "p", 5).unwrap();
    w.assert_never_reversible(w.last_tx(EventType::TradeCurrencySet));

    let unsold = w.mint("p", "shield", 1);
    let request = w.auction_request("p", unsold, 10, None);
    w.post(&request).unwrap();
    w.clock.advance(Duration::hours(2));
    w.engine.sweeper().sweep_expired_auctions(10).unwrap();
    let unsold_tx = w
        .engine
        .events()
        .iter()
        .find(|e| e.reason_code.as_deref() == Some("no_bids"))
        .unwrap()
        .tx_id;
    w.assert_never_reversible(unsold_tx);

    let tx = w.transfer("p", "q", 1).unwrap();
    w.rollback(tx, RollbackMode::Strict).unwrap();
    w.assert_never_reversible(w.last_tx(EventType::RollbackExecuted));
    w.assert_never_reversible(tx);
    w.assert_ok();
}

#[test]
fn strict_rollback_refuses_debt_even_where_debt_is_already_allowed() {
    let mut w = World::new();
    w.provider_grant("tx", "p", 100).unwrap();
    w.transfer("p", "q", 100).unwrap();
    w.chargeback("tx").unwrap();
    let k = w.k();
    let grant = w
        .engine
        .admin()
        .grant_currency(
            &gm(),
            &realm(),
            &acct("p"),
            None,
            &gold(),
            CurrencyBucket::Paid,
            None,
            150,
            &k,
        )
        .unwrap()
        .tx_id;
    assert_eq!(w.balance("p"), 50);
    let dry = w.rollback(grant, RollbackMode::DryRun).unwrap();
    assert!(dry.currency_reversals.iter().any(|d| d.would_go_negative));
    assert_eq!(
        w.rollback(grant, RollbackMode::Strict).unwrap_err().code(),
        "RollbackBlocked"
    );
    w.rollback(grant, RollbackMode::Compensating).unwrap();
    assert_eq!(w.balance("p"), -100);
    w.assert_ok();
}

#[test]
fn strict_rollback_may_refund_a_player_who_stays_in_debt() {
    let mut w = World::new();
    w.provider_grant("tx", "p", 100).unwrap();
    let spent = w.transfer("p", "q", 40).unwrap();
    w.transfer("p", "r", 60).unwrap();
    w.chargeback("tx").unwrap();
    assert_eq!(w.balance("p"), -100);
    w.rollback(spent, RollbackMode::Strict).unwrap();
    assert_eq!(w.balance("p"), -60);
    assert_eq!(w.balance("q"), 0);
    w.assert_ok();
}

#[test]
fn account_bound_items_cannot_be_listed_by_any_account_name() {
    let mut w = World::new();
    let item = w.mint_with(
        "__auction_market__",
        None,
        "sword",
        1,
        BindingPolicy::AccountBound,
        json!({}),
    );
    let req = w.auction_request("__auction_market__", item, 100, None);
    assert_eq!(w.post(&req).unwrap_err().code(), "ItemBound");
    w.assert_ok();
}

#[test]
fn provider_grant_is_taken_back_only_once() {
    let mut w = World::new();
    let tx = w.provider_grant("a", "p", 100).unwrap();
    w.rollback(tx, RollbackMode::Strict).unwrap();
    assert_eq!(w.balance("p"), 0);
    assert_eq!(w.chargeback("a").unwrap_err().code(), "AlreadyClawedBack");

    let tx = w.provider_grant("b", "p", 100).unwrap();
    w.chargeback("b").unwrap();
    assert!(
        !w.rollback(tx, RollbackMode::DryRun)
            .unwrap()
            .hard_blocking_reasons
            .is_empty()
    );
    for mode in [RollbackMode::Strict, RollbackMode::Compensating] {
        assert_eq!(
            w.rollback(tx, mode).unwrap_err().code(),
            "AlreadyClawedBack"
        );
    }
    assert_eq!(w.balance("p"), 0);
    w.assert_ok();
}

#[test]
fn provider_transaction_is_granted_once_across_idempotency_keys() {
    let mut w = World::new();
    w.provider_grant("a", "p", 100).unwrap();
    assert_eq!(
        w.provider_grant("a", "p", 100).unwrap_err().code(),
        "IdempotencyConflict"
    );
    assert_eq!(w.balance("p"), 100);
}

#[test]
fn rollback_of_a_transfer_undoes_a_later_equip_binding() {
    let mut w = World::new();
    let ring = w.mint_with("a", None, "ring", 1, BindingPolicy::BindOnEquip, json!({}));
    w.move_item("a", ring, "b").unwrap();
    let tx = w.last_tx(EventType::ItemMovedContainer);
    let k = w.k();
    w.engine
        .player()
        .bind_item(&realm(), &acct("b"), ring, &ch("knight"), &k)
        .unwrap();
    w.rollback(tx, RollbackMode::Strict).unwrap();
    let item = &w.engine.items()[&ring];
    assert_eq!(item.account_id, acct("a"));
    assert_eq!(item.character_id, None);
    assert_eq!(item.binding_policy, BindingPolicy::BindOnEquip);
}

impl World {
    /// Gives an item away by transfer (0), trade (1) or auction (2).
    fn hand_over(&mut self, how: usize, item: InstanceId, from: &str, to: &str) -> TxId {
        match how {
            0 => {
                self.move_item(from, item, to).unwrap();
                self.last_tx(EventType::ItemMovedContainer)
            }
            1 => {
                let trade = self.open(from, to).unwrap().trade_id;
                let k = self.k();
                self.engine
                    .player()
                    .add_trade_item(&realm(), &acct(from), trade, item, &k)
                    .unwrap();
                let revision = self.offer(trade, to, 40).unwrap().revision;
                self.confirm(trade, from, revision).unwrap();
                self.confirm(trade, to, revision).unwrap();
                let k = self.k();
                self.engine
                    .player()
                    .commit_trade(&realm(), &acct(from), trade, revision, &k)
                    .unwrap();
                self.last_tx(EventType::TradeCommitted)
            }
            _ => {
                let request = self.auction_request(from, item, 20, Some(20));
                let listing = self.post(&request).unwrap().listing_id;
                self.buyout(listing, to).unwrap();
                self.last_tx(EventType::AuctionBuyout)
            }
        }
    }

    /// Strict refuses, compensating leaves the item where it is and marks it.
    fn assert_moved_on(&mut self, tx: TxId, item: InstanceId) {
        let before = self.engine.core_state();
        let owner = self.engine.items()[&item].account_id.clone();
        let dry = self.rollback(tx, RollbackMode::DryRun).unwrap();
        assert_eq!(dry.items[0].status, RollbackItemStatus::MovedDownstream);
        let err = self.rollback(tx, RollbackMode::Strict).unwrap_err();
        assert_eq!(err.code(), "RollbackBlocked", "{err}");
        assert_eq!(self.engine.core_state(), before);
        let report = self.rollback(tx, RollbackMode::Compensating).unwrap();
        assert_eq!(report.tainted_items, [item]);
        assert_eq!(self.engine.items()[&item].account_id, owner);
    }
}

#[test]
fn item_that_moved_on_and_came_back_is_not_returned() {
    let mut w = World::new();
    for who in ["a", "b", "c"] {
        w.grant(who, 10_000);
    }
    for first in 0..3 {
        for back in 0..3 {
            let item = w.mint("a", "sword", 1);
            let minted = w.last_tx(EventType::ItemMinted);
            let tx = w.hand_over(first, item, "a", "b");
            w.hand_over(back, item, "b", "c");
            w.hand_over(back, item, "c", "b");
            w.assert_moved_on(tx, item);
            w.hand_over(back, item, "b", "a");
            w.assert_moved_on(minted, item);
        }
    }
    // The latest change stays reversible, also after the owner moved the item around.
    let item = w.mint("a", "sword", 1);
    w.hand_over(1, item, "a", "b");
    w.hand_over(1, item, "b", "a");
    let last = w.hand_over(1, item, "a", "b");
    w.move_item("b", item, "b").unwrap();
    w.rollback(last, RollbackMode::Strict).unwrap();
    assert_eq!(w.engine.items()[&item].account_id, acct("a"));
    w.assert_ok();
}

#[test]
fn chain_is_unwound_newest_first_and_only_returned_items_cancel_a_move() {
    let mut w = World::new();
    for who in ["a", "b", "c"] {
        w.grant(who, 1_000);
    }
    for how in 0..3 {
        let item = w.mint("a", "sword", 1);
        let minted = w.last_tx(EventType::ItemMinted);
        let first = w.hand_over(how, item, "a", "b");
        let second = w.hand_over(how, item, "b", "c");
        let err = w.rollback(first, RollbackMode::Strict).unwrap_err();
        assert_eq!(err.code(), "RollbackBlocked");
        for tx in [second, first, minted] {
            w.rollback(tx, RollbackMode::Strict).unwrap();
        }
        assert!(!w.engine.items().contains_key(&item));
        assert_eq!((w.balance("a"), w.balance("b")), (1_000, 1_000));
    }

    // Tainted instead of returned.
    let item = w.mint("a", "sword", 1);
    let first = w.hand_over(0, item, "a", "b");
    let second = w.hand_over(0, item, "b", "c");
    w.hand_over(0, item, "c", "b");
    w.rollback(second, RollbackMode::Compensating).unwrap();
    w.assert_moved_on(first, item);
    // Returned, then moved for real.
    let item = w.mint("a", "sword", 1);
    let first = w.hand_over(0, item, "a", "b");
    let second = w.hand_over(0, item, "b", "c");
    w.rollback(second, RollbackMode::Strict).unwrap();
    w.hand_over(0, item, "b", "c");
    w.hand_over(0, item, "c", "b");
    w.assert_moved_on(first, item);

    // Crafts, including an input that was used up and given back.
    let ore = w.mint("smith", "ore", 5);
    w.grant("smith", 100);
    let craft = w.craft(ore, 2, 3);
    let sold = w.hand_over(0, craft.minted_outputs[0].instance_id, "smith", "c");
    let rest = w.craft(ore, 3, 3).tx_id;
    w.assert_never_reversible(craft.tx_id);
    for tx in [rest, sold, craft.tx_id] {
        w.rollback(tx, RollbackMode::Strict).unwrap();
    }
    assert_eq!(w.engine.items()[&ore].quantity, 5);
    w.assert_ok();
}

#[test]
fn craft_is_not_reversed_once_its_output_or_leftover_input_went_there_and_back() {
    let mut w = World::new();
    w.grant("smith", 100);
    for leftover in [false, true] {
        let ore = w.mint("smith", "ore", 5);
        let craft = w.craft(ore, 2, 3);
        let output = craft.minted_outputs[0].instance_id;
        let travelled = if leftover { ore } else { output };
        w.move_item("smith", travelled, "c").unwrap();
        w.move_item("c", travelled, "smith").unwrap();
        w.assert_never_reversible(craft.tx_id);
    }
}

// --- Payouts ------------------------------------------------------------------------------------

#[test]
fn proceeds_held_past_their_expiry_keep_the_time_they_had_left_and_roll_back() {
    let mut w = World::with_config(MemoryConfig {
        auction_payout_review_window: Duration::hours(3),
        ..MemoryConfig::default()
    });
    let promo_end = w.now() + Duration::hours(2);
    w.grant_in("buyer", CurrencyBucket::PromoExpiring, Some(promo_end), 100);
    let listing = w.sell_for(100);
    assert!(w.buyout(listing, "buyer").unwrap().payout_held);
    let sale = w.last_tx(EventType::AuctionBuyout);
    w.clock.advance(Duration::hours(3));
    assert_eq!(w.engine.sweeper().sweep_due_auction_payouts(10).unwrap(), 1);
    assert_eq!(w.balance("seller"), 100);
    let paid = w
        .engine
        .currency_accounts()
        .values()
        .find(|a| a.balance == 100)
        .unwrap();
    assert_eq!(paid.bucket, CurrencyBucket::PromoExpiring);
    assert_eq!(paid.expires_at, Some(w.now() + Duration::hours(2)));

    w.rollback(sale, RollbackMode::Strict).unwrap();
    assert_eq!(w.balance("seller"), 0);
    let refunded = w
        .engine
        .currency_accounts()
        .values()
        .find(|a| a.balance == 100)
        .unwrap();
    assert_eq!(refunded.expires_at, Some(promo_end));
    w.assert_ok();
}

#[test]
fn bids_and_deposits_cannot_be_funded_by_soon_expiring_money() {
    let mut w = World::new();
    let soon = w.now() + Duration::minutes(30);
    w.grant_in("bidder", CurrencyBucket::PromoExpiring, Some(soon), 100);
    w.grant_in("seller", CurrencyBucket::PromoExpiring, Some(soon), 100);
    let item = w.mint("seller", "sword", 1);
    let mut request = w.auction_request("seller", item, 10, None);
    request.listing_deposit = 5;
    assert_eq!(w.post(&request).unwrap_err().code(), "InsufficientFunds");
    request.listing_deposit = 0;
    let listing = w.post(&request).unwrap().listing_id;
    assert_eq!(
        w.bid(listing, "bidder", 10).unwrap_err().code(),
        "InsufficientFunds"
    );

    // The soft close moves the deadline past a bucket that outlives the original one.
    let k = w.k();
    let item = w.mint("seller", "sword", 1);
    let mut request = w.auction_request("seller", item, 10, None);
    request.expires_at = w.now() + Duration::minutes(29);
    request.extend_on_late_bid_secs = 60 * 60;
    let listing = w.engine.player().create_auction(&request, &k).unwrap();
    assert_eq!(
        w.bid(listing.listing_id, "bidder", 10).unwrap_err().code(),
        "InsufficientFunds"
    );
    let trade = w.open("bidder", "seller").unwrap();
    assert!(w.offer(trade.trade_id, "bidder", 100).is_ok());
}

#[test]
fn order_book_skip_holds_the_payout_for_a_day() {
    let mut w = World::new();
    w.grant("buyer", 10_000);
    for (seller, price) in [
        ("honest1", 100),
        ("honest2", 100),
        ("honest3", 100),
        ("seller", 1),
        ("buyer", 1),
        ("honest1", 100),
    ] {
        let item = w.mint(seller, "sword", 1);
        let mut request = w.auction_request(seller, item, price, Some(price));
        request.expires_at = w.now() + Duration::days(3);
        w.post(&request).unwrap();
    }
    let fair = w.sell_for(499);
    let sale = w.buyout(fair, "buyer").unwrap();
    assert!(!sale.payout_held);
    assert_eq!(sale.payout_hold_reasons, []);
    let skip = w.sell_for(500);
    let sale = w.buyout(skip, "buyer").unwrap();
    assert!(sale.payout_held);
    assert_eq!(sale.payout_hold_reasons, [PayoutHoldReason::OrderBookSkip]);
    assert_eq!(
        sale.listing.payout_hold_until,
        Some(w.now() + Duration::days(1))
    );
    assert_eq!(w.balance("seller"), 499);
    w.clock.advance(Duration::days(1));
    w.engine.sweeper().sweep_due_auction_payouts(10).unwrap();
    assert_eq!(w.balance("seller"), 999);
    w.assert_ok();
}

#[test]
fn risk_holds_only_extend_while_operators_set_any_time_and_settled_payouts_refuse() {
    let mut w = World::new();
    w.grant("buyer", 1_000);
    let listing = w.sell_for(100);
    let at = |h| t0() + Duration::hours(h);
    let mut admin = w.engine.admin();
    let mut hold = |hours, extend: bool| {
        let (gm, r) = (gm(), realm());
        if extend {
            admin.extend_auction_payout_hold(&gm, &r, listing, at(hours))
        } else {
            admin.set_auction_payout_hold(&gm, &r, listing, at(hours))
        }
        .map(|l| l.payout_hold_until)
    };
    assert_eq!(hold(5, true).unwrap(), Some(at(5)));
    assert_eq!(hold(2, true).unwrap(), Some(at(5)));
    assert_eq!(hold(2, false).unwrap(), Some(at(2)));
    assert!(w.buyout(listing, "buyer").unwrap().payout_held);
    w.clock.advance(Duration::hours(2));
    w.engine.sweeper().sweep_due_auction_payouts(1).unwrap();
    for extend in [true, false] {
        let mut admin = w.engine.admin();
        let res = if extend {
            admin.extend_auction_payout_hold(&gm(), &realm(), listing, at(9))
        } else {
            admin.set_auction_payout_hold(&gm(), &realm(), listing, at(9))
        };
        assert_eq!(res.unwrap_err().code(), "InvalidAuctionState");
    }
}

// --- Pauses -------------------------------------------------------------------------------------

#[test]
fn auction_pause_stops_settlement_and_extends_live_listings() {
    let mut w = World::new();
    w.grant("seller", 100);
    let item = w.mint("seller", "sword", 1);
    let mut request = w.auction_request("seller", item, 10, None);
    request.listing_deposit = 50;
    let live = w.post(&request).unwrap();
    let item = w.mint("seller", "sword", 1);
    let mut request = w.auction_request("seller", item, 10, None);
    request.expires_at = w.now() + Duration::minutes(1);
    let ended = w.post(&request).unwrap();

    w.clock.advance(Duration::minutes(10));
    w.pause_auctions(true);
    w.clock.advance(Duration::hours(5));
    w.pause_auctions(true);
    assert_eq!(w.engine.sweeper().sweep_expired_auctions(10).unwrap(), 0);
    w.clock.advance(Duration::hours(1));
    w.pause_auctions(false);
    let resumed = w.listing(live.listing_id);
    assert_eq!(resumed.expires_at, live.expires_at + Duration::hours(6));
    assert_eq!(resumed.version, live.version + 1);
    assert_eq!(w.listing(ended.listing_id), ended);
    w.pause_auctions(false);
    assert_eq!(w.listing(live.listing_id), resumed);

    assert_eq!(w.engine.sweeper().sweep_expired_auctions(10).unwrap(), 1);
    assert_eq!(w.listing(live.listing_id).status, AuctionStatus::Active);
    w.assert_ok();
}

#[test]
fn auction_pause_stops_payout_release() {
    let mut w = World::with_config(MemoryConfig {
        auction_payout_review_window: Duration::hours(1),
        ..MemoryConfig::default()
    });
    w.grant("buyer", 100);
    let listing = w.sell_for(100);
    w.buyout(listing, "buyer").unwrap();
    w.pause_auctions(true);
    w.clock.advance(Duration::hours(2));
    assert_eq!(w.engine.sweeper().sweep_due_auction_payouts(9).unwrap(), 0);
    w.pause_auctions(false);
    assert_eq!(w.engine.sweeper().sweep_due_auction_payouts(9).unwrap(), 1);
}

#[test]
fn trading_pause_blocks_transfers_between_accounts_only() {
    let mut w = World::new();
    w.grant("p", 100);
    let item = w.mint("p", "sword", 1);
    w.engine.admin().set_trading_paused(&gm(), &realm(), true);
    assert_eq!(
        w.move_item("p", item, "q").unwrap_err().code(),
        "CircuitBreakerActive"
    );
    assert_eq!(
        w.transfer("p", "q", 1).unwrap_err().code(),
        "CircuitBreakerActive"
    );
    assert_eq!(
        w.engine
            .player()
            .prepare_transfer_item(&realm(), &acct("p"), item, &acct("q"), None, bag())
            .unwrap_err()
            .code(),
        "CircuitBreakerActive"
    );
    w.move_item("p", item, "p").unwrap();
    let k = w.k();
    w.engine
        .player()
        .transfer_currency(
            &realm(),
            &acct("p"),
            None,
            &acct("p"),
            Some(ch("alt")),
            &gold(),
            10,
            SpendPriority::default(),
            &k,
        )
        .unwrap();
}

#[test]
fn one_failing_row_does_not_stop_a_sweep() {
    let mut w = World::new();
    w.grant("rich", i64::MAX - 10);
    w.grant("buyer", 1_000);
    let mut listings = Vec::new();
    for seller in ["rich", "poor"] {
        let item = w.mint(seller, "sword", 1);
        let request = w.auction_request(seller, item, 100, None);
        let id = w.post(&request).unwrap().listing_id;
        w.bid(id, "buyer", 100).unwrap();
        listings.push(id);
    }
    w.clock.advance(Duration::hours(2));
    assert_eq!(w.engine.sweeper().sweep_expired_auctions(1).unwrap(), 1);
    assert_eq!(w.listing(listings[0]).status, AuctionStatus::Active);
    assert_eq!(w.listing(listings[1]).status, AuctionStatus::Sold);
    let rejection = w.engine.rejected_attempts().last().unwrap();
    assert_eq!(rejection.error_code, "Overflow");
    w.assert_ok();
}

// --- Trades -------------------------------------------------------------------------------------

#[test]
fn strangers_cannot_fill_a_players_trade_slots_with_invitations() {
    let mut w = World::new();
    w.grant("victim", 100);
    let invitations: Vec<_> = ["x", "y", "z"]
        .iter()
        .map(|who| w.open(who, "victim").unwrap())
        .collect();
    let own = w.open("victim", "friend").unwrap();
    let blocked = w.offer(invitations[0].trade_id, "victim", 1).unwrap_err();
    assert_eq!(blocked.code(), "CapExceeded");
    assert_eq!(
        w.confirm(invitations[0].trade_id, "victim", 1)
            .unwrap_err()
            .code(),
        "CapExceeded"
    );
    let k = w.k();
    w.engine
        .player()
        .cancel_trade(&realm(), &acct("victim"), own.trade_id, &k)
        .unwrap();
    w.offer(invitations[0].trade_id, "victim", 1).unwrap();
    // Withdrawing the offer does not undo having engaged.
    w.offer(invitations[0].trade_id, "victim", 0).unwrap();
    assert_eq!(
        w.confirm(invitations[1].trade_id, "victim", 1)
            .unwrap_err()
            .code(),
        "CapExceeded"
    );
    assert_eq!(w.open("victim", "q").unwrap_err().code(), "CapExceeded");
    assert_eq!(w.open("x", "q").unwrap_err().code(), "CapExceeded");
}

#[test]
fn trade_lifetime_is_capped() {
    let mut w = World::new();
    let mut open = |ttl| {
        let k = w.k();
        w.engine.player().open_trade(
            &realm(),
            &acct(&format!("p{ttl}")),
            None,
            &acct("q"),
            None,
            ttl,
            &k,
        )
    };
    open(Duration::hours(24)).unwrap();
    assert_invalid(open(Duration::hours(24) + Duration::milliseconds(1)), "ttl");
    assert_invalid(open(Duration::MAX), "ttl");
    assert_invalid(open(Duration::MIN), "ttl");
}

// --- Binding ------------------------------------------------------------------------------------

#[test]
fn equipping_binds_once_and_replays() {
    let mut w = World::new();
    let ring = w.mint_with("p", None, "ring", 1, BindingPolicy::BindOnEquip, json!({}));
    let k = w.k();
    let mut bind = |who: &str, key: &IdempotencyKey| {
        w.engine
            .player()
            .bind_item(&realm(), &acct(who), ring, &ch("knight"), key)
    };
    let bound = bind("p", &k).unwrap();
    assert_eq!(bound.binding_policy, BindingPolicy::CharacterBound);
    assert_eq!(bound.character_id, Some(ch("knight")));
    assert_eq!(bind("p", &k).unwrap(), bound);
    assert_eq!(bind("p", &key("again")).unwrap(), bound);
    assert_eq!(
        bind("thief", &key("thief")).unwrap_err().code(),
        "UnauthorizedOwner"
    );
    let events = w
        .engine
        .events()
        .iter()
        .filter(|e| e.event_type == EventType::ItemBound)
        .count();
    assert_eq!(events, 1);
    assert_eq!(w.move_item("p", ring, "q").unwrap_err().code(), "ItemBound");
}

#[test]
fn locked_items_cannot_be_bound() {
    let mut w = World::new();
    let ring = w.mint_with("p", None, "ring", 1, BindingPolicy::BindOnEquip, json!({}));
    let request = w.auction_request("p", ring, 1, None);
    w.post(&request).unwrap();
    let k = w.k();
    assert_eq!(
        w.engine
            .player()
            .bind_item(&realm(), &acct("p"), ring, &ch("knight"), &k)
            .unwrap_err()
            .code(),
        "ItemAlreadyLocked"
    );
}

// --- Tokens and search --------------------------------------------------------------------------

#[test]
fn altered_or_foreign_tokens_are_refused() {
    let mut w = World::new();
    w.grant("buyer", 1_000);
    let item = w.mint("p", "sword", 1);
    let mut token = w
        .engine
        .player()
        .prepare_transfer_item(&realm(), &acct("p"), item, &acct("friend"), None, bag())
        .unwrap();
    let mut other = World::new();
    let k = w.k();
    assert_invalid(
        other.engine.player().commit_prepared_transfer(&token, &k),
        "token",
    );
    token.to_account = acct("thief");
    assert_invalid(
        w.engine.player().commit_prepared_transfer(&token, &k),
        "token",
    );

    let listing = w.sell_for(100);
    let mut token = w
        .engine
        .player()
        .prepare_auction_buyout(&realm(), listing, acct("buyer"), None, bag())
        .unwrap();
    token.expected_buyout_price = 1;
    assert_invalid(
        w.engine
            .player()
            .commit_prepared_auction_buyout(&token, SpendPriority::default(), &k),
        "token",
    );
    token.expected_buyout_price = 100;
    w.engine
        .player()
        .commit_prepared_auction_buyout(&token, SpendPriority::default(), &k)
        .unwrap();
}

#[test]
fn every_prepared_commit_replays_after_expiry() {
    let mut w = World::new();
    w.grant("smith", 1_000);
    w.grant("a", 1_000);
    let ore = w.mint("smith", "ore", 1);
    let request = w.craft_request(ore, 1, 1);
    let craft = w.engine.player().prepare_craft(request).unwrap();
    let listing = w.sell_for(100);
    let buyout = w
        .engine
        .player()
        .prepare_auction_buyout(&realm(), listing, acct("a"), None, bag())
        .unwrap();
    let trade = w.open("a", "b").unwrap().trade_id;
    w.confirm(trade, "a", 1).unwrap();
    w.confirm(trade, "b", 1).unwrap();
    let commit = w
        .engine
        .player()
        .prepare_trade_commit(&realm(), trade, 1)
        .unwrap();
    let mut run = || {
        let mut p = w.engine.player();
        let results = (
            p.commit_prepared_craft(&craft, &key("craft")).unwrap(),
            p.commit_prepared_auction_buyout(&buyout, SpendPriority::default(), &key("buy"))
                .unwrap(),
            p.commit_prepared_trade(&acct("a"), &commit, &key("trade"))
                .unwrap(),
        );
        w.clock.advance(Duration::seconds(31));
        results
    };
    assert_eq!(run(), run());
}

#[test]
fn search_pages_visit_every_listing_once() {
    let mut w = World::with_config(MemoryConfig {
        max_active_listings_per_account: 100,
        ..MemoryConfig::default()
    });
    for i in 0..23 {
        let item = w.mint("s", "sword", 1);
        let mut request = w.auction_request("s", item, 1 + i % 3, None);
        request.expires_at += Duration::seconds(i % 2);
        w.post(&request).unwrap();
    }
    let mut filter = AuctionSearchFilter::new(realm());
    let all: Vec<_> = w.engine.player().search_auctions(&filter);
    assert_eq!(all.len(), 23);
    filter.limit = 4;
    let mut paged = Vec::new();
    loop {
        let page = w.engine.player().search_auctions(&filter);
        let Some(last) = page.last() else { break };
        filter.after = Some(last.cursor());
        paged.extend(page);
    }
    assert_eq!(paged, all);
}

#[test]
fn auction_duration_is_capped() {
    let mut w = World::new();
    let item = w.mint("s", "sword", 1);
    let mut request = w.auction_request("s", item, 1, None);
    request.expires_at = w.now() + Duration::days(30) + Duration::seconds(1);
    assert_invalid(w.post(&request), "expires_at");
    request.expires_at = DateTime::<Utc>::MAX_UTC;
    assert_invalid(w.post(&request), "expires_at");
    request.expires_at = w.now() + Duration::days(30);
    w.post(&request).unwrap();
}

#[test]
fn over_nested_metadata_is_refused_everywhere() {
    let mut w = World::new();
    let deep = (0..65).fold(json!(1), |v, _| json!([v]));
    let item = w.mint("p", "sword", 1);
    let k = w.k();
    let patch = |v: Value| MetadataPatch::Replace(v);
    assert_invalid(
        w.engine.player().update_metadata(
            &realm(),
            &acct("p"),
            item,
            1,
            None,
            patch(deep.clone()),
            &k,
        ),
        "metadata",
    );
    let ore = w.mint("smith", "ore", 1);
    let mut request = w.craft_request(ore, 1, 1);
    request.outputs[0].metadata = deep;
    assert_invalid(w.engine.player().craft(&request, &k), "metadata");
}

#[test]
fn invalid_grants_are_invalid_input_even_with_a_used_key() {
    let mut w = World::new();
    let used = IdempotencyKey::new("used").unwrap();
    let mut grant = |amount| {
        w.engine.admin().grant_currency(
            &gm(),
            &realm(),
            &acct("p"),
            None,
            &gold(),
            CurrencyBucket::Free,
            None,
            amount,
            &used,
        )
    };
    grant(5).unwrap();
    assert_eq!(grant(-5).unwrap_err().code(), "InvalidInput");
    assert_eq!(grant(6).unwrap_err().code(), "IdempotencyConflict");
}

#[test]
fn a_trade_commit_cannot_be_prepared_while_a_party_is_quarantined() {
    let mut w = World::new();
    let key = |k: &str| IdempotencyKey::new(k).unwrap();
    let (a, b, r) = (acct("a"), acct("b"), realm());
    let trade = w
        .engine
        .player()
        .open_trade(&r, &a, None, &b, None, Duration::hours(1), &key("o"))
        .unwrap()
        .trade_id;
    for who in [&a, &b] {
        w.engine
            .player()
            .confirm_trade(&r, who, trade, 1, &key(&format!("c{who}")))
            .unwrap();
    }
    w.engine
        .player()
        .prepare_trade_commit(&r, trade, 1)
        .unwrap();
    w.engine.admin().set_account_quarantine(&gm(), &r, &b, true);
    let err = w
        .engine
        .player()
        .prepare_trade_commit(&r, trade, 1)
        .unwrap_err();
    assert_eq!(err.code(), "AccountFrozen");
}

#[test]
fn a_prepared_token_commits_once_and_is_kept_when_the_commit_fails() {
    let mut w = World::new();
    let key = |k: &str| IdempotencyKey::new(k).unwrap();
    let request = CraftRequest {
        realm_id: realm(),
        account_id: acct("a"),
        character_id: None,
        recipe_id: "ring".to_string(),
        inputs: vec![],
        catalysts: vec![],
        currency_fees: vec![CraftCurrencyFee {
            currency_id: gold(),
            amount: 10,
            priority: SpendPriority::default(),
        }],
        outputs: vec![CraftOutputSpec {
            template_id: TemplateId::new("ring").unwrap(),
            quantity: 1,
            binding_policy: BindingPolicy::Unbound,
            container_id: bag(),
            metadata: json!({}),
        }],
        rng_seed: None,
    };
    let token = w.engine.player().prepare_craft(request).unwrap();
    let commit = |w: &mut World, k: &str| w.engine.player().commit_prepared_craft(&token, &key(k));
    assert_eq!(
        commit(&mut w, "commit0").unwrap_err().code(),
        "InsufficientFunds"
    );
    w.grant("a", 100);
    let first = commit(&mut w, "commit1").unwrap();
    let err = commit(&mut w, "commit2").unwrap_err();
    assert!(matches!(&err, EconomyError::InvalidInput { field, .. } if field == "token"));
    assert_eq!(commit(&mut w, "commit1").unwrap(), first);
    assert_eq!(w.balance("a"), 90);

    // Forgotten only once the token has expired and is refused for that.
    w.clock.advance(Duration::hours(25));
    w.engine.sweeper().prune_idempotency_keys();
    assert_eq!(
        commit(&mut w, "commit3").unwrap_err().code(),
        "PreparedTokenExpired"
    );
}
