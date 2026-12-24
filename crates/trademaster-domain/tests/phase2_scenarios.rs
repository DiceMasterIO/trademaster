//! Pure domain end-to-end scenarios for Phase 2 crafting, auctions, rollbacks, and chargebacks.
#![allow(clippy::unwrap_used, clippy::expect_used)]

use chrono::{DateTime, Duration, Utc};
use serde_json::json;
use std::sync::Arc;
use trademaster_domain::memory::{MemoryConfig, MemoryEngine};
use trademaster_domain::{
    AccountId, AdminContext, AuctionSearchFilter, AuctionStatus, BindingPolicy, ContainerId,
    CraftCatalyst, CraftCurrencyFee, CraftItemInput, CraftOutputSpec, CraftRequest, CurrencyBucket,
    CurrencyId, EconomyError, EventType, IdempotencyKey, OperatorId, PayoutStatus,
    PostAuctionRequest, ProviderTxId, RealmId, RollbackItemStatus, RollbackMode, SpendPriority,
    TemplateId, TimelineEntry, VirtualClock,
};

fn t0() -> DateTime<Utc> {
    DateTime::parse_from_rfc3339("2026-12-20T12:00:00Z")
        .unwrap()
        .with_timezone(&Utc)
}

fn realm(s: &str) -> RealmId {
    RealmId::new(s).unwrap()
}
fn acct(s: &str) -> AccountId {
    AccountId::new(s).unwrap()
}
fn tpl(s: &str) -> TemplateId {
    TemplateId::new(s).unwrap()
}
fn cur(s: &str) -> CurrencyId {
    CurrencyId::new(s).unwrap()
}
fn cont(s: &str) -> ContainerId {
    ContainerId::new(s).unwrap()
}
fn idem(s: &str) -> IdempotencyKey {
    IdempotencyKey::new(s).unwrap()
}
fn admin() -> AdminContext {
    AdminContext::new(OperatorId::new("gm_alex").unwrap(), "phase2_test").unwrap()
}

#[test]
fn atomic_crafting_multi_stack_catalysts_fees_and_prepare_toctou() {
    let clock = Arc::new(VirtualClock::new(t0()));
    let mut eng = MemoryEngine::new(clock, MemoryConfig::default());
    let r = realm("eu-west-1");
    let smith = acct("smith");
    let gold = cur("gold");
    let bag = cont("backpack");

    eng.admin()
        .grant_currency(
            &admin(),
            &r,
            &smith,
            None,
            &gold,
            CurrencyBucket::Free,
            None,
            1_000,
            &idem("g1"),
        )
        .unwrap();

    // Two separate iron_ore stacks (12 + 18 = 30) + non-consumed hammer catalyst.
    let ore1 = eng
        .admin()
        .mint_item(
            &admin(),
            &r,
            tpl("iron_ore"),
            smith.clone(),
            None,
            bag.clone(),
            12,
            BindingPolicy::Unbound,
            json!({}),
            &idem("o1"),
        )
        .unwrap();
    let ore2 = eng
        .admin()
        .mint_item(
            &admin(),
            &r,
            tpl("iron_ore"),
            smith.clone(),
            None,
            bag.clone(),
            18,
            BindingPolicy::Unbound,
            json!({}),
            &idem("o2"),
        )
        .unwrap();
    let hammer = eng
        .admin()
        .mint_item(
            &admin(),
            &r,
            tpl("smith_hammer"),
            smith.clone(),
            None,
            bag.clone(),
            1,
            BindingPolicy::AccountBound,
            json!({"tier": 3}),
            &idem("h1"),
        )
        .unwrap();

    // Prepare -> drift -> commit detects TOCTOU version drift!
    let craft_req = CraftRequest {
        realm_id: r.clone(),
        account_id: smith.clone(),
        character_id: None,
        recipe_id: "forge_greatsword".to_string(),
        inputs: vec![CraftItemInput {
            template_id: tpl("iron_ore"),
            instance_ids: vec![ore1.instance_id, ore2.instance_id],
            total_quantity: 20, // consumes all 12 of ore1 + 8 of ore2 (leaving 10 on ore2)
        }],
        catalysts: vec![CraftCatalyst {
            instance_id: hammer.instance_id,
            required_template_id: tpl("smith_hammer"),
        }],
        currency_fees: vec![CraftCurrencyFee {
            currency_id: gold.clone(),
            amount: 250,
            priority: SpendPriority::SoonestExpiringFirst,
        }],
        outputs: vec![CraftOutputSpec {
            template_id: tpl("greatsword"),
            quantity: 1,
            binding_policy: BindingPolicy::Unbound,
            container_id: bag.clone(),
            metadata: json!({"attack": 77, "seed": "det-42"}),
        }],
        rng_seed: Some("det-42".to_string()),
    };

    let token = eng.player().prepare_craft(craft_req.clone()).unwrap();
    // Mutate ore2 between prepare and commit -> StaleVersion!
    let split = eng
        .player()
        .split_item(&r, &smith, ore2.instance_id, 2, &idem("sp1"))
        .unwrap();
    let drift_err = eng
        .player()
        .commit_prepared_craft(&token, &idem("c_stale"))
        .unwrap_err();
    assert!(matches!(drift_err, EconomyError::StaleVersion { .. }));

    // Fresh craft request consuming across ore1 (12) + ore2 (16) -> total 20 consumed!
    let fresh_token = eng.player().prepare_craft(craft_req).unwrap();
    let res = eng
        .player()
        .commit_prepared_craft(&fresh_token, &idem("c_ok"))
        .unwrap();
    assert_eq!(res.consumed.len(), 2);
    assert_eq!(res.consumed[0].remaining_qty, 0);
    assert_eq!(res.consumed[1].remaining_qty, 8);
    assert_eq!(res.minted_outputs.len(), 1);
    assert_eq!(res.minted_outputs[0].metadata["attack"], 77);
    assert!(eng.items().get(&ore1.instance_id).is_none());
    assert_eq!(eng.items().get(&ore2.instance_id).unwrap().quantity, 8);
    assert_eq!(
        eng.items().get(&split.child.instance_id).unwrap().quantity,
        2
    );
    // Catalyst NOT consumed!
    assert_eq!(eng.items().get(&hammer.instance_id).unwrap().quantity, 1);
    assert_eq!(eng.spendable_balance(&r, &smith, None, &gold), 750);

    // Idempotent retry returns exact same CraftResult without re-burning!
    let replay = eng
        .player()
        .commit_prepared_craft(&fresh_token, &idem("c_ok"))
        .unwrap();
    assert_eq!(replay.tx_id, res.tx_id);
    assert_eq!(eng.spendable_balance(&r, &smith, None, &gold), 750);
    assert!(eng.verify_invariants().is_ok());
}

#[test]
fn auction_house_soft_close_deposits_tax_delayed_payout_and_debug_listing() {
    let clock = Arc::new(VirtualClock::new(t0()));
    let clock_dyn: Arc<dyn trademaster_domain::Clock> = clock.clone();
    let mut eng = MemoryEngine::new(clock_dyn, MemoryConfig::default());
    let r = realm("na-east");
    let seller = acct("seller");
    let bidder_a = acct("bidder_a");
    let bidder_b = acct("bidder_b");
    let gold = cur("gold");
    let bag = cont("backpack");

    for (u, amt, k) in [
        (&seller, 1_000, "gs"),
        (&bidder_a, 5_000, "ga"),
        (&bidder_b, 5_000, "gb"),
    ] {
        eng.admin()
            .grant_currency(
                &admin(),
                &r,
                u,
                None,
                &gold,
                CurrencyBucket::Free,
                None,
                amt,
                &idem(k),
            )
            .unwrap();
    }

    let sword = eng
        .admin()
        .mint_item(
            &admin(),
            &r,
            tpl("dragon_blade"),
            seller.clone(),
            None,
            bag.clone(),
            1,
            BindingPolicy::Unbound,
            json!({"rarity": "mythic", "fire": 40}),
            &idem("m_sword"),
        )
        .unwrap();

    // Post listing with 50g deposit, 5% tax (500 bps), 60s anti-sniping soft close.
    let listing = eng
        .player()
        .create_auction(
            &PostAuctionRequest {
                realm_id: r.clone(),
                seller_account_id: seller.clone(),
                seller_character_id: None,
                instance_id: sword.instance_id,
                valuation_bucket: Some("mythic".to_string()),
                currency_id: gold.clone(),
                starting_bid: 1_000,
                min_increment: 100,
                buyout_price: Some(3_000),
                listing_deposit: 50,
                deposit_spend_priority: SpendPriority::SoonestExpiringFirst,
                tax_bps: 500,
                extend_on_late_bid_secs: 60,
                expires_at: t0() + Duration::seconds(120),
            },
            &idem("post_1"),
        )
        .unwrap();
    assert_eq!(eng.spendable_balance(&r, &seller, None, &gold), 950);

    // CQRS search finds it with metadata filter.
    let found = eng.player().search_auctions(&AuctionSearchFilter {
        realm_id: r.clone(),
        template_id: Some(tpl("dragon_blade")),
        valuation_bucket: Some("mythic".to_string()),
        currency_id: Some(gold.clone()),
        max_buyout_price: Some(4_000),
        metadata_contains: Some(json!({"rarity": "mythic"})),
        limit: 10,
        after: None,
    });
    assert_eq!(found.len(), 1);

    // Bidder A bids 1,000.
    let b1 = eng
        .player()
        .place_bid(
            &r,
            listing.listing_id,
            &bidder_a,
            None,
            bag.clone(),
            1_000,
            SpendPriority::SoonestExpiringFirst,
            &idem("b1"),
        )
        .unwrap();
    assert!(!b1.soft_close_extended);
    assert_eq!(eng.spendable_balance(&r, &bidder_a, None, &gold), 4_000);

    // Too-low bid rejected and logged to debug_listing!
    let low_err = eng
        .player()
        .place_bid(
            &r,
            listing.listing_id,
            &bidder_b,
            None,
            bag.clone(),
            1_050,
            SpendPriority::SoonestExpiringFirst,
            &idem("b_low"),
        )
        .unwrap_err();
    assert!(matches!(low_err, EconomyError::BidTooLow { .. }));

    // Advance to 10s before expiry: Bidder B bids 2,000 -> soft-close extends by 60s & refunds Bidder A!
    clock.advance(Duration::seconds(110));
    let b2 = eng
        .player()
        .place_bid(
            &r,
            listing.listing_id,
            &bidder_b,
            None,
            bag.clone(),
            2_000,
            SpendPriority::SoonestExpiringFirst,
            &idem("b2"),
        )
        .unwrap();
    assert!(b2.soft_close_extended);
    assert_eq!(b2.listing.expires_at, t0() + Duration::seconds(170));
    assert_eq!(eng.spendable_balance(&r, &bidder_a, None, &gold), 5_000);
    assert_eq!(eng.spendable_balance(&r, &bidder_b, None, &gold), 3_000);

    // Risk engine sets 24h Delayed Payout Hold before auction settles.
    let hold_until = t0() + Duration::hours(24);
    eng.admin()
        .set_auction_payout_hold(&admin(), &r, listing.listing_id, hold_until)
        .unwrap();

    // Advance past soft-close expiry -> sweeper settles auction, holds 1,900 net payout (5% tax = 100g burned), refunds 50g deposit!
    clock.advance(Duration::seconds(70));
    assert_eq!(eng.sweeper().sweep_expired_auctions(10).unwrap(), 1);
    assert_eq!(
        eng.items().get(&sword.instance_id).unwrap().account_id,
        bidder_b
    );
    assert_eq!(eng.spendable_balance(&r, &seller, None, &gold), 1_000); // deposit refunded, net payout still held!
    let sold = eng.auctions().get(&listing.listing_id).unwrap();
    assert_eq!(sold.status, AuctionStatus::Sold);
    assert_eq!(sold.payout_status, PayoutStatus::Held);
    assert_eq!(sold.payout_amount, 1_900);
    assert!(eng.verify_invariants().is_ok());

    // Advance 24h -> payout sweeper releases 1,900 net payout to seller!
    clock.advance(Duration::hours(24));
    assert_eq!(eng.sweeper().sweep_due_auction_payouts(10).unwrap(), 1);
    assert_eq!(eng.spendable_balance(&r, &seller, None, &gold), 2_900);
    assert_eq!(
        eng.auctions()
            .get(&listing.listing_id)
            .unwrap()
            .payout_status,
        PayoutStatus::Settled
    );
    assert!(eng.verify_invariants().is_ok());

    // debug_listing interleaves AuctionPosted, AuctionBidPlaced, Rejected(BidTooLow), AuctionOutbidRefunded,
    // AuctionSoftCloseExtended, AuctionPayoutHeld, AuctionExpired, AuctionPayoutSettled!
    let timeline = eng
        .debug()
        .debug_listing(&r, listing.listing_id, None, 100)
        .unwrap();
    assert!(
        timeline
            .items
            .iter()
            .any(|e| matches!(e, TimelineEntry::Rejected(rej) if rej.error_code == "BidTooLow"))
    );
    assert!(timeline.items.iter().any(|e| matches!(e, TimelineEntry::Committed(ev) if ev.event_type == EventType::AuctionSoftCloseExtended)));
    assert!(timeline.items.iter().any(|e| matches!(e, TimelineEntry::Committed(ev) if ev.event_type == EventType::AuctionPayoutSettled)));
}

#[test]
fn liveops_three_mode_rollbacks_and_iap_chargeback_clawback() {
    let clock = Arc::new(VirtualClock::new(t0()));
    let mut eng = MemoryEngine::new(clock, MemoryConfig::default());
    let r = realm("global");
    let victim = acct("victim");
    let thief = acct("thief");
    let fence = acct("fence");
    let gems = cur("gems");
    let bag = cont("backpack");

    // 1. IAP grant with provider_tx_id -> spent -> chargeback creates negative debt & auto-quarantines!
    let ptx = ProviderTxId::new("stripe_ch_999").unwrap();
    eng.admin()
        .grant_currency_with_provider(
            &admin(),
            &r,
            ptx.clone(),
            &thief,
            None,
            &gems,
            CurrencyBucket::Paid,
            None,
            1_000,
            &idem("iap_1"),
        )
        .unwrap();
    // Thief transfers 800 gems away before chargeback arrives.
    eng.player()
        .transfer_currency(
            &r,
            &thief,
            None,
            &fence,
            None,
            &gems,
            800,
            SpendPriority::PaidBeforeFree,
            &idem("tr_1"),
        )
        .unwrap();

    let cb = eng
        .admin()
        .execute_chargeback_clawback(&admin(), &r, &ptx, true, &idem("cb_1"))
        .unwrap();
    assert_eq!(cb.clawed_back_amount, 1_000);
    assert_eq!(cb.resulting_balance, -800);
    assert!(cb.account_quarantined);
    // Double chargeback rejected!
    assert!(matches!(
        eng.admin()
            .execute_chargeback_clawback(&admin(), &r, &ptx, true, &idem("cb_2")),
        Err(EconomyError::AlreadyClawedBack { .. })
    ));
    // Thief is quarantined and blocked from outbound transfers!
    assert!(matches!(
        eng.player().transfer_currency(
            &r,
            &thief,
            None,
            &victim,
            None,
            &gems,
            1,
            SpendPriority::PaidBeforeFree,
            &idem("tr_blocked")
        ),
        Err(EconomyError::AccountFrozen { .. })
    ));

    // Unquarantine for rollback test.
    eng.admin()
        .set_account_quarantine(&admin(), &r, &thief, false);

    // 2. 3-mode Rollbacks: victim transfers rare item to thief -> thief moves it downstream to fence!
    let relic = eng
        .admin()
        .mint_item(
            &admin(),
            &r,
            tpl("crown"),
            victim.clone(),
            None,
            bag.clone(),
            1,
            BindingPolicy::Unbound,
            json!({"era": 1}),
            &idem("m_crown"),
        )
        .unwrap();
    eng.player()
        .transfer_item(
            &r,
            &victim,
            relic.instance_id,
            &thief,
            None,
            bag.clone(),
            None,
            &idem("steal_1"),
        )
        .unwrap();
    let steal_tx = eng
        .events()
        .iter()
        .rev()
        .find(|e| e.event_type == EventType::ItemMovedContainer)
        .unwrap()
        .tx_id;
    eng.player()
        .transfer_item(
            &r,
            &thief,
            relic.instance_id,
            &fence,
            None,
            bag,
            None,
            &idem("launder_1"),
        )
        .unwrap();

    // DryRun identifies downstream contamination without writing anything.
    let dry = eng
        .admin()
        .rollback_tx(
            &admin(),
            &r,
            steal_tx,
            RollbackMode::DryRun,
            &idem("rb_dry"),
        )
        .unwrap();
    assert!(!dry.executed);
    assert_eq!(dry.items[0].status, RollbackItemStatus::MovedDownstream);
    assert!(!dry.blocking_reasons.is_empty());

    // Strict mode refuses because item moved to a third party!
    let strict_err = eng
        .admin()
        .rollback_tx(
            &admin(),
            &r,
            steal_tx,
            RollbackMode::Strict,
            &idem("rb_strict"),
        )
        .unwrap_err();
    assert!(matches!(strict_err, EconomyError::RollbackBlocked { .. }));

    // Compensating mode taints the moved downstream item for GM review!
    let comp = eng
        .admin()
        .rollback_tx(
            &admin(),
            &r,
            steal_tx,
            RollbackMode::Compensating,
            &idem("rb_comp"),
        )
        .unwrap();
    assert!(comp.executed);
    assert_eq!(comp.tainted_items, vec![relic.instance_id]);
    assert_eq!(
        eng.items().get(&relic.instance_id).unwrap().metadata["tainted"],
        true
    );
    assert!(eng.verify_invariants().is_ok());
}

#[test]
fn memory_auction_lock_security_buyout_payout_hold_and_trade_auction_rollbacks() {
    let clock = Arc::new(VirtualClock::new(t0()));
    let mut eng = MemoryEngine::new(clock.clone(), MemoryConfig::default());
    let r = realm("mem-sec");
    let alice = acct("alice");
    let bob = acct("bob");
    let gold = cur("gold");
    let bag = cont("backpack");

    for a in [&alice, &bob] {
        eng.admin()
            .grant_currency(
                &admin(),
                &r,
                a,
                None,
                &gold,
                CurrencyBucket::Paid,
                None,
                5_000,
                &idem(&format!("mg_{a}")),
            )
            .unwrap();
    }
    let item = eng
        .admin()
        .mint_item(
            &admin(),
            &r,
            tpl("gem"),
            alice.clone(),
            None,
            bag.clone(),
            1,
            BindingPolicy::Unbound,
            json!({}),
            &idem("m_gem"),
        )
        .unwrap();

    // 1. LockKind::Auction rejected in lock_item
    assert!(matches!(
        eng.player().lock_item(
            &r,
            &alice,
            item.instance_id,
            trademaster_domain::LockKind::Auction,
            trademaster_domain::LockRef::new("fake").unwrap(),
            None,
            &idem("bad_lk")
        ),
        Err(EconomyError::InvalidInput { .. })
    ));

    // 2. Auction buyout honors set_auction_payout_hold in MemoryEngine (parity with PgEconomy!)
    let listing = eng
        .player()
        .create_auction(
            &PostAuctionRequest {
                realm_id: r.clone(),
                seller_account_id: alice.clone(),
                seller_character_id: None,
                instance_id: item.instance_id,
                valuation_bucket: None,
                currency_id: gold.clone(),
                starting_bid: 200,
                min_increment: 20,
                buyout_price: Some(1_000),
                listing_deposit: 50,
                deposit_spend_priority: SpendPriority::PaidBeforeFree,
                tax_bps: 1_000,
                extend_on_late_bid_secs: 0,
                expires_at: t0() + Duration::hours(1),
            },
            &idem("m_post"),
        )
        .unwrap();
    eng.admin()
        .set_auction_payout_hold(&admin(), &r, listing.listing_id, t0() + Duration::hours(24))
        .unwrap();
    let settled = eng
        .player()
        .buyout_auction(
            &r,
            listing.listing_id,
            &bob,
            None,
            bag.clone(),
            SpendPriority::PaidBeforeFree,
            &idem("m_buy"),
        )
        .unwrap();
    assert!(settled.payout_held);
    assert_eq!(settled.listing.payout_status, PayoutStatus::Held);
    assert_eq!(eng.spendable_balance(&r, &alice, None, &gold), 5_000);
    assert!(eng.verify_invariants().is_ok());

    // 3. Rollback of AuctionBuyout with active payout hold returns item & clears payout escrow!
    let ah_tx = eng
        .events()
        .iter()
        .rev()
        .find(|e| e.event_type == EventType::AuctionBuyout)
        .unwrap()
        .tx_id;
    let rb = eng
        .admin()
        .rollback_tx(&admin(), &r, ah_tx, RollbackMode::Strict, &idem("m_rb_ah"))
        .unwrap();
    assert!(rb.executed);
    assert_eq!(
        eng.items().get(&item.instance_id).unwrap().account_id,
        alice
    );
    assert_eq!(eng.spendable_balance(&r, &bob, None, &gold), 5_000);
    assert!(eng.verify_invariants().is_ok());
    // Double rollback rejected!
    assert!(matches!(
        eng.admin()
            .rollback_tx(&admin(), &r, ah_tx, RollbackMode::Strict, &idem("m_rb_ah2")),
        Err(EconomyError::RollbackBlocked { .. })
    ));

    // 4. Rollback of TradeCommitted returns item & currency cleanly!
    let tr = eng
        .player()
        .open_trade(
            &r,
            &alice,
            None,
            &bob,
            None,
            Duration::minutes(5),
            &idem("m_to"),
        )
        .unwrap();
    let tr = eng
        .player()
        .add_trade_item(&r, &alice, tr.trade_id, item.instance_id, &idem("m_ti"))
        .unwrap();
    let tr = eng
        .player()
        .set_trade_currency(
            &r,
            &bob,
            tr.trade_id,
            &gold,
            600,
            SpendPriority::PaidBeforeFree,
            &idem("m_tc"),
        )
        .unwrap();
    let tr = eng
        .player()
        .confirm_trade(&r, &alice, tr.trade_id, tr.revision, &idem("m_tca"))
        .unwrap();
    let tr = eng
        .player()
        .confirm_trade(&r, &bob, tr.trade_id, tr.revision, &idem("m_tcb"))
        .unwrap();
    eng.player()
        .commit_trade(&r, &alice, tr.trade_id, tr.revision, &idem("m_tcm"))
        .unwrap();
    let tr_tx = eng
        .events()
        .iter()
        .rev()
        .find(|e| e.event_type == EventType::TradeCommitted)
        .unwrap()
        .tx_id;
    let rb_tr = eng
        .admin()
        .rollback_tx(&admin(), &r, tr_tx, RollbackMode::Strict, &idem("m_rb_tr"))
        .unwrap();
    assert!(rb_tr.executed);
    assert_eq!(
        eng.items().get(&item.instance_id).unwrap().account_id,
        alice
    );
    assert_eq!(eng.spendable_balance(&r, &alice, None, &gold), 5_000);
    assert_eq!(eng.spendable_balance(&r, &bob, None, &gold), 5_000);
    assert!(eng.verify_invariants().is_ok());
}
