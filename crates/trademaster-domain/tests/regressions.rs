//! Regression tests for confirmed defects in the domain rules and the in-memory engine.

#![allow(clippy::unwrap_used, clippy::expect_used)]

mod common;

use chrono::Duration;
use common::*;
use serde_json::json;
use trademaster_domain::{
    BindingPolicy, CraftCatalyst, CraftItemInput, CraftOutputSpec, CraftRequest, CurrencyBucket,
    EconomyError, LockKind, LockRef, ProviderTxId, RollbackMode, SpendPriority,
    player_currency_account_key,
};

#[test]
fn failed_buyout_leaves_the_standing_bid_escrowed() {
    let mut w = World::new();
    w.grant("bidder", 1_000);
    let item = w.mint("seller", "sword", 1);
    let req = w.auction_request("seller", item, 100, Some(5_000));
    let listing = w.post(&req).unwrap();
    let k = w.k();
    w.engine
        .player()
        .place_bid(
            &realm(),
            listing.listing_id,
            &acct("bidder"),
            None,
            bag(),
            400,
            SpendPriority::default(),
            &k,
        )
        .unwrap();
    let k = w.k();
    let err = w
        .engine
        .player()
        .buyout_auction(
            &realm(),
            listing.listing_id,
            &acct("broke"),
            None,
            bag(),
            SpendPriority::default(),
            &k,
        )
        .unwrap_err();
    assert_eq!(err.code(), "InsufficientFunds");
    assert_eq!(w.balance("bidder"), 600);
    w.assert_ok();
    w.clock.advance(Duration::hours(2));
    assert_eq!(w.engine.sweeper().sweep_expired_auctions(10).unwrap(), 1);
    assert_eq!(w.balance("seller"), 400);
}

#[test]
fn rolling_back_a_grant_removes_the_money() {
    let mut w = World::new();
    let tx = w.grant("p", 1_000_000);
    let k = w.k();
    let report = w
        .engine
        .admin()
        .rollback_tx(&gm(), &realm(), tx, RollbackMode::Strict, &k)
        .unwrap();
    assert!(report.executed);
    assert_eq!(w.balance("p"), 0);
    w.assert_ok();
}

#[test]
fn committed_transfer_replays_after_its_token_expired() {
    let mut w = World::new();
    let item = w.mint("a", "sword", 1);
    let token = w
        .engine
        .player()
        .prepare_transfer_item(&realm(), &acct("a"), item, &acct("b"), None, bag())
        .unwrap();
    let k = w.k();
    let first = w
        .engine
        .player()
        .commit_prepared_transfer(&token, &k)
        .unwrap();
    w.clock.advance(Duration::seconds(31));
    let replay = w
        .engine
        .player()
        .commit_prepared_transfer(&token, &k)
        .unwrap();
    assert_eq!(first, replay);
    let fresh = w.k();
    assert_eq!(
        w.engine
            .player()
            .commit_prepared_transfer(&token, &fresh)
            .unwrap_err()
            .code(),
        "PreparedTokenExpired"
    );
}

#[test]
fn huge_soft_close_window_is_rejected_and_never_panics() {
    let mut w = World::new();
    let item = w.mint("s", "sword", 1);
    let mut req = w.auction_request("s", item, 1, None);
    req.extend_on_late_bid_secs = i64::MAX;
    assert_invalid(w.post(&req), "extend_on_late_bid_secs");

    req.extend_on_late_bid_secs = 0;
    let mut listing = w.post(&req).unwrap();
    listing.extend_on_late_bid_secs = i64::MAX;
    let _ = listing.maybe_extend_soft_close(w.now());
}

#[test]
fn separator_characters_in_ids_never_merge_two_wallets() {
    let key = |owner: &str, character: Option<&str>, currency: &str| {
        player_currency_account_key(
            &realm(),
            owner,
            character.map(ch).as_ref(),
            &cur(currency),
            CurrencyBucket::Free,
            None,
        )
    };
    assert_ne!(key("s", Some("a:b"), "c"), key("s", Some("a"), "b:c"));
    assert_ne!(key("s", Some("_"), "c"), key("s", None, "c"));
    assert_ne!(key("s", Some("a%3Ab"), "c"), key("s", Some("a:b"), "c"));
    assert_eq!(
        key("s", Some("knight"), "gold"),
        "player:eu:s:knight:gold:free:none"
    );
}

#[test]
fn debt_in_one_bucket_blocks_spending_from_another() {
    let mut w = World::new();
    let provider = ProviderTxId::new("stripe_1").unwrap();
    let k = w.k();
    w.engine
        .admin()
        .grant_currency_with_provider(
            &gm(),
            &realm(),
            provider.clone(),
            &acct("p"),
            None,
            &gold(),
            CurrencyBucket::Paid,
            None,
            1_000,
            &k,
        )
        .unwrap();
    w.transfer("p", "friend", 1_000).unwrap();
    let k = w.k();
    w.engine
        .admin()
        .execute_chargeback_clawback(&gm(), &realm(), &provider, false, &k)
        .unwrap();
    w.grant("p", 300);
    assert_eq!(w.balance("p"), -700);
    assert_eq!(
        w.transfer("p", "friend", 300).unwrap_err().code(),
        "InsufficientFunds"
    );
    w.grant("p", 800);
    assert_eq!(w.balance("p"), 100);
    w.transfer("p", "friend", 100).unwrap();
    assert_eq!(w.balance("p"), 0);
}

#[test]
fn one_tool_cannot_satisfy_two_catalyst_requirements() {
    let mut w = World::new();
    let ore = w.mint("p", "ore", 5);
    let hammer = w.mint("p", "hammer", 1);
    let catalyst = CraftCatalyst {
        instance_id: hammer,
        required_template_id: tpl("hammer"),
    };
    let request = CraftRequest {
        realm_id: realm(),
        account_id: acct("p"),
        character_id: None,
        recipe_id: "sword".to_string(),
        inputs: vec![CraftItemInput {
            template_id: tpl("ore"),
            instance_ids: vec![ore],
            total_quantity: 1,
        }],
        catalysts: vec![catalyst.clone(), catalyst],
        currency_fees: vec![],
        outputs: vec![CraftOutputSpec {
            template_id: tpl("sword"),
            quantity: 1,
            binding_policy: BindingPolicy::Unbound,
            container_id: bag(),
            metadata: json!({}),
        }],
        rng_seed: None,
    };
    let k = w.k();
    assert_invalid(w.engine.player().craft(&request, &k), "catalysts");
}

#[test]
fn same_account_trades_are_rejected_at_open() {
    let mut w = World::new();
    let k = w.k();
    let err = w
        .engine
        .player()
        .open_trade(
            &realm(),
            &acct("p"),
            Some(ch("one")),
            &acct("p"),
            Some(ch("two")),
            Duration::minutes(5),
            &k,
        )
        .unwrap_err();
    let text = err.to_string();
    assert!(text.contains("transfer_item") && text.contains("transfer_currency"));
    assert_invalid::<()>(Err(err), "counterparty");
}

#[test]
fn buyout_cannot_undercut_a_higher_standing_bid() {
    let mut w = World::new();
    w.grant("bidder", 1_000);
    w.grant("buyer", 1_000);
    let item = w.mint("s", "sword", 1);
    let req = w.auction_request("s", item, 100, Some(200));
    let listing = w.post(&req).unwrap();
    let k = w.k();
    w.engine
        .player()
        .place_bid(
            &realm(),
            listing.listing_id,
            &acct("bidder"),
            None,
            bag(),
            900,
            SpendPriority::default(),
            &k,
        )
        .unwrap();
    let k = w.k();
    let err = w
        .engine
        .player()
        .buyout_auction(
            &realm(),
            listing.listing_id,
            &acct("buyer"),
            None,
            bag(),
            SpendPriority::default(),
            &k,
        )
        .unwrap_err();
    assert_eq!(
        err,
        EconomyError::BidTooLow {
            listing_id: listing.listing_id,
            min_required: 901,
            offered: 200
        }
    );
}

#[test]
fn blank_custom_lock_tags_are_rejected_and_padding_is_trimmed() {
    let mut w = World::new();
    let item = w.mint("p", "sword", 1);
    let lock_ref = LockRef::new("r").unwrap();
    let k = w.k();
    assert_invalid(
        w.engine.player().lock_item(
            &realm(),
            &acct("p"),
            item,
            LockKind::Custom("  ".to_string()),
            lock_ref.clone(),
            None,
            &k,
        ),
        "lock_kind",
    );
    let k = w.k();
    let locked = w
        .engine
        .player()
        .lock_item(
            &realm(),
            &acct("p"),
            item,
            LockKind::Custom(" guild ".to_string()),
            lock_ref,
            None,
            &k,
        )
        .unwrap();
    assert_eq!(
        locked.lock.unwrap().kind,
        LockKind::Custom("guild".to_string())
    );
}

#[test]
fn nul_bytes_are_rejected_in_ids_reasons_and_metadata() {
    use trademaster_domain::{AccountId, AdminContext, OperatorId};
    assert!(AccountId::new("a\0b").is_err());
    assert!(serde_json::from_str::<AccountId>("\"a\\u0000b\"").is_err());
    assert!(AdminContext::new(OperatorId::new("gm").unwrap(), "x\0").is_err());
    let mut w = World::new();
    for metadata in [json!({ "a\0": 1 }), json!({ "a": ["b\0"] })] {
        let k = w.k();
        assert_invalid(
            w.engine.admin().mint_item(
                &gm(),
                &realm(),
                tpl("x"),
                acct("p"),
                None,
                bag(),
                1,
                BindingPolicy::Unbound,
                metadata,
                &k,
            ),
            "metadata",
        );
    }
}

#[test]
fn ids_that_differ_only_in_surrounding_whitespace_never_become_one_owner() {
    for id in [" a", "a ", "a\t", "\na", "a\u{a0}", "a\u{85}"] {
        for result in [
            trademaster_domain::AccountId::new(id).map(|_| ()),
            trademaster_domain::CurrencyId::new(id).map(|_| ()),
            trademaster_domain::IdempotencyKey::new(id).map(|_| ()),
        ] {
            assert_eq!(result.unwrap_err().code(), "InvalidInput", "{id:?}");
        }
    }
    assert!(trademaster_domain::AccountId::new("a b").is_ok());
}

/// 1.0.0 did not look at ids inside requests given as JSON, so it stored them like that.
#[test]
fn ids_with_surrounding_whitespace_can_be_read_back_but_not_come_in_as_json() {
    use trademaster_domain::{ContainerId, reading_stored};
    let read = || serde_json::from_str::<ContainerId>("\"bag \"");
    assert!(read().is_err());
    assert_eq!(reading_stored(read).unwrap().as_str(), "bag");
    assert!(read().is_err());
    assert_eq!(ContainerId::from_stored(" bag").unwrap().as_str(), "bag");
    assert!(ContainerId::from_stored(" ").is_err());
}

#[test]
fn what_is_left_after_repaying_promotional_debt_does_not_depend_on_the_order_of_a_refund() {
    use trademaster_domain::{CurrencyPosting, promo::PromoBuckets};
    let bucket = |expiry: i64| format!("player:eu:p:_:gold:promo_expiring:{expiry}");
    let (early, late) = (bucket(1_798_112_121_000), bucket(1_798_127_652_000));
    let refund = |parts: [(&String, i64); 2]| {
        let postings = parts.map(|(key, delta)| CurrencyPosting {
            account_key: key.clone(),
            delta,
        });
        let accounts = [(early.as_str(), 0), (late.as_str(), -54)];
        let mut balances = [0, -54];
        for p in PromoBuckets::new(accounts, Default::default()).refund_all(postings.to_vec()) {
            balances[usize::from(p.account_key == late)] += p.delta;
        }
        balances
    };
    assert_eq!(refund([(&early, 39), (&late, 18)]), [0, 3]);
    assert_eq!(refund([(&late, 18), (&early, 39)]), [0, 3]);
}
