//! Deterministic chaos fuzzer and edge-case invariant tests for `trademaster-domain`.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use chrono::{DateTime, Duration, Utc};
use proptest::prelude::*;
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use serde_json::json;
use std::sync::Arc;
use trademaster_domain::memory::{MemoryConfig, MemoryEngine};
use trademaster_domain::{
    AccountId, AdminContext, BindingPolicy, CharacterId, Clock, ContainerId, CraftCatalyst,
    CraftCurrencyFee, CraftItemInput, CraftOutputSpec, CraftRequest, CurrencyBucket, CurrencyId,
    EconomyError, EventId, EventType, IdempotencyKey, LockKind, LockRef, MetadataPatch, OperatorId,
    PostAuctionRequest, ProviderTxId, RealmId, RollbackMode, SpendPriority, TemplateId,
    TemplateRule, TimelineEntry, TxId, VirtualClock,
};

fn base_time() -> DateTime<Utc> {
    DateTime::parse_from_rfc3339("2026-06-01T12:00:00Z")
        .unwrap()
        .with_timezone(&Utc)
}

fn admin_ctx() -> AdminContext {
    AdminContext::new(OperatorId::new("gm_alice").unwrap(), "test_op").unwrap()
}

fn run_chaos_simulation(seed: u64, steps: usize) -> String {
    let clock = Arc::new(VirtualClock::new(base_time()));
    let mut engine = MemoryEngine::new(
        clock.clone(),
        MemoryConfig {
            max_open_trades_per_character: 2,
            ..MemoryConfig::default()
        },
    );
    let mut rng = StdRng::seed_from_u64(seed);
    let realm = RealmId::new("eu-west-1").unwrap();
    let players: Vec<AccountId> = (0..6)
        .map(|i| AccountId::new(format!("player_{i}")).unwrap())
        .collect();
    let templates: Vec<TemplateId> = ["iron_sword", "health_potion", "dragon_scale", "gold_ore"]
        .into_iter()
        .map(|t| TemplateId::new(t).unwrap())
        .collect();
    let currencies: Vec<CurrencyId> = ["gold", "gems"]
        .into_iter()
        .map(|c| CurrencyId::new(c).unwrap())
        .collect();
    let backpack = ContainerId::new("backpack").unwrap();
    let ctx = admin_ctx();

    // Seed initial items & currencies.
    for (idx, acc) in players.iter().enumerate() {
        for cur in &currencies {
            let idem = IdempotencyKey::new(format!("seed_cur_{idx}_{cur}")).unwrap();
            engine
                .admin()
                .grant_currency(
                    &ctx,
                    &realm,
                    acc,
                    None,
                    cur,
                    CurrencyBucket::Free,
                    None,
                    1_000,
                    &idem,
                )
                .unwrap();
        }
        let idem = IdempotencyKey::new(format!("seed_item_{idx}")).unwrap();
        engine
            .admin()
            .mint_item(
                &ctx,
                &realm,
                templates[idx % templates.len()].clone(),
                acc.clone(),
                None,
                backpack.clone(),
                10,
                BindingPolicy::Unbound,
                json!({ "tier": 1 }),
                &idem,
            )
            .unwrap();
    }

    for step in 0..steps {
        let op = rng.random_range(0..15u8);
        let idem = IdempotencyKey::new(format!("chaos_{seed}_{step}")).unwrap();
        match op {
            0 => {
                // Mint item
                let acc = players[rng.random_range(0..players.len())].clone();
                let tmpl = templates[rng.random_range(0..templates.len())].clone();
                let qty = rng.random_range(1..=25);
                let _ = engine.admin().mint_item(
                    &ctx,
                    &realm,
                    tmpl,
                    acc,
                    None,
                    backpack.clone(),
                    qty,
                    BindingPolicy::Unbound,
                    json!({ "tier": rng.random_range(1..=3) }),
                    &idem,
                );
            }
            1 => {
                // Grant expiring or paid currency
                let acc = &players[rng.random_range(0..players.len())];
                let cur = &currencies[rng.random_range(0..currencies.len())];
                let bucket = match rng.random_range(0..3) {
                    0 => CurrencyBucket::Paid,
                    1 => CurrencyBucket::Free,
                    _ => CurrencyBucket::PromoExpiring,
                };
                let exp = (bucket == CurrencyBucket::PromoExpiring)
                    .then(|| clock.now() + Duration::seconds(rng.random_range(30..300)));
                let _ = engine.admin().grant_currency(
                    &ctx,
                    &realm,
                    acc,
                    None,
                    cur,
                    bucket,
                    exp,
                    rng.random_range(10..500),
                    &idem,
                );
            }
            2 => {
                // Currency transfer across buckets
                let from = &players[rng.random_range(0..players.len())];
                let to = &players[rng.random_range(0..players.len())];
                let cur = &currencies[rng.random_range(0..currencies.len())];
                let prio = match rng.random_range(0..3) {
                    0 => SpendPriority::SoonestExpiringFirst,
                    1 => SpendPriority::FreeBeforePaid,
                    _ => SpendPriority::PaidBeforeFree,
                };
                let _ = engine.player().transfer_currency(
                    &realm,
                    from,
                    None,
                    to,
                    None,
                    cur,
                    rng.random_range(1..400),
                    prio,
                    &idem,
                );
            }
            3 => {
                // Transfer random item
                let ids: Vec<_> = engine.items().keys().copied().collect();
                if !ids.is_empty() {
                    let iid = ids[rng.random_range(0..ids.len())];
                    let owner = engine.items()[&iid].account_id.clone();
                    let to = &players[rng.random_range(0..players.len())];
                    let _ = engine.player().transfer_item(
                        &realm,
                        &owner,
                        iid,
                        to,
                        None,
                        backpack.clone(),
                        None,
                        &idem,
                    );
                }
            }
            4 => {
                // Split random item
                let ids: Vec<_> = engine.items().keys().copied().collect();
                if !ids.is_empty() {
                    let iid = ids[rng.random_range(0..ids.len())];
                    let item = engine.items()[&iid].clone();
                    if item.quantity > 1 {
                        let split_qty = rng.random_range(1..item.quantity);
                        let _ = engine.player().split_item(
                            &realm,
                            &item.account_id,
                            iid,
                            split_qty,
                            &idem,
                        );
                    }
                }
            }
            5 => {
                // Merge two random items
                let ids: Vec<_> = engine.items().keys().copied().collect();
                if ids.len() >= 2 {
                    let a = ids[rng.random_range(0..ids.len())];
                    let b = ids[rng.random_range(0..ids.len())];
                    let owner = engine.items()[&a].account_id.clone();
                    let _ = engine.player().merge_items(&realm, &owner, a, b, &idem);
                }
            }
            6 => {
                // Metadata merge-patch (sometimes partial stack split)
                let ids: Vec<_> = engine.items().keys().copied().collect();
                if !ids.is_empty() {
                    let iid = ids[rng.random_range(0..ids.len())];
                    let item = engine.items()[&iid].clone();
                    let affect = if item.quantity > 1 && rng.random_bool(0.5) {
                        Some(rng.random_range(1..item.quantity))
                    } else {
                        None
                    };
                    let _ = engine.player().update_metadata(
                        &realm,
                        &item.account_id,
                        iid,
                        item.version,
                        affect,
                        MetadataPatch::MergePatch(json!({ "enchant": rng.random_range(1..5) })),
                        &idem,
                    );
                }
            }
            7 => {
                // Custom expiring lock / unlock
                let ids: Vec<_> = engine.items().keys().copied().collect();
                if !ids.is_empty() {
                    let iid = ids[rng.random_range(0..ids.len())];
                    let item = engine.items()[&iid].clone();
                    let lref = LockRef::new(format!("mail_{step}")).unwrap();
                    let _ = engine.player().lock_item(
                        &realm,
                        &item.account_id,
                        iid,
                        LockKind::Custom("mail".to_string()),
                        lref,
                        Some(clock.now() + Duration::seconds(20)),
                        &idem,
                    );
                }
            }
            8 => {
                // Open P2P trade
                let i = rng.random_range(0..players.len());
                let j = (i + rng.random_range(1..players.len())) % players.len();
                let _ = engine.player().open_trade(
                    &realm,
                    &players[i],
                    None,
                    &players[j],
                    None,
                    Duration::seconds(rng.random_range(20..120)),
                    &idem,
                );
            }
            9 => {
                // Add item to an open trade
                let tids: Vec<_> = engine.trades().keys().copied().collect();
                let iids: Vec<_> = engine.items().keys().copied().collect();
                if !tids.is_empty() && !iids.is_empty() {
                    let tid = tids[rng.random_range(0..tids.len())];
                    let iid = iids[rng.random_range(0..iids.len())];
                    let owner = engine.items()[&iid].account_id.clone();
                    let _ = engine
                        .player()
                        .add_trade_item(&realm, &owner, tid, iid, &idem);
                }
            }
            10 => {
                // Set currency on an open trade
                let tids: Vec<_> = engine.trades().keys().copied().collect();
                if !tids.is_empty() {
                    let tid = tids[rng.random_range(0..tids.len())];
                    let trade = engine.trades()[&tid].clone();
                    let actor = if rng.random_bool(0.5) {
                        trade.initiator.account_id
                    } else {
                        trade.counterparty.account_id
                    };
                    let cur = &currencies[rng.random_range(0..currencies.len())];
                    let _ = engine.player().set_trade_currency(
                        &realm,
                        &actor,
                        tid,
                        cur,
                        rng.random_range(0..250),
                        SpendPriority::SoonestExpiringFirst,
                        &idem,
                    );
                }
            }
            11 => {
                // Confirm & maybe commit a trade
                let tids: Vec<_> = engine.trades().keys().copied().collect();
                if !tids.is_empty() {
                    let tid = tids[rng.random_range(0..tids.len())];
                    let trade = engine.trades()[&tid].clone();
                    let rev = trade.revision;
                    let actor = if rng.random_bool(0.5) {
                        trade.initiator.account_id.clone()
                    } else {
                        trade.counterparty.account_id.clone()
                    };
                    let _ = engine
                        .player()
                        .confirm_trade(&realm, &actor, tid, rev, &idem);
                    let commit_idem =
                        IdempotencyKey::new(format!("chaos_commit_{seed}_{step}")).unwrap();
                    let _ = engine
                        .player()
                        .commit_trade(&realm, &actor, tid, rev, &commit_idem);
                }
            }
            12 => {
                // Cancel a trade
                let tids: Vec<_> = engine.trades().keys().copied().collect();
                if !tids.is_empty() {
                    let tid = tids[rng.random_range(0..tids.len())];
                    let actor = engine.trades()[&tid].initiator.account_id.clone();
                    let _ = engine.player().cancel_trade(&realm, &actor, tid, &idem);
                }
            }
            13 => {
                // Burn partial or full item
                let ids: Vec<_> = engine.items().keys().copied().collect();
                if !ids.is_empty() {
                    let iid = ids[rng.random_range(0..ids.len())];
                    let qty = engine.items()[&iid].quantity;
                    let burn_qty = rng.random_range(1..=qty);
                    let _ = engine.admin().burn_item(&ctx, &realm, iid, burn_qty, &idem);
                }
            }
            _ => {
                // Advance virtual clock + sweep expired trades and locks
                clock.advance(Duration::seconds(rng.random_range(5..60)));
                let _ = engine.sweeper().sweep_expired_trades(50);
                let _ = engine.sweeper().sweep_expired_locks();
            }
        }

        // Assert conservation of mass & lock/escrow invariants after EVERY SINGLE STEP.
        let report = engine.verify_invariants();
        assert!(
            report.is_ok(),
            "seed={seed} step={step} violated invariants: {:?}",
            report.violations
        );
    }

    // Final sweep & invariant check.
    clock.advance(Duration::hours(2));
    engine.sweeper().sweep_expired_trades(1_000).unwrap();
    engine.sweeper().sweep_expired_locks();
    engine.sweeper().sweep_expired_auctions(1_000).unwrap();
    engine.sweeper().sweep_due_auction_payouts(1_000).unwrap();
    let final_report = engine.verify_invariants();
    assert!(
        final_report.is_ok(),
        "seed={seed} final invariants failed: {:?}",
        final_report.violations
    );

    engine.state_fingerprint().unwrap()
}

/// Shrinkable action space for `proptest` state-machine chaos fuzzing across both v0.1 and Phase 2.
#[derive(Debug, Clone)]
enum ChaosAction {
    MintItem {
        player_idx: usize,
        template_idx: usize,
        qty: i64,
        binding_idx: u8,
    },
    GrantCurrency {
        player_idx: usize,
        cur_idx: usize,
        bucket_idx: u8,
        amount: i64,
        ttl_secs: i64,
    },
    GrantCurrencyWithProvider {
        player_idx: usize,
        cur_idx: usize,
        amount: i64,
    },
    TransferCurrency {
        from_idx: usize,
        to_idx: usize,
        cur_idx: usize,
        amount: i64,
        priority_idx: u8,
    },
    TransferItem {
        item_idx: usize,
        to_idx: usize,
    },
    SplitItem {
        item_idx: usize,
        split_pct: u8,
    },
    MergeItems {
        src_idx: usize,
        dst_idx: usize,
    },
    UpdateMetadata {
        item_idx: usize,
        partial: bool,
        enchant_val: i64,
    },
    LockItem {
        item_idx: usize,
        ttl_secs: i64,
    },
    ForceUnlockItem {
        item_idx: usize,
    },
    OpenTrade {
        init_idx: usize,
        cp_offset: usize,
        ttl_secs: i64,
    },
    AddTradeItem {
        trade_idx: usize,
        item_idx: usize,
    },
    RemoveTradeItem {
        trade_idx: usize,
        item_idx: usize,
    },
    SetTradeCurrency {
        trade_idx: usize,
        side_b: bool,
        cur_idx: usize,
        amount: i64,
    },
    ConfirmAndMaybeCommitTrade {
        trade_idx: usize,
        side_b: bool,
        try_commit: bool,
    },
    CancelTrade {
        trade_idx: usize,
    },
    BurnItem {
        item_idx: usize,
        burn_pct: u8,
    },
    Craft {
        player_idx: usize,
        template_idx: usize,
        fee_amount: i64,
        use_catalyst: bool,
    },
    CreateAuction {
        item_idx: usize,
        cur_idx: usize,
        starting_bid: i64,
        min_increment: i64,
        has_buyout: bool,
        deposit: i64,
        tax_bps: i32,
        soft_close_secs: i64,
        ttl_secs: i64,
    },
    PlaceBid {
        listing_idx: usize,
        bidder_idx: usize,
        extra_above_min: i64,
    },
    BuyoutAuction {
        listing_idx: usize,
        buyer_idx: usize,
    },
    CancelAuction {
        listing_idx: usize,
    },
    SetAuctionPayoutHold {
        listing_idx: usize,
        hold_secs: i64,
    },
    RollbackTx {
        tx_idx: usize,
        mode_idx: u8,
    },
    ExecuteChargeback {
        provider_idx: usize,
        auto_quarantine: bool,
    },
    ReplayPreviousTransfer {
        replay_idx: usize,
    },
    AdvanceClockAndSweep {
        secs: i64,
    },
}

fn chaos_action_strategy() -> impl Strategy<Value = ChaosAction> {
    prop_oneof![
        3 => (0usize..6, 0usize..4, 1i64..=20, 0u8..3).prop_map(|(player_idx, template_idx, qty, binding_idx)| {
            ChaosAction::MintItem { player_idx, template_idx, qty, binding_idx }
        }),
        3 => (0usize..6, 0usize..2, 0u8..3, 50i64..=600, 30i64..=300).prop_map(|(player_idx, cur_idx, bucket_idx, amount, ttl_secs)| {
            ChaosAction::GrantCurrency { player_idx, cur_idx, bucket_idx, amount, ttl_secs }
        }),
        2 => (0usize..6, 0usize..2, 100i64..=500).prop_map(|(player_idx, cur_idx, amount)| {
            ChaosAction::GrantCurrencyWithProvider { player_idx, cur_idx, amount }
        }),
        4 => (0usize..6, 0usize..6, 0usize..2, 1i64..=300, 0u8..3).prop_map(|(from_idx, to_idx, cur_idx, amount, priority_idx)| {
            ChaosAction::TransferCurrency { from_idx, to_idx, cur_idx, amount, priority_idx }
        }),
        3 => (0usize..32, 0usize..6).prop_map(|(item_idx, to_idx)| ChaosAction::TransferItem { item_idx, to_idx }),
        2 => (0usize..32, 1u8..=90).prop_map(|(item_idx, split_pct)| ChaosAction::SplitItem { item_idx, split_pct }),
        2 => (0usize..32, 0usize..32).prop_map(|(src_idx, dst_idx)| ChaosAction::MergeItems { src_idx, dst_idx }),
        2 => (0usize..32, any::<bool>(), 1i64..=5).prop_map(|(item_idx, partial, enchant_val)| {
            ChaosAction::UpdateMetadata { item_idx, partial, enchant_val }
        }),
        2 => (0usize..32, 15i64..=90).prop_map(|(item_idx, ttl_secs)| ChaosAction::LockItem { item_idx, ttl_secs }),
        1 => (0usize..32).prop_map(|item_idx| ChaosAction::ForceUnlockItem { item_idx }),
        3 => (0usize..6, 1usize..6, 30i64..=180).prop_map(|(init_idx, cp_offset, ttl_secs)| {
            ChaosAction::OpenTrade { init_idx, cp_offset, ttl_secs }
        }),
        3 => (0usize..16, 0usize..32).prop_map(|(trade_idx, item_idx)| ChaosAction::AddTradeItem { trade_idx, item_idx }),
        1 => (0usize..16, 0usize..32).prop_map(|(trade_idx, item_idx)| ChaosAction::RemoveTradeItem { trade_idx, item_idx }),
        3 => (0usize..16, any::<bool>(), 0usize..2, 0i64..=250).prop_map(|(trade_idx, side_b, cur_idx, amount)| {
            ChaosAction::SetTradeCurrency { trade_idx, side_b, cur_idx, amount }
        }),
        4 => (0usize..16, any::<bool>(), any::<bool>()).prop_map(|(trade_idx, side_b, try_commit)| {
            ChaosAction::ConfirmAndMaybeCommitTrade { trade_idx, side_b, try_commit }
        }),
        1 => (0usize..16).prop_map(|trade_idx| ChaosAction::CancelTrade { trade_idx }),
        1 => (0usize..32, 1u8..=100).prop_map(|(item_idx, burn_pct)| ChaosAction::BurnItem { item_idx, burn_pct }),
        4 => (0usize..6, 0usize..4, 0i64..=80, any::<bool>()).prop_map(|(player_idx, template_idx, fee_amount, use_catalyst)| {
            ChaosAction::Craft { player_idx, template_idx, fee_amount, use_catalyst }
        }),
        5 => (0usize..32, 0usize..2, 20i64..=200, 5i64..=50, any::<bool>(), 0i64..=30, 0i32..=1_500, 0i64..=60, 30i64..=240).prop_map(
            |(item_idx, cur_idx, starting_bid, min_increment, has_buyout, deposit, tax_bps, soft_close_secs, ttl_secs)| {
                ChaosAction::CreateAuction {
                    item_idx,
                    cur_idx,
                    starting_bid,
                    min_increment,
                    has_buyout,
                    deposit,
                    tax_bps,
                    soft_close_secs,
                    ttl_secs,
                }
            }
        ),
        5 => (0usize..16, 0usize..6, 0i64..=100).prop_map(|(listing_idx, bidder_idx, extra_above_min)| {
            ChaosAction::PlaceBid { listing_idx, bidder_idx, extra_above_min }
        }),
        4 => (0usize..16, 0usize..6).prop_map(|(listing_idx, buyer_idx)| {
            ChaosAction::BuyoutAuction { listing_idx, buyer_idx }
        }),
        2 => (0usize..16).prop_map(|listing_idx| ChaosAction::CancelAuction { listing_idx }),
        2 => (0usize..16, 30i64..=300).prop_map(|(listing_idx, hold_secs)| {
            ChaosAction::SetAuctionPayoutHold { listing_idx, hold_secs }
        }),
        3 => (0usize..32, 0u8..3).prop_map(|(tx_idx, mode_idx)| ChaosAction::RollbackTx { tx_idx, mode_idx }),
        2 => (0usize..16, any::<bool>()).prop_map(|(provider_idx, auto_quarantine)| {
            ChaosAction::ExecuteChargeback { provider_idx, auto_quarantine }
        }),
        2 => (0usize..32).prop_map(|replay_idx| ChaosAction::ReplayPreviousTransfer { replay_idx }),
        4 => (10i64..=150).prop_map(|secs| ChaosAction::AdvanceClockAndSweep { secs }),
    ]
}

#[derive(Default)]
struct ChaosStats {
    crafts_ok: usize,
    auctions_ok: usize,
    bids_ok: usize,
    buyouts_ok: usize,
    rollbacks_ok: usize,
    chargebacks_ok: usize,
}

fn execute_proptest_actions(actions: &[ChaosAction]) -> (String, ChaosStats) {
    let clock = Arc::new(VirtualClock::new(base_time()));
    let mut engine = MemoryEngine::new(
        clock.clone(),
        MemoryConfig {
            max_open_trades_per_character: 3,
            max_active_listings_per_account: 6,
            ..MemoryConfig::default()
        },
    );
    let realm = RealmId::new("eu-west-1").unwrap();
    let players: Vec<AccountId> = (0..6)
        .map(|i| AccountId::new(format!("prop_p{i}")).unwrap())
        .collect();
    let templates: Vec<TemplateId> = ["iron_ore", "health_potion", "dragon_scale", "mithril_bar"]
        .into_iter()
        .map(|t| TemplateId::new(t).unwrap())
        .collect();
    let currencies: Vec<CurrencyId> = ["gold", "gems"]
        .into_iter()
        .map(|c| CurrencyId::new(c).unwrap())
        .collect();
    let backpack = ContainerId::new("backpack").unwrap();
    let ctx = admin_ctx();

    // Seed baseline items & funds so early steps immediately have rich state to mutate.
    for (idx, acc) in players.iter().enumerate() {
        for cur in &currencies {
            engine
                .admin()
                .grant_currency(
                    &ctx,
                    &realm,
                    acc,
                    None,
                    cur,
                    CurrencyBucket::Free,
                    None,
                    1_500,
                    &IdempotencyKey::new(format!("pseed_c_{idx}_{cur}")).unwrap(),
                )
                .unwrap();
        }
        engine
            .admin()
            .mint_item(
                &ctx,
                &realm,
                templates[idx % templates.len()].clone(),
                acc.clone(),
                None,
                backpack.clone(),
                12,
                BindingPolicy::Unbound,
                json!({ "tier": 1 }),
                &IdempotencyKey::new(format!("pseed_i_{idx}")).unwrap(),
            )
            .unwrap();
    }

    let mut rollback_candidates: Vec<TxId> = Vec::new();
    let mut iap_providers: Vec<ProviderTxId> = Vec::new();
    let mut replayable_transfers: Vec<(usize, usize, usize, i64, SpendPriority, IdempotencyKey)> =
        Vec::new();
    let mut stats = ChaosStats::default();

    for (step, action) in actions.iter().enumerate() {
        let idem = IdempotencyKey::new(format!("pt_{step}")).unwrap();
        match action.clone() {
            ChaosAction::MintItem {
                player_idx,
                template_idx,
                qty,
                binding_idx,
            } => {
                let binding = match binding_idx {
                    0 => BindingPolicy::Unbound,
                    1 => BindingPolicy::BindOnEquip,
                    _ => BindingPolicy::AccountBound,
                };
                let _ = engine.admin().mint_item(
                    &ctx,
                    &realm,
                    templates[template_idx % templates.len()].clone(),
                    players[player_idx % players.len()].clone(),
                    None,
                    backpack.clone(),
                    qty,
                    binding,
                    json!({ "tier": (step % 3) + 1 }),
                    &idem,
                );
            }
            ChaosAction::GrantCurrency {
                player_idx,
                cur_idx,
                bucket_idx,
                amount,
                ttl_secs,
            } => {
                let bucket = match bucket_idx {
                    0 => CurrencyBucket::Paid,
                    1 => CurrencyBucket::Free,
                    _ => CurrencyBucket::PromoExpiring,
                };
                let exp = (bucket == CurrencyBucket::PromoExpiring)
                    .then(|| clock.now() + Duration::seconds(ttl_secs));
                if let Ok(res) = engine.admin().grant_currency(
                    &ctx,
                    &realm,
                    &players[player_idx % players.len()],
                    None,
                    &currencies[cur_idx % currencies.len()],
                    bucket,
                    exp,
                    amount,
                    &idem,
                ) {
                    rollback_candidates.push(res.tx_id);
                }
            }
            ChaosAction::GrantCurrencyWithProvider {
                player_idx,
                cur_idx,
                amount,
            } => {
                let ptx = ProviderTxId::new(format!("iap_pt_{step}")).unwrap();
                if engine
                    .admin()
                    .grant_currency_with_provider(
                        &ctx,
                        &realm,
                        ptx.clone(),
                        &players[player_idx % players.len()],
                        None,
                        &currencies[cur_idx % currencies.len()],
                        CurrencyBucket::Paid,
                        None,
                        amount,
                        &idem,
                    )
                    .is_ok()
                {
                    iap_providers.push(ptx);
                }
            }
            ChaosAction::TransferCurrency {
                from_idx,
                to_idx,
                cur_idx,
                amount,
                priority_idx,
            } => {
                let prio = match priority_idx {
                    0 => SpendPriority::SoonestExpiringFirst,
                    1 => SpendPriority::FreeBeforePaid,
                    _ => SpendPriority::PaidBeforeFree,
                };
                if let Ok(res) = engine.player().transfer_currency(
                    &realm,
                    &players[from_idx % players.len()],
                    None,
                    &players[to_idx % players.len()],
                    None,
                    &currencies[cur_idx % currencies.len()],
                    amount,
                    prio,
                    &idem,
                ) {
                    rollback_candidates.push(res.tx_id);
                    replayable_transfers.push((from_idx, to_idx, cur_idx, amount, prio, idem));
                }
            }
            ChaosAction::TransferItem { item_idx, to_idx } => {
                let ids: Vec<_> = engine.items().keys().copied().collect();
                if !ids.is_empty() {
                    let iid = ids[item_idx % ids.len()];
                    let owner = engine.items()[&iid].account_id.clone();
                    let ev_before = engine.events().len();
                    if engine
                        .player()
                        .transfer_item(
                            &realm,
                            &owner,
                            iid,
                            &players[to_idx % players.len()],
                            None,
                            backpack.clone(),
                            None,
                            &idem,
                        )
                        .is_ok()
                        && let Some(ev) = engine.events().get(ev_before)
                    {
                        rollback_candidates.push(ev.tx_id);
                    }
                }
            }
            ChaosAction::SplitItem {
                item_idx,
                split_pct,
            } => {
                let ids: Vec<_> = engine.items().keys().copied().collect();
                if !ids.is_empty() {
                    let iid = ids[item_idx % ids.len()];
                    let item = engine.items()[&iid].clone();
                    if item.quantity > 1 {
                        let split_qty = ((item.quantity * i64::from(split_pct)) / 100)
                            .clamp(1, item.quantity - 1);
                        let _ = engine.player().split_item(
                            &realm,
                            &item.account_id,
                            iid,
                            split_qty,
                            &idem,
                        );
                    }
                }
            }
            ChaosAction::MergeItems { src_idx, dst_idx } => {
                let ids: Vec<_> = engine.items().keys().copied().collect();
                if ids.len() >= 2 {
                    let a = ids[src_idx % ids.len()];
                    let b = ids[dst_idx % ids.len()];
                    let owner = engine.items()[&a].account_id.clone();
                    let _ = engine.player().merge_items(&realm, &owner, a, b, &idem);
                }
            }
            ChaosAction::UpdateMetadata {
                item_idx,
                partial,
                enchant_val,
            } => {
                let ids: Vec<_> = engine.items().keys().copied().collect();
                if !ids.is_empty() {
                    let iid = ids[item_idx % ids.len()];
                    let item = engine.items()[&iid].clone();
                    let affect = if partial && item.quantity > 1 {
                        Some(1)
                    } else {
                        None
                    };
                    let _ = engine.player().update_metadata(
                        &realm,
                        &item.account_id,
                        iid,
                        item.version,
                        affect,
                        MetadataPatch::MergePatch(json!({ "enchant": enchant_val })),
                        &idem,
                    );
                }
            }
            ChaosAction::LockItem { item_idx, ttl_secs } => {
                let ids: Vec<_> = engine.items().keys().copied().collect();
                if !ids.is_empty() {
                    let iid = ids[item_idx % ids.len()];
                    let owner = engine.items()[&iid].account_id.clone();
                    let lref = LockRef::new(format!("pt_lock_{step}")).unwrap();
                    let _ = engine.player().lock_item(
                        &realm,
                        &owner,
                        iid,
                        LockKind::Custom("quest".to_string()),
                        lref,
                        Some(clock.now() + Duration::seconds(ttl_secs)),
                        &idem,
                    );
                }
            }
            ChaosAction::ForceUnlockItem { item_idx } => {
                let ids: Vec<_> = engine.items().keys().copied().collect();
                if !ids.is_empty() {
                    let iid = ids[item_idx % ids.len()];
                    let _ = engine.admin().force_unlock_item(&ctx, &realm, iid);
                }
            }
            ChaosAction::OpenTrade {
                init_idx,
                cp_offset,
                ttl_secs,
            } => {
                let i = init_idx % players.len();
                let j = (i + (cp_offset % (players.len() - 1)) + 1) % players.len();
                let _ = engine.player().open_trade(
                    &realm,
                    &players[i],
                    None,
                    &players[j],
                    None,
                    Duration::seconds(ttl_secs),
                    &idem,
                );
            }
            ChaosAction::AddTradeItem {
                trade_idx,
                item_idx,
            } => {
                let tids: Vec<_> = engine.trades().keys().copied().collect();
                let iids: Vec<_> = engine.items().keys().copied().collect();
                if !tids.is_empty() && !iids.is_empty() {
                    let tid = tids[trade_idx % tids.len()];
                    let iid = iids[item_idx % iids.len()];
                    let owner = engine.items()[&iid].account_id.clone();
                    let _ = engine
                        .player()
                        .add_trade_item(&realm, &owner, tid, iid, &idem);
                }
            }
            ChaosAction::RemoveTradeItem {
                trade_idx,
                item_idx,
            } => {
                let tids: Vec<_> = engine.trades().keys().copied().collect();
                let iids: Vec<_> = engine.items().keys().copied().collect();
                if !tids.is_empty() && !iids.is_empty() {
                    let tid = tids[trade_idx % tids.len()];
                    let iid = iids[item_idx % iids.len()];
                    let owner = engine.items()[&iid].account_id.clone();
                    let _ = engine
                        .player()
                        .remove_trade_item(&realm, &owner, tid, iid, &idem);
                }
            }
            ChaosAction::SetTradeCurrency {
                trade_idx,
                side_b,
                cur_idx,
                amount,
            } => {
                let tids: Vec<_> = engine.trades().keys().copied().collect();
                if !tids.is_empty() {
                    let tid = tids[trade_idx % tids.len()];
                    let trade = engine.trades()[&tid].clone();
                    let actor = if side_b {
                        trade.counterparty.account_id
                    } else {
                        trade.initiator.account_id
                    };
                    let _ = engine.player().set_trade_currency(
                        &realm,
                        &actor,
                        tid,
                        &currencies[cur_idx % currencies.len()],
                        amount,
                        SpendPriority::SoonestExpiringFirst,
                        &idem,
                    );
                }
            }
            ChaosAction::ConfirmAndMaybeCommitTrade {
                trade_idx,
                side_b,
                try_commit,
            } => {
                let tids: Vec<_> = engine.trades().keys().copied().collect();
                if !tids.is_empty() {
                    let tid = tids[trade_idx % tids.len()];
                    let trade = engine.trades()[&tid].clone();
                    let rev = trade.revision;
                    let actor = if side_b {
                        trade.counterparty.account_id
                    } else {
                        trade.initiator.account_id
                    };
                    let _ = engine
                        .player()
                        .confirm_trade(&realm, &actor, tid, rev, &idem);
                    if try_commit {
                        let ev_before = engine.events().len();
                        let commit_idem = IdempotencyKey::new(format!("pt_com_{step}")).unwrap();
                        if engine
                            .player()
                            .commit_trade(&realm, &actor, tid, rev, &commit_idem)
                            .is_ok()
                            && let Some(ev) = engine.events().get(ev_before)
                        {
                            rollback_candidates.push(ev.tx_id);
                        }
                    }
                }
            }
            ChaosAction::CancelTrade { trade_idx } => {
                let tids: Vec<_> = engine.trades().keys().copied().collect();
                if !tids.is_empty() {
                    let tid = tids[trade_idx % tids.len()];
                    let actor = engine.trades()[&tid].initiator.account_id.clone();
                    let _ = engine.player().cancel_trade(&realm, &actor, tid, &idem);
                }
            }
            ChaosAction::BurnItem { item_idx, burn_pct } => {
                let ids: Vec<_> = engine.items().keys().copied().collect();
                if !ids.is_empty() {
                    let iid = ids[item_idx % ids.len()];
                    let qty = engine.items()[&iid].quantity;
                    let burn_qty = ((qty * i64::from(burn_pct)) / 100).clamp(1, qty);
                    let _ = engine.admin().burn_item(&ctx, &realm, iid, burn_qty, &idem);
                }
            }
            ChaosAction::Craft {
                player_idx,
                template_idx,
                fee_amount,
                use_catalyst,
            } => {
                let acc = &players[player_idx % players.len()];
                let tpl = &templates[template_idx % templates.len()];
                let owned: Vec<_> = engine
                    .items()
                    .values()
                    .filter(|i| &i.account_id == acc && i.active_lock_at(clock.now()).is_none())
                    .cloned()
                    .collect();
                let matching: Vec<_> = owned.iter().filter(|i| &i.template_id == tpl).collect();
                if !matching.is_empty() {
                    let take_stacks: Vec<_> = matching.iter().take(2).collect();
                    let total_avail: i64 = take_stacks.iter().map(|i| i.quantity).sum();
                    let consume_qty = (total_avail / 2).max(1);
                    let input_ids: Vec<_> = take_stacks.iter().map(|i| i.instance_id).collect();
                    let catalysts = if use_catalyst {
                        owned
                            .iter()
                            .find(|i| !input_ids.contains(&i.instance_id))
                            .map(|cat| {
                                vec![CraftCatalyst {
                                    instance_id: cat.instance_id,
                                    required_template_id: cat.template_id.clone(),
                                }]
                            })
                            .unwrap_or_default()
                    } else {
                        Vec::new()
                    };
                    let fees = if fee_amount > 0 {
                        vec![CraftCurrencyFee {
                            currency_id: currencies[0].clone(),
                            amount: fee_amount,
                            priority: SpendPriority::SoonestExpiringFirst,
                        }]
                    } else {
                        Vec::new()
                    };
                    let req = CraftRequest {
                        realm_id: realm.clone(),
                        account_id: acc.clone(),
                        character_id: None,
                        recipe_id: "chaos_forge".to_string(),
                        inputs: vec![CraftItemInput {
                            template_id: tpl.clone(),
                            instance_ids: input_ids,
                            total_quantity: consume_qty,
                        }],
                        catalysts,
                        currency_fees: fees,
                        outputs: vec![CraftOutputSpec {
                            template_id: templates[(template_idx + 1) % templates.len()].clone(),
                            container_id: backpack.clone(),
                            quantity: 1,
                            binding_policy: BindingPolicy::Unbound,
                            metadata: json!({ "crafted_step": step }),
                        }],
                        rng_seed: Some(format!("seed_{step}")),
                    };
                    if let Ok(res) = engine.player().craft(&req, &idem) {
                        stats.crafts_ok += 1;
                        rollback_candidates.push(res.tx_id);
                    }
                }
            }
            ChaosAction::CreateAuction {
                item_idx,
                cur_idx,
                starting_bid,
                min_increment,
                has_buyout,
                deposit,
                tax_bps,
                soft_close_secs,
                ttl_secs,
            } => {
                let ids: Vec<_> = engine.items().keys().copied().collect();
                if !ids.is_empty() {
                    let iid = ids[item_idx % ids.len()];
                    let seller = engine.items()[&iid].account_id.clone();
                    let buyout_price = has_buyout.then_some(starting_bid + min_increment * 3);
                    let req = PostAuctionRequest {
                        realm_id: realm.clone(),
                        seller_account_id: seller,
                        seller_character_id: None,
                        instance_id: iid,
                        valuation_bucket: Some("default".to_string()),
                        currency_id: currencies[cur_idx % currencies.len()].clone(),
                        starting_bid,
                        min_increment,
                        buyout_price,
                        listing_deposit: deposit,
                        deposit_spend_priority: SpendPriority::SoonestExpiringFirst,
                        tax_bps,
                        extend_on_late_bid_secs: soft_close_secs,
                        expires_at: clock.now() + Duration::seconds(ttl_secs),
                    };
                    if engine.player().create_auction(&req, &idem).is_ok() {
                        stats.auctions_ok += 1;
                    }
                }
            }
            ChaosAction::PlaceBid {
                listing_idx,
                bidder_idx,
                extra_above_min,
            } => {
                let lids: Vec<_> = engine.auctions().keys().copied().collect();
                if !lids.is_empty() {
                    let lid = lids[listing_idx % lids.len()];
                    let min_req = engine.auctions()[&lid].minimum_next_bid().unwrap_or(100);
                    if engine
                        .player()
                        .place_bid(
                            &realm,
                            lid,
                            &players[bidder_idx % players.len()],
                            None,
                            backpack.clone(),
                            min_req.saturating_add(extra_above_min),
                            SpendPriority::SoonestExpiringFirst,
                            &idem,
                        )
                        .is_ok()
                    {
                        stats.bids_ok += 1;
                    }
                }
            }
            ChaosAction::BuyoutAuction {
                listing_idx,
                buyer_idx,
            } => {
                let lids: Vec<_> = engine.auctions().keys().copied().collect();
                if !lids.is_empty() {
                    let lid = lids[listing_idx % lids.len()];
                    let ev_before = engine.events().len();
                    if engine
                        .player()
                        .buyout_auction(
                            &realm,
                            lid,
                            &players[buyer_idx % players.len()],
                            None,
                            backpack.clone(),
                            SpendPriority::SoonestExpiringFirst,
                            &idem,
                        )
                        .is_ok()
                    {
                        stats.buyouts_ok += 1;
                        if let Some(ev) = engine.events().get(ev_before) {
                            rollback_candidates.push(ev.tx_id);
                        }
                    }
                }
            }
            ChaosAction::CancelAuction { listing_idx } => {
                let lids: Vec<_> = engine.auctions().keys().copied().collect();
                if !lids.is_empty() {
                    let lid = lids[listing_idx % lids.len()];
                    let seller = engine.auctions()[&lid].seller_account_id.clone();
                    let _ = engine.player().cancel_auction(&realm, lid, &seller, &idem);
                }
            }
            ChaosAction::SetAuctionPayoutHold {
                listing_idx,
                hold_secs,
            } => {
                let lids: Vec<_> = engine.auctions().keys().copied().collect();
                if !lids.is_empty() {
                    let lid = lids[listing_idx % lids.len()];
                    let _ = engine.admin().set_auction_payout_hold(
                        &ctx,
                        &realm,
                        lid,
                        clock.now() + Duration::seconds(hold_secs),
                    );
                }
            }
            ChaosAction::RollbackTx { tx_idx, mode_idx } => {
                if !rollback_candidates.is_empty() {
                    let target = rollback_candidates[tx_idx % rollback_candidates.len()];
                    let mode = match mode_idx {
                        0 => RollbackMode::DryRun,
                        1 => RollbackMode::Strict,
                        _ => RollbackMode::Compensating,
                    };
                    if engine
                        .admin()
                        .rollback_tx(&ctx, &realm, target, mode, &idem)
                        .is_ok()
                    {
                        stats.rollbacks_ok += 1;
                    }
                }
            }
            ChaosAction::ExecuteChargeback {
                provider_idx,
                auto_quarantine,
            } => {
                if !iap_providers.is_empty() {
                    let ptx = iap_providers[provider_idx % iap_providers.len()].clone();
                    if engine
                        .admin()
                        .execute_chargeback_clawback(&ctx, &realm, &ptx, auto_quarantine, &idem)
                        .is_ok()
                    {
                        stats.chargebacks_ok += 1;
                    }
                }
            }
            ChaosAction::ReplayPreviousTransfer { replay_idx } => {
                if !replayable_transfers.is_empty() {
                    let (from_idx, to_idx, cur_idx, amount, prio, prev_idem) =
                        replayable_transfers[replay_idx % replayable_transfers.len()].clone();
                    let _ = engine.player().transfer_currency(
                        &realm,
                        &players[from_idx % players.len()],
                        None,
                        &players[to_idx % players.len()],
                        None,
                        &currencies[cur_idx % currencies.len()],
                        amount,
                        prio,
                        &prev_idem,
                    );
                }
            }
            ChaosAction::AdvanceClockAndSweep { secs } => {
                clock.advance(Duration::seconds(secs));
                let _ = engine.sweeper().sweep_expired_trades(50);
                let _ = engine.sweeper().sweep_expired_locks();
                let _ = engine.sweeper().sweep_expired_auctions(50);
                let _ = engine.sweeper().sweep_due_auction_payouts(50);
            }
        }

        let report = engine.verify_invariants();
        assert!(
            report.is_ok(),
            "proptest step={step} action={action:?} violated invariants: {:?}",
            report.violations
        );
    }

    // Final advance + sweep drains every expired trade, lock, auction, and delayed payout hold.
    clock.advance(Duration::hours(24));
    engine.sweeper().sweep_expired_trades(1_000).unwrap();
    engine.sweeper().sweep_expired_locks();
    engine.sweeper().sweep_expired_auctions(1_000).unwrap();
    engine.sweeper().sweep_due_auction_payouts(1_000).unwrap();
    let final_report = engine.verify_invariants();
    assert!(
        final_report.is_ok(),
        "proptest final sweep invariants failed: {:?}",
        final_report.violations
    );

    (engine.state_fingerprint().unwrap(), stats)
}

proptest! {
    #![proptest_config(ProptestConfig {
        cases: 96,
        max_shrink_iters: 500,
        ..ProptestConfig::default()
    })]

    /// Real `proptest` state-machine chaos fuzzer with automatic shrinking across v0.1 + Phase 2
    /// (mints, transfers, splits, merges, locks, P2P trades, multi-stack crafting, escrow auctions,
    /// soft-close, delayed payout holds, 3-mode rollbacks, IAP chargebacks, idempotency replays,
    /// and virtual-clock expiration sweeps).
    #[test]
    fn proptest_phase2_state_machine_preserves_invariants_and_determinism(
        actions in proptest::collection::vec(chaos_action_strategy(), 15..=80)
    ) {
        let (fp1, _) = execute_proptest_actions(&actions);
        let (fp2, _) = execute_proptest_actions(&actions);
        prop_assert_eq!(fp1, fp2, "identical proptest action sequence was non-deterministic");
    }
}

/// Proves our `proptest` chaos generator genuinely hits every Phase 2 state machine
/// (crafts, auctions, bids, buyouts, rollbacks, chargebacks) while preserving all invariants.
#[test]
fn proptest_chaos_strategy_exercises_all_phase2_subsystems() {
    use proptest::strategy::ValueTree;
    use proptest::test_runner::TestRunner;

    let mut runner = TestRunner::deterministic();
    let strat = proptest::collection::vec(chaos_action_strategy(), 80..=100);
    let mut totals = ChaosStats::default();
    for _ in 0..8 {
        let actions = strat.new_tree(&mut runner).unwrap().current();
        let (fp1, stats) = execute_proptest_actions(&actions);
        let (fp2, _) = execute_proptest_actions(&actions);
        assert_eq!(fp1, fp2);
        totals.crafts_ok += stats.crafts_ok;
        totals.auctions_ok += stats.auctions_ok;
        totals.bids_ok += stats.bids_ok;
        totals.buyouts_ok += stats.buyouts_ok;
        totals.rollbacks_ok += stats.rollbacks_ok;
        totals.chargebacks_ok += stats.chargebacks_ok;
    }
    assert!(totals.crafts_ok > 0, "fuzzer never committed a craft");
    assert!(totals.auctions_ok > 0, "fuzzer never created an auction");
    assert!(totals.bids_ok > 0, "fuzzer never placed an auction bid");
    assert!(totals.buyouts_ok > 0, "fuzzer never executed a buyout");
    assert!(totals.rollbacks_ok > 0, "fuzzer never executed a rollback");
    assert!(
        totals.chargebacks_ok > 0,
        "fuzzer never executed a chargeback"
    );
}

#[test]
fn chaos_fuzzer_150_seeds_preserves_invariants_and_determinism() {
    for seed in 1..=150u64 {
        let fp = run_chaos_simulation(seed, 120);
        if seed <= 5 {
            // Replay identical seed and prove bit-for-bit identical state fingerprint.
            let replay = run_chaos_simulation(seed, 120);
            assert_eq!(fp, replay, "seed={seed} was not deterministic");
        }
    }
}

#[test]
fn anti_scam_revision_lock_and_debug_trade_interleaves_rejections() {
    let clock = Arc::new(VirtualClock::new(base_time()));
    let mut engine = MemoryEngine::new(clock.clone(), MemoryConfig::default());
    let realm = RealmId::new("standard").unwrap();
    let alice = AccountId::new("alice").unwrap();
    let bob = AccountId::new("bob").unwrap();
    let gold = CurrencyId::new("gold").unwrap();
    let backpack = ContainerId::new("backpack").unwrap();
    let ctx = admin_ctx();

    let sword = engine
        .admin()
        .mint_item(
            &ctx,
            &realm,
            TemplateId::new("mythic_sword").unwrap(),
            alice.clone(),
            None,
            backpack,
            1,
            BindingPolicy::Unbound,
            json!({ "dps": 999 }),
            &IdempotencyKey::new("m1").unwrap(),
        )
        .unwrap();
    engine
        .admin()
        .grant_currency(
            &ctx,
            &realm,
            &bob,
            None,
            &gold,
            CurrencyBucket::Free,
            None,
            5_000,
            &IdempotencyKey::new("g1").unwrap(),
        )
        .unwrap();

    let trade = engine
        .player()
        .open_trade(
            &realm,
            &alice,
            None,
            &bob,
            None,
            Duration::minutes(5),
            &IdempotencyKey::new("t_open").unwrap(),
        )
        .unwrap();
    let trade = engine
        .player()
        .add_trade_item(
            &realm,
            &alice,
            trade.trade_id,
            sword.instance_id,
            &IdempotencyKey::new("t_add").unwrap(),
        )
        .unwrap();
    let trade = engine
        .player()
        .set_trade_currency(
            &realm,
            &bob,
            trade.trade_id,
            &gold,
            5_000,
            SpendPriority::SoonestExpiringFirst,
            &IdempotencyKey::new("t_gold").unwrap(),
        )
        .unwrap();
    let rev_before_scam = trade.revision;

    // Bob confirms revision 3.
    engine
        .player()
        .confirm_trade(
            &realm,
            &bob,
            trade.trade_id,
            rev_before_scam,
            &IdempotencyKey::new("t_confirm_bob").unwrap(),
        )
        .unwrap();

    // Alice tries a bait-and-switch: removes the sword (bumps revision, resets Bob's confirm!).
    let after_remove = engine
        .player()
        .remove_trade_item(
            &realm,
            &alice,
            trade.trade_id,
            sword.instance_id,
            &IdempotencyKey::new("t_scam_remove").unwrap(),
        )
        .unwrap();
    assert_eq!(after_remove.revision, rev_before_scam + 1);
    assert!(!after_remove.counterparty.confirmed);

    // Stale commit attempt at old revision MUST fail with StaleTradeRevision.
    let err = engine
        .player()
        .commit_trade(
            &realm,
            &alice,
            trade.trade_id,
            rev_before_scam,
            &IdempotencyKey::new("t_stale_commit").unwrap(),
        )
        .unwrap_err();
    assert_eq!(err.code(), "StaleTradeRevision");

    // Forensic debug_trade timeline must contain committed events, TradeRevisionBumped &
    // TradeUnconfirmed linked by causation_id, AND the rejected scam attempt.
    let page = engine
        .debug()
        .debug_trade(&realm, trade.trade_id, None, 50)
        .unwrap();
    assert!(
        page.items.iter().any(
            |e| matches!(e, TimelineEntry::Rejected(r) if r.error_code == "StaleTradeRevision")
        )
    );
    let remove_ev_id = page
        .items
        .iter()
        .find_map(|e| match e {
            TimelineEntry::Committed(ev) if ev.event_type == EventType::TradeItemRemoved => {
                Some(ev.event_id)
            }
            _ => None,
        })
        .expect("TradeItemRemoved event must be recorded");
    assert!(page.items.iter().any(|e| matches!(
        e,
        TimelineEntry::Committed(ev)
            if ev.event_type == EventType::TradeRevisionBumped
                && ev.causation_id == Some(remove_ev_id)
    )));
    assert!(page.items.iter().any(|e| matches!(
        e,
        TimelineEntry::Committed(ev)
            if ev.event_type == EventType::TradeUnconfirmed
                && ev.causation_id == Some(remove_ev_id)
    )));
    assert!(engine.verify_invariants().is_ok());
}

#[test]
fn currency_expiring_buckets_spend_priority_and_grandfathering() {
    let clock = Arc::new(VirtualClock::new(base_time()));
    let mut engine = MemoryEngine::new(clock.clone(), MemoryConfig::default());
    let realm = RealmId::new("season-4").unwrap();
    let alice = AccountId::new("alice").unwrap();
    let bob = AccountId::new("bob").unwrap();
    let gems = CurrencyId::new("gems").unwrap();
    let ctx = admin_ctx();

    // Grant 100 paid, 50 free, 40 expiring in 1h, 30 expiring in 10m.
    engine
        .admin()
        .grant_currency(
            &ctx,
            &realm,
            &alice,
            None,
            &gems,
            CurrencyBucket::Paid,
            None,
            100,
            &IdempotencyKey::new("b_paid").unwrap(),
        )
        .unwrap();
    engine
        .admin()
        .grant_currency(
            &ctx,
            &realm,
            &alice,
            None,
            &gems,
            CurrencyBucket::Free,
            None,
            50,
            &IdempotencyKey::new("b_free").unwrap(),
        )
        .unwrap();
    engine
        .admin()
        .grant_currency(
            &ctx,
            &realm,
            &alice,
            None,
            &gems,
            CurrencyBucket::PromoExpiring,
            Some(base_time() + Duration::hours(1)),
            40,
            &IdempotencyKey::new("b_exp60").unwrap(),
        )
        .unwrap();
    engine
        .admin()
        .grant_currency(
            &ctx,
            &realm,
            &alice,
            None,
            &gems,
            CurrencyBucket::PromoExpiring,
            Some(base_time() + Duration::minutes(10)),
            30,
            &IdempotencyKey::new("b_exp10").unwrap(),
        )
        .unwrap();

    // Advance 15 minutes: the 30-gem promo bucket expired; spendable = 40 + 50 + 100 = 190.
    clock.advance(Duration::minutes(15));
    assert_eq!(engine.spendable_balance(&realm, &alice, None, &gems), 190);

    // Spend 100 soonest_expiring_first -> takes 40 (exp60), 50 (free), 10 (paid).
    let res = engine
        .player()
        .transfer_currency(
            &realm,
            &alice,
            None,
            &bob,
            None,
            &gems,
            100,
            SpendPriority::SoonestExpiringFirst,
            &IdempotencyKey::new("spend_100").unwrap(),
        )
        .unwrap();
    assert_eq!(res.postings.len(), 6); // 3 matched debit+credit bucket pairs (zero laundering)
    assert_eq!(engine.spendable_balance(&realm, &alice, None, &gems), 90);
    assert_eq!(engine.spendable_balance(&realm, &bob, None, &gems), 100);

    // Live-patch grandfathering: mint 50 arrows, then patch max_stack_size=20 & retired=true.
    let arrows_tmpl = TemplateId::new("legacy_arrow").unwrap();
    let arrows = engine
        .admin()
        .mint_item(
            &ctx,
            &realm,
            arrows_tmpl.clone(),
            alice.clone(),
            None,
            ContainerId::new("backpack").unwrap(),
            50,
            BindingPolicy::Unbound,
            json!({}),
            &IdempotencyKey::new("mint_arrows").unwrap(),
        )
        .unwrap();

    engine
        .admin()
        .set_template_rule(
            &ctx,
            TemplateRule {
                realm_id: realm.clone(),
                template_id: arrows_tmpl.clone(),
                max_stack_size: 20,
                binding_policy: BindingPolicy::AccountBound,
                retired: true,
                frozen: false,
            },
        )
        .unwrap();

    // New mints fail because template is retired.
    let err = engine
        .admin()
        .mint_item(
            &ctx,
            &realm,
            arrows_tmpl,
            alice.clone(),
            None,
            ContainerId::new("backpack").unwrap(),
            5,
            BindingPolicy::Unbound,
            json!({}),
            &IdempotencyKey::new("mint_retired").unwrap(),
        )
        .unwrap_err();
    assert_eq!(err.code(), "TemplateRetired");

    // Grandfathered oversized retired stack CAN still be split and moved within the same account!
    let split = engine
        .player()
        .split_item(
            &realm,
            &alice,
            arrows.instance_id,
            10,
            &IdempotencyKey::new("split_grandfathered").unwrap(),
        )
        .unwrap();
    assert_eq!(split.parent.quantity, 40);
    assert_eq!(split.child.quantity, 10);
    assert_eq!(split.parent_instance_id, arrows.instance_id);

    // Cross-account transfer is blocked by stricter patched AccountBound policy, while same-account move succeeds.
    let bound_err = engine
        .player()
        .transfer_item(
            &realm,
            &alice,
            split.child.instance_id,
            &bob,
            None,
            ContainerId::new("backpack").unwrap(),
            None,
            &IdempotencyKey::new("xfer_bound_fail").unwrap(),
        )
        .unwrap_err();
    assert_eq!(bound_err.code(), "ItemBound");

    let moved = engine
        .player()
        .transfer_item(
            &realm,
            &alice,
            split.child.instance_id,
            &alice,
            Some(CharacterId::new("alt_char").unwrap()),
            ContainerId::new("bank").unwrap(),
            None,
            &IdempotencyKey::new("xfer_same_acct").unwrap(),
        )
        .unwrap();
    assert_eq!(moved.container_id.as_str(), "bank");
    assert!(engine.verify_invariants().is_ok());
}

#[test]
fn prepare_commit_toctou_and_idempotency_conflict_and_gdpr() {
    let clock = Arc::new(VirtualClock::new(base_time()));
    let mut engine = MemoryEngine::new(clock.clone(), MemoryConfig::default());
    let realm = RealmId::new("eu-west-1").unwrap();
    let alice = AccountId::new("alice").unwrap();
    let bob = AccountId::new("bob").unwrap();
    let backpack = ContainerId::new("backpack").unwrap();
    let ctx = admin_ctx();

    let item = engine
        .admin()
        .mint_item(
            &ctx,
            &realm,
            TemplateId::new("relic").unwrap(),
            alice.clone(),
            None,
            backpack.clone(),
            1,
            BindingPolicy::Unbound,
            json!({ "durability": 100 }),
            &IdempotencyKey::new("m_relic").unwrap(),
        )
        .unwrap();

    // Idempotency payload conflict detection.
    let conflict = engine
        .admin()
        .mint_item(
            &ctx,
            &realm,
            TemplateId::new("different_relic").unwrap(),
            alice.clone(),
            None,
            backpack.clone(),
            1,
            BindingPolicy::Unbound,
            json!({}),
            &IdempotencyKey::new("m_relic").unwrap(),
        )
        .unwrap_err();
    assert_eq!(conflict.code(), "IdempotencyConflict");

    // Prepare transfer token, then mutate item version before commit -> TOCTOU caught!
    let token = engine
        .player()
        .prepare_transfer_item(
            &realm,
            &alice,
            item.instance_id,
            &bob,
            None,
            backpack.clone(),
        )
        .unwrap();
    engine
        .player()
        .update_metadata(
            &realm,
            &alice,
            item.instance_id,
            item.version,
            None,
            MetadataPatch::MergePatch(json!({ "durability": 90 })),
            &IdempotencyKey::new("patch_mid_prepare").unwrap(),
        )
        .unwrap();

    let stale = engine
        .player()
        .commit_prepared_transfer(&token, &IdempotencyKey::new("commit_stale_tok").unwrap())
        .unwrap_err();
    assert_eq!(stale.code(), "StaleVersion");

    // Re-prepare & commit succeeds.
    let token2 = engine
        .player()
        .prepare_transfer_item(&realm, &alice, item.instance_id, &bob, None, backpack)
        .unwrap();
    let transferred = engine
        .player()
        .commit_prepared_transfer(&token2, &IdempotencyKey::new("commit_ok_tok").unwrap())
        .unwrap();
    assert_eq!(transferred.account_id, bob);

    // GDPR anonymization scrubs external account identity without touching immutable ledger entries.
    let scrubbed = engine
        .admin()
        .anonymize_subject(&ctx, &realm, &alice)
        .unwrap();
    assert!(scrubbed.external_account_id.is_none());
    assert!(scrubbed.anonymized_at.is_some());
    assert!(matches!(
        engine.admin().anonymize_subject(&ctx, &realm, &alice),
        Err(EconomyError::NotFound { .. })
    ));
    assert!(engine.verify_invariants().is_ok());
}

#[test]
fn same_millisecond_uuid_v7_is_strictly_monotonic() {
    let fixed = base_time();
    let ids: Vec<EventId> = (0..1_000).map(|_| EventId::new_v7(fixed)).collect();
    for pair in ids.windows(2) {
        assert!(
            pair[0] < pair[1],
            "same-ms UUIDv7 must be strictly monotonic: {} !< {}",
            pair[0],
            pair[1]
        );
    }
}

#[test]
fn currency_anti_laundering_blocks_self_transfer_and_preserves_buckets_across_transfers_and_trades()
{
    let clock = Arc::new(VirtualClock::new(base_time()));
    let mut engine = MemoryEngine::new(clock.clone(), MemoryConfig::default());
    let realm = RealmId::new("anti-launder").unwrap();
    let alice = AccountId::new("alice").unwrap();
    let bob = AccountId::new("bob").unwrap();
    let gems = CurrencyId::new("gems").unwrap();
    let ctx = admin_ctx();

    let exp_10m = base_time() + Duration::minutes(10);
    engine
        .admin()
        .grant_currency(
            &ctx,
            &realm,
            &alice,
            None,
            &gems,
            CurrencyBucket::PromoExpiring,
            Some(exp_10m),
            40,
            &IdempotencyKey::new("al_promo").unwrap(),
        )
        .unwrap();
    engine
        .admin()
        .grant_currency(
            &ctx,
            &realm,
            &alice,
            None,
            &gems,
            CurrencyBucket::Paid,
            None,
            60,
            &IdempotencyKey::new("al_paid").unwrap(),
        )
        .unwrap();

    // 1. Self-transfer must be rejected (prevents bucket laundering via self-transfer).
    let self_err = engine
        .player()
        .transfer_currency(
            &realm,
            &alice,
            None,
            &alice,
            None,
            &gems,
            10,
            SpendPriority::SoonestExpiringFirst,
            &IdempotencyKey::new("self_xfer").unwrap(),
        )
        .unwrap_err();
    assert_eq!(self_err.code(), "InvalidInput");

    // 2. Trade escrow -> partial reduce -> cancel MUST refund exact PromoExpiring & Paid buckets!
    let trade = engine
        .player()
        .open_trade(
            &realm,
            &alice,
            None,
            &bob,
            None,
            Duration::minutes(5),
            &IdempotencyKey::new("al_open_1").unwrap(),
        )
        .unwrap();
    engine
        .player()
        .set_trade_currency(
            &realm,
            &alice,
            trade.trade_id,
            &gems,
            70, // 40 promo + 30 paid
            SpendPriority::SoonestExpiringFirst,
            &IdempotencyKey::new("al_escrow_70").unwrap(),
        )
        .unwrap();
    engine
        .player()
        .set_trade_currency(
            &realm,
            &alice,
            trade.trade_id,
            &gems,
            50, // refunds 20 back to Paid (LIFO)
            SpendPriority::SoonestExpiringFirst,
            &IdempotencyKey::new("al_escrow_50").unwrap(),
        )
        .unwrap();
    engine
        .player()
        .cancel_trade(
            &realm,
            &alice,
            trade.trade_id,
            &IdempotencyKey::new("al_cancel_1").unwrap(),
        )
        .unwrap();

    // Verify Alice STILL has 40 PromoExpiring + 60 Paid (zero Free bucket created!).
    let alice_free: i64 = engine
        .currency_accounts()
        .values()
        .filter(|a| {
            !a.account_key.starts_with("system:")
                && !a.account_key.starts_with("escrow:")
                && a.bucket == CurrencyBucket::Free
        })
        .map(|a| a.balance)
        .sum();
    assert_eq!(alice_free, 0, "escrow cancel must never launder into Free");

    // 3. Transfer 50 (40 promo + 10 paid) to Bob; when 11m passes, Bob's 40 promo MUST expire!
    engine
        .player()
        .transfer_currency(
            &realm,
            &alice,
            None,
            &bob,
            None,
            &gems,
            50,
            SpendPriority::SoonestExpiringFirst,
            &IdempotencyKey::new("al_xfer_bob").unwrap(),
        )
        .unwrap();
    assert_eq!(engine.spendable_balance(&realm, &bob, None, &gems), 50);

    // Also test trade commit preserving expiry for remaining 50 paid? Let's grant another promo to Alice & commit a trade!
    let exp_20m = base_time() + Duration::minutes(20);
    engine
        .admin()
        .grant_currency(
            &ctx,
            &realm,
            &alice,
            None,
            &gems,
            CurrencyBucket::PromoExpiring,
            Some(exp_20m),
            25,
            &IdempotencyKey::new("al_promo2").unwrap(),
        )
        .unwrap();
    let t2 = engine
        .player()
        .open_trade(
            &realm,
            &alice,
            None,
            &bob,
            None,
            Duration::minutes(5),
            &IdempotencyKey::new("al_open_2").unwrap(),
        )
        .unwrap();
    let t2 = engine
        .player()
        .set_trade_currency(
            &realm,
            &alice,
            t2.trade_id,
            &gems,
            25,
            SpendPriority::SoonestExpiringFirst,
            &IdempotencyKey::new("al_set_25").unwrap(),
        )
        .unwrap();
    engine
        .player()
        .confirm_trade(
            &realm,
            &alice,
            t2.trade_id,
            t2.revision,
            &IdempotencyKey::new("al_c2a").unwrap(),
        )
        .unwrap();
    engine
        .player()
        .confirm_trade(
            &realm,
            &bob,
            t2.trade_id,
            t2.revision,
            &IdempotencyKey::new("al_c2b").unwrap(),
        )
        .unwrap();
    engine
        .player()
        .commit_trade(
            &realm,
            &alice,
            t2.trade_id,
            t2.revision,
            &IdempotencyKey::new("al_commit_2").unwrap(),
        )
        .unwrap();
    assert_eq!(engine.spendable_balance(&realm, &bob, None, &gems), 75);

    // Advance 11m -> Bob's 40 exp_10m gems expire -> 35 remaining (10 paid + 25 exp_20m).
    clock.advance(Duration::minutes(11));
    assert_eq!(engine.spendable_balance(&realm, &bob, None, &gems), 35);

    // Advance another 10m -> Bob's 25 exp_20m trade-settled gems expire -> 10 paid remaining!
    clock.advance(Duration::minutes(10));
    assert_eq!(engine.spendable_balance(&realm, &bob, None, &gems), 10);
    assert!(engine.verify_invariants().is_ok());
}

#[test]
fn gdpr_zero_pii_in_events_accounts_and_multi_realm_cursor_pagination() {
    let clock = Arc::new(VirtualClock::new(base_time()));
    let mut engine = MemoryEngine::new(clock.clone(), MemoryConfig::default());
    let realm_a = RealmId::new("realm-a").unwrap();
    let realm_b = RealmId::new("realm-b").unwrap();
    let alice = AccountId::new("secret_alice_pii").unwrap();
    let bob = AccountId::new("bob").unwrap();
    let gold = CurrencyId::new("gold").unwrap();
    let bag = ContainerId::new("backpack").unwrap();
    let ctx = admin_ctx();

    for (tag, realm) in [("a", &realm_a), ("b", &realm_b)] {
        engine
            .admin()
            .grant_currency(
                &ctx,
                realm,
                &alice,
                None,
                &gold,
                CurrencyBucket::Free,
                None,
                500,
                &IdempotencyKey::new(format!("g_{tag}")).unwrap(),
            )
            .unwrap();
        let item = engine
            .admin()
            .mint_item(
                &ctx,
                realm,
                TemplateId::new("ring").unwrap(),
                alice.clone(),
                None,
                bag.clone(),
                10,
                BindingPolicy::Unbound,
                json!({}),
                &IdempotencyKey::new(format!("m_{tag}")).unwrap(),
            )
            .unwrap();
        clock.advance(Duration::seconds(1));
        engine
            .player()
            .split_item(
                realm,
                &alice,
                item.instance_id,
                3,
                &IdempotencyKey::new(format!("sp_{tag}")).unwrap(),
            )
            .unwrap();
        clock.advance(Duration::seconds(1));
        engine
            .player()
            .transfer_currency(
                realm,
                &alice,
                None,
                &bob,
                None,
                &gold,
                100,
                SpendPriority::SoonestExpiringFirst,
                &IdempotencyKey::new(format!("tx_{tag}")).unwrap(),
            )
            .unwrap();
    }

    // Prove ZERO plaintext PII in events, outbox, and currency accounts even BEFORE anonymization!
    let events_json = serde_json::to_string(engine.events()).unwrap();
    let outbox_json = serde_json::to_string(engine.outbox_events()).unwrap();
    let accts_json = serde_json::to_string(engine.currency_accounts()).unwrap();
    assert!(!events_json.contains("secret_alice_pii"));
    assert!(!outbox_json.contains("secret_alice_pii"));
    assert!(!accts_json.contains("secret_alice_pii"));

    // Paginate realm_a timeline with limit = 2 and verify multi-realm isolation + cursor stability.
    let mut collected = Vec::new();
    let mut cursor: Option<String> = None;
    loop {
        let page = engine
            .debug()
            .debug_player(&realm_a, &alice, None, None, cursor.as_deref(), 2)
            .unwrap();
        assert!(page.items.len() <= 2);
        for item in &page.items {
            if let TimelineEntry::Committed(ev) = item {
                assert_eq!(ev.realm_id, realm_a, "cross-realm leak detected");
            }
        }
        collected.extend(page.items);
        if page.next_cursor.is_none() {
            break;
        }
        cursor = page.next_cursor;
    }
    assert_eq!(collected.len(), 4);
    for pair in collected.windows(2) {
        assert!(
            (pair[0].occurred_at(), pair[0].entry_id())
                < (pair[1].occurred_at(), pair[1].entry_id())
        );
    }

    // Anonymize in realm_a -> realm_b still resolvable, realm_a lookup by subject_id works.
    let anon = engine
        .admin()
        .anonymize_subject(&ctx, &realm_a, &alice)
        .unwrap();
    let post_anon_page = engine
        .debug()
        .debug_player(
            &realm_a,
            &AccountId::new(anon.subject_id.to_string()).unwrap(),
            None,
            None,
            None,
            20,
        )
        .unwrap();
    assert!(post_anon_page.items.len() >= 5);
    assert!(engine.verify_invariants().is_ok());
}

#[test]
fn integer_overflow_rejected_cleanly() {
    let clock = Arc::new(VirtualClock::new(base_time()));
    let mut engine = MemoryEngine::new(clock, MemoryConfig::default());
    let realm = RealmId::new("overflow").unwrap();
    let alice = AccountId::new("alice").unwrap();
    let gold = CurrencyId::new("gold").unwrap();
    let bag = ContainerId::new("backpack").unwrap();
    let ctx = admin_ctx();

    engine
        .admin()
        .grant_currency(
            &ctx,
            &realm,
            &alice,
            None,
            &gold,
            CurrencyBucket::Free,
            None,
            i64::MAX - 5,
            &IdempotencyKey::new("ov_g1").unwrap(),
        )
        .unwrap();
    let cur_ov = engine
        .admin()
        .grant_currency(
            &ctx,
            &realm,
            &alice,
            None,
            &gold,
            CurrencyBucket::Free,
            None,
            10,
            &IdempotencyKey::new("ov_g2").unwrap(),
        )
        .unwrap_err();
    assert_eq!(cur_ov.code(), "Overflow");

    let s1 = engine
        .admin()
        .mint_item(
            &ctx,
            &realm,
            TemplateId::new("ore").unwrap(),
            alice.clone(),
            None,
            bag.clone(),
            i64::MAX - 2,
            BindingPolicy::Unbound,
            json!({}),
            &IdempotencyKey::new("ov_m1").unwrap(),
        )
        .unwrap();
    let s2 = engine
        .admin()
        .mint_item(
            &ctx,
            &realm,
            TemplateId::new("ore").unwrap(),
            alice.clone(),
            None,
            bag,
            10,
            BindingPolicy::Unbound,
            json!({}),
            &IdempotencyKey::new("ov_m2").unwrap(),
        )
        .unwrap();
    let merge_ov = engine
        .player()
        .merge_items(
            &realm,
            &alice,
            s1.instance_id,
            s2.instance_id,
            &IdempotencyKey::new("ov_merge").unwrap(),
        )
        .unwrap_err();
    assert_eq!(merge_ov.code(), "Overflow");
    assert!(engine.verify_invariants().is_ok());
}

#[test]
fn character_scope_receive_container_and_lock_expiry_events() {
    let clock = Arc::new(VirtualClock::new(base_time()));
    let mut engine = MemoryEngine::new(clock.clone(), MemoryConfig::default());
    let realm = RealmId::new("char-scope").unwrap();
    let alice = AccountId::new("alice").unwrap();
    let bob = AccountId::new("bob").unwrap();
    let char_a = CharacterId::new("warrior").unwrap();
    let char_b = CharacterId::new("mage").unwrap();
    let bag = ContainerId::new("backpack").unwrap();
    let vault_a = ContainerId::new("vault_a").unwrap();
    let vault_b = ContainerId::new("vault_b").unwrap();
    let ctx = admin_ctx();

    let warrior_item = engine
        .admin()
        .mint_item(
            &ctx,
            &realm,
            TemplateId::new("axe").unwrap(),
            alice.clone(),
            Some(char_a.clone()),
            bag.clone(),
            1,
            BindingPolicy::Unbound,
            json!({}),
            &IdempotencyKey::new("cs_m1").unwrap(),
        )
        .unwrap();
    let mage_item = engine
        .admin()
        .mint_item(
            &ctx,
            &realm,
            TemplateId::new("staff").unwrap(),
            alice.clone(),
            Some(char_b.clone()),
            bag,
            1,
            BindingPolicy::Unbound,
            json!({}),
            &IdempotencyKey::new("cs_m2").unwrap(),
        )
        .unwrap();

    // Open trade as warrior -> attempting to add mage's item MUST be rejected!
    let trade = engine
        .player()
        .open_trade_with_containers(
            &realm,
            &alice,
            Some(char_a.clone()),
            vault_a,
            &bob,
            None,
            vault_b.clone(),
            Duration::minutes(5),
            &IdempotencyKey::new("cs_open").unwrap(),
        )
        .unwrap();
    let wrong_char = engine
        .player()
        .add_trade_item(
            &realm,
            &alice,
            trade.trade_id,
            mage_item.instance_id,
            &IdempotencyKey::new("cs_wrong").unwrap(),
        )
        .unwrap_err();
    assert_eq!(wrong_char.code(), "UnauthorizedOwner");

    // Offering warrior's own item succeeds and delivers into Bob's `vault_b` receive_container!
    let trade = engine
        .player()
        .add_trade_item(
            &realm,
            &alice,
            trade.trade_id,
            warrior_item.instance_id,
            &IdempotencyKey::new("cs_ok").unwrap(),
        )
        .unwrap();
    engine
        .player()
        .confirm_trade(
            &realm,
            &alice,
            trade.trade_id,
            trade.revision,
            &IdempotencyKey::new("cs_ca").unwrap(),
        )
        .unwrap();
    engine
        .player()
        .confirm_trade(
            &realm,
            &bob,
            trade.trade_id,
            trade.revision,
            &IdempotencyKey::new("cs_cb").unwrap(),
        )
        .unwrap();
    engine
        .player()
        .commit_trade(
            &realm,
            &alice,
            trade.trade_id,
            trade.revision,
            &IdempotencyKey::new("cs_commit").unwrap(),
        )
        .unwrap();
    assert_eq!(
        engine.items()[&warrior_item.instance_id].container_id,
        vault_b
    );

    // Custom expiring lock -> sweeper emits explicit ItemUnlocked(reason_code="lock_expired").
    engine
        .player()
        .lock_item(
            &realm,
            &alice,
            mage_item.instance_id,
            LockKind::Custom("auction_draft".to_string()),
            LockRef::new("draft_1").unwrap(),
            Some(clock.now() + Duration::seconds(10)),
            &IdempotencyKey::new("cs_lock").unwrap(),
        )
        .unwrap();
    clock.advance(Duration::seconds(15));
    let cleared = engine.sweeper().sweep_expired_locks();
    assert_eq!(cleared, 1);
    assert!(engine.events().iter().any(|ev| {
        ev.event_type == EventType::ItemUnlocked
            && ev.reason_code.as_deref() == Some("lock_expired")
    }));
    assert!(engine.verify_invariants().is_ok());
}
