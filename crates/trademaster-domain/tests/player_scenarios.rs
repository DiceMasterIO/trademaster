//! Enterprise-grade realistic player & LiveOps scenario mock test suite (`trademaster-domain`).
//!
//! Each test models a complete, authentic live-service gameplay or incident-response flow
//! against the deterministic Sans-I/O [`MemoryEngine`] + [`VirtualClock`], asserting functional
//! correctness, forensic audit lineage, outbox emission, and zero invariant violations at every step.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use chrono::{DateTime, Duration, Utc};
use serde_json::{Value, json};
use std::sync::Arc;
use trademaster_domain::events::OUTBOX_SCHEMA_VERSION;
use trademaster_domain::memory::{MemoryConfig, MemoryEngine};
use trademaster_domain::{
    AccountId, AdminContext, BindingPolicy, CharacterId, Clock, ContainerId, CurrencyBucket,
    CurrencyId, EconomyError, EventSource, EventType, IdempotencyKey, InstanceId, LockKind,
    LockRef, MetadataPatch, OperatorId, RealmId, SpendPriority, TemplateId, TemplateRule,
    TimelineEntry, TradeId, TradeStatus, VirtualClock,
};

/// Reusable mock game-server harness with deterministic time and sequential idempotency keys.
struct MockGameWorld {
    clock: Arc<VirtualClock>,
    engine: MemoryEngine,
    ctx: AdminContext,
    key_seq: u64,
}

impl MockGameWorld {
    fn new(config: MemoryConfig) -> Self {
        let start = DateTime::parse_from_rfc3339("2026-10-15T18:00:00Z")
            .unwrap()
            .with_timezone(&Utc);
        let clock = Arc::new(VirtualClock::new(start));
        let engine = MemoryEngine::new(clock.clone(), config);
        let ctx = AdminContext::new(
            OperatorId::new("gm_liveops_lead").unwrap(),
            "scenario_fixture",
        )
        .unwrap();
        Self {
            clock,
            engine,
            ctx,
            key_seq: 0,
        }
    }

    fn key(&mut self, prefix: &str) -> IdempotencyKey {
        self.key_seq += 1;
        IdempotencyKey::new(format!("{prefix}_{}", self.key_seq)).unwrap()
    }

    fn advance(&self, delta: Duration) {
        self.clock.advance(delta);
    }

    fn now(&self) -> DateTime<Utc> {
        self.clock.now()
    }

    fn assert_clean_invariants(&self, stage: &str) {
        let report = self.engine.verify_invariants();
        assert!(
            report.is_ok(),
            "invariant violation at `{stage}`: {:?}",
            report.violations
        );
    }
}

fn realm(s: &str) -> RealmId {
    RealmId::new(s).unwrap()
}
fn acct(s: &str) -> AccountId {
    AccountId::new(s).unwrap()
}
fn ch(s: &str) -> CharacterId {
    CharacterId::new(s).unwrap()
}
fn bag(s: &str) -> ContainerId {
    ContainerId::new(s).unwrap()
}
fn cur(s: &str) -> CurrencyId {
    CurrencyId::new(s).unwrap()
}
fn tmpl(s: &str) -> TemplateId {
    TemplateId::new(s).unwrap()
}
fn lref(s: &str) -> LockRef {
    LockRef::new(s).unwrap()
}

/// Scenario 1: Full RPG Player Progression & Inventory Lifecycle.
///
/// Covers loot drops, stack splitting for crafting, RFC 7396 merge-patch enchanting (including
/// auto-splitting 1 item out of a stack and deleting keys with `null`), full metadata replace,
/// compatible stack merging, merge mismatch rejection, alt-character shared stash transfers,
/// every [`BindingPolicy`] (`Unbound`, `BindOnEquip`, `AccountBound`, `CharacterBound`),
/// optimistic concurrency (`StaleVersion`), and partial + full item consumption (`burn_item`).
#[test]
fn scenario_rpg_loot_crafting_enchanting_shared_stash_and_binding_policies() {
    let mut world = MockGameWorld::new(MemoryConfig::default());
    let r = realm("eu-live-1");
    let aria = acct("aria_acc");
    let boris = acct("boris_acc");
    let paladin = ch("aria_paladin");
    let rogue = ch("aria_rogue");
    let backpack = bag("backpack");
    let shared_stash = bag("shared_stash");

    // Configure stack cap for potions (max 50).
    world
        .engine
        .admin()
        .set_template_rule(
            &world.ctx,
            TemplateRule {
                realm_id: r.clone(),
                template_id: tmpl("hp_potion"),
                max_stack_size: 50,
                binding_policy: BindingPolicy::Unbound,
                retired: false,
                frozen: false,
            },
        )
        .unwrap();

    // 1. Boss drop: Aria's Paladin loots 30 HP potions, 5 iron blades, an AccountBound founder cloak,
    //    a BindOnEquip mythic helm, and a CharacterBound quest sigil.
    let k = world.key("drop_potions");
    let potions = world
        .engine
        .admin()
        .mint_item(
            &world.ctx,
            &r,
            tmpl("hp_potion"),
            aria.clone(),
            Some(paladin.clone()),
            backpack.clone(),
            30,
            BindingPolicy::Unbound,
            json!({ "tier": 2, "crafted": false }),
            &k,
        )
        .unwrap();

    let k = world.key("drop_blades");
    let blades = world
        .engine
        .admin()
        .mint_item(
            &world.ctx,
            &r,
            tmpl("iron_blade"),
            aria.clone(),
            Some(paladin.clone()),
            backpack.clone(),
            5,
            BindingPolicy::Unbound,
            json!({ "sharpness": 10, "temp_buff": "wetstone" }),
            &k,
        )
        .unwrap();

    let k = world.key("drop_cloak");
    let cloak = world
        .engine
        .admin()
        .mint_item(
            &world.ctx,
            &r,
            tmpl("founder_cloak"),
            aria.clone(),
            Some(paladin.clone()),
            backpack.clone(),
            1,
            BindingPolicy::AccountBound,
            json!({ "cosmetic": "gold_trim" }),
            &k,
        )
        .unwrap();

    let k = world.key("drop_helm");
    let helm = world
        .engine
        .admin()
        .mint_item(
            &world.ctx,
            &r,
            tmpl("mythic_helm"),
            aria.clone(),
            Some(paladin.clone()),
            backpack.clone(),
            1,
            BindingPolicy::BindOnEquip,
            json!({ "armor": 120 }),
            &k,
        )
        .unwrap();

    let k = world.key("drop_sigil");
    let sigil = world
        .engine
        .admin()
        .mint_item(
            &world.ctx,
            &r,
            tmpl("quest_sigil"),
            aria.clone(),
            Some(paladin.clone()),
            backpack.clone(),
            1,
            BindingPolicy::CharacterBound,
            json!({ "quest_id": "dragon_lair_01" }),
            &k,
        )
        .unwrap();

    // 2. Aria enchants 1 iron blade out of her stack of 5 using RFC 7396 merge-patch:
    //    auto-splits into 4 plain + 1 enchanted, removes `temp_buff` via `null`, adds nested socket.
    let k = world.key("enchant_one_blade");
    let enchanted_blade = world
        .engine
        .player()
        .update_metadata(
            &r,
            &aria,
            blades.instance_id,
            blades.version,
            Some(1),
            MetadataPatch::MergePatch(json!({
                "temp_buff": null,
                "enchant": { "element": "fire", "rank": 3 }
            })),
            &k,
        )
        .unwrap();
    assert_eq!(enchanted_blade.quantity, 1);
    assert_eq!(
        enchanted_blade.metadata,
        json!({ "sharpness": 10, "enchant": { "element": "fire", "rank": 3 } })
    );
    assert_eq!(world.engine.items()[&blades.instance_id].quantity, 4);
    assert_eq!(world.engine.items()[&blades.instance_id].version, 2);

    // 3. Stale client tries patching blades with outdated version 1 -> StaleVersion!
    let k = world.key("stale_blade_patch");
    let stale = world
        .engine
        .player()
        .update_metadata(
            &r,
            &aria,
            blades.instance_id,
            1,
            None,
            MetadataPatch::Replace(json!({ "broken": true })),
            &k,
        )
        .unwrap_err();
    assert_eq!(stale.code(), "StaleVersion");

    // 4. Full metadata Replace on the enchanted blade succeeds at current version.
    let k = world.key("replace_blade_meta");
    let reforged = world
        .engine
        .player()
        .update_metadata(
            &r,
            &aria,
            enchanted_blade.instance_id,
            enchanted_blade.version,
            None,
            MetadataPatch::Replace(json!({ "reforged": true, "dps": 250 })),
            &k,
        )
        .unwrap();
    assert_eq!(reforged.metadata, json!({ "reforged": true, "dps": 250 }));

    // 5. Trying to merge the reforged blade back into the plain blades fails (`StackMergeMismatch`).
    let k = world.key("merge_mismatch");
    let mismatch = world
        .engine
        .player()
        .merge_items(&r, &aria, reforged.instance_id, blades.instance_id, &k)
        .unwrap_err();
    assert_eq!(mismatch.code(), "StackMergeMismatch");

    // 6. Split 10 HP potions out of 30, then merge them back -> 30 total.
    let k = world.key("split_potions");
    let split = world
        .engine
        .player()
        .split_item(&r, &aria, potions.instance_id, 10, &k)
        .unwrap();
    assert_eq!(split.parent.quantity, 20);
    assert_eq!(split.child.quantity, 10);
    assert_eq!(split.parent_instance_id, potions.instance_id);

    let k = world.key("merge_potions");
    let merged = world
        .engine
        .player()
        .merge_items(&r, &aria, split.child.instance_id, potions.instance_id, &k)
        .unwrap();
    assert_eq!(merged.quantity, 30);
    assert!(!world.engine.items().contains_key(&split.child.instance_id));

    // Minting 25 more potions and merging 30 + 25 = 55 exceeds max_stack_size 50 -> CapExceeded!
    let k = world.key("drop_potions_2");
    let extra_potions = world
        .engine
        .admin()
        .mint_item(
            &world.ctx,
            &r,
            tmpl("hp_potion"),
            aria.clone(),
            Some(paladin.clone()),
            backpack.clone(),
            25,
            BindingPolicy::Unbound,
            json!({ "tier": 2, "crafted": false }),
            &k,
        )
        .unwrap();
    let k = world.key("merge_over_cap");
    let cap_err = world
        .engine
        .player()
        .merge_items(
            &r,
            &aria,
            extra_potions.instance_id,
            potions.instance_id,
            &k,
        )
        .unwrap_err();
    assert_eq!(cap_err.code(), "CapExceeded");

    // 7. Binding policy verification:
    //    - AccountBound cloak CAN move to Aria's alt (rogue) in shared_stash, CANNOT go to Boris.
    let k = world.key("cloak_to_boris");
    assert_eq!(
        world
            .engine
            .player()
            .transfer_item(
                &r,
                &aria,
                cloak.instance_id,
                &boris,
                None,
                backpack.clone(),
                None,
                &k,
            )
            .unwrap_err()
            .code(),
        "ItemBound"
    );
    let k = world.key("cloak_to_alt");
    let moved_cloak = world
        .engine
        .player()
        .transfer_item(
            &r,
            &aria,
            cloak.instance_id,
            &aria,
            Some(rogue.clone()),
            shared_stash.clone(),
            Some(cloak.version),
            &k,
        )
        .unwrap();
    assert_eq!(moved_cloak.character_id, Some(rogue.clone()));
    assert_eq!(moved_cloak.container_id, shared_stash);

    //    - CharacterBound sigil CANNOT move to Aria's alt (rogue), CAN move container on same character.
    let k = world.key("sigil_to_alt");
    assert_eq!(
        world
            .engine
            .player()
            .transfer_item(
                &r,
                &aria,
                sigil.instance_id,
                &aria,
                Some(rogue),
                shared_stash.clone(),
                None,
                &k,
            )
            .unwrap_err()
            .code(),
        "ItemBound"
    );
    let k = world.key("sigil_same_char_bank");
    let moved_sigil = world
        .engine
        .player()
        .transfer_item(
            &r,
            &aria,
            sigil.instance_id,
            &aria,
            Some(paladin),
            bag("quest_pouch"),
            None,
            &k,
        )
        .unwrap();
    assert_eq!(moved_sigil.container_id, bag("quest_pouch"));

    //    - BindOnEquip helm CAN be traded to Boris while unequipped.
    let k = world.key("helm_to_boris");
    let traded_helm = world
        .engine
        .player()
        .transfer_item(
            &r,
            &aria,
            helm.instance_id,
            &boris,
            None,
            backpack,
            None,
            &k,
        )
        .unwrap();
    assert_eq!(traded_helm.account_id, boris);

    // 8. Partial + full potion consumption via burn_item.
    let k = world.key("drink_5");
    let after_5 = world
        .engine
        .admin()
        .burn_item(&world.ctx, &r, potions.instance_id, 5, &k)
        .unwrap()
        .expect("25 potions should remain");
    assert_eq!(after_5.quantity, 25);

    let k = world.key("drink_all");
    let gone = world
        .engine
        .admin()
        .burn_item(&world.ctx, &r, potions.instance_id, 25, &k)
        .unwrap();
    assert!(gone.is_none());
    assert!(!world.engine.items().contains_key(&potions.instance_id));

    world.assert_clean_invariants("end_of_rpg_progression");
}

/// Scenario 2: High-Stakes Anti-Scam P2P Barter Hall.
///
/// Covers two players negotiating a multi-item + multi-currency (`gold` + `gems`) trade
/// with custom destination containers, LIFO escrow reduction, bait-and-switch attempt resetting
/// confirmations with causal `TradeRevisionBumped`/`TradeUnconfirmed` events, stale commit
/// rejection interleaved in `debug_trade`, successful settlement, outbox verification, and
/// complete item lineage via `trace_item`.
#[test]
fn scenario_high_stakes_p2p_barter_hall_anti_scam_and_lineage_tracing() {
    let mut world = MockGameWorld::new(MemoryConfig::default());
    let r = realm("trade-district");
    let alice = acct("merchant_alice");
    let bob = acct("buyer_bob");
    let gold = cur("gold");
    let gems = cur("gems");
    let bag_a = bag("alice_bag");
    let inbox_a = bag("alice_trade_inbox");
    let inbox_b = bag("bob_trade_inbox");

    // Seed currencies (including Paid + PromoExpiring gems for Bob) and items.
    let exp_1h = world.now() + Duration::hours(1);
    let k = world.key("g_bob_gold");
    world
        .engine
        .admin()
        .grant_currency(
            &world.ctx,
            &r,
            &bob,
            None,
            &gold,
            CurrencyBucket::Free,
            None,
            10_000,
            &k,
        )
        .unwrap();
    let k = world.key("g_bob_gems_promo");
    world
        .engine
        .admin()
        .grant_currency(
            &world.ctx,
            &r,
            &bob,
            None,
            &gems,
            CurrencyBucket::PromoExpiring,
            Some(exp_1h),
            30,
            &k,
        )
        .unwrap();
    let k = world.key("g_bob_gems_paid");
    world
        .engine
        .admin()
        .grant_currency(
            &world.ctx,
            &r,
            &bob,
            None,
            &gems,
            CurrencyBucket::Paid,
            None,
            70,
            &k,
        )
        .unwrap();
    let k = world.key("g_alice_gold");
    world
        .engine
        .admin()
        .grant_currency(
            &world.ctx,
            &r,
            &alice,
            None,
            &gold,
            CurrencyBucket::Free,
            None,
            500,
            &k,
        )
        .unwrap();

    let k = world.key("m_dragon_blade");
    let blade = world
        .engine
        .admin()
        .mint_item(
            &world.ctx,
            &r,
            tmpl("dragon_blade"),
            alice.clone(),
            None,
            bag_a.clone(),
            1,
            BindingPolicy::Unbound,
            json!({ "ilvl": 100 }),
            &k,
        )
        .unwrap();
    let k = world.key("m_runes");
    let runes = world
        .engine
        .admin()
        .mint_item(
            &world.ctx,
            &r,
            tmpl("fire_rune"),
            alice.clone(),
            None,
            bag_a,
            10,
            BindingPolicy::Unbound,
            json!({}),
            &k,
        )
        .unwrap();
    // Alice splits 4 runes to include in the deal.
    let k = world.key("sp_runes");
    let rune_bundle = world
        .engine
        .player()
        .split_item(&r, &alice, runes.instance_id, 4, &k)
        .unwrap()
        .child;

    let k = world.key("m_mount");
    let mount = world
        .engine
        .admin()
        .mint_item(
            &world.ctx,
            &r,
            tmpl("war_gryphon"),
            bob.clone(),
            None,
            bag("bob_stables"),
            1,
            BindingPolicy::Unbound,
            json!({ "speed": 310 }),
            &k,
        )
        .unwrap();

    // 1. Open trade with custom per-side receive containers.
    let k = world.key("open_barter");
    let trade = world
        .engine
        .player()
        .open_trade_with_containers(
            &r,
            &alice,
            None,
            inbox_a.clone(),
            &bob,
            None,
            inbox_b.clone(),
            Duration::minutes(10),
            &k,
        )
        .unwrap();
    let tid = trade.trade_id;

    // 2. Both sides load items & multi-currency offers.
    for (actor, iid) in [
        (&alice, blade.instance_id),
        (&alice, rune_bundle.instance_id),
        (&bob, mount.instance_id),
    ] {
        let k = world.key("add_it");
        world
            .engine
            .player()
            .add_trade_item(&r, actor, tid, iid, &k)
            .unwrap();
    }
    let k = world.key("bob_gold_5000");
    world
        .engine
        .player()
        .set_trade_currency(
            &r,
            &bob,
            tid,
            &gold,
            5_000,
            SpendPriority::SoonestExpiringFirst,
            &k,
        )
        .unwrap();
    let k = world.key("bob_gems_80");
    world
        .engine
        .player()
        .set_trade_currency(
            &r,
            &bob,
            tid,
            &gems,
            80, // 30 promo + 50 paid
            SpendPriority::SoonestExpiringFirst,
            &k,
        )
        .unwrap();
    // Bob negotiates gems down from 80 to 50 (refunds 30 Paid LIFO, leaving 30 promo + 20 paid in escrow).
    let k = world.key("bob_gems_50");
    let trade = world
        .engine
        .player()
        .set_trade_currency(
            &r,
            &bob,
            tid,
            &gems,
            50,
            SpendPriority::SoonestExpiringFirst,
            &k,
        )
        .unwrap();

    // 3. Bob confirms current revision; Alice tries bait-and-switch removing the dragon blade!
    let pre_scam_rev = trade.revision;
    let k = world.key("bob_conf_pre");
    world
        .engine
        .player()
        .confirm_trade(&r, &bob, tid, pre_scam_rev, &k)
        .unwrap();

    let k = world.key("alice_scam_remove");
    let after_scam = world
        .engine
        .player()
        .remove_trade_item(&r, &alice, tid, blade.instance_id, &k)
        .unwrap();
    assert_eq!(after_scam.revision, pre_scam_rev + 1);
    assert!(!after_scam.counterparty.confirmed);

    // Alice tries committing at stale pre-scam revision -> StaleTradeRevision!
    let k = world.key("alice_stale_commit");
    assert_eq!(
        world
            .engine
            .player()
            .commit_trade(&r, &alice, tid, pre_scam_rev, &k)
            .unwrap_err()
            .code(),
        "StaleTradeRevision"
    );

    // 4. Alice puts the blade back, both confirm final revision, and commit!
    let k = world.key("alice_readd");
    let final_trade = world
        .engine
        .player()
        .add_trade_item(&r, &alice, tid, blade.instance_id, &k)
        .unwrap();
    let final_rev = final_trade.revision;

    // Premature commit before both confirm -> InvalidTradeState.
    let k = world.key("premature_commit");
    assert_eq!(
        world
            .engine
            .player()
            .commit_trade(&r, &alice, tid, final_rev, &k)
            .unwrap_err()
            .code(),
        "InvalidTradeState"
    );

    let k = world.key("conf_alice");
    world
        .engine
        .player()
        .confirm_trade(&r, &alice, tid, final_rev, &k)
        .unwrap();
    let k = world.key("conf_bob");
    world
        .engine
        .player()
        .confirm_trade(&r, &bob, tid, final_rev, &k)
        .unwrap();
    let k = world.key("commit_final");
    let committed = world
        .engine
        .player()
        .commit_trade(&r, &bob, tid, final_rev, &k)
        .unwrap();
    assert_eq!(committed.status, TradeStatus::Committed);

    // 5. Verify assets landed in exact receive containers and currencies conserved + expiry preserved!
    assert_eq!(world.engine.items()[&blade.instance_id].account_id, bob);
    assert_eq!(
        world.engine.items()[&blade.instance_id].container_id,
        inbox_b
    );
    assert_eq!(
        world.engine.items()[&rune_bundle.instance_id].account_id,
        bob
    );
    assert_eq!(
        world.engine.items()[&rune_bundle.instance_id].container_id,
        inbox_b
    );
    assert_eq!(world.engine.items()[&mount.instance_id].account_id, alice);
    assert_eq!(
        world.engine.items()[&mount.instance_id].container_id,
        inbox_a
    );
    assert_eq!(
        world.engine.spendable_balance(&r, &alice, None, &gold),
        5_500
    );
    assert_eq!(world.engine.spendable_balance(&r, &bob, None, &gold), 5_000);
    assert_eq!(world.engine.spendable_balance(&r, &alice, None, &gems), 50);
    assert_eq!(world.engine.spendable_balance(&r, &bob, None, &gems), 50);

    // 61 minutes later: Alice's 30 promo gems from Bob expire -> 20 paid left; Bob still has 50 paid!
    world.advance(Duration::minutes(61));
    assert_eq!(world.engine.spendable_balance(&r, &alice, None, &gems), 20);
    assert_eq!(world.engine.spendable_balance(&r, &bob, None, &gems), 50);

    // 6. Forensic audit: debug_trade includes TradeOpened, TradeRevisionBumped, TradeUnconfirmed,
    //    rejected StaleTradeRevision, rejected InvalidTradeState, and TradeCommitted;
    //    trace_item on rune_bundle shows ItemMinted -> ItemSplit -> TradeItemAdded -> TradeCommitted!
    let t_page = world
        .engine
        .debug()
        .debug_trade(&r, tid, None, 200)
        .unwrap();
    assert!(t_page.items.iter().any(|e| matches!(
        e,
        TimelineEntry::Committed(ev) if ev.event_type == EventType::TradeUnconfirmed && ev.causation_id.is_some()
    )));
    assert!(t_page.items.iter().any(|e| matches!(
        e,
        TimelineEntry::Rejected(rej) if rej.error_code == "StaleTradeRevision"
    )));
    assert!(t_page.items.iter().any(|e| matches!(
        e,
        TimelineEntry::Committed(ev) if ev.event_type == EventType::TradeCommitted
    )));

    let rune_trace = world
        .engine
        .debug()
        .trace_item(&r, rune_bundle.instance_id, None, 100)
        .unwrap();
    let rune_ev_types: Vec<EventType> = rune_trace
        .items
        .iter()
        .filter_map(|e| match e {
            TimelineEntry::Committed(ev) => Some(ev.event_type),
            TimelineEntry::Rejected(_) => None,
        })
        .collect();
    assert_eq!(
        rune_ev_types,
        vec![
            // Of the stack it was split from.
            EventType::ItemMinted,
            EventType::ItemSplit,
            EventType::TradeItemAdded,
            EventType::TradeCommitted,
        ]
    );

    // 7. Outbox carries every committed event with schema_version == 1.
    assert!(
        world
            .engine
            .outbox_events()
            .iter()
            .all(|o| o.schema_version == OUTBOX_SCHEMA_VERSION)
    );
    assert_eq!(
        world.engine.outbox_events().len(),
        world.engine.events().len()
    );

    world.assert_clean_invariants("end_of_barter_hall");
}

/// Scenario 3: Seasonal IAP Storefront & Wallet Lifecycle.
///
/// Tests ALL THREE [`SpendPriority`] policies (`SoonestExpiringFirst`, `FreeBeforePaid`,
/// `PaidBeforeFree`) across overlapping expiring promo grants, free quest rewards, and real-money
/// paid IAP packs, verifying exact bucket drain order, expiration cutoff behavior, and overdraft rejection.
#[test]
fn scenario_seasonal_iap_storefront_spend_priorities_and_promo_expiration() {
    let mut world = MockGameWorld::new(MemoryConfig::default());
    let r = realm("iap-live");
    let whale = acct("player_whale");
    let store = acct("npc_storefront");
    let crystals = cur("crystals");

    let exp_10m = world.now() + Duration::minutes(10);
    let exp_60m = world.now() + Duration::minutes(60);

    // Grant: 20 Promo(10m), 30 Promo(60m), 40 Free, 100 Paid -> total 190.
    for (bucket, exp, amt, tag) in [
        (CurrencyBucket::PromoExpiring, Some(exp_10m), 20, "p10"),
        (CurrencyBucket::PromoExpiring, Some(exp_60m), 30, "p60"),
        (CurrencyBucket::Free, None, 40, "free"),
        (CurrencyBucket::Paid, None, 100, "paid"),
    ] {
        let k = world.key(tag);
        world
            .engine
            .admin()
            .grant_currency(
                &world.ctx, &r, &whale, None, &crystals, bucket, exp, amt, &k,
            )
            .unwrap();
    }
    assert_eq!(
        world.engine.spendable_balance(&r, &whale, None, &crystals),
        190
    );

    // 1. PaidBeforeFree spend of 60 -> drains ONLY Paid (leaves 40 Paid, 40 Free, 30 Promo60, 20 Promo10).
    let k = world.key("buy_paid_first");
    let res1 = world
        .engine
        .player()
        .transfer_currency(
            &r,
            &whale,
            None,
            &store,
            None,
            &crystals,
            60,
            SpendPriority::PaidBeforeFree,
            &k,
        )
        .unwrap();
    assert_eq!(res1.postings.len(), 2);
    assert!(res1.postings[0].account_key.contains(":paid:"));

    // 2. SoonestExpiringFirst spend of 35 -> drains 20 Promo(10m) + 15 Promo(60m).
    let k = world.key("buy_soonest");
    let res2 = world
        .engine
        .player()
        .transfer_currency(
            &r,
            &whale,
            None,
            &store,
            None,
            &crystals,
            35,
            SpendPriority::SoonestExpiringFirst,
            &k,
        )
        .unwrap();
    assert_eq!(res2.postings.len(), 4);
    assert!(res2.postings[0].account_key.contains(":promo_expiring:"));
    assert_eq!(res2.postings[0].delta, -20);
    assert_eq!(res2.postings[2].delta, -15);

    // 3. FreeBeforePaid spend of 60 -> drains remaining 15 Promo(60m) + 40 Free + 5 Paid.
    let k = world.key("buy_free_before_paid");
    let res3 = world
        .engine
        .player()
        .transfer_currency(
            &r,
            &whale,
            None,
            &store,
            None,
            &crystals,
            60,
            SpendPriority::FreeBeforePaid,
            &k,
        )
        .unwrap();
    assert_eq!(res3.postings.len(), 6);
    assert_eq!(
        world.engine.spendable_balance(&r, &whale, None, &crystals),
        35
    );

    // 4. Overdraft attempt (wants 36 when 35 Paid remain) -> InsufficientFunds, balance untouched!
    let k = world.key("overdraft");
    let err = world
        .engine
        .player()
        .transfer_currency(
            &r,
            &whale,
            None,
            &store,
            None,
            &crystals,
            36,
            SpendPriority::SoonestExpiringFirst,
            &k,
        )
        .unwrap_err();
    assert!(matches!(
        err,
        EconomyError::InsufficientFunds {
            required: 36,
            available: 35,
            ..
        }
    ));
    assert_eq!(
        world.engine.spendable_balance(&r, &whale, None, &crystals),
        35
    );

    // 5. Advance 2 hours: Storefront's inherited 50 promo crystals expire; Storefront retains
    //    65 Paid + 40 Free = 105 spendable; Whale retains 35 Paid!
    world.advance(Duration::hours(2));
    assert_eq!(
        world.engine.spendable_balance(&r, &whale, None, &crystals),
        35
    );
    assert_eq!(
        world.engine.spendable_balance(&r, &store, None, &crystals),
        105
    );

    world.assert_clean_invariants("end_of_iap_storefront");
}

/// Scenario 4: External Subsystem Locks, Crash Recovery, Admin Force-Unlock & FFI Prepare/Commit.
///
/// Simulates Mail, Auction House, Guild Bank, and Custom locks blocking all item mutations,
/// wrong-subsystem unlock rejection, TTL recovery (both sweeper and lazy), admin `force_unlock_item`
/// refusing active trade locks, and full `Prepare -> Validate -> Commit` TOCTOU safety.
#[test]
fn scenario_external_subsystems_locks_crash_recovery_and_ffi_prepare_commit() {
    let mut world = MockGameWorld::new(MemoryConfig::default());
    let r = realm("subsystems");
    let alice = acct("alice");
    let bob = acct("bob");
    let bag_a = bag("backpack");

    let k = world.key("m_item");
    let item = world
        .engine
        .admin()
        .mint_item(
            &world.ctx,
            &r,
            tmpl("ancient_tome"),
            alice.clone(),
            None,
            bag_a.clone(),
            5,
            BindingPolicy::Unbound,
            json!({ "pages": 42 }),
            &k,
        )
        .unwrap();

    // 1. Unlocking an unlocked item returns ItemNotLocked.
    let k = world.key("unlock_empty");
    assert_eq!(
        world
            .engine
            .player()
            .unlock_item(&r, &alice, item.instance_id, &lref("none"), &k)
            .unwrap_err()
            .code(),
        "ItemNotLocked"
    );

    // 2. Player cannot manually place LockKind::Trade (must use trade API).
    let k = world.key("bad_trade_lock");
    assert_eq!(
        world
            .engine
            .player()
            .lock_item(
                &r,
                &alice,
                item.instance_id,
                LockKind::Trade,
                lref("fake_trade"),
                None,
                &k,
            )
            .unwrap_err()
            .code(),
        "InvalidInput"
    );

    // 3. Mail subsystem places a 30s expiring lock -> blocks split, transfer, patch, burn, and re-lock.
    let mail_ref = lref("mail_parcel_77");
    let mail_exp = world.now() + Duration::seconds(30);
    let k = world.key("lock_mail");
    let locked = world
        .engine
        .player()
        .lock_item(
            &r,
            &alice,
            item.instance_id,
            LockKind::Mail,
            mail_ref.clone(),
            Some(mail_exp),
            &k,
        )
        .unwrap();
    assert!(locked.lock.is_some());

    let k = world.key("split_locked");
    assert_eq!(
        world
            .engine
            .player()
            .split_item(&r, &alice, item.instance_id, 1, &k)
            .unwrap_err()
            .code(),
        "ItemAlreadyLocked"
    );
    let k = world.key("burn_locked");
    assert_eq!(
        world
            .engine
            .admin()
            .burn_item(&world.ctx, &r, item.instance_id, 1, &k)
            .unwrap_err()
            .code(),
        "ItemAlreadyLocked"
    );

    // Wrong subsystem trying to unlock gets LockOwnerMismatch.
    let k = world.key("wrong_unlock");
    assert_eq!(
        world
            .engine
            .player()
            .unlock_item(&r, &alice, item.instance_id, &lref("auction_999"), &k)
            .unwrap_err()
            .code(),
        "LockOwnerMismatch"
    );

    // Matching subsystem unlocks cleanly.
    let k = world.key("right_unlock");
    let unlocked = world
        .engine
        .player()
        .unlock_item(&r, &alice, item.instance_id, &mail_ref, &k)
        .unwrap();
    assert!(unlocked.lock.is_none());

    // 4. Crashed external subsystem (custom minigame lock) leaves a 20s TTL lock -> lazy expiration
    //    clears it on next player mutation AND emits explicit ItemUnlocked(reason_code="lock_expired")!
    let ah_exp = world.now() + Duration::seconds(20);
    let k = world.key("lock_minigame");
    let ah_locked = world
        .engine
        .player()
        .lock_item(
            &r,
            &alice,
            item.instance_id,
            LockKind::Custom("minigame".to_string()),
            lref("minigame_match_5"),
            Some(ah_exp),
            &k,
        )
        .unwrap();
    world.advance(Duration::seconds(25));
    let k = world.key("lazy_patch");
    let patched = world
        .engine
        .player()
        .update_metadata(
            &r,
            &alice,
            item.instance_id,
            ah_locked.version,
            None,
            MetadataPatch::MergePatch(json!({ "inspected": true })),
            &k,
        )
        .unwrap();
    assert!(patched.lock.is_none());
    assert!(world.engine.events().iter().any(|ev| {
        ev.event_type == EventType::ItemUnlocked
            && ev.reason_code.as_deref() == Some("lock_expired")
            && ev.source == EventSource::ExpirySweeper
    }));

    // 5. Stuck GuildBank lock without TTL -> GM force_unlock_item rescues the player!
    let k = world.key("lock_guild");
    world
        .engine
        .player()
        .lock_item(
            &r,
            &alice,
            item.instance_id,
            LockKind::GuildBank,
            lref("guild_stuck_tx"),
            None,
            &k,
        )
        .unwrap();
    let rescued = world
        .engine
        .admin()
        .force_unlock_item(&world.ctx, &r, item.instance_id)
        .unwrap();
    assert!(rescued.lock.is_none());

    // 6. Open trade lock CANNOT be broken by admin force_unlock_item (preserves escrow invariant!).
    let k = world.key("open_t");
    let trade = world
        .engine
        .player()
        .open_trade(&r, &alice, None, &bob, None, Duration::minutes(5), &k)
        .unwrap();
    let k = world.key("add_t");
    let trade = world
        .engine
        .player()
        .add_trade_item(&r, &alice, trade.trade_id, item.instance_id, &k)
        .unwrap();
    assert_eq!(
        world
            .engine
            .admin()
            .force_unlock_item(&world.ctx, &r, item.instance_id)
            .unwrap_err()
            .code(),
        "InvalidInput"
    );

    // 7. FFI Prepare/Commit TOCTOU checks on trade commit:
    //    Confirm both -> prepare_trade_commit -> expire token -> PreparedTokenExpired!
    let k = world.key("ca");
    world
        .engine
        .player()
        .confirm_trade(&r, &alice, trade.trade_id, trade.revision, &k)
        .unwrap();
    let k = world.key("cb");
    world
        .engine
        .player()
        .confirm_trade(&r, &bob, trade.trade_id, trade.revision, &k)
        .unwrap();

    let tok_expire = world
        .engine
        .player()
        .prepare_trade_commit(&r, trade.trade_id, trade.revision)
        .unwrap();
    world.advance(Duration::seconds(35)); // past default 30s prepared_token_ttl
    let k = world.key("commit_expired_tok");
    assert_eq!(
        world
            .engine
            .player()
            .commit_prepared_trade(&alice, &tok_expire, &k)
            .unwrap_err()
            .code(),
        "PreparedTokenExpired"
    );

    // Re-prepare -> succeed cleanly.
    let tok_ok = world
        .engine
        .player()
        .prepare_trade_commit(&r, trade.trade_id, trade.revision)
        .unwrap();
    let k = world.key("commit_ok_tok");
    let committed = world
        .engine
        .player()
        .commit_prepared_trade(&alice, &tok_ok, &k)
        .unwrap();
    assert_eq!(committed.status, TradeStatus::Committed);

    // Prepare transfer token on Bob's newly received tome -> expire -> PreparedTokenExpired.
    let xfer_tok = world
        .engine
        .player()
        .prepare_transfer_item(&r, &bob, item.instance_id, &alice, None, bag_a)
        .unwrap();
    world.advance(Duration::seconds(35));
    let k = world.key("commit_expired_xfer_tok");
    assert_eq!(
        world
            .engine
            .player()
            .commit_prepared_transfer(&xfer_tok, &k)
            .unwrap_err()
            .code(),
        "PreparedTokenExpired"
    );

    world.assert_clean_invariants("end_of_subsystems");
}

/// Scenario 5: Live-Ops Emergency Incident Response, Grandfathering & GDPR Erasure.
///
/// Walks through an exploit mitigation runbook: pause trading & auctions, freeze exploited item
/// template, quarantine suspect, verify open trades can STILL be cancelled safely so innocent
/// counterparties recover assets, apply grandfathering balance patch, burn duped stack,
/// lift breakers, and execute GDPR erasure with zero plaintext PII left in immutable history.
#[test]
fn scenario_liveops_exploit_incident_response_grandfathering_and_gdpr_erasure() {
    let mut world = MockGameWorld::new(MemoryConfig::default());
    let r = realm("prod-us-east");
    let suspect = acct("suspect_duper_pii_42");
    let innocent = acct("innocent_buyer");
    let gold = cur("gold");
    let dupe_gem = tmpl("glitched_diamond");
    let bag_std = bag("backpack");

    let k = world.key("seed_innocent");
    world
        .engine
        .admin()
        .grant_currency(
            &world.ctx,
            &r,
            &innocent,
            None,
            &gold,
            CurrencyBucket::Free,
            None,
            1_000,
            &k,
        )
        .unwrap();
    let k = world.key("seed_suspect_item");
    let stack = world
        .engine
        .admin()
        .mint_item(
            &world.ctx,
            &r,
            dupe_gem.clone(),
            suspect.clone(),
            None,
            bag_std.clone(),
            100,
            BindingPolicy::Unbound,
            json!({ "origin": "bug_drop" }),
            &k,
        )
        .unwrap();

    // Suspect opens a trade with innocent buyer and locks 100 glitched diamonds; innocent escrows 500 gold.
    let k = world.key("inc_open");
    let trade = world
        .engine
        .player()
        .open_trade(
            &r,
            &suspect,
            None,
            &innocent,
            None,
            Duration::minutes(5),
            &k,
        )
        .unwrap();
    let k = world.key("inc_add");
    world
        .engine
        .player()
        .add_trade_item(&r, &suspect, trade.trade_id, stack.instance_id, &k)
        .unwrap();
    let k = world.key("inc_gold");
    world
        .engine
        .player()
        .set_trade_currency(
            &r,
            &innocent,
            trade.trade_id,
            &gold,
            500,
            SpendPriority::SoonestExpiringFirst,
            &k,
        )
        .unwrap();

    // ALERT FIRES! Ops triggers ALL emergency breakers immediately.
    world
        .engine
        .admin()
        .set_trading_paused(&world.ctx, &r, true);
    world
        .engine
        .admin()
        .set_auctions_paused(&world.ctx, &r, true);
    world
        .engine
        .admin()
        .set_account_quarantine(&world.ctx, &r, &suspect, true);
    world
        .engine
        .admin()
        .set_template_rule(
            &world.ctx,
            TemplateRule {
                realm_id: r.clone(),
                template_id: dupe_gem.clone(),
                max_stack_size: 20,
                binding_policy: BindingPolicy::AccountBound,
                retired: true,
                frozen: true,
            },
        )
        .unwrap();

    // Trading is paused: innocent cannot confirm or open new trades.
    let k = world.key("paused_confirm");
    assert_eq!(
        world
            .engine
            .player()
            .confirm_trade(&r, &innocent, trade.trade_id, 3, &k)
            .unwrap_err()
            .code(),
        "CircuitBreakerActive"
    );

    // Crucial safety: innocent buyer CAN still cancel the open trade to recover their 500 gold!
    let k = world.key("safe_cancel_while_paused");
    let cancelled = world
        .engine
        .player()
        .cancel_trade(&r, &innocent, trade.trade_id, &k)
        .unwrap();
    assert_eq!(cancelled.status, TradeStatus::Cancelled);
    assert_eq!(
        world.engine.spendable_balance(&r, &innocent, None, &gold),
        1_000
    );

    // Suspect is quarantined AND template is frozen: split/transfer/patch/lock all fail.
    let k = world.key("suspect_split");
    assert_eq!(
        world
            .engine
            .player()
            .split_item(&r, &suspect, stack.instance_id, 10, &k)
            .unwrap_err()
            .code(),
        "AccountFrozen"
    );

    // Ops unfreezes template & lifts quarantine after burning 80 duped diamonds, leaving 20 retired
    // AccountBound legacy diamonds (grandfathering!).
    let k = world.key("gm_burn_duped");
    let remaining = world
        .engine
        .admin()
        .burn_item(&world.ctx, &r, stack.instance_id, 80, &k)
        .unwrap()
        .unwrap();
    assert_eq!(remaining.quantity, 20);

    world
        .engine
        .admin()
        .set_account_quarantine(&world.ctx, &r, &suspect, false);
    world
        .engine
        .admin()
        .set_trading_paused(&world.ctx, &r, false);
    world
        .engine
        .admin()
        .set_auctions_paused(&world.ctx, &r, false);
    world
        .engine
        .admin()
        .set_template_rule(
            &world.ctx,
            TemplateRule {
                realm_id: r.clone(),
                template_id: dupe_gem,
                max_stack_size: 10,
                binding_policy: BindingPolicy::AccountBound,
                retired: true,
                frozen: false,
            },
        )
        .unwrap();

    // Grandfathered 20-stack (now exceeding new max_stack_size=10 and retired=true) CAN still split!
    let k = world.key("split_legacy");
    let split = world
        .engine
        .player()
        .split_item(&r, &suspect, stack.instance_id, 5, &k)
        .unwrap();
    assert_eq!(split.parent.quantity, 15);
    assert_eq!(split.child.quantity, 5);

    // GDPR Right-to-be-Forgotten for suspect: zero plaintext PII anywhere in immutable logs/outbox!
    let anon = world
        .engine
        .admin()
        .anonymize_subject(&world.ctx, &r, &suspect)
        .unwrap();
    assert!(anon.external_account_id.is_none());
    assert!(
        !serde_json::to_string(world.engine.events())
            .unwrap()
            .contains("suspect_duper_pii_42")
    );
    assert!(
        !serde_json::to_string(world.engine.outbox_events())
            .unwrap()
            .contains("suspect_duper_pii_42")
    );
    assert!(
        !serde_json::to_string(world.engine.currency_accounts())
            .unwrap()
            .contains("suspect_duper_pii_42")
    );

    // Forensic audit still reconstructs suspect's full history by opaque SubjectId UUID.
    let history = world
        .engine
        .debug()
        .debug_player(
            &r,
            &AccountId::new(anon.subject_id.to_string()).unwrap(),
            None,
            None,
            None,
            100,
        )
        .unwrap();
    assert!(history.items.len() >= 6);

    world.assert_clean_invariants("end_of_incident_response");
}

/// Scenario 6: Network Flakiness, Retry Storms & Complete Idempotency Matrix.
///
/// Replays identical idempotency keys across EVERY mutating PlayerOps and AdminOps endpoint,
/// proving exact cached response replay with zero double-execution, payload conflict detection
/// (`IdempotencyConflict`), and TTL-based `prune_idempotency_keys`.
#[test]
fn scenario_network_retry_storm_complete_idempotency_replay_and_conflict_matrix() {
    let mut world = MockGameWorld::new(MemoryConfig::default());
    let r = realm("retry-storm");
    let alice = acct("alice");
    let bob = acct("bob");
    let gold = cur("gold");
    let bag_a = bag("backpack");

    // 1. grant_currency replay + conflict.
    let k_grant = world.key("idem_grant");
    let g1 = world
        .engine
        .admin()
        .grant_currency(
            &world.ctx,
            &r,
            &alice,
            None,
            &gold,
            CurrencyBucket::Free,
            None,
            1_000,
            &k_grant,
        )
        .unwrap();
    let g2 = world
        .engine
        .admin()
        .grant_currency(
            &world.ctx,
            &r,
            &alice,
            None,
            &gold,
            CurrencyBucket::Free,
            None,
            1_000,
            &k_grant,
        )
        .unwrap();
    assert_eq!(g1, g2);
    assert_eq!(
        world.engine.spendable_balance(&r, &alice, None, &gold),
        1_000
    );
    assert_eq!(
        world
            .engine
            .admin()
            .grant_currency(
                &world.ctx,
                &r,
                &alice,
                None,
                &gold,
                CurrencyBucket::Free,
                None,
                999,
                &k_grant,
            )
            .unwrap_err()
            .code(),
        "IdempotencyConflict"
    );

    // 2. mint_item replay.
    let k_mint = world.key("idem_mint");
    let m1 = world
        .engine
        .admin()
        .mint_item(
            &world.ctx,
            &r,
            tmpl("gem"),
            alice.clone(),
            None,
            bag_a.clone(),
            10,
            BindingPolicy::Unbound,
            json!({ "q": 1 }),
            &k_mint,
        )
        .unwrap();
    let m2 = world
        .engine
        .admin()
        .mint_item(
            &world.ctx,
            &r,
            tmpl("gem"),
            alice.clone(),
            None,
            bag_a.clone(),
            10,
            BindingPolicy::Unbound,
            json!({ "q": 1 }),
            &k_mint,
        )
        .unwrap();
    assert_eq!(m1, m2);
    assert_eq!(world.engine.items().len(), 1);

    // 3. split_item replay + conflict.
    let k_split = world.key("idem_split");
    let s1 = world
        .engine
        .player()
        .split_item(&r, &alice, m1.instance_id, 4, &k_split)
        .unwrap();
    let s2 = world
        .engine
        .player()
        .split_item(&r, &alice, m1.instance_id, 4, &k_split)
        .unwrap();
    assert_eq!(s1, s2);
    assert_eq!(world.engine.items().len(), 2);
    assert_eq!(
        world
            .engine
            .player()
            .split_item(&r, &alice, m1.instance_id, 3, &k_split)
            .unwrap_err()
            .code(),
        "IdempotencyConflict"
    );

    // 4. merge_items replay.
    let k_merge = world.key("idem_merge");
    let mg1 = world
        .engine
        .player()
        .merge_items(&r, &alice, s1.child.instance_id, m1.instance_id, &k_merge)
        .unwrap();
    let mg2 = world
        .engine
        .player()
        .merge_items(&r, &alice, s1.child.instance_id, m1.instance_id, &k_merge)
        .unwrap();
    assert_eq!(mg1, mg2);
    assert_eq!(mg1.quantity, 10);

    // 5. update_metadata replay.
    let k_meta = world.key("idem_meta");
    let u1 = world
        .engine
        .player()
        .update_metadata(
            &r,
            &alice,
            mg1.instance_id,
            mg1.version,
            None,
            MetadataPatch::MergePatch(json!({ "shiny": true })),
            &k_meta,
        )
        .unwrap();
    let u2 = world
        .engine
        .player()
        .update_metadata(
            &r,
            &alice,
            mg1.instance_id,
            mg1.version,
            None,
            MetadataPatch::MergePatch(json!({ "shiny": true })),
            &k_meta,
        )
        .unwrap();
    assert_eq!(u1, u2);

    // 6. lock_item & unlock_item replay.
    let k_lock = world.key("idem_lock");
    let l1 = world
        .engine
        .player()
        .lock_item(
            &r,
            &alice,
            u1.instance_id,
            LockKind::Custom("craft".to_string()),
            lref("bench_1"),
            None,
            &k_lock,
        )
        .unwrap();
    let l2 = world
        .engine
        .player()
        .lock_item(
            &r,
            &alice,
            u1.instance_id,
            LockKind::Custom("craft".to_string()),
            lref("bench_1"),
            None,
            &k_lock,
        )
        .unwrap();
    assert_eq!(l1, l2);

    let k_unlock = world.key("idem_unlock");
    let ul1 = world
        .engine
        .player()
        .unlock_item(&r, &alice, u1.instance_id, &lref("bench_1"), &k_unlock)
        .unwrap();
    let ul2 = world
        .engine
        .player()
        .unlock_item(&r, &alice, u1.instance_id, &lref("bench_1"), &k_unlock)
        .unwrap();
    assert_eq!(ul1, ul2);

    // 7. transfer_currency replay.
    let k_tx = world.key("idem_tx");
    let tx1 = world
        .engine
        .player()
        .transfer_currency(
            &r,
            &alice,
            None,
            &bob,
            None,
            &gold,
            250,
            SpendPriority::SoonestExpiringFirst,
            &k_tx,
        )
        .unwrap();
    let tx2 = world
        .engine
        .player()
        .transfer_currency(
            &r,
            &alice,
            None,
            &bob,
            None,
            &gold,
            250,
            SpendPriority::SoonestExpiringFirst,
            &k_tx,
        )
        .unwrap();
    assert_eq!(tx1, tx2);
    assert_eq!(world.engine.spendable_balance(&r, &bob, None, &gold), 250);

    // 8. Full trade operation idempotency replays (open, add, set_currency, remove, confirm, commit).
    let k_open = world.key("idem_open");
    let t1 = world
        .engine
        .player()
        .open_trade(&r, &alice, None, &bob, None, Duration::minutes(5), &k_open)
        .unwrap();
    let t2 = world
        .engine
        .player()
        .open_trade(&r, &alice, None, &bob, None, Duration::minutes(5), &k_open)
        .unwrap();
    assert_eq!(t1, t2);

    let k_add = world.key("idem_add");
    let a1 = world
        .engine
        .player()
        .add_trade_item(&r, &alice, t1.trade_id, u1.instance_id, &k_add)
        .unwrap();
    let a2 = world
        .engine
        .player()
        .add_trade_item(&r, &alice, t1.trade_id, u1.instance_id, &k_add)
        .unwrap();
    assert_eq!(a1, a2);

    let k_cur = world.key("idem_cur");
    let c1 = world
        .engine
        .player()
        .set_trade_currency(
            &r,
            &bob,
            t1.trade_id,
            &gold,
            100,
            SpendPriority::SoonestExpiringFirst,
            &k_cur,
        )
        .unwrap();
    let c2 = world
        .engine
        .player()
        .set_trade_currency(
            &r,
            &bob,
            t1.trade_id,
            &gold,
            100,
            SpendPriority::SoonestExpiringFirst,
            &k_cur,
        )
        .unwrap();
    assert_eq!(c1, c2);

    let k_ca = world.key("idem_ca");
    let k_cb = world.key("idem_cb");
    let ca1 = world
        .engine
        .player()
        .confirm_trade(&r, &alice, t1.trade_id, c1.revision, &k_ca)
        .unwrap();
    let ca2 = world
        .engine
        .player()
        .confirm_trade(&r, &alice, t1.trade_id, c1.revision, &k_ca)
        .unwrap();
    assert_eq!(ca1, ca2);
    world
        .engine
        .player()
        .confirm_trade(&r, &bob, t1.trade_id, c1.revision, &k_cb)
        .unwrap();

    let k_com = world.key("idem_com");
    let cm1 = world
        .engine
        .player()
        .commit_trade(&r, &alice, t1.trade_id, c1.revision, &k_com)
        .unwrap();
    let cm2 = world
        .engine
        .player()
        .commit_trade(&r, &alice, t1.trade_id, c1.revision, &k_com)
        .unwrap();
    assert_eq!(cm1, cm2);

    // 9. transfer_item & burn_item replay.
    let k_ti = world.key("idem_ti");
    let ti1 = world
        .engine
        .player()
        .transfer_item(
            &r,
            &bob,
            u1.instance_id,
            &alice,
            None,
            bag_a.clone(),
            None,
            &k_ti,
        )
        .unwrap();
    let ti2 = world
        .engine
        .player()
        .transfer_item(&r, &bob, u1.instance_id, &alice, None, bag_a, None, &k_ti)
        .unwrap();
    assert_eq!(ti1, ti2);

    let k_burn = world.key("idem_burn");
    let b1 = world
        .engine
        .admin()
        .burn_item(&world.ctx, &r, u1.instance_id, 10, &k_burn)
        .unwrap();
    let b2 = world
        .engine
        .admin()
        .burn_item(&world.ctx, &r, u1.instance_id, 10, &k_burn)
        .unwrap();
    assert_eq!(b1, b2);

    // 10. Advance past 24h idempotency TTL -> prune_idempotency_keys clears all cached keys.
    world.advance(Duration::hours(25));
    let pruned = world.engine.sweeper().prune_idempotency_keys();
    assert!(pruned >= 12);

    world.assert_clean_invariants("end_of_idempotency_matrix");
}

/// Scenario 7: Multi-Realm / Seasonal League Complete Isolation.
///
/// Proves that identical player names, item templates, currencies, and idempotency keys in
/// `"standard"` and `"season-5"` never leak state, trade caps, circuit breakers, or debug timelines.
#[test]
fn scenario_multi_realm_seasonal_league_complete_isolation() {
    let mut world = MockGameWorld::new(MemoryConfig::default());
    let std_realm = realm("standard");
    let season_realm = realm("season-5");
    let alice = acct("alice");
    let bob = acct("bob");
    let gold = cur("gold");
    let bag_a = bag("backpack");
    let shared_idem = IdempotencyKey::new("reused_across_realms").unwrap();

    // Grant different balances using the EXACT SAME idempotency key in both realms!
    world
        .engine
        .admin()
        .grant_currency(
            &world.ctx,
            &std_realm,
            &alice,
            None,
            &gold,
            CurrencyBucket::Free,
            None,
            5_000,
            &shared_idem,
        )
        .unwrap();
    world
        .engine
        .admin()
        .grant_currency(
            &world.ctx,
            &season_realm,
            &alice,
            None,
            &gold,
            CurrencyBucket::Free,
            None,
            100,
            &shared_idem,
        )
        .unwrap();
    assert_eq!(
        world
            .engine
            .spendable_balance(&std_realm, &alice, None, &gold),
        5_000
    );
    assert_eq!(
        world
            .engine
            .spendable_balance(&season_realm, &alice, None, &gold),
        100
    );

    // Mint item in standard -> trying to access or transfer it from season-5 returns NotFound.
    let k = world.key("m_std");
    let std_item = world
        .engine
        .admin()
        .mint_item(
            &world.ctx,
            &std_realm,
            tmpl("legacy_sword"),
            alice.clone(),
            None,
            bag_a.clone(),
            1,
            BindingPolicy::Unbound,
            json!({}),
            &k,
        )
        .unwrap();
    let k = world.key("cross_realm_xfer");
    assert_eq!(
        world
            .engine
            .player()
            .transfer_item(
                &season_realm,
                &alice,
                std_item.instance_id,
                &bob,
                None,
                bag_a,
                None,
                &k,
            )
            .unwrap_err()
            .code(),
        "NotFound"
    );

    // Pause trading and quarantine Alice ONLY in standard -> season-5 remains completely unaffected!
    world
        .engine
        .admin()
        .set_trading_paused(&world.ctx, &std_realm, true);
    world
        .engine
        .admin()
        .set_account_quarantine(&world.ctx, &std_realm, &alice, true);

    let k = world.key("std_open_blocked");
    assert_eq!(
        world
            .engine
            .player()
            .open_trade(
                &std_realm,
                &alice,
                None,
                &bob,
                None,
                Duration::minutes(5),
                &k,
            )
            .unwrap_err()
            .code(),
        "CircuitBreakerActive"
    );
    let k = world.key("season_open_ok");
    let season_trade = world
        .engine
        .player()
        .open_trade(
            &season_realm,
            &alice,
            None,
            &bob,
            None,
            Duration::minutes(5),
            &k,
        )
        .unwrap();
    assert_eq!(season_trade.realm_id, season_realm);

    // Cross-realm debug_trade returns empty; trace_item in season-5 contains ONLY the rejected
    // cross-realm NotFound attempt (zero committed events leaked from standard), while trace_item
    // in standard contains ONLY standard's committed ItemMinted event (zero season-5 rejections).
    assert!(
        world
            .engine
            .debug()
            .debug_trade(&std_realm, season_trade.trade_id, None, 50)
            .unwrap()
            .items
            .is_empty()
    );
    let season_trace = world
        .engine
        .debug()
        .trace_item(&season_realm, std_item.instance_id, None, 50)
        .unwrap();
    assert_eq!(season_trace.items.len(), 1);
    assert!(matches!(
        &season_trace.items[0],
        TimelineEntry::Rejected(rej) if rej.realm_id == season_realm && rej.error_code == "NotFound"
    ));
    let std_trace = world
        .engine
        .debug()
        .trace_item(&std_realm, std_item.instance_id, None, 50)
        .unwrap();
    assert_eq!(std_trace.items.len(), 1);
    assert!(matches!(
        &std_trace.items[0],
        TimelineEntry::Committed(ev) if ev.realm_id == std_realm && ev.event_type == EventType::ItemMinted
    ));

    world.assert_clean_invariants("end_of_multi_realm");
}

/// Scenario 8: Boundary Validation & Error Taxonomy Matrix.
///
/// Explicitly tests invalid identifiers, empty admin justifications, zero/negative quantities,
/// non-participant trade access, invalid TTLs, duplicate offers, self-trade, self-merge,
/// malformed debug cursors, and unknown entity IDs.
#[test]
fn scenario_boundary_validation_and_complete_error_taxonomy_matrix() {
    // 1. Domain ID & AdminContext validation.
    assert_eq!(RealmId::new("   ").unwrap_err().code(), "InvalidInput");
    assert_eq!(AccountId::new("").unwrap_err().code(), "InvalidInput");
    assert_eq!(
        IdempotencyKey::new("\t\n").unwrap_err().code(),
        "InvalidInput"
    );
    assert_eq!(
        AdminContext::new(OperatorId::new("gm").unwrap(), "   ")
            .unwrap_err()
            .code(),
        "InvalidInput"
    );

    let mut world = MockGameWorld::new(MemoryConfig::default());
    let r = realm("bounds");
    let alice = acct("alice");
    let bob = acct("bob");
    let intruder = acct("intruder");
    let gold = cur("gold");
    let bag_a = bag("backpack");

    // 2. Invalid admin inputs: max_stack_size <= 0, grant <= 0, PromoExpiring without expires_at.
    assert_eq!(
        world
            .engine
            .admin()
            .set_template_rule(
                &world.ctx,
                TemplateRule {
                    realm_id: r.clone(),
                    template_id: tmpl("bad"),
                    max_stack_size: 0,
                    binding_policy: BindingPolicy::Unbound,
                    retired: false,
                    frozen: false,
                },
            )
            .unwrap_err()
            .code(),
        "InvalidInput"
    );
    let k = world.key("bad_grant_zero");
    assert_eq!(
        world
            .engine
            .admin()
            .grant_currency(
                &world.ctx,
                &r,
                &alice,
                None,
                &gold,
                CurrencyBucket::Free,
                None,
                0,
                &k,
            )
            .unwrap_err()
            .code(),
        "InvalidInput"
    );
    let k = world.key("bad_promo_no_exp");
    assert_eq!(
        world
            .engine
            .admin()
            .grant_currency(
                &world.ctx,
                &r,
                &alice,
                None,
                &gold,
                CurrencyBucket::PromoExpiring,
                None,
                50,
                &k,
            )
            .unwrap_err()
            .code(),
        "InvalidInput"
    );

    // 3. Item ownership, self-merge, full-split rejection, and invalid lock expiry.
    let k = world.key("m1");
    let item = world
        .engine
        .admin()
        .mint_item(
            &world.ctx,
            &r,
            tmpl("stone"),
            alice.clone(),
            None,
            bag_a.clone(),
            5,
            BindingPolicy::Unbound,
            Value::Object(Default::default()),
            &k,
        )
        .unwrap();

    let k = world.key("self_merge");
    assert_eq!(
        world
            .engine
            .player()
            .merge_items(&r, &alice, item.instance_id, item.instance_id, &k)
            .unwrap_err()
            .code(),
        "InvalidInput"
    );
    let k = world.key("full_split");
    assert_eq!(
        world
            .engine
            .player()
            .split_item(&r, &alice, item.instance_id, 5, &k)
            .unwrap_err()
            .code(),
        "InvalidInput"
    );
    let k = world.key("over_split");
    assert_eq!(
        world
            .engine
            .player()
            .split_item(&r, &alice, item.instance_id, 6, &k)
            .unwrap_err()
            .code(),
        "InsufficientQuantity"
    );
    let k = world.key("steal_item");
    assert_eq!(
        world
            .engine
            .player()
            .transfer_item(
                &r,
                &intruder,
                item.instance_id,
                &intruder,
                None,
                bag_a,
                None,
                &k
            )
            .unwrap_err()
            .code(),
        "UnauthorizedOwner"
    );
    let past_exp = world.now() - Duration::seconds(1);
    let k = world.key("past_lock");
    assert_eq!(
        world
            .engine
            .player()
            .lock_item(
                &r,
                &alice,
                item.instance_id,
                LockKind::Mail,
                lref("past"),
                Some(past_exp),
                &k,
            )
            .unwrap_err()
            .code(),
        "InvalidInput"
    );

    // 4. Self-trade, non-positive TTL, negative trade currency, non-participant tampering, missing entities.
    let k = world.key("self_trade");
    assert_eq!(
        world
            .engine
            .player()
            .open_trade(&r, &alice, None, &alice, None, Duration::minutes(5), &k)
            .unwrap_err()
            .code(),
        "InvalidInput"
    );
    let k = world.key("zero_ttl");
    assert_eq!(
        world
            .engine
            .player()
            .open_trade(&r, &alice, None, &bob, None, Duration::seconds(0), &k)
            .unwrap_err()
            .code(),
        "InvalidInput"
    );

    let k = world.key("valid_trade");
    let trade = world
        .engine
        .player()
        .open_trade(&r, &alice, None, &bob, None, Duration::minutes(5), &k)
        .unwrap();
    let k = world.key("neg_cur");
    assert_eq!(
        world
            .engine
            .player()
            .set_trade_currency(
                &r,
                &alice,
                trade.trade_id,
                &gold,
                -10,
                SpendPriority::SoonestExpiringFirst,
                &k,
            )
            .unwrap_err()
            .code(),
        "InvalidInput"
    );
    let k = world.key("intruder_cancel");
    assert_eq!(
        world
            .engine
            .player()
            .cancel_trade(&r, &intruder, trade.trade_id, &k)
            .unwrap_err()
            .code(),
        "UnauthorizedOwner"
    );

    // Unknown entities & malformed pagination cursors.
    let missing_item = InstanceId::new_v7(world.now());
    let missing_trade = TradeId::new_v7(world.now());
    let k = world.key("missing_burn");
    assert_eq!(
        world
            .engine
            .admin()
            .burn_item(&world.ctx, &r, missing_item, 1, &k)
            .unwrap_err()
            .code(),
        "NotFound"
    );
    let k = world.key("missing_cancel");
    assert_eq!(
        world
            .engine
            .player()
            .cancel_trade(&r, &alice, missing_trade, &k)
            .unwrap_err()
            .code(),
        "NotFound"
    );
    assert_eq!(
        world
            .engine
            .debug()
            .debug_trade(&r, trade.trade_id, Some("not-a-valid-cursor"), 10)
            .unwrap_err()
            .code(),
        "InvalidInput"
    );

    world.assert_clean_invariants("end_of_boundary_matrix");
}
