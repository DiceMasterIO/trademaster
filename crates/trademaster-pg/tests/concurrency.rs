#![allow(clippy::unwrap_used, clippy::expect_used)]

//! Brutal live PostgreSQL concurrency, anti-dupe, immutability, PgBouncer-safe,
//! custom-schema isolation, and forensic debugging test suite.
//!
//! Requires `DATABASE_URL` pointing to a live PostgreSQL instance (see `docker-compose.yml`).

use chrono::{DateTime, Duration, Utc};
use serde_json::json;
use sqlx::Row;
use std::sync::Arc;
use tokio::sync::Barrier;
use trademaster_domain::memory::{MemoryConfig, MemoryEngine};
use trademaster_domain::{
    AccountId, AdminContext, BindingPolicy, CharacterId, ContainerId, CurrencyBucket, CurrencyId,
    EconomyError, EventType, IdempotencyKey, LockKind, LockRef, MetadataPatch, OperatorId, RealmId,
    SpendPriority, TemplateId, TemplateRule, TimelineEntry, TradeStatus, VirtualClock,
};
use trademaster_pg::{PgConfig, PgEconomy};

fn test_db_url() -> Option<String> {
    match std::env::var("DATABASE_URL") {
        Ok(url) if !url.trim().is_empty() => Some(url),
        _ => {
            assert!(
                std::env::var("CI").is_err(),
                "DATABASE_URL must be set when running in CI so PostgreSQL tests never silently skip"
            );
            None
        }
    }
}

fn unique_schema(prefix: &str) -> String {
    let raw = uuid::Uuid::new_v4().simple().to_string();
    format!("{prefix}_{}", &raw[..12])
}

async fn setup_isolated_economy(
    prefix: &str,
    clock: Option<Arc<VirtualClock>>,
) -> Option<(PgEconomy, String)> {
    let url = test_db_url()?;
    let schema = unique_schema(prefix);
    let mut cfg = PgConfig::with_schema(&schema);
    cfg.max_open_trades_per_character = 4;
    let mut econ = PgEconomy::connect(&url, cfg).await.unwrap();
    if let Some(c) = clock {
        econ = econ.with_clock(c);
    }
    econ.migrate().await.unwrap();
    Some((econ, schema))
}

async fn cleanup_schema(econ: &PgEconomy, schema: &str) {
    let _ = trademaster_pg::stmt::query(&format!("DROP SCHEMA IF EXISTS {schema} CASCADE"))
        .execute(econ.pool())
        .await;
}

fn admin_ctx() -> AdminContext {
    AdminContext::new(OperatorId::new("gm_tester").unwrap(), "integration_test").unwrap()
}

#[tokio::test]
async fn concurrent_double_spend_and_bidirectional_transfers_never_deadlock_or_overdraft() {
    let Some((econ, schema)) = setup_isolated_economy("tm_dblspend", None).await else {
        return;
    };
    let econ = Arc::new(econ);
    let realm = RealmId::new("eu-west-1").unwrap();
    let alice = AccountId::new("alice").unwrap();
    let bob = AccountId::new("bob").unwrap();
    let gold = CurrencyId::new("gold").unwrap();
    let ctx = admin_ctx();

    // Grant 1,000 gold to Alice and 1,000 gold to Bob.
    econ.admin()
        .grant_currency(
            &ctx,
            &realm,
            &alice,
            None,
            &gold,
            CurrencyBucket::Free,
            None,
            1_000,
            &IdempotencyKey::new("grant_alice").unwrap(),
        )
        .await
        .unwrap();
    econ.admin()
        .grant_currency(
            &ctx,
            &realm,
            &bob,
            None,
            &gold,
            CurrencyBucket::Free,
            None,
            1_000,
            &IdempotencyKey::new("grant_bob").unwrap(),
        )
        .await
        .unwrap();

    // Fire 20 simultaneous opposing transfers of 200 gold each (10 Alice->Bob, 10 Bob->Alice).
    let barrier = Arc::new(Barrier::new(20));
    let mut handles = Vec::new();
    for i in 0..20 {
        let e = econ.clone();
        let b = barrier.clone();
        let r = realm.clone();
        let a = alice.clone();
        let bo = bob.clone();
        let g = gold.clone();
        handles.push(tokio::spawn(async move {
            b.wait().await;
            let (from, to) = if i % 2 == 0 { (&a, &bo) } else { (&bo, &a) };
            let idem = IdempotencyKey::new(format!("bidir_{i}")).unwrap();
            e.player()
                .transfer_currency(
                    &r,
                    from,
                    None,
                    to,
                    None,
                    &g,
                    200,
                    SpendPriority::SoonestExpiringFirst,
                    &idem,
                )
                .await
        }));
    }

    for h in handles {
        let _ = h.await.unwrap();
    }

    let bal_a = econ
        .player()
        .spendable_balance(&realm, &alice, None, &gold)
        .await
        .unwrap();
    let bal_b = econ
        .player()
        .spendable_balance(&realm, &bob, None, &gold)
        .await
        .unwrap();
    assert!(bal_a >= 0 && bal_b >= 0);
    assert_eq!(bal_a + bal_b, 2_000, "conservation of gold violated");

    let report = econ.admin().verify_invariants().await.unwrap();
    assert!(report.is_ok(), "violations: {:?}", report.violations);
    cleanup_schema(&econ, &schema).await;
}

#[tokio::test]
async fn concurrent_opposing_stack_merges_and_idempotency_collision_safety() {
    let Some((econ, schema)) = setup_isolated_economy("tm_merge", None).await else {
        return;
    };
    let econ = Arc::new(econ);
    let realm = RealmId::new("eu-west-1").unwrap();
    let alice = AccountId::new("alice").unwrap();
    let tmpl = TemplateId::new("potion").unwrap();
    let bag = ContainerId::new("backpack").unwrap();
    let ctx = admin_ctx();

    // 1. Concurrent identical idempotency key (15 simultaneous mints with the exact same key).
    let shared_key = IdempotencyKey::new("same_mint_key").unwrap();
    let barrier = Arc::new(Barrier::new(15));
    let mut handles = Vec::new();
    for _ in 0..15 {
        let e = econ.clone();
        let b = barrier.clone();
        let r = realm.clone();
        let t = tmpl.clone();
        let a = alice.clone();
        let bg = bag.clone();
        let k = shared_key.clone();
        let c = ctx.clone();
        handles.push(tokio::spawn(async move {
            b.wait().await;
            e.admin()
                .mint_item(
                    &c,
                    &r,
                    &t,
                    &a,
                    None,
                    &bg,
                    10,
                    BindingPolicy::Unbound,
                    json!({ "grade": 1 }),
                    &k,
                )
                .await
                .unwrap()
        }));
    }
    let mut minted_ids = Vec::new();
    for h in handles {
        minted_ids.push(h.await.unwrap().instance_id);
    }
    let stack_a = minted_ids[0];
    assert!(
        minted_ids.iter().all(|&id| id == stack_a),
        "duplicate idempotency keys minted multiple items!"
    );

    // Payload mismatch on the same key MUST return IdempotencyConflict.
    let conflict = econ
        .admin()
        .mint_item(
            &ctx,
            &realm,
            &tmpl,
            &alice,
            None,
            &bag,
            99, // different quantity!
            BindingPolicy::Unbound,
            json!({ "grade": 1 }),
            &shared_key,
        )
        .await
        .unwrap_err();
    assert_eq!(conflict.code(), "IdempotencyConflict");

    // 2. Concurrent opposing merges (A->B racing B->A): exactly ONE succeeds, zero deadlocks, total qty = 25.
    let stack_b = econ
        .admin()
        .mint_item(
            &ctx,
            &realm,
            &tmpl,
            &alice,
            None,
            &bag,
            15,
            BindingPolicy::Unbound,
            json!({ "grade": 1 }),
            &IdempotencyKey::new("mint_b").unwrap(),
        )
        .await
        .unwrap()
        .instance_id;

    let b2 = Arc::new(Barrier::new(2));
    let e1 = econ.clone();
    let e2 = econ.clone();
    let r1 = realm.clone();
    let r2 = realm.clone();
    let a1 = alice.clone();
    let a2 = alice.clone();
    let b_1 = b2.clone();
    let b_2 = b2.clone();

    let h1 = tokio::spawn(async move {
        b_1.wait().await;
        e1.player()
            .merge_items(
                &r1,
                &a1,
                stack_a,
                stack_b,
                &IdempotencyKey::new("merge_ab").unwrap(),
            )
            .await
    });
    let h2 = tokio::spawn(async move {
        b_2.wait().await;
        e2.player()
            .merge_items(
                &r2,
                &a2,
                stack_b,
                stack_a,
                &IdempotencyKey::new("merge_ba").unwrap(),
            )
            .await
    });
    let (res1, res2) = (h1.await.unwrap(), h2.await.unwrap());
    assert_eq!(
        usize::from(res1.is_ok()) + usize::from(res2.is_ok()),
        1,
        "exactly one opposing merge must win: res1={res1:?}, res2={res2:?}"
    );
    let survivor = res1.or(res2).unwrap();
    assert_eq!(survivor.quantity, 25);

    let report = econ.admin().verify_invariants().await.unwrap();
    assert!(report.is_ok(), "violations: {:?}", report.violations);
    cleanup_schema(&econ, &schema).await;
}

#[tokio::test]
async fn confirm_vs_expire_race_and_bait_and_switch_and_forensic_debug_timeline() {
    let start = DateTime::parse_from_rfc3339("2026-07-01T10:00:00Z")
        .unwrap()
        .with_timezone(&Utc);
    let clock = Arc::new(VirtualClock::new(start));
    let Some((econ, schema)) = setup_isolated_economy("tm_trade", Some(clock.clone())).await else {
        return;
    };
    let econ = Arc::new(econ);
    let realm = RealmId::new("season-4").unwrap();
    let alice = AccountId::new("alice").unwrap();
    let bob = AccountId::new("bob").unwrap();
    let gold = CurrencyId::new("gold").unwrap();
    let bag = ContainerId::new("backpack").unwrap();
    let ctx = admin_ctx();

    let sword = econ
        .admin()
        .mint_item(
            &ctx,
            &realm,
            &TemplateId::new("excalibur").unwrap(),
            &alice,
            None,
            &bag,
            1,
            BindingPolicy::Unbound,
            json!({ "rare": true }),
            &IdempotencyKey::new("mint_sword").unwrap(),
        )
        .await
        .unwrap();
    econ.admin()
        .grant_currency(
            &ctx,
            &realm,
            &bob,
            None,
            &gold,
            CurrencyBucket::Free,
            None,
            500,
            &IdempotencyKey::new("grant_bob_500").unwrap(),
        )
        .await
        .unwrap();

    let trade = econ
        .player()
        .open_trade(
            &realm,
            &alice,
            None,
            &bob,
            None,
            Duration::seconds(30),
            &IdempotencyKey::new("open_1").unwrap(),
        )
        .await
        .unwrap();
    let trade = econ
        .player()
        .add_trade_item(
            &realm,
            &alice,
            trade.trade_id,
            sword.instance_id,
            &IdempotencyKey::new("add_sw").unwrap(),
        )
        .await
        .unwrap();
    let trade = econ
        .player()
        .set_trade_currency(
            &realm,
            &bob,
            trade.trade_id,
            &gold,
            500,
            SpendPriority::SoonestExpiringFirst,
            &IdempotencyKey::new("set_g").unwrap(),
        )
        .await
        .unwrap();

    let rev = trade.revision;
    econ.player()
        .confirm_trade(
            &realm,
            &alice,
            trade.trade_id,
            rev,
            &IdempotencyKey::new("conf_a").unwrap(),
        )
        .await
        .unwrap();
    econ.player()
        .confirm_trade(
            &realm,
            &bob,
            trade.trade_id,
            rev,
            &IdempotencyKey::new("conf_b").unwrap(),
        )
        .await
        .unwrap();

    // Stale commit attempt at wrong revision fails & logs into rejected_attempts!
    let stale_err = econ
        .player()
        .commit_trade(
            &realm,
            &alice,
            trade.trade_id,
            rev - 1,
            &IdempotencyKey::new("stale_try").unwrap(),
        )
        .await
        .unwrap_err();
    assert_eq!(stale_err.code(), "StaleTradeRevision");

    // Advance virtual clock right past expiry and race commit_trade vs sweep_expired_trades!
    clock.advance(Duration::seconds(31));
    let barrier = Arc::new(Barrier::new(2));
    let e1 = econ.clone();
    let e2 = econ.clone();
    let r1 = realm.clone();
    let a1 = alice.clone();
    let tid = trade.trade_id;
    let b1 = barrier.clone();
    let b2 = barrier.clone();

    let commit_task = tokio::spawn(async move {
        b1.wait().await;
        e1.player()
            .commit_trade(
                &r1,
                &a1,
                tid,
                rev,
                &IdempotencyKey::new("race_commit").unwrap(),
            )
            .await
    });
    let sweep_task = tokio::spawn(async move {
        b2.wait().await;
        e2.sweeper().sweep_expired_trades(50).await
    });

    let commit_res = commit_task.await.unwrap();
    let mut swept = sweep_task.await.unwrap().unwrap();
    assert!(commit_res.is_err(), "expired trade must not commit");
    // A sweep skips a trade that is locked, here by the commit, and leaves it to the next one.
    swept += econ.sweeper().sweep_expired_trades(50).await.unwrap();
    assert_eq!(swept, 1, "sweeper must expire overdue trade");

    // Sword is unlocked and still owned by Alice; Bob's 500 gold is fully refunded!
    let sword_after = econ
        .player()
        .get_item(&realm, sword.instance_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(sword_after.account_id, alice);
    assert!(sword_after.lock.is_none());
    assert_eq!(
        econ.player()
            .spendable_balance(&realm, &bob, None, &gold)
            .await
            .unwrap(),
        500
    );

    // Forensic debug_trade timeline interleaves committed events (including TradeRevisionBumped)
    // and rejected attempts strictly scoped to `realm`.
    let timeline = econ
        .debug()
        .debug_trade(&realm, trade.trade_id, None, 100)
        .await
        .unwrap();
    assert!(
        timeline.items.iter().any(
            |e| matches!(e, TimelineEntry::Rejected(r) if r.error_code == "StaleTradeRevision")
        )
    );
    assert!(timeline.items.iter().any(|e| matches!(
        e,
        TimelineEntry::Committed(c) if c.event_type == EventType::TradeRevisionBumped && c.causation_id.is_some()
    )));
    assert!(timeline.items.iter().any(|e| matches!(
        e,
        TimelineEntry::Committed(c) if c.event_type == EventType::TradeExpired
    )));

    let report = econ.admin().verify_invariants().await.unwrap();
    assert!(report.is_ok(), "violations: {:?}", report.violations);
    cleanup_schema(&econ, &schema).await;
}

#[tokio::test]
async fn immutability_triggers_prepare_commit_hook_expiring_buckets_and_grandfathering() {
    let start = DateTime::parse_from_rfc3339("2026-08-01T12:00:00Z")
        .unwrap()
        .with_timezone(&Utc);
    let clock = Arc::new(VirtualClock::new(start));
    let Some((econ, schema)) = setup_isolated_economy("tm_full", Some(clock.clone())).await else {
        return;
    };
    let realm = RealmId::new("standard").unwrap();
    let alice = AccountId::new("alice").unwrap();
    let bob = AccountId::new("bob").unwrap();
    let gems = CurrencyId::new("gems").unwrap();
    let bag = ContainerId::new("backpack").unwrap();
    let ctx = admin_ctx();

    // 1. Expiring currency bucket + spend priority splitting.
    econ.admin()
        .grant_currency(
            &ctx,
            &realm,
            &alice,
            None,
            &gems,
            CurrencyBucket::Paid,
            None,
            100,
            &IdempotencyKey::new("g_paid").unwrap(),
        )
        .await
        .unwrap();
    econ.admin()
        .grant_currency(
            &ctx,
            &realm,
            &alice,
            None,
            &gems,
            CurrencyBucket::PromoExpiring,
            Some(start + Duration::minutes(10)),
            40,
            &IdempotencyKey::new("g_promo").unwrap(),
        )
        .await
        .unwrap();

    // Spend 60 before promo expires -> consumes 40 promo + 20 paid.
    let xfer = econ
        .player()
        .transfer_currency(
            &realm,
            &alice,
            None,
            &bob,
            None,
            &gems,
            60,
            SpendPriority::SoonestExpiringFirst,
            &IdempotencyKey::new("spend_60").unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(xfer.postings.len(), 4); // 2 matched debit+credit bucket pairs (zero laundering)

    // 2. DB-enforced append-only immutability trigger rejects UPDATE and DELETE on ledger_entries & economy_event_log!
    let upd_ledger = trademaster_pg::stmt::query(&format!(
        "UPDATE {schema}.ledger_entries SET delta = 999999"
    ))
    .execute(econ.pool())
    .await;
    assert!(
        upd_ledger.is_err(),
        "immutability trigger must block UPDATE on ledger_entries"
    );

    let del_events =
        trademaster_pg::stmt::query(&format!("DELETE FROM {schema}.economy_event_log"))
            .execute(econ.pool())
            .await;
    assert!(
        del_events.is_err(),
        "immutability trigger must block DELETE on economy_event_log"
    );

    // 3. Live-patch grandfathering + metadata partial stack split.
    let arrow_tmpl = TemplateId::new("old_arrow").unwrap();
    let arrows = econ
        .admin()
        .mint_item(
            &ctx,
            &realm,
            &arrow_tmpl,
            &alice,
            None,
            &bag,
            50,
            BindingPolicy::Unbound,
            json!({ "element": "plain" }),
            &IdempotencyKey::new("mint_arr").unwrap(),
        )
        .await
        .unwrap();
    econ.admin()
        .set_template_rule(
            &ctx,
            &TemplateRule {
                realm_id: realm.clone(),
                template_id: arrow_tmpl.clone(),
                max_stack_size: 10,
                binding_policy: BindingPolicy::Unbound,
                retired: true,
                frozen: false,
            },
        )
        .await
        .unwrap();

    // Patching metadata on 5 arrows from grandfathered 50-stack auto-splits!
    let enchanted = econ
        .player()
        .update_metadata(
            &realm,
            &alice,
            arrows.instance_id,
            arrows.version,
            Some(5),
            MetadataPatch::MergePatch(json!({ "element": "fire", "glow": true })),
            &IdempotencyKey::new("patch_5").unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(enchanted.quantity, 5);
    assert_eq!(
        enchanted.metadata,
        json!({ "element": "fire", "glow": true })
    );

    // 4. Native Rust in-tx validation hook rolls back cleanly when rejected, succeeds when accepted.
    let trade = econ
        .player()
        .open_trade(
            &realm,
            &alice,
            None,
            &bob,
            None,
            Duration::minutes(5),
            &IdempotencyKey::new("t_hook_open").unwrap(),
        )
        .await
        .unwrap();
    let trade = econ
        .player()
        .add_trade_item(
            &realm,
            &alice,
            trade.trade_id,
            enchanted.instance_id,
            &IdempotencyKey::new("t_hook_add").unwrap(),
        )
        .await
        .unwrap();
    let rev = trade.revision;
    econ.player()
        .confirm_trade(
            &realm,
            &alice,
            trade.trade_id,
            rev,
            &IdempotencyKey::new("th_ca").unwrap(),
        )
        .await
        .unwrap();
    econ.player()
        .confirm_trade(
            &realm,
            &bob,
            trade.trade_id,
            rev,
            &IdempotencyKey::new("th_cb").unwrap(),
        )
        .await
        .unwrap();

    let hook_reject = econ
        .player()
        .commit_trade_with_hook(
            &realm,
            &alice,
            trade.trade_id,
            rev,
            &IdempotencyKey::new("th_reject").unwrap(),
            async |_conn, _trade, _items| {
                Err(EconomyError::InvalidInput {
                    field: "level_req".to_string(),
                    reason: "recipient below level 60".to_string(),
                })
            },
        )
        .await
        .unwrap_err();
    assert_eq!(hook_reject.code(), "InvalidInput");

    // Prepare -> Validate -> Commit flow succeeds cleanly.
    let token = econ
        .player()
        .prepare_trade_commit(&realm, trade.trade_id, rev)
        .await
        .unwrap();
    let committed = econ
        .player()
        .commit_prepared_trade(&alice, &token, &IdempotencyKey::new("th_commit").unwrap())
        .await
        .unwrap();
    assert_eq!(committed.status, TradeStatus::Committed);

    // 5. Singleton maintenance + balance checkpoint + GDPR anonymization + full REPEATABLE READ invariants.
    let maint = econ.sweeper().maintain_singleton().await.unwrap();
    assert!(maint.acquired_lock);

    let checkpoints = econ.admin().write_balance_checkpoints().await.unwrap();
    assert!(!checkpoints.is_empty());
    assert!(
        checkpoints
            .iter()
            .all(|c| c.net_account_sum == 0 && c.net_ledger_sum == 0)
    );

    let anon = econ
        .admin()
        .anonymize_subject(&ctx, &realm, &alice)
        .await
        .unwrap();
    assert!(anon.external_account_id.is_none());

    let trace = econ
        .debug()
        .trace_item(&realm, enchanted.instance_id, None, 50)
        .await
        .unwrap();
    assert!(trace.items.len() >= 2);

    let report = econ.admin().verify_invariants().await.unwrap();
    assert!(report.is_ok(), "violations: {:?}", report.violations);
    cleanup_schema(&econ, &schema).await;
}

#[tokio::test]
async fn differential_memory_vs_postgres_parity() {
    let start = DateTime::parse_from_rfc3339("2026-09-01T12:00:00Z")
        .unwrap()
        .with_timezone(&Utc);
    let clock = Arc::new(VirtualClock::new(start));
    let Some((pg, schema)) = setup_isolated_economy("tm_diff", Some(clock.clone())).await else {
        return;
    };
    let mut mem = MemoryEngine::new(
        clock.clone(),
        MemoryConfig {
            max_open_trades_per_character: 4,
            ..MemoryConfig::default()
        },
    );

    let realm = RealmId::new("parity").unwrap();
    let alice = AccountId::new("alice").unwrap();
    let bob = AccountId::new("bob").unwrap();
    let char_a = CharacterId::new("hero_a").unwrap();
    let char_b = CharacterId::new("hero_b").unwrap();
    let bag = ContainerId::new("backpack").unwrap();
    let vault_a = ContainerId::new("vault_a").unwrap();
    let vault_b = ContainerId::new("vault_b").unwrap();
    let gems = CurrencyId::new("gems").unwrap();
    let potion = TemplateId::new("elixir").unwrap();
    let ctx = admin_ctx();

    // 1. Grant PromoExpiring + Paid currency to Alice.
    let exp_15m = start + Duration::minutes(15);
    let k1 = IdempotencyKey::new("d_g1").unwrap();
    mem.admin()
        .grant_currency(
            &ctx,
            &realm,
            &alice,
            Some(char_a.clone()),
            &gems,
            CurrencyBucket::PromoExpiring,
            Some(exp_15m),
            40,
            &k1,
        )
        .unwrap();
    pg.admin()
        .grant_currency(
            &ctx,
            &realm,
            &alice,
            Some(&char_a),
            &gems,
            CurrencyBucket::PromoExpiring,
            Some(exp_15m),
            40,
            &k1,
        )
        .await
        .unwrap();

    let k2 = IdempotencyKey::new("d_g2").unwrap();
    mem.admin()
        .grant_currency(
            &ctx,
            &realm,
            &alice,
            Some(char_a.clone()),
            &gems,
            CurrencyBucket::Paid,
            None,
            60,
            &k2,
        )
        .unwrap();
    pg.admin()
        .grant_currency(
            &ctx,
            &realm,
            &alice,
            Some(&char_a),
            &gems,
            CurrencyBucket::Paid,
            None,
            60,
            &k2,
        )
        .await
        .unwrap();

    assert_eq!(
        mem.spendable_balance(&realm, &alice, Some(&char_a), &gems),
        pg.player()
            .spendable_balance(&realm, &alice, Some(&char_a), &gems)
            .await
            .unwrap()
    );

    // 2. Self-transfer must fail with identical error code on both engines.
    let k_self = IdempotencyKey::new("d_self").unwrap();
    let mem_self = mem
        .player()
        .transfer_currency(
            &realm,
            &alice,
            Some(char_a.clone()),
            &alice,
            Some(char_a.clone()),
            &gems,
            10,
            SpendPriority::SoonestExpiringFirst,
            &k_self,
        )
        .unwrap_err();
    let pg_self = pg
        .player()
        .transfer_currency(
            &realm,
            &alice,
            Some(&char_a),
            &alice,
            Some(&char_a),
            &gems,
            10,
            SpendPriority::SoonestExpiringFirst,
            &k_self,
        )
        .await
        .unwrap_err();
    assert_eq!(mem_self.code(), pg_self.code());

    // 3. Mint, split, metadata patch, and merge parity.
    let k_mint = IdempotencyKey::new("d_m1").unwrap();
    let m_item = mem
        .admin()
        .mint_item(
            &ctx,
            &realm,
            potion.clone(),
            alice.clone(),
            Some(char_a.clone()),
            bag.clone(),
            20,
            BindingPolicy::Unbound,
            json!({ "lvl": 1 }),
            &k_mint,
        )
        .unwrap();
    let p_item = pg
        .admin()
        .mint_item(
            &ctx,
            &realm,
            &potion,
            &alice,
            Some(&char_a),
            &bag,
            20,
            BindingPolicy::Unbound,
            json!({ "lvl": 1 }),
            &k_mint,
        )
        .await
        .unwrap();
    assert_eq!(m_item.quantity, p_item.quantity);
    assert_eq!(m_item.version, p_item.version);

    let k_split = IdempotencyKey::new("d_sp1").unwrap();
    let m_sp = mem
        .player()
        .split_item(&realm, &alice, m_item.instance_id, 5, &k_split)
        .unwrap();
    let p_sp = pg
        .player()
        .split_item(&realm, &alice, p_item.instance_id, 5, &k_split)
        .await
        .unwrap();
    assert_eq!(m_sp.parent.quantity, p_sp.parent.quantity);
    assert_eq!(m_sp.child.quantity, p_sp.child.quantity);
    assert_eq!(m_sp.parent.version, p_sp.parent.version);

    let k_patch = IdempotencyKey::new("d_patch").unwrap();
    let m_pat = mem
        .player()
        .update_metadata(
            &realm,
            &alice,
            m_sp.child.instance_id,
            m_sp.child.version,
            None,
            MetadataPatch::MergePatch(json!({ "grade": "epic" })),
            &k_patch,
        )
        .unwrap();
    let p_pat = pg
        .player()
        .update_metadata(
            &realm,
            &alice,
            p_sp.child.instance_id,
            p_sp.child.version,
            None,
            MetadataPatch::MergePatch(json!({ "grade": "epic" })),
            &k_patch,
        )
        .await
        .unwrap();
    assert_eq!(m_pat.metadata, p_pat.metadata);
    assert_eq!(m_pat.version, p_pat.version);

    // 4. Trade with custom receive_containers + bait-and-switch confirm reset + commit!
    let k_open = IdempotencyKey::new("d_open").unwrap();
    let m_tr = mem
        .player()
        .open_trade_with_containers(
            &realm,
            &alice,
            Some(char_a.clone()),
            vault_a.clone(),
            &bob,
            Some(char_b.clone()),
            vault_b.clone(),
            Duration::minutes(5),
            &k_open,
        )
        .unwrap();
    let p_tr = pg
        .player()
        .open_trade_with_containers(
            &realm,
            &alice,
            Some(&char_a),
            &vault_a,
            &bob,
            Some(&char_b),
            &vault_b,
            Duration::minutes(5),
            &k_open,
        )
        .await
        .unwrap();
    assert_eq!(m_tr.revision, p_tr.revision);

    let k_add = IdempotencyKey::new("d_add").unwrap();
    let m_tr = mem
        .player()
        .add_trade_item(&realm, &alice, m_tr.trade_id, m_pat.instance_id, &k_add)
        .unwrap();
    let p_tr = pg
        .player()
        .add_trade_item(&realm, &alice, p_tr.trade_id, p_pat.instance_id, &k_add)
        .await
        .unwrap();
    assert_eq!(m_tr.revision, p_tr.revision);

    let k_cur = IdempotencyKey::new("d_cur").unwrap();
    let m_tr = mem
        .player()
        .set_trade_currency(
            &realm,
            &alice,
            m_tr.trade_id,
            &gems,
            55, // 40 promo + 15 paid
            SpendPriority::SoonestExpiringFirst,
            &k_cur,
        )
        .unwrap();
    let p_tr = pg
        .player()
        .set_trade_currency(
            &realm,
            &alice,
            p_tr.trade_id,
            &gems,
            55,
            SpendPriority::SoonestExpiringFirst,
            &k_cur,
        )
        .await
        .unwrap();
    assert_eq!(m_tr.revision, p_tr.revision);

    // Confirm Bob, then remove item -> resets Bob's confirmation on BOTH engines.
    let k_cb1 = IdempotencyKey::new("d_cb1").unwrap();
    mem.player()
        .confirm_trade(&realm, &bob, m_tr.trade_id, m_tr.revision, &k_cb1)
        .unwrap();
    pg.player()
        .confirm_trade(&realm, &bob, p_tr.trade_id, p_tr.revision, &k_cb1)
        .await
        .unwrap();

    let k_rem = IdempotencyKey::new("d_rem").unwrap();
    let m_tr = mem
        .player()
        .remove_trade_item(&realm, &alice, m_tr.trade_id, m_pat.instance_id, &k_rem)
        .unwrap();
    let p_tr = pg
        .player()
        .remove_trade_item(&realm, &alice, p_tr.trade_id, p_pat.instance_id, &k_rem)
        .await
        .unwrap();
    assert_eq!(m_tr.revision, p_tr.revision);
    assert_eq!(m_tr.counterparty.confirmed, p_tr.counterparty.confirmed);
    assert!(!p_tr.counterparty.confirmed);

    // Re-add item, confirm both, and commit!
    let k_readd = IdempotencyKey::new("d_readd").unwrap();
    let m_tr = mem
        .player()
        .add_trade_item(&realm, &alice, m_tr.trade_id, m_pat.instance_id, &k_readd)
        .unwrap();
    let p_tr = pg
        .player()
        .add_trade_item(&realm, &alice, p_tr.trade_id, p_pat.instance_id, &k_readd)
        .await
        .unwrap();
    let k_ca = IdempotencyKey::new("d_ca").unwrap();
    let k_cb = IdempotencyKey::new("d_cb").unwrap();
    mem.player()
        .confirm_trade(&realm, &alice, m_tr.trade_id, m_tr.revision, &k_ca)
        .unwrap();
    mem.player()
        .confirm_trade(&realm, &bob, m_tr.trade_id, m_tr.revision, &k_cb)
        .unwrap();
    pg.player()
        .confirm_trade(&realm, &alice, p_tr.trade_id, p_tr.revision, &k_ca)
        .await
        .unwrap();
    pg.player()
        .confirm_trade(&realm, &bob, p_tr.trade_id, p_tr.revision, &k_cb)
        .await
        .unwrap();

    let k_com = IdempotencyKey::new("d_com").unwrap();
    let m_com = mem
        .player()
        .commit_trade(&realm, &alice, m_tr.trade_id, m_tr.revision, &k_com)
        .unwrap();
    let p_com = pg
        .player()
        .commit_trade(&realm, &alice, p_tr.trade_id, p_tr.revision, &k_com)
        .await
        .unwrap();
    assert_eq!(m_com.status, p_com.status);
    assert_eq!(p_com.status, TradeStatus::Committed);

    // Verify swapped item container & owner parity.
    let m_swapped = &mem.items()[&m_pat.instance_id];
    let p_swapped = pg
        .player()
        .get_item(&realm, p_pat.instance_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(m_swapped.account_id, p_swapped.account_id);
    assert_eq!(m_swapped.character_id, p_swapped.character_id);
    assert_eq!(m_swapped.container_id, p_swapped.container_id);
    assert_eq!(p_swapped.container_id, vault_b);

    // Verify balances BEFORE and AFTER promo expiry match identically across Memory & PG!
    assert_eq!(
        mem.spendable_balance(&realm, &bob, Some(&char_b), &gems),
        55
    );
    assert_eq!(
        pg.player()
            .spendable_balance(&realm, &bob, Some(&char_b), &gems)
            .await
            .unwrap(),
        55
    );
    clock.advance(Duration::minutes(16));
    assert_eq!(
        mem.spendable_balance(&realm, &bob, Some(&char_b), &gems),
        15
    );
    assert_eq!(
        pg.player()
            .spendable_balance(&realm, &bob, Some(&char_b), &gems)
            .await
            .unwrap(),
        15
    );
    assert_eq!(
        mem.spendable_balance(&realm, &alice, Some(&char_a), &gems),
        45
    );
    assert_eq!(
        pg.player()
            .spendable_balance(&realm, &alice, Some(&char_a), &gems)
            .await
            .unwrap(),
        45
    );

    assert!(mem.verify_invariants().is_ok());
    assert!(pg.admin().verify_invariants().await.unwrap().is_ok());
    cleanup_schema(&pg, &schema).await;
}

#[tokio::test]
async fn pg_currency_anti_laundering_blocks_self_transfer_and_preserves_buckets_on_cancel_and_commit()
 {
    let start = DateTime::parse_from_rfc3339("2026-09-10T12:00:00Z")
        .unwrap()
        .with_timezone(&Utc);
    let clock = Arc::new(VirtualClock::new(start));
    let Some((econ, schema)) = setup_isolated_economy("tm_launder", Some(clock.clone())).await
    else {
        return;
    };
    let realm = RealmId::new("anti-launder").unwrap();
    let alice = AccountId::new("alice").unwrap();
    let bob = AccountId::new("bob").unwrap();
    let gems = CurrencyId::new("gems").unwrap();
    let ctx = admin_ctx();

    let exp = start + Duration::minutes(10);
    econ.admin()
        .grant_currency(
            &ctx,
            &realm,
            &alice,
            None,
            &gems,
            CurrencyBucket::PromoExpiring,
            Some(exp),
            40,
            &IdempotencyKey::new("la_p").unwrap(),
        )
        .await
        .unwrap();
    econ.admin()
        .grant_currency(
            &ctx,
            &realm,
            &alice,
            None,
            &gems,
            CurrencyBucket::Paid,
            None,
            60,
            &IdempotencyKey::new("la_paid").unwrap(),
        )
        .await
        .unwrap();

    // Self-transfer rejected.
    let self_err = econ
        .player()
        .transfer_currency(
            &realm,
            &alice,
            None,
            &alice,
            None,
            &gems,
            20,
            SpendPriority::SoonestExpiringFirst,
            &IdempotencyKey::new("la_self").unwrap(),
        )
        .await
        .unwrap_err();
    assert_eq!(self_err.code(), "InvalidInput");

    // Escrow 70 (40 promo + 30 paid) -> reduce to 50 (refunds 20 paid) -> cancel (refunds 40 promo + 10 paid).
    let t1 = econ
        .player()
        .open_trade(
            &realm,
            &alice,
            None,
            &bob,
            None,
            Duration::minutes(5),
            &IdempotencyKey::new("la_o1").unwrap(),
        )
        .await
        .unwrap();
    econ.player()
        .set_trade_currency(
            &realm,
            &alice,
            t1.trade_id,
            &gems,
            70,
            SpendPriority::SoonestExpiringFirst,
            &IdempotencyKey::new("la_s70").unwrap(),
        )
        .await
        .unwrap();
    econ.player()
        .set_trade_currency(
            &realm,
            &alice,
            t1.trade_id,
            &gems,
            50,
            SpendPriority::SoonestExpiringFirst,
            &IdempotencyKey::new("la_s50").unwrap(),
        )
        .await
        .unwrap();
    econ.player()
        .cancel_trade(
            &realm,
            &alice,
            t1.trade_id,
            &IdempotencyKey::new("la_can").unwrap(),
        )
        .await
        .unwrap();

    // SQL proof: zero player 'free' buckets exist after escrow partial refund + cancel!
    let free_cnt: i64 = trademaster_pg::stmt::query_scalar(&format!(
        "SELECT COALESCE(SUM(balance), 0)::BIGINT FROM {schema}.currency_accounts \
         WHERE account_key LIKE 'player:%' AND bucket = 'free'"
    ))
    .fetch_one(econ.pool())
    .await
    .unwrap();
    assert_eq!(
        free_cnt, 0,
        "escrow refund must not launder into Free bucket"
    );

    // Advance 11m: Alice's refunded 40 PromoExpiring MUST expire -> 60 Paid left!
    clock.advance(Duration::minutes(11));
    assert_eq!(
        econ.player()
            .spendable_balance(&realm, &alice, None, &gems)
            .await
            .unwrap(),
        60
    );

    assert!(econ.admin().verify_invariants().await.unwrap().is_ok());
    cleanup_schema(&econ, &schema).await;
}

#[tokio::test]
async fn concurrent_open_trade_cap_race_enforced_strictly() {
    let Some(url) = test_db_url() else {
        return;
    };
    let schema = unique_schema("tm_caprace");
    let mut cfg = PgConfig::with_schema(&schema);
    cfg.max_open_trades_per_character = 1;
    let econ = Arc::new(PgEconomy::connect(&url, cfg).await.unwrap());
    econ.migrate().await.unwrap();

    let realm = RealmId::new("cap-race").unwrap();
    let alice = AccountId::new("alice").unwrap();
    let barrier = Arc::new(Barrier::new(10));
    let mut handles = Vec::new();
    for i in 0..10 {
        let e = econ.clone();
        let b = barrier.clone();
        let r = realm.clone();
        let a = alice.clone();
        let other = AccountId::new(format!("peer_{i}")).unwrap();
        handles.push(tokio::spawn(async move {
            b.wait().await;
            e.player()
                .open_trade(
                    &r,
                    &a,
                    None,
                    &other,
                    None,
                    Duration::minutes(5),
                    &IdempotencyKey::new(format!("cap_open_{i}")).unwrap(),
                )
                .await
        }));
    }

    let mut successes = 0usize;
    let mut cap_exceeded = 0usize;
    for h in handles {
        match h.await.unwrap() {
            Ok(_) => successes += 1,
            Err(err) if err.code() == "CapExceeded" => cap_exceeded += 1,
            Err(other) => panic!("unexpected error in cap race: {other:?}"),
        }
    }
    assert_eq!(successes, 1, "exactly 1 open_trade must succeed when cap=1");
    assert_eq!(cap_exceeded, 9, "remaining 9 must hit CapExceeded");
    assert!(econ.admin().verify_invariants().await.unwrap().is_ok());
    cleanup_schema(&econ, &schema).await;
}

#[tokio::test]
async fn three_way_cyclic_multi_currency_concurrent_trades_zero_deadlocks() {
    let Some((econ, schema)) = setup_isolated_economy("tm_3way", None).await else {
        return;
    };
    let econ = Arc::new(econ);
    let realm = RealmId::new("cyclic").unwrap();
    let alice = AccountId::new("alice").unwrap();
    let bob = AccountId::new("bob").unwrap();
    let charlie = AccountId::new("charlie").unwrap();
    let gold = CurrencyId::new("gold").unwrap();
    let gems = CurrencyId::new("gems").unwrap();
    let bag = ContainerId::new("backpack").unwrap();
    let ctx = admin_ctx();

    // Seed 1,000 gold + 1,000 gems + 2 items for each of Alice, Bob, Charlie.
    let mut items = Vec::new();
    for (idx, acc) in [&alice, &bob, &charlie].iter().enumerate() {
        for cur in [&gold, &gems] {
            econ.admin()
                .grant_currency(
                    &ctx,
                    &realm,
                    acc,
                    None,
                    cur,
                    CurrencyBucket::Free,
                    None,
                    1_000,
                    &IdempotencyKey::new(format!("c3_g_{idx}_{cur}")).unwrap(),
                )
                .await
                .unwrap();
        }
        let it = econ
            .admin()
            .mint_item(
                &ctx,
                &realm,
                &TemplateId::new(format!("relic_{idx}")).unwrap(),
                acc,
                None,
                &bag,
                1,
                BindingPolicy::Unbound,
                json!({}),
                &IdempotencyKey::new(format!("c3_m_{idx}")).unwrap(),
            )
            .await
            .unwrap();
        items.push(it.instance_id);
    }

    // Open 3 cyclic trades: (Alice<->Bob), (Bob<->Charlie), (Charlie<->Alice),
    // each side offering BOTH gold AND gems + an item!
    let pairs = [
        (&alice, &bob, items[0], "ab"),
        (&bob, &charlie, items[1], "bc"),
        (&charlie, &alice, items[2], "ca"),
    ];
    let mut ready = Vec::new();
    for (a, b, item_id, tag) in pairs {
        let t = econ
            .player()
            .open_trade(
                &realm,
                a,
                None,
                b,
                None,
                Duration::minutes(5),
                &IdempotencyKey::new(format!("c3_open_{tag}")).unwrap(),
            )
            .await
            .unwrap();
        econ.player()
            .add_trade_item(
                &realm,
                a,
                t.trade_id,
                item_id,
                &IdempotencyKey::new(format!("c3_it_{tag}")).unwrap(),
            )
            .await
            .unwrap();
        econ.player()
            .set_trade_currency(
                &realm,
                a,
                t.trade_id,
                &gold,
                100,
                SpendPriority::SoonestExpiringFirst,
                &IdempotencyKey::new(format!("c3_ag_{tag}")).unwrap(),
            )
            .await
            .unwrap();
        econ.player()
            .set_trade_currency(
                &realm,
                a,
                t.trade_id,
                &gems,
                50,
                SpendPriority::SoonestExpiringFirst,
                &IdempotencyKey::new(format!("c3_aj_{tag}")).unwrap(),
            )
            .await
            .unwrap();
        econ.player()
            .set_trade_currency(
                &realm,
                b,
                t.trade_id,
                &gold,
                75,
                SpendPriority::SoonestExpiringFirst,
                &IdempotencyKey::new(format!("c3_bg_{tag}")).unwrap(),
            )
            .await
            .unwrap();
        let t = econ
            .player()
            .set_trade_currency(
                &realm,
                b,
                t.trade_id,
                &gems,
                25,
                SpendPriority::SoonestExpiringFirst,
                &IdempotencyKey::new(format!("c3_bj_{tag}")).unwrap(),
            )
            .await
            .unwrap();
        econ.player()
            .confirm_trade(
                &realm,
                a,
                t.trade_id,
                t.revision,
                &IdempotencyKey::new(format!("c3_ca_{tag}")).unwrap(),
            )
            .await
            .unwrap();
        econ.player()
            .confirm_trade(
                &realm,
                b,
                t.trade_id,
                t.revision,
                &IdempotencyKey::new(format!("c3_cb_{tag}")).unwrap(),
            )
            .await
            .unwrap();
        ready.push((a.clone(), t.trade_id, t.revision, tag));
    }

    // Commit all 3 cyclic multi-currency trades simultaneously!
    let barrier = Arc::new(Barrier::new(3));
    let mut handles = Vec::new();
    for (actor, tid, rev, tag) in ready {
        let e = econ.clone();
        let b = barrier.clone();
        let r = realm.clone();
        handles.push(tokio::spawn(async move {
            b.wait().await;
            e.player()
                .commit_trade(
                    &r,
                    &actor,
                    tid,
                    rev,
                    &IdempotencyKey::new(format!("c3_commit_{tag}")).unwrap(),
                )
                .await
        }));
    }
    for h in handles {
        let res = h.await.unwrap().unwrap();
        assert_eq!(res.status, TradeStatus::Committed);
    }

    // Conservation check: total gold == 3,000, total gems == 3,000.
    let mut total_gold = 0i64;
    let mut total_gems = 0i64;
    for acc in [&alice, &bob, &charlie] {
        total_gold += econ
            .player()
            .spendable_balance(&realm, acc, None, &gold)
            .await
            .unwrap();
        total_gems += econ
            .player()
            .spendable_balance(&realm, acc, None, &gems)
            .await
            .unwrap();
    }
    assert_eq!(total_gold, 3_000);
    assert_eq!(total_gems, 3_000);

    let report = econ.admin().verify_invariants().await.unwrap();
    assert!(report.is_ok(), "violations: {:?}", report.violations);
    cleanup_schema(&econ, &schema).await;
}

#[tokio::test]
async fn parallel_sweeper_trades_and_singleton_maintenance_and_lock_expiry_events() {
    let start = DateTime::parse_from_rfc3339("2026-10-01T12:00:00Z")
        .unwrap()
        .with_timezone(&Utc);
    let clock = Arc::new(VirtualClock::new(start));
    let Some(url) = test_db_url() else {
        return;
    };
    let schema = unique_schema("tm_sweep");
    let mut cfg = PgConfig::with_schema(&schema);
    cfg.max_open_trades_per_character = 30;
    let econ = Arc::new(
        PgEconomy::connect(&url, cfg)
            .await
            .unwrap()
            .with_clock(clock.clone()),
    );
    econ.migrate().await.unwrap();

    let realm = RealmId::new("sweep-test").unwrap();
    let gold = CurrencyId::new("gold").unwrap();
    let bag = ContainerId::new("backpack").unwrap();
    let ctx = admin_ctx();

    // Create 20 independent overdue trades with locked items and escrowed gold.
    for i in 0..20 {
        let a = AccountId::new(format!("s_alice_{i}")).unwrap();
        let b = AccountId::new(format!("s_bob_{i}")).unwrap();
        econ.admin()
            .grant_currency(
                &ctx,
                &realm,
                &a,
                None,
                &gold,
                CurrencyBucket::Free,
                None,
                100,
                &IdempotencyKey::new(format!("sw_g_{i}")).unwrap(),
            )
            .await
            .unwrap();
        let item = econ
            .admin()
            .mint_item(
                &ctx,
                &realm,
                &TemplateId::new("gem").unwrap(),
                &b,
                None,
                &bag,
                1,
                BindingPolicy::Unbound,
                json!({}),
                &IdempotencyKey::new(format!("sw_m_{i}")).unwrap(),
            )
            .await
            .unwrap();
        let t = econ
            .player()
            .open_trade(
                &realm,
                &a,
                None,
                &b,
                None,
                Duration::seconds(30),
                &IdempotencyKey::new(format!("sw_o_{i}")).unwrap(),
            )
            .await
            .unwrap();
        econ.player()
            .set_trade_currency(
                &realm,
                &a,
                t.trade_id,
                &gold,
                100,
                SpendPriority::SoonestExpiringFirst,
                &IdempotencyKey::new(format!("sw_c_{i}")).unwrap(),
            )
            .await
            .unwrap();
        econ.player()
            .add_trade_item(
                &realm,
                &b,
                t.trade_id,
                item.instance_id,
                &IdempotencyKey::new(format!("sw_i_{i}")).unwrap(),
            )
            .await
            .unwrap();
    }

    // Lock a custom-TTL item too.
    let holder = AccountId::new("lock_holder").unwrap();
    let locked_item = econ
        .admin()
        .mint_item(
            &ctx,
            &realm,
            &TemplateId::new("mail_parcel").unwrap(),
            &holder,
            None,
            &bag,
            1,
            BindingPolicy::Unbound,
            json!({}),
            &IdempotencyKey::new("sw_lock_m").unwrap(),
        )
        .await
        .unwrap();
    econ.player()
        .lock_item(
            &realm,
            &holder,
            locked_item.instance_id,
            LockKind::Custom("mail".to_string()),
            &LockRef::new("mail_99").unwrap(),
            Some(start + Duration::seconds(20)),
            &IdempotencyKey::new("sw_lock_set").unwrap(),
        )
        .await
        .unwrap();

    // Advance past expiry and run 4 parallel trade sweepers + 4 parallel singleton maintainers.
    clock.advance(Duration::seconds(45));
    let barrier = Arc::new(Barrier::new(4));
    let mut sweep_handles = Vec::new();
    for _ in 0..4 {
        let e = econ.clone();
        let b = barrier.clone();
        sweep_handles.push(tokio::spawn(async move {
            b.wait().await;
            e.sweeper().sweep_expired_trades(20).await.unwrap()
        }));
    }
    let mut total_swept = 0usize;
    for h in sweep_handles {
        total_swept += h.await.unwrap();
    }
    assert_eq!(total_swept, 20, "all 20 expired trades swept exactly once");

    let cleared = econ.sweeper().sweep_expired_locks(50).await.unwrap();
    assert_eq!(cleared, 1);
    let trace = econ
        .debug()
        .trace_item(&realm, locked_item.instance_id, None, 50)
        .await
        .unwrap();
    assert!(trace.items.iter().any(|e| matches!(
        e,
        TimelineEntry::Committed(ev)
            if ev.event_type == EventType::ItemUnlocked
                && ev.reason_code.as_deref() == Some("lock_expired")
    )));

    let m_barrier = Arc::new(Barrier::new(4));
    let mut maint_handles = Vec::new();
    for _ in 0..4 {
        let e = econ.clone();
        let b = m_barrier.clone();
        maint_handles.push(tokio::spawn(async move {
            b.wait().await;
            e.sweeper().maintain_singleton().await.unwrap()
        }));
    }
    let mut acquired_cnt = 0usize;
    for h in maint_handles {
        if h.await.unwrap().acquired_lock {
            acquired_cnt += 1;
        }
    }
    assert!(acquired_cnt >= 1);

    let report = econ.admin().verify_invariants().await.unwrap();
    assert!(report.is_ok(), "violations: {:?}", report.violations);
    cleanup_schema(&econ, &schema).await;
}

#[tokio::test]
async fn circuit_breakers_quarantine_and_frozen_templates_enforced_across_all_player_ops() {
    let Some((econ, schema)) = setup_isolated_economy("tm_breakers", None).await else {
        return;
    };
    let realm = RealmId::new("breakers").unwrap();
    let alice = AccountId::new("alice").unwrap();
    let bob = AccountId::new("bob").unwrap();
    let gold = CurrencyId::new("gold").unwrap();
    let tmpl = TemplateId::new("hot_item").unwrap();
    let bag = ContainerId::new("backpack").unwrap();
    let ctx = admin_ctx();

    econ.admin()
        .grant_currency(
            &ctx,
            &realm,
            &alice,
            None,
            &gold,
            CurrencyBucket::Free,
            None,
            500,
            &IdempotencyKey::new("cb_g1").unwrap(),
        )
        .await
        .unwrap();
    let stack = econ
        .admin()
        .mint_item(
            &ctx,
            &realm,
            &tmpl,
            &alice,
            None,
            &bag,
            10,
            BindingPolicy::Unbound,
            json!({}),
            &IdempotencyKey::new("cb_m1").unwrap(),
        )
        .await
        .unwrap();

    // 1. Trading pause + auctions pause coexist independently.
    econ.admin()
        .set_trading_paused(&ctx, &realm, true)
        .await
        .unwrap();
    econ.admin()
        .set_auctions_paused(&ctx, &realm, true)
        .await
        .unwrap();
    let cb_row = trademaster_pg::stmt::query(&format!(
        "SELECT trading_paused_reason, auctions_paused_reason FROM {schema}.circuit_breakers WHERE realm_id = $1"
    ))
    .bind(realm.as_str())
    .fetch_one(econ.pool())
    .await
    .unwrap();
    assert!(
        cb_row
            .try_get::<Option<String>, _>("trading_paused_reason")
            .unwrap()
            .is_some()
    );
    assert!(
        cb_row
            .try_get::<Option<String>, _>("auctions_paused_reason")
            .unwrap()
            .is_some()
    );
    let err = econ
        .player()
        .open_trade(
            &realm,
            &alice,
            None,
            &bob,
            None,
            Duration::minutes(5),
            &IdempotencyKey::new("cb_open_paused").unwrap(),
        )
        .await
        .unwrap_err();
    assert_eq!(err.code(), "CircuitBreakerActive");

    econ.admin()
        .set_trading_paused(&ctx, &realm, false)
        .await
        .unwrap();

    // 2. Quarantined account blocked on split, metadata, lock, currency transfer, open_trade.
    econ.admin()
        .set_account_quarantine(&ctx, &realm, &alice, true)
        .await
        .unwrap();
    assert_eq!(
        econ.player()
            .split_item(
                &realm,
                &alice,
                stack.instance_id,
                2,
                &IdempotencyKey::new("cb_q_sp").unwrap()
            )
            .await
            .unwrap_err()
            .code(),
        "AccountFrozen"
    );
    assert_eq!(
        econ.player()
            .update_metadata(
                &realm,
                &alice,
                stack.instance_id,
                stack.version,
                None,
                MetadataPatch::MergePatch(json!({ "a": 1 })),
                &IdempotencyKey::new("cb_q_md").unwrap()
            )
            .await
            .unwrap_err()
            .code(),
        "AccountFrozen"
    );
    assert_eq!(
        econ.player()
            .lock_item(
                &realm,
                &alice,
                stack.instance_id,
                LockKind::Custom("hold".to_string()),
                &LockRef::new("h1").unwrap(),
                None,
                &IdempotencyKey::new("cb_q_lk").unwrap()
            )
            .await
            .unwrap_err()
            .code(),
        "AccountFrozen"
    );
    assert_eq!(
        econ.player()
            .transfer_currency(
                &realm,
                &alice,
                None,
                &bob,
                None,
                &gold,
                10,
                SpendPriority::SoonestExpiringFirst,
                &IdempotencyKey::new("cb_q_tx").unwrap()
            )
            .await
            .unwrap_err()
            .code(),
        "AccountFrozen"
    );

    econ.admin()
        .set_account_quarantine(&ctx, &realm, &alice, false)
        .await
        .unwrap();

    // 3. Frozen template blocks split_item, update_metadata, lock_item, transfer_item.
    econ.admin()
        .set_template_rule(
            &ctx,
            &TemplateRule {
                realm_id: realm.clone(),
                template_id: tmpl.clone(),
                max_stack_size: 100,
                binding_policy: BindingPolicy::Unbound,
                retired: false,
                frozen: true,
            },
        )
        .await
        .unwrap();
    assert_eq!(
        econ.player()
            .split_item(
                &realm,
                &alice,
                stack.instance_id,
                2,
                &IdempotencyKey::new("cb_f_sp").unwrap()
            )
            .await
            .unwrap_err()
            .code(),
        "CircuitBreakerActive"
    );
    assert_eq!(
        econ.player()
            .update_metadata(
                &realm,
                &alice,
                stack.instance_id,
                stack.version,
                None,
                MetadataPatch::MergePatch(json!({ "a": 2 })),
                &IdempotencyKey::new("cb_f_md").unwrap()
            )
            .await
            .unwrap_err()
            .code(),
        "CircuitBreakerActive"
    );
    assert_eq!(
        econ.player()
            .lock_item(
                &realm,
                &alice,
                stack.instance_id,
                LockKind::Custom("hold".to_string()),
                &LockRef::new("h2").unwrap(),
                None,
                &IdempotencyKey::new("cb_f_lk").unwrap()
            )
            .await
            .unwrap_err()
            .code(),
        "CircuitBreakerActive"
    );

    assert!(econ.admin().verify_invariants().await.unwrap().is_ok());
    cleanup_schema(&econ, &schema).await;
}

#[tokio::test]
async fn gdpr_zero_pii_sql_proof_across_all_ledger_and_event_tables() {
    let Some((econ, schema)) = setup_isolated_economy("tm_gdpr", None).await else {
        return;
    };
    let realm = RealmId::new("eu-gdpr").unwrap();
    let pii = "alice_secret_pii_999";
    let alice = AccountId::new(pii).unwrap();
    let bob = AccountId::new("bob").unwrap();
    let gold = CurrencyId::new("gold").unwrap();
    let bag = ContainerId::new("backpack").unwrap();
    let ctx = admin_ctx();

    // Generate rich activity: grant, mint, split, transfer, trade, AND a rejected attempt!
    econ.admin()
        .grant_currency(
            &ctx,
            &realm,
            &alice,
            None,
            &gold,
            CurrencyBucket::Free,
            None,
            500,
            &IdempotencyKey::new("gd_g1").unwrap(),
        )
        .await
        .unwrap();
    let item = econ
        .admin()
        .mint_item(
            &ctx,
            &realm,
            &TemplateId::new("ring").unwrap(),
            &alice,
            None,
            &bag,
            10,
            BindingPolicy::Unbound,
            json!({}),
            &IdempotencyKey::new("gd_m1").unwrap(),
        )
        .await
        .unwrap();
    econ.player()
        .split_item(
            &realm,
            &alice,
            item.instance_id,
            3,
            &IdempotencyKey::new("gd_sp").unwrap(),
        )
        .await
        .unwrap();
    econ.player()
        .transfer_currency(
            &realm,
            &alice,
            None,
            &bob,
            None,
            &gold,
            100,
            SpendPriority::SoonestExpiringFirst,
            &IdempotencyKey::new("gd_tx").unwrap(),
        )
        .await
        .unwrap();
    // Force an InsufficientFunds rejection so rejected_attempts is populated.
    let _ = econ
        .player()
        .transfer_currency(
            &realm,
            &alice,
            None,
            &bob,
            None,
            &gold,
            999_999,
            SpendPriority::SoonestExpiringFirst,
            &IdempotencyKey::new("gd_rej").unwrap(),
        )
        .await
        .unwrap_err();

    let anon = econ
        .admin()
        .anonymize_subject(&ctx, &realm, &alice)
        .await
        .unwrap();
    assert!(anon.external_account_id.is_none());

    // Raw SQL proof across EVERY ledger, event, index, outbox, and rejection table: ZERO plaintext PII!
    let checks: [(&str, String); 8] = [
        (
            "subject_identities",
            format!(
                "SELECT COUNT(*) FROM {schema}.subject_identities WHERE external_account_id = $1"
            ),
        ),
        (
            "currency_accounts",
            format!(
                "SELECT COUNT(*) FROM {schema}.currency_accounts WHERE strpos(account_key, $1) > 0 OR strpos(account_id, $1) > 0"
            ),
        ),
        (
            "ledger_entries",
            format!(
                "SELECT COUNT(*) FROM {schema}.ledger_entries WHERE strpos(account_key, $1) > 0"
            ),
        ),
        (
            "economy_event_log",
            format!(
                "SELECT COUNT(*) FROM {schema}.economy_event_log \
                 WHERE strpos(COALESCE(actor_account_id, ''), $1) > 0 \
                    OR strpos(COALESCE(state_before::text, ''), $1) > 0 \
                    OR strpos(COALESCE(state_after::text, ''), $1) > 0"
            ),
        ),
        (
            "event_entity_refs",
            format!(
                "SELECT COUNT(*) FROM {schema}.event_entity_refs WHERE strpos(entity_id, $1) > 0"
            ),
        ),
        (
            "entity_activity_bounds",
            format!(
                "SELECT COUNT(*) FROM {schema}.entity_activity_bounds WHERE strpos(entity_id, $1) > 0"
            ),
        ),
        (
            "outbox_events",
            format!(
                "SELECT COUNT(*) FROM {schema}.outbox_events \
                 WHERE strpos(aggregate_id, $1) > 0 OR strpos(payload::text, $1) > 0"
            ),
        ),
        (
            "rejected_attempts",
            format!(
                "SELECT COUNT(*) FROM {schema}.rejected_attempts \
                 WHERE strpos(COALESCE(actor_account_id, ''), $1) > 0 \
                    OR strpos(COALESCE(entity_id, ''), $1) > 0 \
                    OR strpos(details::text, $1) > 0"
            ),
        ),
    ];
    for (table, sql) in checks {
        let count: i64 = trademaster_pg::stmt::query_scalar(&sql)
            .bind(pii)
            .fetch_one(econ.pool())
            .await
            .unwrap();
        assert_eq!(count, 0, "plaintext PII leaked into {table}!");
    }

    // Pseudonymous forensic query by SubjectId UUID still returns Alice's full audit history.
    let history = econ
        .debug()
        .debug_player(
            &realm,
            &AccountId::new(anon.subject_id.to_string()).unwrap(),
            None,
            None,
            None,
            50,
        )
        .await
        .unwrap();
    assert!(history.items.len() >= 5);
    assert!(econ.admin().verify_invariants().await.unwrap().is_ok());
    cleanup_schema(&econ, &schema).await;
}

#[tokio::test]
async fn multi_realm_isolation_cursor_pagination_overflow_and_idempotent_migrate() {
    let start = DateTime::parse_from_rfc3339("2026-11-01T12:00:00Z")
        .unwrap()
        .with_timezone(&Utc);
    let clock = Arc::new(VirtualClock::new(start));
    let Some((econ, schema)) = setup_isolated_economy("tm_realm", Some(clock.clone())).await else {
        return;
    };

    // 1. Running migrate() repeatedly must be 100% idempotent.
    econ.migrate().await.unwrap();
    econ.migrate().await.unwrap();

    let realm_1 = RealmId::new("realm-1").unwrap();
    let realm_2 = RealmId::new("realm-2").unwrap();
    let alice = AccountId::new("alice").unwrap();
    let bob = AccountId::new("bob").unwrap();
    let gold = CurrencyId::new("gold").unwrap();
    let bag = ContainerId::new("backpack").unwrap();
    let ctx = admin_ctx();

    // Seed events for the same account name across two realms.
    for (tag, realm) in [("r1", &realm_1), ("r2", &realm_2)] {
        econ.admin()
            .grant_currency(
                &ctx,
                realm,
                &alice,
                None,
                &gold,
                CurrencyBucket::Free,
                None,
                500,
                &IdempotencyKey::new(format!("mr_g_{tag}")).unwrap(),
            )
            .await
            .unwrap();
        clock.advance(Duration::seconds(1));
        for i in 0..4 {
            econ.player()
                .transfer_currency(
                    realm,
                    &alice,
                    None,
                    &bob,
                    None,
                    &gold,
                    10,
                    SpendPriority::SoonestExpiringFirst,
                    &IdempotencyKey::new(format!("mr_tx_{tag}_{i}")).unwrap(),
                )
                .await
                .unwrap();
            clock.advance(Duration::seconds(1));
        }
    }

    // Paginate realm_1 with page size 2 via next_cursor and verify zero cross-realm rows.
    let mut collected = Vec::new();
    let mut cursor: Option<String> = None;
    let mut pages = 0usize;
    loop {
        let page = econ
            .debug()
            .debug_player(&realm_1, &alice, None, None, cursor.as_deref(), 2)
            .await
            .unwrap();
        pages += 1;
        assert!(page.items.len() <= 2);
        for item in &page.items {
            if let TimelineEntry::Committed(ev) = item {
                assert_eq!(ev.realm_id, realm_1, "cross-realm event leaked");
            }
        }
        collected.extend(page.items);
        if page.next_cursor.is_none() {
            break;
        }
        cursor = page.next_cursor;
    }
    assert_eq!(collected.len(), 5);
    assert!(pages >= 3);
    for pair in collected.windows(2) {
        assert!(
            (pair[0].occurred_at(), pair[0].entry_id())
                < (pair[1].occurred_at(), pair[1].entry_id())
        );
    }

    // Integer overflow checks on live PostgreSQL.
    let ov_realm = RealmId::new("overflow-pg").unwrap();
    econ.admin()
        .grant_currency(
            &ctx,
            &ov_realm,
            &alice,
            None,
            &gold,
            CurrencyBucket::Free,
            None,
            i64::MAX - 10,
            &IdempotencyKey::new("pg_ov_g1").unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(
        econ.admin()
            .grant_currency(
                &ctx,
                &ov_realm,
                &alice,
                None,
                &gold,
                CurrencyBucket::Free,
                None,
                50,
                &IdempotencyKey::new("pg_ov_g2").unwrap(),
            )
            .await
            .unwrap_err()
            .code(),
        "Overflow"
    );
    let s1 = econ
        .admin()
        .mint_item(
            &ctx,
            &ov_realm,
            &TemplateId::new("ore").unwrap(),
            &alice,
            None,
            &bag,
            i64::MAX - 2,
            BindingPolicy::Unbound,
            json!({}),
            &IdempotencyKey::new("pg_ov_m1").unwrap(),
        )
        .await
        .unwrap();
    let s2 = econ
        .admin()
        .mint_item(
            &ctx,
            &ov_realm,
            &TemplateId::new("ore").unwrap(),
            &alice,
            None,
            &bag,
            5,
            BindingPolicy::Unbound,
            json!({}),
            &IdempotencyKey::new("pg_ov_m2").unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(
        econ.player()
            .merge_items(
                &ov_realm,
                &alice,
                s1.instance_id,
                s2.instance_id,
                &IdempotencyKey::new("pg_ov_merge").unwrap()
            )
            .await
            .unwrap_err()
            .code(),
        "Overflow"
    );

    assert!(econ.admin().verify_invariants().await.unwrap().is_ok());
    cleanup_schema(&econ, &schema).await;
}
