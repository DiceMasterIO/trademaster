//! Enterprise-grade End-to-End PostgreSQL 18 player, studio-sidecar, outbox, multiplayer market,
//! LiveOps incident-response, multi-schema isolation, and SQL invariant tamper-detection tests.
//!
//! Requires `DATABASE_URL` pointing to a live PostgreSQL instance (fails loudly if `CI` is set
//! and `DATABASE_URL` is missing).

#![allow(clippy::unwrap_used, clippy::expect_used)]

use chrono::{DateTime, Duration, Utc};
use serde_json::json;
use sqlx::Row;
use std::sync::Arc;
use tokio::sync::Barrier;
use trademaster_domain::events::OUTBOX_SCHEMA_VERSION;
use trademaster_domain::invariants::InvariantViolation;
use trademaster_domain::{
    AccountId, AdminContext, BindingPolicy, CharacterId, Clock, ContainerId, CurrencyBucket,
    CurrencyId, EconomyError, EventSource, EventType, IdempotencyKey, LockKind, LockRef,
    MetadataPatch, OperatorId, RealmId, SpendPriority, TemplateId, TemplateRule, TimelineEntry,
    TradeStatus, VirtualClock,
};
use trademaster_pg::{PgConfig, PgEconomy};

fn test_db_url() -> Option<String> {
    match std::env::var("DATABASE_URL") {
        Ok(url) if !url.trim().is_empty() => Some(url),
        _ => {
            assert!(
                std::env::var("CI").is_err(),
                "DATABASE_URL must be set when running in CI so PostgreSQL E2E tests never skip"
            );
            None
        }
    }
}

fn unique_schema(prefix: &str) -> String {
    let raw = uuid::Uuid::new_v4().simple().to_string();
    format!("{prefix}_{}", &raw[..12])
}

async fn setup_e2e(
    prefix: &str,
    max_open_trades: i64,
    clock: Option<Arc<VirtualClock>>,
) -> Option<(PgEconomy, String)> {
    let url = test_db_url()?;
    let schema = unique_schema(prefix);
    let mut cfg = PgConfig::with_schema(&schema);
    cfg.max_open_trades_per_character = max_open_trades;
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
    AdminContext::new(OperatorId::new("gm_e2e_ops").unwrap(), "e2e_test_run").unwrap()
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
fn idem(s: &str) -> IdempotencyKey {
    IdempotencyKey::new(s).unwrap()
}
fn lref(s: &str) -> LockRef {
    LockRef::new(s).unwrap()
}

/// E2E 1: Complete MMO economy lifecycle with atomic studio sidecar table hook
/// (`commit_trade_with_hook`), rollback atomicity proof, transactional outbox relay consumption,
/// custom receive containers, bucket-preserving expiry, and balance checkpoints.
#[tokio::test]
async fn e2e_full_mmo_economy_lifecycle_sidecar_hook_and_outbox_relay() {
    let start = DateTime::parse_from_rfc3339("2026-10-20T14:00:00Z")
        .unwrap()
        .with_timezone(&Utc);
    let clock = Arc::new(VirtualClock::new(start));
    let Some((econ, schema)) = setup_e2e("tm_e2e_mmo", 4, Some(clock.clone())).await else {
        return;
    };

    // Studio creates a game-specific sidecar table in the same Postgres database.
    trademaster_pg::stmt::query(&format!(
        "CREATE TABLE {schema}.studio_item_sockets ( \
            instance_id UUID PRIMARY KEY, \
            owner_account TEXT NOT NULL, \
            socket_gem TEXT NOT NULL, \
            trade_count INT NOT NULL DEFAULT 0 \
         )"
    ))
    .execute(econ.pool())
    .await
    .unwrap();

    let r = realm("eu-mmo-1");
    let alice = acct("alice_mmo_pii");
    let bob = acct("bob_mmo_pii");
    let char_a = ch("alice_knight");
    let char_b = ch("bob_wizard");
    let bag_std = bag("backpack");
    let inbox_a = bag("trade_inbox_a");
    let inbox_b = bag("trade_inbox_b");
    let gold = cur("gold");
    let gems = cur("gems");
    let ctx = admin_ctx();

    // 1. Seed player wallets (Paid + PromoExpiring + Free) & loot items.
    let exp_20m = start + Duration::minutes(20);
    econ.admin()
        .grant_currency(
            &ctx,
            &r,
            &bob,
            Some(&char_b),
            &gold,
            CurrencyBucket::Free,
            None,
            5_000,
            &idem("mmo_g_gold"),
        )
        .await
        .unwrap();
    econ.admin()
        .grant_currency(
            &ctx,
            &r,
            &bob,
            Some(&char_b),
            &gems,
            CurrencyBucket::PromoExpiring,
            Some(exp_20m),
            40,
            &idem("mmo_g_promo"),
        )
        .await
        .unwrap();
    econ.admin()
        .grant_currency(
            &ctx,
            &r,
            &bob,
            Some(&char_b),
            &gems,
            CurrencyBucket::Paid,
            None,
            60,
            &idem("mmo_g_paid"),
        )
        .await
        .unwrap();

    let blades = econ
        .admin()
        .mint_item(
            &ctx,
            &r,
            &tmpl("sunfire_blade"),
            &alice,
            Some(&char_a),
            &bag_std,
            3,
            BindingPolicy::Unbound,
            json!({ "atk": 85 }),
            &idem("mmo_mint_blades"),
        )
        .await
        .unwrap();

    // Alice enchants 1 blade out of her stack of 3 -> auto-splits into a unique enchanted instance.
    let enchanted = econ
        .player()
        .update_metadata(
            &r,
            &alice,
            blades.instance_id,
            blades.version,
            Some(1),
            MetadataPatch::MergePatch(json!({ "socket": "ruby", "atk": 115 })),
            &idem("mmo_enchant"),
        )
        .await
        .unwrap();
    assert_eq!(enchanted.quantity, 1);

    // 2. Open P2P trade with custom receive containers, negotiate, confirm both sides.
    let trade = econ
        .player()
        .open_trade_with_containers(
            &r,
            &alice,
            Some(&char_a),
            &inbox_a,
            &bob,
            Some(&char_b),
            &inbox_b,
            Duration::minutes(10),
            &idem("mmo_open"),
        )
        .await
        .unwrap();
    econ.player()
        .add_trade_item(
            &r,
            &alice,
            trade.trade_id,
            enchanted.instance_id,
            &idem("mmo_add_blade"),
        )
        .await
        .unwrap();
    econ.player()
        .set_trade_currency(
            &r,
            &bob,
            trade.trade_id,
            &gold,
            2_500,
            SpendPriority::SoonestExpiringFirst,
            &idem("mmo_set_gold"),
        )
        .await
        .unwrap();
    let trade = econ
        .player()
        .set_trade_currency(
            &r,
            &bob,
            trade.trade_id,
            &gems,
            65, // 40 promo + 25 paid
            SpendPriority::SoonestExpiringFirst,
            &idem("mmo_set_gems"),
        )
        .await
        .unwrap();

    // Bob confirms, then adjusts gold from 2_500 -> 2_200 (triggers TradeRevisionBumped + TradeUnconfirmed).
    econ.player()
        .confirm_trade(
            &r,
            &bob,
            trade.trade_id,
            trade.revision,
            &idem("mmo_cb_pre"),
        )
        .await
        .unwrap();
    let trade = econ
        .player()
        .set_trade_currency(
            &r,
            &bob,
            trade.trade_id,
            &gold,
            2_200,
            SpendPriority::SoonestExpiringFirst,
            &idem("mmo_adj_gold"),
        )
        .await
        .unwrap();
    assert!(!trade.counterparty.confirmed);

    econ.player()
        .confirm_trade(&r, &alice, trade.trade_id, trade.revision, &idem("mmo_ca"))
        .await
        .unwrap();
    econ.player()
        .confirm_trade(&r, &bob, trade.trade_id, trade.revision, &idem("mmo_cb"))
        .await
        .unwrap();

    // 3. Sidecar hook FAILURE rolls back BOTH the sidecar SQL INSERT and the trade commit atomically!
    let sidecar_sql = format!(
        "INSERT INTO {schema}.studio_item_sockets (instance_id, owner_account, socket_gem, trade_count) \
         VALUES ($1, $2, 'ruby', 1)"
    );
    let sql_fail = sidecar_sql.clone();
    let bob_name = bob.to_string();
    let hook_err = econ
        .player()
        .commit_trade_with_hook(
            &r,
            &alice,
            trade.trade_id,
            trade.revision,
            &idem("mmo_commit_fail"),
            async move |conn, _trade, items| {
                let iid = *items.keys().next().unwrap();
                trademaster_pg::stmt::query(&sql_fail)
                    .bind(iid.as_uuid())
                    .bind(&bob_name)
                    .execute(&mut *conn)
                    .await
                    .unwrap();
                Err(EconomyError::InvalidInput {
                    field: "guild_rank".to_string(),
                    reason: "sidecar rule rejected trade after write".to_string(),
                })
            },
        )
        .await
        .unwrap_err();
    assert_eq!(hook_err.code(), "InvalidInput");

    let sidecar_rows_after_abort: i64 = trademaster_pg::stmt::query_scalar(&format!(
        "SELECT COUNT(*) FROM {schema}.studio_item_sockets"
    ))
    .fetch_one(econ.pool())
    .await
    .unwrap();
    assert_eq!(
        sidecar_rows_after_abort, 0,
        "aborted hook must roll back sidecar SQL table write atomically!"
    );

    // 4. Sidecar hook SUCCESS commits BOTH the trade swap and sidecar SQL write atomically!
    let sql_ok = sidecar_sql.clone();
    let bob_name = bob.to_string();
    let committed = econ
        .player()
        .commit_trade_with_hook(
            &r,
            &alice,
            trade.trade_id,
            trade.revision,
            &idem("mmo_commit_ok"),
            async move |conn, _trade, items| {
                let iid = *items.keys().next().unwrap();
                trademaster_pg::stmt::query(&sql_ok)
                    .bind(iid.as_uuid())
                    .bind(&bob_name)
                    .execute(&mut *conn)
                    .await
                    .unwrap();
                Ok(())
            },
        )
        .await
        .unwrap();
    assert_eq!(committed.status, TradeStatus::Committed);

    let sidecar_row = trademaster_pg::stmt::query(&format!(
        "SELECT owner_account, socket_gem, trade_count FROM {schema}.studio_item_sockets WHERE instance_id = $1"
    ))
    .bind(enchanted.instance_id.as_uuid())
    .fetch_one(econ.pool())
    .await
    .unwrap();
    assert_eq!(
        sidecar_row.try_get::<String, _>("owner_account").unwrap(),
        bob.as_str()
    );
    assert_eq!(
        sidecar_row.try_get::<String, _>("socket_gem").unwrap(),
        "ruby"
    );
    assert_eq!(sidecar_row.try_get::<i32, _>("trade_count").unwrap(), 1);

    // Verify swapped item landed in Bob's custom receive container `trade_inbox_b`.
    let bob_blade = econ
        .player()
        .get_item(&r, enchanted.instance_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(bob_blade.account_id, bob);
    assert_eq!(bob_blade.character_id, Some(char_b.clone()));
    assert_eq!(bob_blade.container_id, inbox_b);

    // Verify Alice received 2,200 gold + 65 gems (40 promo + 25 paid), and 40 promo expire after 21m!
    assert_eq!(
        econ.player()
            .spendable_balance(&r, &alice, Some(&char_a), &gold)
            .await
            .unwrap(),
        2_200
    );
    assert_eq!(
        econ.player()
            .spendable_balance(&r, &alice, Some(&char_a), &gems)
            .await
            .unwrap(),
        65
    );
    clock.advance(Duration::minutes(21));
    assert_eq!(
        econ.player()
            .spendable_balance(&r, &alice, Some(&char_a), &gems)
            .await
            .unwrap(),
        25
    );

    // 5. Transactional Outbox Relay Consumer verification:
    //    schema_version == 1, causation_id present on TradeUnconfirmed, zero plaintext PII, clean publish!
    let outbox_rows = trademaster_pg::stmt::query(&format!(
        "SELECT outbox_id, schema_version, event_type, aggregate_id, payload \
         FROM {schema}.outbox_events \
         WHERE published_at IS NULL \
         ORDER BY occurred_at ASC, outbox_id ASC"
    ))
    .fetch_all(econ.pool())
    .await
    .unwrap();
    assert!(outbox_rows.len() >= 10);
    let mut saw_unconfirmed_causation = false;
    for row in &outbox_rows {
        assert_eq!(
            row.try_get::<i32, _>("schema_version").unwrap(),
            OUTBOX_SCHEMA_VERSION
        );
        let agg: String = row.try_get("aggregate_id").unwrap();
        let payload: serde_json::Value = row.try_get("payload").unwrap();
        assert!(!agg.contains("alice_mmo_pii") && !agg.contains("bob_mmo_pii"));
        let p_str = payload.to_string();
        assert!(!p_str.contains("alice_mmo_pii") && !p_str.contains("bob_mmo_pii"));
        if row.try_get::<String, _>("event_type").unwrap() == "TradeUnconfirmed" {
            assert!(payload.get("causation_id").is_some_and(|v| !v.is_null()));
            saw_unconfirmed_causation = true;
        }
    }
    assert!(saw_unconfirmed_causation);

    trademaster_pg::stmt::query(&format!(
        "UPDATE {schema}.outbox_events SET published_at = NOW() WHERE published_at IS NULL"
    ))
    .execute(econ.pool())
    .await
    .unwrap();
    let remaining_unpublished: i64 = trademaster_pg::stmt::query_scalar(&format!(
        "SELECT COUNT(*) FROM {schema}.outbox_events WHERE published_at IS NULL"
    ))
    .fetch_one(econ.pool())
    .await
    .unwrap();
    assert_eq!(remaining_unpublished, 0);

    // 6. Checkpoints & global REPEATABLE READ invariants.
    let cps = econ.admin().write_balance_checkpoints().await.unwrap();
    assert_eq!(cps.len(), 2); // gold + gems
    assert!(
        cps.iter()
            .all(|c| c.net_account_sum == 0 && c.net_ledger_sum == 0)
    );
    let report = econ.admin().verify_invariants().await.unwrap();
    assert!(report.is_ok(), "violations: {:?}", report.violations);
    cleanup_schema(&econ, &schema).await;
}

/// E2E 2: Live Busy Town Square — 20 concurrent players executing mixed trades (commit, cancel,
/// expire), multi-priority currency transfers, splits, merges, locks, while background sweepers,
/// singleton maintenance, checkpointing, and invariant audits run concurrently!
#[tokio::test]
async fn e2e_live_busy_town_square_20_players_concurrent_workload() {
    let start = DateTime::parse_from_rfc3339("2026-10-22T20:00:00Z")
        .unwrap()
        .with_timezone(&Utc);
    let clock = Arc::new(VirtualClock::new(start));
    let Some((econ, schema)) = setup_e2e("tm_e2e_town", 6, Some(clock.clone())).await else {
        return;
    };
    let econ = Arc::new(econ);
    let r = realm("busy-town");
    let gold = cur("gold");
    let gems = cur("gems");
    let bag_std = bag("backpack");
    let ctx = admin_ctx();

    let players: Vec<AccountId> = (0..20).map(|i| acct(&format!("citizen_{i:02}"))).collect();
    let mut seeded_items = Vec::with_capacity(20);

    // Seed 20 players: each gets 2,000 Free gold, 300 Paid gems + 200 Promo gems (2h), and 1 stack of 20 ores.
    let exp_2h = start + Duration::hours(2);
    for (i, p) in players.iter().enumerate() {
        econ.admin()
            .grant_currency(
                &ctx,
                &r,
                p,
                None,
                &gold,
                CurrencyBucket::Free,
                None,
                2_000,
                &idem(&format!("town_g_{i}")),
            )
            .await
            .unwrap();
        econ.admin()
            .grant_currency(
                &ctx,
                &r,
                p,
                None,
                &gems,
                CurrencyBucket::Paid,
                None,
                300,
                &idem(&format!("town_gp_{i}")),
            )
            .await
            .unwrap();
        econ.admin()
            .grant_currency(
                &ctx,
                &r,
                p,
                None,
                &gems,
                CurrencyBucket::PromoExpiring,
                Some(exp_2h),
                200,
                &idem(&format!("town_ge_{i}")),
            )
            .await
            .unwrap();
        let ore = econ
            .admin()
            .mint_item(
                &ctx,
                &r,
                &tmpl("mithril_ore"),
                p,
                None,
                &bag_std,
                20,
                BindingPolicy::Unbound,
                json!({ "purity": 100 }),
                &idem(&format!("town_m_{i}")),
            )
            .await
            .unwrap();
        seeded_items.push(ore.instance_id);
    }

    // Launch 10 concurrent pair workflows + 10 concurrent wallet/inventory workflows + 2 background ops!
    let barrier = Arc::new(Barrier::new(22));
    let mut handles = Vec::new();

    // 5 pairs (0<->5 .. 4<->9) perform full multi-currency + item trades to COMMIT.
    for pair_idx in 0..5usize {
        let e = econ.clone();
        let b = barrier.clone();
        let r_c = r.clone();
        let p_a = players[pair_idx].clone();
        let p_b = players[pair_idx + 5].clone();
        let item_a = seeded_items[pair_idx];
        let gold_c = gold.clone();
        let gems_c = gems.clone();
        handles.push(tokio::spawn(async move {
            b.wait().await;
            let sp = e
                .player()
                .split_item(&r_c, &p_a, item_a, 5, &idem(&format!("tp_sp_{pair_idx}")))
                .await
                .unwrap();
            let tr = e
                .player()
                .open_trade(
                    &r_c,
                    &p_a,
                    None,
                    &p_b,
                    None,
                    Duration::minutes(5),
                    &idem(&format!("tp_open_{pair_idx}")),
                )
                .await
                .unwrap();
            e.player()
                .add_trade_item(
                    &r_c,
                    &p_a,
                    tr.trade_id,
                    sp.child.instance_id,
                    &idem(&format!("tp_add_{pair_idx}")),
                )
                .await
                .unwrap();
            e.player()
                .set_trade_currency(
                    &r_c,
                    &p_b,
                    tr.trade_id,
                    &gold_c,
                    250,
                    SpendPriority::SoonestExpiringFirst,
                    &idem(&format!("tp_g_{pair_idx}")),
                )
                .await
                .unwrap();
            let tr = e
                .player()
                .set_trade_currency(
                    &r_c,
                    &p_b,
                    tr.trade_id,
                    &gems_c,
                    75,
                    SpendPriority::FreeBeforePaid,
                    &idem(&format!("tp_j_{pair_idx}")),
                )
                .await
                .unwrap();
            e.player()
                .confirm_trade(
                    &r_c,
                    &p_a,
                    tr.trade_id,
                    tr.revision,
                    &idem(&format!("tp_ca_{pair_idx}")),
                )
                .await
                .unwrap();
            e.player()
                .confirm_trade(
                    &r_c,
                    &p_b,
                    tr.trade_id,
                    tr.revision,
                    &idem(&format!("tp_cb_{pair_idx}")),
                )
                .await
                .unwrap();
            let done = e
                .player()
                .commit_trade(
                    &r_c,
                    &p_a,
                    tr.trade_id,
                    tr.revision,
                    &idem(&format!("tp_com_{pair_idx}")),
                )
                .await
                .unwrap();
            assert_eq!(done.status, TradeStatus::Committed);
        }));
    }

    // 5 pairs (10<->15 .. 14<->19): first 3 cancel after escrow, last 2 stay open with short 10s TTL!
    for pair_idx in 0..5usize {
        let e = econ.clone();
        let b = barrier.clone();
        let r_c = r.clone();
        let p_a = players[pair_idx + 10].clone();
        let p_b = players[pair_idx + 15].clone();
        let item_a = seeded_items[pair_idx + 10];
        let gold_c = gold.clone();
        handles.push(tokio::spawn(async move {
            b.wait().await;
            let tr = e
                .player()
                .open_trade(
                    &r_c,
                    &p_a,
                    None,
                    &p_b,
                    None,
                    Duration::seconds(10),
                    &idem(&format!("tc_open_{pair_idx}")),
                )
                .await
                .unwrap();
            e.player()
                .add_trade_item(
                    &r_c,
                    &p_a,
                    tr.trade_id,
                    item_a,
                    &idem(&format!("tc_add_{pair_idx}")),
                )
                .await
                .unwrap();
            e.player()
                .set_trade_currency(
                    &r_c,
                    &p_b,
                    tr.trade_id,
                    &gold_c,
                    150,
                    SpendPriority::SoonestExpiringFirst,
                    &idem(&format!("tc_g_{pair_idx}")),
                )
                .await
                .unwrap();
            if pair_idx < 3 {
                let cancelled = e
                    .player()
                    .cancel_trade(
                        &r_c,
                        &p_b,
                        tr.trade_id,
                        &idem(&format!("tc_can_{pair_idx}")),
                    )
                    .await
                    .unwrap();
                assert_eq!(cancelled.status, TradeStatus::Cancelled);
            }
        }));
    }

    // 10 concurrent ring transfers + custom lock/unlock + split/merge traffic across the 20 citizens.
    for idx in 0..10usize {
        let e = econ.clone();
        let b = barrier.clone();
        let r_c = r.clone();
        let sender = players[idx].clone();
        let receiver = players[(idx + 1) % 20].clone();
        let lock_idx = if idx < 5 { idx + 5 } else { idx + 10 };
        let item_owned = seeded_items[lock_idx];
        let item_owner = players[lock_idx].clone();
        let gold_c = gold.clone();
        let gems_c = gems.clone();
        handles.push(tokio::spawn(async move {
            b.wait().await;
            let prio = match idx % 3 {
                0 => SpendPriority::SoonestExpiringFirst,
                1 => SpendPriority::FreeBeforePaid,
                _ => SpendPriority::PaidBeforeFree,
            };
            e.player()
                .transfer_currency(
                    &r_c,
                    &sender,
                    None,
                    &receiver,
                    None,
                    &gold_c,
                    50,
                    prio,
                    &idem(&format!("ring_g_{idx}")),
                )
                .await
                .unwrap();
            e.player()
                .transfer_currency(
                    &r_c,
                    &sender,
                    None,
                    &receiver,
                    None,
                    &gems_c,
                    25,
                    prio,
                    &idem(&format!("ring_j_{idx}")),
                )
                .await
                .unwrap();
            let lk = lref(&format!("mail_ring_{idx}"));
            e.player()
                .lock_item(
                    &r_c,
                    &item_owner,
                    item_owned,
                    LockKind::Mail,
                    &lk,
                    None,
                    &idem(&format!("ring_lk_{idx}")),
                )
                .await
                .unwrap();
            e.player()
                .unlock_item(
                    &r_c,
                    &item_owner,
                    item_owned,
                    &lk,
                    &idem(&format!("ring_ul_{idx}")),
                )
                .await
                .unwrap();
        }));
    }

    // 2 concurrent live ops workers auditing invariants and writing checkpoints mid-flight!
    {
        let e = econ.clone();
        let b = barrier.clone();
        handles.push(tokio::spawn(async move {
            b.wait().await;
            let rep = e.admin().verify_invariants().await.unwrap();
            assert!(rep.is_ok(), "mid-flight violations: {:?}", rep.violations);
        }));
    }
    {
        let e = econ.clone();
        let b = barrier.clone();
        handles.push(tokio::spawn(async move {
            b.wait().await;
            let cps = e.admin().write_balance_checkpoints().await.unwrap();
            assert!(
                cps.iter()
                    .all(|c| c.net_account_sum == 0 && c.net_ledger_sum == 0)
            );
            let _ = e.sweeper().maintain_singleton().await.unwrap();
        }));
    }

    for h in handles {
        h.await.unwrap();
    }

    // Advance virtual clock 15s -> sweep the 2 overdue trades cleanly!
    clock.advance(Duration::seconds(15));
    let swept = econ.sweeper().sweep_expired_trades(50).await.unwrap();
    assert_eq!(swept, 2);

    // Exact global conservation across all 20 citizens: 40,000 gold, 10,000 gems, 400 mithril ores!
    let mut sum_gold = 0i64;
    let mut sum_gems = 0i64;
    for p in &players {
        sum_gold += econ
            .player()
            .spendable_balance(&r, p, None, &gold)
            .await
            .unwrap();
        sum_gems += econ
            .player()
            .spendable_balance(&r, p, None, &gems)
            .await
            .unwrap();
    }
    assert_eq!(sum_gold, 40_000, "gold conservation violated");
    assert_eq!(sum_gems, 10_000, "gems conservation violated");

    let sum_ores: i64 = trademaster_pg::stmt::query_scalar(&format!(
        "SELECT COALESCE(SUM(quantity), 0)::BIGINT FROM {schema}.item_instances WHERE realm_id = $1"
    ))
    .bind(r.as_str())
    .fetch_one(econ.pool())
    .await
    .unwrap();
    assert_eq!(sum_ores, 400, "item quantity conservation violated");

    let final_rep = econ.admin().verify_invariants().await.unwrap();
    assert!(final_rep.is_ok(), "violations: {:?}", final_rep.violations);
    cleanup_schema(&econ, &schema).await;
}

/// E2E 3: External subsystem lock lifecycle (`Mail`, `Auction`, `GuildBank`, `Custom`),
/// wrong-owner rejection, lazy lock expiration event, admin `force_unlock_item` safety,
/// and FFI `Prepare -> Validate -> Commit` TOCTOU & TTL expiry on live PostgreSQL 18.
#[tokio::test]
async fn e2e_external_subsystems_locks_admin_rescue_and_prepare_commit_toctou_pg() {
    let start = DateTime::parse_from_rfc3339("2026-10-25T09:00:00Z")
        .unwrap()
        .with_timezone(&Utc);
    let clock = Arc::new(VirtualClock::new(start));
    let Some((econ, schema)) = setup_e2e("tm_e2e_locks", 4, Some(clock.clone())).await else {
        return;
    };
    let r = realm("subs-pg");
    let alice = acct("alice");
    let bob = acct("bob");
    let bag_std = bag("backpack");
    let ctx = admin_ctx();

    let item = econ
        .admin()
        .mint_item(
            &ctx,
            &r,
            &tmpl("relic_staff"),
            &alice,
            None,
            &bag_std,
            2,
            BindingPolicy::Unbound,
            json!({ "power": 50 }),
            &idem("lk_mint"),
        )
        .await
        .unwrap();

    // 1. ItemNotLocked & invalid manual LockKind::Trade.
    assert_eq!(
        econ.player()
            .unlock_item(
                &r,
                &alice,
                item.instance_id,
                &lref("missing"),
                &idem("lk_u0")
            )
            .await
            .unwrap_err()
            .code(),
        "ItemNotLocked"
    );
    assert_eq!(
        econ.player()
            .lock_item(
                &r,
                &alice,
                item.instance_id,
                LockKind::Trade,
                &lref("bad"),
                None,
                &idem("lk_bad"),
            )
            .await
            .unwrap_err()
            .code(),
        "InvalidInput"
    );

    // 2. LockKind::Custom("minigame") with 20s TTL -> blocks transfer/split & wrong-ref unlock -> lazy expiry clears!
    let mg_ref = lref("minigame_order_101");
    let locked = econ
        .player()
        .lock_item(
            &r,
            &alice,
            item.instance_id,
            LockKind::Custom("minigame".to_string()),
            &mg_ref,
            Some(start + Duration::seconds(20)),
            &idem("lk_mg"),
        )
        .await
        .unwrap();
    assert_eq!(
        econ.player()
            .unlock_item(
                &r,
                &alice,
                item.instance_id,
                &lref("wrong_ref"),
                &idem("lk_wrong")
            )
            .await
            .unwrap_err()
            .code(),
        "LockOwnerMismatch"
    );
    assert_eq!(
        econ.player()
            .split_item(&r, &alice, item.instance_id, 1, &idem("lk_sp_blocked"))
            .await
            .unwrap_err()
            .code(),
        "ItemAlreadyLocked"
    );

    // Advance 25s -> lazy expired lock cleared on update_metadata AND emits ItemUnlocked(lock_expired)!
    clock.advance(Duration::seconds(25));
    let patched = econ
        .player()
        .update_metadata(
            &r,
            &alice,
            item.instance_id,
            locked.version,
            None,
            MetadataPatch::MergePatch(json!({ "power": 75 })),
            &idem("lk_lazy_patch"),
        )
        .await
        .unwrap();
    assert!(patched.lock.is_none());
    let trace = econ
        .debug()
        .trace_item(&r, item.instance_id, None, 50)
        .await
        .unwrap();
    assert!(trace.items.iter().any(|e| matches!(
        e,
        TimelineEntry::Committed(ev)
            if ev.event_type == EventType::ItemUnlocked
                && ev.reason_code.as_deref() == Some("lock_expired")
                && ev.source == EventSource::ExpirySweeper
    )));

    // 3. GuildBank lock without TTL -> rescued by admin force_unlock_item.
    econ.player()
        .lock_item(
            &r,
            &alice,
            item.instance_id,
            LockKind::GuildBank,
            &lref("guild_op_7"),
            None,
            &idem("lk_guild"),
        )
        .await
        .unwrap();
    let rescued = econ
        .admin()
        .force_unlock_item(&ctx, &r, item.instance_id)
        .await
        .unwrap();
    assert!(rescued.lock.is_none());

    // 4. Prepare/Commit Transfer TOCTOU: mid-prepare version change -> StaleVersion; TTL expiry -> PreparedTokenExpired.
    let tok_stale = econ
        .player()
        .prepare_transfer_item(&r, &alice, item.instance_id, &bob, None, &bag_std)
        .await
        .unwrap();
    let updated = econ
        .player()
        .update_metadata(
            &r,
            &alice,
            item.instance_id,
            rescued.version,
            None,
            MetadataPatch::MergePatch(json!({ "polished": true })),
            &idem("lk_mid_patch"),
        )
        .await
        .unwrap();
    assert_eq!(
        econ.player()
            .commit_prepared_transfer(&tok_stale, &idem("lk_commit_stale"))
            .await
            .unwrap_err()
            .code(),
        "StaleVersion"
    );

    let tok_exp = econ
        .player()
        .prepare_transfer_item(&r, &alice, updated.instance_id, &bob, None, &bag_std)
        .await
        .unwrap();
    clock.advance(Duration::seconds(35)); // past 30s prepared_token_ttl
    assert_eq!(
        econ.player()
            .commit_prepared_transfer(&tok_exp, &idem("lk_commit_exp"))
            .await
            .unwrap_err()
            .code(),
        "PreparedTokenExpired"
    );

    // 5. Open trade lock refuses admin force_unlock_item, and prepare_trade_commit catches TTL expiry in-tx!
    let tr = econ
        .player()
        .open_trade(
            &r,
            &alice,
            None,
            &bob,
            None,
            Duration::minutes(10),
            &idem("lk_open_t"),
        )
        .await
        .unwrap();
    let tr = econ
        .player()
        .add_trade_item(&r, &alice, tr.trade_id, item.instance_id, &idem("lk_add_t"))
        .await
        .unwrap();
    assert_eq!(
        econ.admin()
            .force_unlock_item(&ctx, &r, item.instance_id)
            .await
            .unwrap_err()
            .code(),
        "InvalidInput"
    );
    econ.player()
        .confirm_trade(&r, &alice, tr.trade_id, tr.revision, &idem("lk_ca"))
        .await
        .unwrap();
    econ.player()
        .confirm_trade(&r, &bob, tr.trade_id, tr.revision, &idem("lk_cb"))
        .await
        .unwrap();
    let tr_tok_exp = econ
        .player()
        .prepare_trade_commit(&r, tr.trade_id, tr.revision)
        .await
        .unwrap();
    clock.advance(Duration::seconds(35));
    assert_eq!(
        econ.player()
            .commit_prepared_trade(&alice, &tr_tok_exp, &idem("lk_tr_exp"))
            .await
            .unwrap_err()
            .code(),
        "PreparedTokenExpired"
    );

    let tr_tok_ok = econ
        .player()
        .prepare_trade_commit(&r, tr.trade_id, tr.revision)
        .await
        .unwrap();
    let committed = econ
        .player()
        .commit_prepared_trade(&alice, &tr_tok_ok, &idem("lk_tr_ok"))
        .await
        .unwrap();
    assert_eq!(committed.status, TradeStatus::Committed);

    assert!(econ.admin().verify_invariants().await.unwrap().is_ok());
    cleanup_schema(&econ, &schema).await;
}

/// E2E 4: Full LiveOps Incident Playbook, Safe Trade Recovery Under Breakers, Complete PG
/// Idempotency Replay Matrix, GDPR Erasure, and Time-Bounded Forensic Debug Pagination.
#[tokio::test]
async fn e2e_liveops_incident_runbook_forensics_gdpr_and_idempotency_replay_pg() {
    let start = DateTime::parse_from_rfc3339("2026-10-28T16:00:00Z")
        .unwrap()
        .with_timezone(&Utc);
    let clock = Arc::new(VirtualClock::new(start));
    let Some((econ, schema)) = setup_e2e("tm_e2e_ops", 4, Some(clock.clone())).await else {
        return;
    };
    let r = realm("prod-eu");
    let suspect = acct("suspect_pg_pii");
    let buyer = acct("innocent_pg_buyer");
    let gold = cur("gold");
    let bag_std = bag("backpack");
    let exploited = tmpl("bugged_orb");
    let ctx = admin_ctx();

    // 1. Seed with idempotency replays on grant_currency & mint_item.
    let g1 = econ
        .admin()
        .grant_currency(
            &ctx,
            &r,
            &buyer,
            None,
            &gold,
            CurrencyBucket::Free,
            None,
            1_000,
            &idem("ops_g_buyer"),
        )
        .await
        .unwrap();
    let g2 = econ
        .admin()
        .grant_currency(
            &ctx,
            &r,
            &buyer,
            None,
            &gold,
            CurrencyBucket::Free,
            None,
            1_000,
            &idem("ops_g_buyer"),
        )
        .await
        .unwrap();
    assert_eq!(g1, g2);

    let m1 = econ
        .admin()
        .mint_item(
            &ctx,
            &r,
            &exploited,
            &suspect,
            None,
            &bag_std,
            50,
            BindingPolicy::Unbound,
            json!({ "tier": 9 }),
            &idem("ops_m_orb"),
        )
        .await
        .unwrap();
    let m2 = econ
        .admin()
        .mint_item(
            &ctx,
            &r,
            &exploited,
            &suspect,
            None,
            &bag_std,
            50,
            BindingPolicy::Unbound,
            json!({ "tier": 9 }),
            &idem("ops_m_orb"),
        )
        .await
        .unwrap();
    assert_eq!(m1, m2);

    clock.advance(Duration::seconds(5));
    let t_open = econ
        .player()
        .open_trade(
            &r,
            &suspect,
            None,
            &buyer,
            None,
            Duration::minutes(5),
            &idem("ops_open"),
        )
        .await
        .unwrap();
    econ.player()
        .add_trade_item(
            &r,
            &suspect,
            t_open.trade_id,
            m1.instance_id,
            &idem("ops_add"),
        )
        .await
        .unwrap();
    econ.player()
        .set_trade_currency(
            &r,
            &buyer,
            t_open.trade_id,
            &gold,
            400,
            SpendPriority::SoonestExpiringFirst,
            &idem("ops_cur"),
        )
        .await
        .unwrap();

    // 2. Incident response: engage ALL circuit breakers simultaneously!
    clock.advance(Duration::seconds(5));
    let incident_ts = clock.now();
    econ.admin()
        .set_trading_paused(&ctx, &r, true)
        .await
        .unwrap();
    econ.admin()
        .set_auctions_paused(&ctx, &r, true)
        .await
        .unwrap();
    econ.admin()
        .set_account_quarantine(&ctx, &r, &suspect, true)
        .await
        .unwrap();
    econ.admin()
        .set_template_rule(
            &ctx,
            &TemplateRule {
                realm_id: r.clone(),
                template_id: exploited.clone(),
                max_stack_size: 10,
                binding_policy: BindingPolicy::AccountBound,
                retired: true,
                frozen: true,
            },
        )
        .await
        .unwrap();

    // Innocent buyer CAN safely cancel the open trade even while trading is paused!
    let c1 = econ
        .player()
        .cancel_trade(&r, &buyer, t_open.trade_id, &idem("ops_safe_cancel"))
        .await
        .unwrap();
    let c2 = econ
        .player()
        .cancel_trade(&r, &buyer, t_open.trade_id, &idem("ops_safe_cancel"))
        .await
        .unwrap();
    assert_eq!(c1, c2);
    assert_eq!(c1.status, TradeStatus::Cancelled);
    assert_eq!(
        econ.player()
            .spendable_balance(&r, &buyer, None, &gold)
            .await
            .unwrap(),
        1_000
    );

    // GM burns 30 duped orbs (idempotency replayed!).
    clock.advance(Duration::seconds(5));
    let b1 = econ
        .admin()
        .burn_item(&ctx, &r, m1.instance_id, 30, &idem("ops_burn_30"))
        .await
        .unwrap();
    let b2 = econ
        .admin()
        .burn_item(&ctx, &r, m1.instance_id, 30, &idem("ops_burn_30"))
        .await
        .unwrap();
    assert_eq!(b1, b2);
    assert_eq!(b1.unwrap().quantity, 20);

    // 3. GDPR anonymize suspect and query bounded time window [incident_ts, now] via opaque SubjectId!
    clock.advance(Duration::seconds(5));
    let anon = econ
        .admin()
        .anonymize_subject(&ctx, &r, &suspect)
        .await
        .unwrap();
    let end_ts = clock.now();

    let bounded_page = econ
        .debug()
        .debug_player(
            &r,
            &acct(&anon.subject_id.to_string()),
            Some(incident_ts),
            Some(end_ts),
            None,
            50,
        )
        .await
        .unwrap();
    assert!(bounded_page.items.len() >= 3);
    for entry in &bounded_page.items {
        assert!(entry.occurred_at() >= incident_ts && entry.occurred_at() <= end_ts);
    }

    assert!(econ.admin().verify_invariants().await.unwrap().is_ok());
    cleanup_schema(&econ, &schema).await;
}

/// E2E 5: Multi-Schema Namespacing + Multi-Realm Isolation on shared PostgreSQL 18 instance.
#[tokio::test]
async fn e2e_multi_schema_and_multi_realm_isolation_pg() {
    let Some((econ_a, schema_a)) = setup_e2e("tm_e2e_alpha", 4, None).await else {
        return;
    };
    let Some((econ_b, schema_b)) = setup_e2e("tm_e2e_beta", 4, None).await else {
        cleanup_schema(&econ_a, &schema_a).await;
        return;
    };

    let r_std = realm("standard");
    let r_hc = realm("hardcore");
    let alice = acct("alice");
    let gold = cur("gold");
    let shared_key = idem("shared_key_everywhere");
    let ctx = admin_ctx();

    // Same account, same currency, same idempotency key in schema A (standard & hardcore) AND schema B (standard)!
    econ_a
        .admin()
        .grant_currency(
            &ctx,
            &r_std,
            &alice,
            None,
            &gold,
            CurrencyBucket::Free,
            None,
            1_111,
            &shared_key,
        )
        .await
        .unwrap();
    econ_a
        .admin()
        .grant_currency(
            &ctx,
            &r_hc,
            &alice,
            None,
            &gold,
            CurrencyBucket::Free,
            None,
            2_222,
            &shared_key,
        )
        .await
        .unwrap();
    econ_b
        .admin()
        .grant_currency(
            &ctx,
            &r_std,
            &alice,
            None,
            &gold,
            CurrencyBucket::Free,
            None,
            3_333,
            &shared_key,
        )
        .await
        .unwrap();

    assert_eq!(
        econ_a
            .player()
            .spendable_balance(&r_std, &alice, None, &gold)
            .await
            .unwrap(),
        1_111
    );
    assert_eq!(
        econ_a
            .player()
            .spendable_balance(&r_hc, &alice, None, &gold)
            .await
            .unwrap(),
        2_222
    );
    assert_eq!(
        econ_b
            .player()
            .spendable_balance(&r_std, &alice, None, &gold)
            .await
            .unwrap(),
        3_333
    );

    assert!(econ_a.admin().verify_invariants().await.unwrap().is_ok());
    assert!(econ_b.admin().verify_invariants().await.unwrap().is_ok());
    cleanup_schema(&econ_a, &schema_a).await;
    cleanup_schema(&econ_b, &schema_b).await;
}

/// E2E 6: Negative Verification of the SQL-Side Invariant Auditor (`verify_invariants`)
/// and PostgreSQL CHECK Constraints.
///
/// Proves that `verify_invariants()` actively catches every structural & mathematical corruption
/// (`OrphanedTradeItemLock`, `UnlockedTradeOfferItem`, `EscrowBalanceMismatch`, `OrphanedEscrowFunds`,
/// `UnbalancedCurrencyAccounts`) rather than falsely reporting clean!
#[tokio::test]
async fn e2e_sql_invariant_auditor_tamper_detection_negative_verification() {
    let Some((econ, schema)) = setup_e2e("tm_e2e_tamper", 4, None).await else {
        return;
    };
    let r = realm("tamper-lab");
    let alice = acct("alice");
    let bob = acct("bob");
    let gold = cur("gold");
    let bag_std = bag("backpack");
    let ctx = admin_ctx();

    // Seed clean baseline: Alice has 2 items, Bob has 500 gold, open trade locks item1 + 200 gold.
    econ.admin()
        .grant_currency(
            &ctx,
            &r,
            &bob,
            None,
            &gold,
            CurrencyBucket::Free,
            None,
            500,
            &idem("tp_g"),
        )
        .await
        .unwrap();
    let item1 = econ
        .admin()
        .mint_item(
            &ctx,
            &r,
            &tmpl("sword"),
            &alice,
            None,
            &bag_std,
            1,
            BindingPolicy::Unbound,
            json!({}),
            &idem("tp_m1"),
        )
        .await
        .unwrap();
    let item2 = econ
        .admin()
        .mint_item(
            &ctx,
            &r,
            &tmpl("shield"),
            &alice,
            None,
            &bag_std,
            1,
            BindingPolicy::Unbound,
            json!({}),
            &idem("tp_m2"),
        )
        .await
        .unwrap();
    let trade = econ
        .player()
        .open_trade(
            &r,
            &alice,
            None,
            &bob,
            None,
            Duration::minutes(5),
            &idem("tp_o"),
        )
        .await
        .unwrap();
    econ.player()
        .add_trade_item(&r, &alice, trade.trade_id, item1.instance_id, &idem("tp_a"))
        .await
        .unwrap();
    econ.player()
        .set_trade_currency(
            &r,
            &bob,
            trade.trade_id,
            &gold,
            200,
            SpendPriority::SoonestExpiringFirst,
            &idem("tp_c"),
        )
        .await
        .unwrap();

    // Baseline must be 100% clean.
    assert!(econ.admin().verify_invariants().await.unwrap().is_ok());

    // 1. DB CHECK constraints must reject direct SQL corruption of quantity <= 0 or negative non-debt balance!
    assert!(
        trademaster_pg::stmt::query(&format!(
            "UPDATE {schema}.item_instances SET quantity = 0 WHERE instance_id = $1"
        ))
        .bind(item2.instance_id.as_uuid())
        .execute(econ.pool())
        .await
        .is_err(),
        "DB CHECK constraint must forbid quantity <= 0"
    );
    assert!(
        trademaster_pg::stmt::query(&format!(
            "UPDATE {schema}.currency_accounts SET balance = -1 WHERE NOT allow_negative"
        ))
        .execute(econ.pool())
        .await
        .is_err(),
        "DB CHECK constraint must forbid negative non-debt balance"
    );

    // 2. Inject 5 distinct corruptions via raw SQL to prove SQL verify_invariants detects ALL 5!
    // (a) OrphanedTradeItemLock on item2 (trade lock pointing to nonexistent trade UUID).
    let fake_trade_id = uuid::Uuid::now_v7().to_string();
    trademaster_pg::stmt::query(&format!(
        "UPDATE {schema}.item_instances SET lock_kind = 'trade', lock_ref = $2 WHERE instance_id = $1"
    ))
    .bind(item2.instance_id.as_uuid())
    .bind(&fake_trade_id)
    .execute(econ.pool())
    .await
    .unwrap();

    // (b) UnlockedTradeOfferItem on item1 (strip lock while trade_item_offers still lists it!).
    trademaster_pg::stmt::query(&format!(
        "UPDATE {schema}.item_instances SET lock_kind = NULL, lock_ref = NULL WHERE instance_id = $1"
    ))
    .bind(item1.instance_id.as_uuid())
    .execute(econ.pool())
    .await
    .unwrap();

    // (c) EscrowBalanceMismatch + UnbalancedCurrencyAccounts (tamper active trade escrow balance 200 -> 150).
    trademaster_pg::stmt::query(&format!(
        "UPDATE {schema}.currency_accounts SET balance = 150 WHERE account_key LIKE 'escrow:%'"
    ))
    .execute(econ.pool())
    .await
    .unwrap();

    // (d) OrphanedEscrowFunds (insert a stranded non-zero escrow account for a nonexistent trade).
    trademaster_pg::stmt::query(&format!(
        "INSERT INTO {schema}.currency_accounts \
         (account_key, realm_id, account_id, character_id, currency_id, bucket, expires_at, balance, allow_negative, version) \
         VALUES ($1, $2, 'escrow', NULL, 'gold', 'free', NULL, 77, FALSE, 1)"
    ))
    .bind(format!("escrow:{r}:trade:{fake_trade_id}:gold"))
    .bind(r.as_str())
    .execute(econ.pool())
    .await
    .unwrap();

    let tampered = econ.admin().verify_invariants().await.unwrap();
    assert!(!tampered.is_ok(), "auditor MUST flag injected corruptions!");
    assert!(tampered.violations.iter().any(|v| matches!(
        v,
        InvariantViolation::OrphanedTradeItemLock { instance_id, .. } if *instance_id == item2.instance_id
    )));
    assert!(tampered.violations.iter().any(|v| matches!(
        v,
        InvariantViolation::UnlockedTradeOfferItem { trade_id, instance_id }
            if *trade_id == trade.trade_id && *instance_id == item1.instance_id
    )));
    assert!(tampered.violations.iter().any(|v| matches!(
        v,
        InvariantViolation::EscrowBalanceMismatch {
            expected_escrow: 200,
            actual_escrow: 150,
            ..
        }
    )));
    assert!(tampered.violations.iter().any(|v| matches!(
        v,
        InvariantViolation::OrphanedEscrowFunds { balance: 77, .. }
    )));
    assert!(tampered.violations.iter().any(|v| matches!(
        v,
        InvariantViolation::UnbalancedCurrencyAccounts { net_sum: 27, .. } // -50 + 77 = +27
    )));

    cleanup_schema(&econ, &schema).await;
}
