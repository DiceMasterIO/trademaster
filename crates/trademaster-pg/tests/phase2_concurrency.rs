//! Live PostgreSQL concurrency & anti-dupe tests for Phase 2 crafting, auctions, LiveOps, and upgrades.
#![allow(clippy::unwrap_used, clippy::expect_used)]

use chrono::{DateTime, Duration, Utc};
use flate2::read::GzDecoder;
use serde_json::json;
use sha2::{Digest, Sha256};
use std::io::{BufRead, BufReader};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::sync::Barrier;
use trademaster_domain::{
    AccountId, AdminContext, AuctionSearchFilter, AuctionStatus, BindingPolicy, ContainerId,
    CraftCatalyst, CraftCurrencyFee, CraftItemInput, CraftOutputSpec, CraftRequest, CurrencyBucket,
    CurrencyId, EconomyError, EventType, IdempotencyKey, LockKind, LockRef, OperatorId,
    PayoutStatus, PostAuctionRequest, ProviderTxId, RealmId, RollbackItemStatus, RollbackMode,
    SpendPriority, TemplateId, TemplateRule, TimelineEntry, VirtualClock,
};
use trademaster_pg::migrate::{run_migrations, run_migrations_up_to};
use trademaster_pg::{
    PartitionArchiveOptions, PgConfig, PgEconomy, validate_weekly_partition_name,
};
use uuid::Uuid;

fn test_db_url() -> Option<String> {
    if let Ok(url) = std::env::var("DATABASE_URL")
        && !url.trim().is_empty()
    {
        return Some(url);
    }
    if std::env::var("CI").is_ok() {
        panic!("DATABASE_URL must be set when running in CI");
    }
    None
}

fn unique_schema(prefix: &str) -> String {
    let hex = Uuid::now_v7().simple().to_string();
    format!("{prefix}_{}", &hex[..12])
}

async fn drop_schema(econ: &PgEconomy, schema: &str) {
    let _ = trademaster_pg::stmt::query(&format!("DROP SCHEMA IF EXISTS {schema} CASCADE"))
        .execute(econ.pool())
        .await;
}

fn r(s: &str) -> RealmId {
    RealmId::new(s).unwrap()
}
fn a(s: &str) -> AccountId {
    AccountId::new(s).unwrap()
}
fn t(s: &str) -> TemplateId {
    TemplateId::new(s).unwrap()
}
fn c(s: &str) -> CurrencyId {
    CurrencyId::new(s).unwrap()
}
fn cont(s: &str) -> ContainerId {
    ContainerId::new(s).unwrap()
}
fn k(s: &str) -> IdempotencyKey {
    IdempotencyKey::new(s).unwrap()
}
fn admin() -> AdminContext {
    AdminContext::new(OperatorId::new("gm_pg_v05").unwrap(), "phase2_pg_test").unwrap()
}
fn t0() -> DateTime<Utc> {
    DateTime::parse_from_rfc3339("2026-12-20T12:00:00Z")
        .unwrap()
        .with_timezone(&Utc)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn pg_concurrent_crafting_race_and_sidecar_hook_rollback() {
    let Some(url) = test_db_url() else { return };
    let schema = unique_schema("tm_craft");
    let econ = PgEconomy::connect(&url, PgConfig::with_schema(&schema))
        .await
        .unwrap();
    econ.migrate().await.unwrap();

    let realm = r("eu-1");
    let smith = a("smith");
    let gold = c("gold");
    let bag = cont("backpack");

    econ.admin()
        .grant_currency(
            &admin(),
            &realm,
            &smith,
            None,
            &gold,
            CurrencyBucket::Free,
            None,
            10_000,
            &k("cg1"),
        )
        .await
        .unwrap();
    let ore1 = econ
        .admin()
        .mint_item(
            &admin(),
            &realm,
            &t("iron_ore"),
            &smith,
            None,
            &bag,
            50,
            BindingPolicy::Unbound,
            json!({}),
            &k("co1"),
        )
        .await
        .unwrap();
    let ore2 = econ
        .admin()
        .mint_item(
            &admin(),
            &realm,
            &t("iron_ore"),
            &smith,
            None,
            &bag,
            50,
            BindingPolicy::Unbound,
            json!({}),
            &k("co2"),
        )
        .await
        .unwrap();
    let hammer = econ
        .admin()
        .mint_item(
            &admin(),
            &realm,
            &t("hammer"),
            &smith,
            None,
            &bag,
            1,
            BindingPolicy::AccountBound,
            json!({}),
            &k("ch1"),
        )
        .await
        .unwrap();

    // Studio sidecar table checked inside craft_with_hook!
    trademaster_pg::stmt::query(&format!(
        "CREATE TABLE {schema}.recipe_unlocks (account_id TEXT NOT NULL, recipe_id TEXT NOT NULL, unlocked BOOLEAN NOT NULL, PRIMARY KEY (account_id, recipe_id))"
    ))
    .execute(econ.pool())
    .await
    .unwrap();
    trademaster_pg::stmt::query(&format!(
        "INSERT INTO {schema}.recipe_unlocks (account_id, recipe_id, unlocked) VALUES ('smith', 'legendary_helm', FALSE)"
    ))
    .execute(econ.pool())
    .await
    .unwrap();

    let blocked_req = CraftRequest {
        realm_id: realm.clone(),
        account_id: smith.clone(),
        character_id: None,
        recipe_id: "legendary_helm".to_string(),
        inputs: vec![CraftItemInput {
            template_id: t("iron_ore"),
            instance_ids: vec![ore1.instance_id, ore2.instance_id],
            total_quantity: 20,
        }],
        catalysts: vec![CraftCatalyst {
            instance_id: hammer.instance_id,
            required_template_id: t("hammer"),
        }],
        currency_fees: vec![CraftCurrencyFee {
            currency_id: gold.clone(),
            amount: 100,
            priority: SpendPriority::SoonestExpiringFirst,
        }],
        outputs: vec![CraftOutputSpec {
            template_id: t("helm"),
            quantity: 1,
            binding_policy: BindingPolicy::Unbound,
            container_id: bag.clone(),
            metadata: json!({"armor": 55}),
        }],
        rng_seed: Some("seed-hook".to_string()),
    };

    let s_clone = schema.clone();
    let hook_err = econ
        .player()
        .craft_with_hook(&blocked_req, &k("hook_fail"), async move |conn, req, _| {
            let unlocked: Option<bool> = trademaster_pg::stmt::query_scalar(&format!(
                "SELECT unlocked FROM {s_clone}.recipe_unlocks WHERE account_id = $1 AND recipe_id = $2"
            ))
            .bind(req.account_id.as_str())
            .bind(&req.recipe_id)
            .fetch_optional(&mut *conn)
            .await
            .map_err(|e| EconomyError::Internal { message: e.to_string() })?;
            if unlocked != Some(true) {
                return Err(EconomyError::InvalidInput {
                    field: "recipe_id".to_string(),
                    reason: "recipe not unlocked".to_string(),
                });
            }
            Ok(())
        })
        .await
        .unwrap_err();
    assert!(matches!(hook_err, EconomyError::InvalidInput { .. }));
    // Confirm ZERO materials or gold were consumed on hook rollback!
    assert_eq!(
        econ.player()
            .get_item(&realm, ore1.instance_id)
            .await
            .unwrap()
            .unwrap()
            .quantity,
        50
    );
    assert_eq!(
        econ.player()
            .spendable_balance(&realm, &smith, None, &gold)
            .await
            .unwrap(),
        10_000
    );

    // Now launch a 20-way concurrent crafting race on the exact same 100 ore (20 ore per craft -> strictly 5 succeed!).
    let workers = 20usize;
    let barrier = Arc::new(Barrier::new(workers));
    let wins = Arc::new(AtomicUsize::new(0));
    let mut handles = Vec::with_capacity(workers);

    for i in 0..workers {
        let e = econ.clone();
        let bar = Arc::clone(&barrier);
        let w = Arc::clone(&wins);
        let req = CraftRequest {
            realm_id: realm.clone(),
            account_id: smith.clone(),
            character_id: None,
            recipe_id: "iron_bar".to_string(),
            inputs: vec![CraftItemInput {
                template_id: t("iron_ore"),
                instance_ids: vec![ore1.instance_id, ore2.instance_id],
                total_quantity: 20,
            }],
            catalysts: vec![CraftCatalyst {
                instance_id: hammer.instance_id,
                required_template_id: t("hammer"),
            }],
            currency_fees: vec![CraftCurrencyFee {
                currency_id: gold.clone(),
                amount: 100,
                priority: SpendPriority::SoonestExpiringFirst,
            }],
            outputs: vec![CraftOutputSpec {
                template_id: t("iron_bar"),
                quantity: 1,
                binding_policy: BindingPolicy::Unbound,
                container_id: bag.clone(),
                metadata: json!({"worker": i}),
            }],
            rng_seed: Some(format!("seed-{i}")),
        };
        handles.push(tokio::spawn(async move {
            bar.wait().await;
            match e.player().craft(&req, &k(&format!("race_craft_{i}"))).await {
                Ok(_) => {
                    w.fetch_add(1, Ordering::SeqCst);
                }
                Err(EconomyError::InsufficientQuantity { .. } | EconomyError::NotFound { .. }) => {}
                Err(other) => panic!("unexpected craft race error: {other:?}"),
            }
        }));
    }
    for h in handles {
        h.await.unwrap();
    }

    // 50 + 50 = 100 ore; each craft consumes 20 -> once ore1 is deleted, workers listing ore1 get NotFound.
    // Crucially: exact conservation holds — total iron_bar minted * 20 + remaining ore == 100, and gold == 10000 - wins*100!
    let w = wins.load(Ordering::SeqCst) as i64;
    assert!((1..=5).contains(&w));
    let rem1 = econ
        .player()
        .get_item(&realm, ore1.instance_id)
        .await
        .unwrap()
        .map_or(0, |x| x.quantity);
    let rem2 = econ
        .player()
        .get_item(&realm, ore2.instance_id)
        .await
        .unwrap()
        .map_or(0, |x| x.quantity);
    assert_eq!(
        w * 20 + rem1 + rem2,
        100,
        "strict ore conservation violated!"
    );
    assert_eq!(
        econ.player()
            .spendable_balance(&realm, &smith, None, &gold)
            .await
            .unwrap(),
        10_000 - w * 100
    );

    let report = econ.admin().verify_invariants().await.unwrap();
    assert!(report.is_ok(), "violations: {:?}", report.violations);
    drop_schema(&econ, &schema).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn pg_auction_20_bidder_war_buyout_races_soft_close_and_invariants() {
    let Some(url) = test_db_url() else { return };
    let schema = unique_schema("tm_ah_war");
    let clock = Arc::new(VirtualClock::new(t0()));
    let econ = PgEconomy::connect(&url, PgConfig::with_schema(&schema))
        .await
        .unwrap()
        .with_clock(clock.clone());
    econ.migrate().await.unwrap();

    let realm = r("us-west");
    let seller = a("seller");
    let gold = c("gold");
    let bag = cont("backpack");

    econ.admin()
        .grant_currency(
            &admin(),
            &realm,
            &seller,
            None,
            &gold,
            CurrencyBucket::Free,
            None,
            500,
            &k("gs"),
        )
        .await
        .unwrap();
    let sword = econ
        .admin()
        .mint_item(
            &admin(),
            &realm,
            &t("vorpal_blade"),
            &seller,
            None,
            &bag,
            1,
            BindingPolicy::Unbound,
            json!({"tier": "S"}),
            &k("ms"),
        )
        .await
        .unwrap();

    let bidders: Vec<AccountId> = (0..20).map(|i| a(&format!("bidder_{i}"))).collect();
    for (i, b) in bidders.iter().enumerate() {
        econ.admin()
            .grant_currency(
                &admin(),
                &realm,
                b,
                None,
                &gold,
                CurrencyBucket::Paid,
                None,
                10_000,
                &k(&format!("gb_{i}")),
            )
            .await
            .unwrap();
    }

    let listing = econ
        .player()
        .create_auction(
            &PostAuctionRequest {
                realm_id: realm.clone(),
                seller_account_id: seller.clone(),
                seller_character_id: None,
                instance_id: sword.instance_id,
                valuation_bucket: Some("tier_s".to_string()),
                currency_id: gold.clone(),
                starting_bid: 1_000,
                min_increment: 100,
                buyout_price: Some(8_000),
                listing_deposit: 100,
                deposit_spend_priority: SpendPriority::SoonestExpiringFirst,
                tax_bps: 500,
                extend_on_late_bid_secs: 60,
                expires_at: t0() + Duration::seconds(120),
            },
            &k("ah_post_1"),
        )
        .await
        .unwrap();

    // 20 concurrent bidders place escalating bids (1000, 1100, ..., 2900) behind a Barrier!
    let barrier = Arc::new(Barrier::new(bidders.len()));
    let mut handles = Vec::with_capacity(bidders.len());
    for (i, b) in bidders.iter().enumerate() {
        let e = econ.clone();
        let bar = Arc::clone(&barrier);
        let rm = realm.clone();
        let bg = bag.clone();
        let bidder = b.clone();
        let lid = listing.listing_id;
        let amount = 1_000 + (i as i64) * 100;
        handles.push(tokio::spawn(async move {
            bar.wait().await;
            let _ = e
                .player()
                .place_bid(
                    &rm,
                    lid,
                    &bidder,
                    None,
                    &bg,
                    amount,
                    SpendPriority::PaidBeforeFree,
                    &k(&format!("war_bid_{i}")),
                )
                .await;
        }));
    }
    for h in handles {
        h.await.unwrap();
    }

    // Exactly ONE highest bidder holds locked funds; ALL 19 other bidders have full 10,000 refunded!
    let live = econ
        .player()
        .get_auction(&realm, listing.listing_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(live.status, AuctionStatus::Active);
    let win_bid = live.highest_bid.unwrap();
    let win_bidder = live.highest_bidder_account_id.clone().unwrap();
    for b in &bidders {
        let bal = econ
            .player()
            .spendable_balance(&realm, b, None, &gold)
            .await
            .unwrap();
        if b == &win_bidder {
            assert_eq!(bal, 10_000 - win_bid);
        } else {
            assert_eq!(
                bal, 10_000,
                "outbid bidder {b} did not receive full refund!"
            );
        }
    }

    // CQRS search reflects live highest bid.
    let search = econ
        .player()
        .search_auctions(&AuctionSearchFilter {
            realm_id: realm.clone(),
            template_id: Some(t("vorpal_blade")),
            valuation_bucket: Some("tier_s".to_string()),
            currency_id: Some(gold.clone()),
            max_buyout_price: Some(9_000),
            metadata_contains: Some(json!({"tier": "S"})),
            limit: 20,
            after: None,
        })
        .await
        .unwrap();
    assert_eq!(search.len(), 1);
    assert_eq!(search[0].current_price, win_bid);

    // Advance past expiry and race buyout vs expiry sweeper!
    clock.advance(Duration::seconds(130));
    let race_bar = Arc::new(Barrier::new(2));
    let e1 = econ.clone();
    let e2 = econ.clone();
    let b1 = Arc::clone(&race_bar);
    let b2 = Arc::clone(&race_bar);
    let rm1 = realm.clone();
    let bg1 = bag.clone();
    let buy_actor = bidders[0].clone();
    let lid = listing.listing_id;

    let t_buy = tokio::spawn(async move {
        b1.wait().await;
        e1.player()
            .buyout_auction(
                &rm1,
                lid,
                &buy_actor,
                None,
                &bg1,
                SpendPriority::PaidBeforeFree,
                &k("late_buyout"),
            )
            .await
    });
    let t_sweep = tokio::spawn(async move {
        b2.wait().await;
        e2.sweeper().sweep_expired_auctions(10).await
    });
    let (r_buy, r_sweep) = tokio::join!(t_buy, t_sweep);
    assert!(
        r_buy.unwrap().is_err(),
        "expired listing cannot be bought out"
    );
    // The sweeper skips a row the losing buyout holds at that moment; the next run settles it.
    // Settling must happen exactly once either way.
    let raced = r_sweep.unwrap().unwrap();
    let retried = econ.sweeper().sweep_expired_auctions(10).await.unwrap();
    assert_eq!(raced + retried, 1);

    // Seller got net payout (95% of win_bid) + 100 deposit refund!
    let expected_tax = (win_bid * 500) / 10_000;
    let expected_net = win_bid - expected_tax;
    assert_eq!(
        econ.player()
            .spendable_balance(&realm, &seller, None, &gold)
            .await
            .unwrap(),
        500 + expected_net
    );
    assert_eq!(
        econ.player()
            .get_item(&realm, sword.instance_id)
            .await
            .unwrap()
            .unwrap()
            .account_id,
        win_bidder
    );

    // debug_listing returns full chronological audit including outbid refunds!
    let tl = econ
        .debug()
        .debug_listing(&realm, listing.listing_id, None, 100)
        .await
        .unwrap();
    assert!(tl.items.iter().any(
        |e| matches!(e, TimelineEntry::Committed(ev) if ev.event_type == EventType::AuctionPosted)
    ));
    assert!(tl.items.iter().any(
        |e| matches!(e, TimelineEntry::Committed(ev) if ev.event_type == EventType::AuctionExpired)
    ));

    let report = econ.admin().verify_invariants().await.unwrap();
    assert!(report.is_ok(), "violations: {:?}", report.violations);
    assert_eq!(report.auctions_checked, 1);
    drop_schema(&econ, &schema).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pg_liveops_rollbacks_chargebacks_forward_upgrade_and_partition_archival() {
    let Some(url) = test_db_url() else { return };
    let schema = unique_schema("tm_upg");
    let clock = Arc::new(VirtualClock::new(t0()));
    let cfg = PgConfig::with_schema(&schema);
    let econ = PgEconomy::connect(&url, cfg.clone())
        .await
        .unwrap()
        .with_clock(clock.clone());

    // 1. Migrate ONLY to v1 (0001_initial) and populate live v0.1 economy state!
    run_migrations_up_to(econ.pool(), econ.config(), 1)
        .await
        .unwrap();

    let realm = r("live");
    let alice = a("alice");
    let bob = a("bob");
    let charlie = a("charlie");
    let gems = c("gems");
    let bag = cont("backpack");

    econ.admin()
        .grant_currency(
            &admin(),
            &realm,
            &alice,
            None,
            &gems,
            CurrencyBucket::Paid,
            None,
            2_000,
            &k("v1_g"),
        )
        .await
        .unwrap();
    let relic = econ
        .admin()
        .mint_item(
            &admin(),
            &realm,
            &t("ancient_ring"),
            &alice,
            None,
            &bag,
            1,
            BindingPolicy::Unbound,
            json!({"v": 1}),
            &k("v1_m"),
        )
        .await
        .unwrap();
    assert!(econ.admin().verify_invariants().await.unwrap().is_ok());

    // 2. Perform live forward upgrade v1 -> v2!
    run_migrations(econ.pool(), econ.config()).await.unwrap();
    assert!(econ.admin().verify_invariants().await.unwrap().is_ok());

    // 3. Test 3-mode rollbacks on live Postgres after upgrade!
    econ.player()
        .transfer_item(
            &realm,
            &alice,
            relic.instance_id,
            &bob,
            None,
            &bag,
            None,
            &k("mv1"),
        )
        .await
        .unwrap();
    let move_tx = econ
        .debug()
        .trace_item(&realm, relic.instance_id, None, 50)
        .await
        .unwrap()
        .items
        .into_iter()
        .rev()
        .find_map(|e| match e {
            TimelineEntry::Committed(ev) if ev.event_type == EventType::ItemMovedContainer => {
                Some(ev.tx_id)
            }
            _ => None,
        })
        .unwrap();
    // Move downstream Bob -> Charlie.
    econ.player()
        .transfer_item(
            &realm,
            &bob,
            relic.instance_id,
            &charlie,
            None,
            &bag,
            None,
            &k("mv2"),
        )
        .await
        .unwrap();

    let dry = econ
        .admin()
        .rollback_tx(
            &admin(),
            &realm,
            move_tx,
            RollbackMode::DryRun,
            &k("rb_dry"),
        )
        .await
        .unwrap();
    assert!(!dry.executed);
    assert_eq!(dry.items[0].status, RollbackItemStatus::MovedDownstream);

    assert!(matches!(
        econ.admin()
            .rollback_tx(
                &admin(),
                &realm,
                move_tx,
                RollbackMode::Strict,
                &k("rb_strict")
            )
            .await,
        Err(EconomyError::RollbackBlocked { .. })
    ));

    let comp = econ
        .admin()
        .rollback_tx(
            &admin(),
            &realm,
            move_tx,
            RollbackMode::Compensating,
            &k("rb_comp"),
        )
        .await
        .unwrap();
    assert!(comp.executed);
    assert_eq!(comp.tainted_items, vec![relic.instance_id]);
    assert_eq!(
        econ.player()
            .get_item(&realm, relic.instance_id)
            .await
            .unwrap()
            .unwrap()
            .metadata["tainted"],
        true
    );

    // 4. Test IAP chargeback clawback with negative debt + auto-quarantine + GDPR scrub!
    let ptx = ProviderTxId::new("apple_iap_777").unwrap();
    econ.admin()
        .grant_currency_with_provider(
            &admin(),
            &realm,
            &ptx,
            &bob,
            None,
            &gems,
            CurrencyBucket::Paid,
            None,
            1_500,
            &k("iap_bob"),
        )
        .await
        .unwrap();
    econ.player()
        .transfer_currency(
            &realm,
            &bob,
            None,
            &charlie,
            None,
            &gems,
            1_200,
            SpendPriority::PaidBeforeFree,
            &k("bob_spend"),
        )
        .await
        .unwrap();
    let cb = econ
        .admin()
        .execute_chargeback_clawback(&admin(), &realm, &ptx, true, &k("cb_bob"))
        .await
        .unwrap();
    assert_eq!(cb.resulting_balance, -1_200);
    assert!(cb.account_quarantined);
    assert!(matches!(
        econ.admin()
            .execute_chargeback_clawback(&admin(), &realm, &ptx, true, &k("cb_bob_dup"))
            .await,
        Err(EconomyError::AlreadyClawedBack { .. })
    ));

    // GDPR anonymization scrubs iap_currency_grants.account_id cleanly!
    econ.admin()
        .anonymize_subject(&admin(), &realm, &bob)
        .await
        .unwrap();
    let leaked_iap: i64 = trademaster_pg::stmt::query_scalar(&format!(
        "SELECT COUNT(*) FROM {schema}.iap_currency_grants WHERE account_id = 'bob'"
    ))
    .fetch_one(econ.pool())
    .await
    .unwrap();
    assert_eq!(leaked_iap, 0);

    // 5. Test zero-vacuum weekly partition archival: detach -> stream .ndjson.gz -> SHA-256 verify -> drop.
    // Advance virtual clock 200 days forward so initial partitions are older than 30 days retention!
    clock.advance(Duration::days(200));
    let detached = econ.sweeper().detach_expired_partitions(30).await.unwrap();
    assert!(
        !detached.is_empty(),
        "expected older weekly partitions to be detached cleanly"
    );
    let listed = econ.sweeper().list_detached_partitions().await.unwrap();
    assert_eq!(listed.len(), detached.len());

    // Ensure identifier guard rejects arbitrary table names & SQL injection strings.
    assert!(validate_weekly_partition_name("item_instances").is_err());
    assert!(validate_weekly_partition_name("ledger_entries_2026w01; DROP TABLE x").is_err());
    assert!(validate_weekly_partition_name("ledger_entries_2026w01").is_ok());

    // Pre-create live attached partitions around `now` and prove archival refuses to touch attached partitions!
    econ.sweeper().maintain_singleton().await.unwrap();
    let attached_part: String = trademaster_pg::stmt::query_scalar(&format!(
        "SELECT c.relname FROM pg_inherits i \
         JOIN pg_class c ON c.oid = i.inhrelid \
         JOIN pg_class p ON p.oid = i.inhparent \
         JOIN pg_namespace n ON n.oid = p.relnamespace \
         WHERE n.nspname = '{schema}' AND p.relname = 'ledger_entries' \
         ORDER BY c.relname DESC LIMIT 1"
    ))
    .fetch_one(econ.pool())
    .await
    .unwrap();
    assert!(matches!(
        econ.sweeper().drop_detached_partition(&attached_part).await,
        Err(EconomyError::InvalidInput { .. })
    ));

    // Resume already-detached partitions, stream to gzipped NDJSON + SHA-256 manifest, and drop!
    let archive_dir = std::env::temp_dir().join(format!("tm_archive_test_{schema}"));
    let opts = PartitionArchiveOptions {
        retention_days: 30,
        output_dir: archive_dir.clone(),
        compress_gzip: true,
        drop_after_export: true,
        include_already_detached: true,
    };
    let report = econ
        .sweeper()
        .archive_expired_partitions(&opts)
        .await
        .unwrap();
    assert_eq!(report.archived.len(), detached.len());
    assert_eq!(report.dropped.len(), detached.len());

    let mut total_archived_rows = 0u64;
    for art in &report.archived {
        assert!(art.dropped);
        assert_eq!(art.format, "ndjson+gzip");
        let raw_bytes = std::fs::read(&art.file_path).unwrap();
        assert_eq!(raw_bytes.len() as u64, art.bytes_written);
        assert_eq!(hex::encode(Sha256::digest(&raw_bytes)), art.sha256);

        let manifest: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(&art.manifest_path).unwrap()).unwrap();
        assert_eq!(manifest["sha256"], art.sha256);
        assert_eq!(manifest["dropped"], true);

        // Decompress gzip and parse every single NDJSON row!
        let decoder = GzDecoder::new(std::fs::File::open(&art.file_path).unwrap());
        let mut parsed_rows = 0u64;
        for line in BufReader::new(decoder).lines() {
            let line = line.unwrap();
            let parsed: serde_json::Value = serde_json::from_str(&line).unwrap();
            assert!(parsed.is_object());
            parsed_rows += 1;
        }
        assert_eq!(parsed_rows, art.row_count);
        total_archived_rows += parsed_rows;
    }
    assert!(
        total_archived_rows > 0,
        "expected archived ledger/event partitions to contain persisted historical rows"
    );

    // Every detached table must now be dropped from PostgreSQL!
    assert!(
        econ.sweeper()
            .list_detached_partitions()
            .await
            .unwrap()
            .is_empty()
    );
    let _ = std::fs::remove_dir_all(&archive_dir);

    assert!(econ.admin().verify_invariants().await.unwrap().is_ok());
    drop_schema(&econ, &schema).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pg_auction_lock_security_trade_and_auction_rollbacks_and_checkpoint_pruning() {
    let Some(url) = test_db_url() else { return };
    let schema = unique_schema("tm_sec");
    let clock = Arc::new(VirtualClock::new(t0()));
    let econ = PgEconomy::connect(&url, PgConfig::with_schema(&schema))
        .await
        .unwrap()
        .with_clock(clock.clone());
    econ.migrate().await.unwrap();

    let realm = r("sec-realm");
    let alice = a("alice");
    let bob = a("bob");
    let gold = c("gold");
    let bag = cont("backpack");

    for acc in [&alice, &bob] {
        econ.admin()
            .grant_currency(
                &admin(),
                &realm,
                acc,
                None,
                &gold,
                CurrencyBucket::Paid,
                None,
                10_000,
                &k(&format!("sg_{acc}")),
            )
            .await
            .unwrap();
    }

    // 1. Anti-dupe lock security: lock_item(LockKind::Auction) & unlock_item(auction listing) MUST fail!
    let blade = econ
        .admin()
        .mint_item(
            &admin(),
            &realm,
            &t("blade"),
            &alice,
            None,
            &bag,
            1,
            BindingPolicy::Unbound,
            json!({}),
            &k("m_blade"),
        )
        .await
        .unwrap();
    let bad_lock = econ
        .player()
        .lock_item(
            &realm,
            &alice,
            blade.instance_id,
            LockKind::Auction,
            &LockRef::new("forged").unwrap(),
            None,
            &k("bad_alock"),
        )
        .await
        .unwrap_err();
    assert!(matches!(bad_lock, EconomyError::InvalidInput { .. }));

    let listing = econ
        .player()
        .create_auction(
            &PostAuctionRequest {
                realm_id: realm.clone(),
                seller_account_id: alice.clone(),
                seller_character_id: None,
                instance_id: blade.instance_id,
                valuation_bucket: None,
                currency_id: gold.clone(),
                starting_bid: 500,
                min_increment: 50,
                buyout_price: Some(2_000),
                listing_deposit: 100,
                deposit_spend_priority: SpendPriority::PaidBeforeFree,
                tax_bps: 1_000,
                extend_on_late_bid_secs: 0,
                expires_at: t0() + Duration::hours(2),
            },
            &k("sec_ah_post"),
        )
        .await
        .unwrap();
    let bad_unlock = econ
        .player()
        .unlock_item(
            &realm,
            &alice,
            blade.instance_id,
            &LockRef::new(listing.listing_id.to_string()).unwrap(),
            &k("bad_aunlock"),
        )
        .await
        .unwrap_err();
    assert!(matches!(bad_unlock, EconomyError::LockOwnerMismatch { .. }));

    // prepare_auction_buyout rejects self-buyout; commit_prepared_auction_buyout rejects frozen template!
    assert!(matches!(
        econ.player()
            .prepare_auction_buyout(&realm, listing.listing_id, alice.clone(), None, bag.clone())
            .await,
        Err(EconomyError::InvalidInput { .. })
    ));
    let prep = econ
        .player()
        .prepare_auction_buyout(&realm, listing.listing_id, bob.clone(), None, bag.clone())
        .await
        .unwrap();
    econ.admin()
        .set_template_rule(
            &admin(),
            &TemplateRule {
                realm_id: realm.clone(),
                template_id: t("blade"),
                max_stack_size: 1,
                binding_policy: BindingPolicy::Unbound,
                retired: false,
                frozen: true,
            },
        )
        .await
        .unwrap();
    assert!(matches!(
        econ.player()
            .commit_prepared_auction_buyout(&prep, SpendPriority::PaidBeforeFree, &k("buy_frz"))
            .await,
        Err(EconomyError::CircuitBreakerActive { .. })
    ));
    econ.admin()
        .set_template_rule(
            &admin(),
            &TemplateRule {
                realm_id: realm.clone(),
                template_id: t("blade"),
                max_stack_size: 1,
                binding_policy: BindingPolicy::Unbound,
                retired: false,
                frozen: false,
            },
        )
        .await
        .unwrap();

    // 2. Rollback of AuctionBuyout with Delayed Payout Hold -> returns item, clears payout escrow, preserves invariants!
    econ.admin()
        .set_auction_payout_hold(
            &admin(),
            &realm,
            listing.listing_id,
            t0() + Duration::hours(24),
        )
        .await
        .unwrap();
    let settled = econ
        .player()
        .buyout_auction(
            &realm,
            listing.listing_id,
            &bob,
            None,
            &bag,
            SpendPriority::PaidBeforeFree,
            &k("sec_ah_buy"),
        )
        .await
        .unwrap();
    assert!(settled.payout_held);
    let ah_tx = econ
        .debug()
        .debug_listing(&realm, listing.listing_id, None, 50)
        .await
        .unwrap()
        .items
        .into_iter()
        .find_map(|e| match e {
            TimelineEntry::Committed(ev) if ev.event_type == EventType::AuctionBuyout => {
                Some(ev.tx_id)
            }
            _ => None,
        })
        .unwrap();

    let rb_ah = econ
        .admin()
        .rollback_tx(&admin(), &realm, ah_tx, RollbackMode::Strict, &k("rb_ah"))
        .await
        .unwrap();
    assert!(rb_ah.executed);
    assert_eq!(rb_ah.items.len(), 1);
    assert_eq!(rb_ah.items[0].status, RollbackItemStatus::CleanReturnable);
    assert_eq!(
        econ.player()
            .get_item(&realm, blade.instance_id)
            .await
            .unwrap()
            .unwrap()
            .account_id,
        alice
    );
    assert_eq!(
        econ.player()
            .spendable_balance(&realm, &bob, None, &gold)
            .await
            .unwrap(),
        10_000
    );
    assert!(econ.admin().verify_invariants().await.unwrap().is_ok());

    // Double rollback with a different idempotency key is rejected cleanly!
    assert!(matches!(
        econ.admin()
            .rollback_tx(
                &admin(),
                &realm,
                ah_tx,
                RollbackMode::Strict,
                &k("rb_ah_dup")
            )
            .await,
        Err(EconomyError::RollbackBlocked { .. })
    ));

    // 3. Rollback of TradeCommitted -> returns swapped item & exact currency without touching closed trade escrow!
    let tr = econ
        .player()
        .open_trade(
            &realm,
            &alice,
            None,
            &bob,
            None,
            Duration::minutes(5),
            &k("tr_rb_o"),
        )
        .await
        .unwrap();
    let tr = econ
        .player()
        .add_trade_item(
            &realm,
            &alice,
            tr.trade_id,
            blade.instance_id,
            &k("tr_rb_i"),
        )
        .await
        .unwrap();
    let tr = econ
        .player()
        .set_trade_currency(
            &realm,
            &bob,
            tr.trade_id,
            &gold,
            1_250,
            SpendPriority::PaidBeforeFree,
            &k("tr_rb_c"),
        )
        .await
        .unwrap();
    let tr = econ
        .player()
        .confirm_trade(&realm, &alice, tr.trade_id, tr.revision, &k("tr_rb_ca"))
        .await
        .unwrap();
    let tr = econ
        .player()
        .confirm_trade(&realm, &bob, tr.trade_id, tr.revision, &k("tr_rb_cb"))
        .await
        .unwrap();
    econ.player()
        .commit_trade(&realm, &alice, tr.trade_id, tr.revision, &k("tr_rb_cm"))
        .await
        .unwrap();
    let tr_tx = econ
        .debug()
        .debug_trade(&realm, tr.trade_id, None, 50)
        .await
        .unwrap()
        .items
        .into_iter()
        .find_map(|e| match e {
            TimelineEntry::Committed(ev) if ev.event_type == EventType::TradeCommitted => {
                Some(ev.tx_id)
            }
            _ => None,
        })
        .unwrap();

    let rb_tr = econ
        .admin()
        .rollback_tx(&admin(), &realm, tr_tx, RollbackMode::Strict, &k("rb_tr"))
        .await
        .unwrap();
    assert!(rb_tr.executed);
    assert_eq!(
        econ.player()
            .get_item(&realm, blade.instance_id)
            .await
            .unwrap()
            .unwrap()
            .account_id,
        alice
    );
    assert_eq!(
        econ.player()
            .spendable_balance(&realm, &alice, None, &gold)
            .await
            .unwrap(),
        10_000
    );
    assert_eq!(
        econ.player()
            .spendable_balance(&realm, &bob, None, &gold)
            .await
            .unwrap(),
        10_000
    );

    // 4. Write balance checkpoints and verify checkpoint-pruned verify_invariants passes cleanly!
    let cps = econ.admin().write_balance_checkpoints().await.unwrap();
    assert_eq!(cps.len(), 1);
    assert_eq!(cps[0].net_ledger_sum, 0);
    let rep = econ.admin().verify_invariants().await.unwrap();
    assert!(rep.is_ok(), "violations: {:?}", rep.violations);

    drop_schema(&econ, &schema).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pg_auction_delayed_payout_hold_and_sweeper_release() {
    let Some(url) = test_db_url() else { return };
    let schema = unique_schema("tm_hold");
    let clock = Arc::new(VirtualClock::new(t0()));
    let econ = PgEconomy::connect(&url, PgConfig::with_schema(&schema))
        .await
        .unwrap()
        .with_clock(clock.clone());
    econ.migrate().await.unwrap();

    let realm = r("r1");
    let seller = a("seller");
    let buyer = a("buyer");
    let gold = c("gold");
    let bag = cont("backpack");

    econ.admin()
        .grant_currency(
            &admin(),
            &realm,
            &buyer,
            None,
            &gold,
            CurrencyBucket::Free,
            None,
            10_000,
            &k("bg"),
        )
        .await
        .unwrap();
    let item = econ
        .admin()
        .mint_item(
            &admin(),
            &realm,
            &t("gem"),
            &seller,
            None,
            &bag,
            1,
            BindingPolicy::Unbound,
            json!({}),
            &k("mi"),
        )
        .await
        .unwrap();
    let listing = econ
        .player()
        .create_auction(
            &PostAuctionRequest {
                realm_id: realm.clone(),
                seller_account_id: seller.clone(),
                seller_character_id: None,
                instance_id: item.instance_id,
                valuation_bucket: None,
                currency_id: gold.clone(),
                starting_bid: 1_000,
                min_increment: 100,
                buyout_price: Some(5_000),
                listing_deposit: 0,
                deposit_spend_priority: SpendPriority::SoonestExpiringFirst,
                tax_bps: 1_000, // 10%
                extend_on_late_bid_secs: 0,
                expires_at: t0() + Duration::hours(1),
            },
            &k("post_h"),
        )
        .await
        .unwrap();

    // Risk engine sets 24h payout hold before buyout settles.
    econ.admin()
        .set_auction_payout_hold(
            &admin(),
            &realm,
            listing.listing_id,
            t0() + Duration::hours(24),
        )
        .await
        .unwrap();
    let settled = econ
        .player()
        .buyout_auction(
            &realm,
            listing.listing_id,
            &buyer,
            None,
            &bag,
            SpendPriority::SoonestExpiringFirst,
            &k("buy_h"),
        )
        .await
        .unwrap();
    assert!(settled.payout_held);
    assert_eq!(settled.listing.payout_status, PayoutStatus::Held);
    assert_eq!(settled.seller_net_payout, 4_500);
    assert_eq!(settled.tax_burned, 500);
    assert_eq!(
        econ.player()
            .spendable_balance(&realm, &seller, None, &gold)
            .await
            .unwrap(),
        0
    );
    assert!(econ.admin().verify_invariants().await.unwrap().is_ok());

    // Advance 25h -> sweeper releases 4,500 to seller!
    clock.advance(Duration::hours(25));
    assert_eq!(
        econ.sweeper().sweep_due_auction_payouts(10).await.unwrap(),
        1
    );
    assert_eq!(
        econ.player()
            .spendable_balance(&realm, &seller, None, &gold)
            .await
            .unwrap(),
        4_500
    );
    assert!(econ.admin().verify_invariants().await.unwrap().is_ok());
    drop_schema(&econ, &schema).await;
}
