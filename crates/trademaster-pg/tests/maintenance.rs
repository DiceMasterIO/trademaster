//! Retention, step isolation, contention errors, and time after lock waits.
#![allow(clippy::unwrap_used, clippy::expect_used)]

mod common;

use common::*;
use std::time::Duration as StdDuration;

/// Makes deleting from `table` hang well past any timeout used here.
async fn make_deletes_hang(econ: &PgEconomy, table: &str) {
    exec(
        econ,
        &format!(
            "CREATE FUNCTION {{{{S}}}}.hang() RETURNS TRIGGER LANGUAGE plpgsql AS \
                $$ BEGIN PERFORM pg_sleep(60); RETURN OLD; END $$; \
             CREATE TRIGGER hang BEFORE DELETE ON {{{{S}}}}.{table} \
                FOR EACH ROW EXECUTE FUNCTION {{{{S}}}}.hang();"
        ),
    )
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn timed_out_prune_neither_undoes_partitions_nor_stops_later_steps() {
    let url = require_db!();
    let clock = Arc::new(VirtualClock::new(Utc::now()));
    let mut cfg = config("iso");
    cfg.maintenance_statement_timeout_ms = 2_000;
    let econ = connect(&url, cfg).await.with_clock(clock.clone());
    econ.migrate().await.unwrap();
    grant(&econ, "p", 1).await.unwrap();
    transfer(&econ, "p", "q", 100).await.unwrap_err();
    make_deletes_hang(&econ, "idempotency_keys").await;

    clock.advance(Duration::weeks(20));
    let report = econ.sweeper().maintain_singleton().await.unwrap();
    assert!(report.acquired_lock);
    assert_eq!(report.partitions_created, 3 * 15);
    assert_eq!(report.idempotency_keys_pruned, 0);
    assert_eq!(report.rejected_attempts_pruned, 1);
    assert_eq!(report.outbox_events_pruned, 1);
    let failed: Vec<_> = report
        .step_errors
        .iter()
        .map(|e| (e.step.as_str(), e.error.code()))
        .collect();
    assert_eq!(failed, [("prune_idempotency_keys", "Busy")]);
    grant(&econ, "p", 1).await.unwrap();
    drop_schema(&econ).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn partition_that_cannot_be_attached_does_not_stop_the_others_or_pruning() {
    let url = require_db!();
    let clock = Arc::new(VirtualClock::new(Utc::now()));
    let mut cfg = config("part");
    cfg.lock_timeout_ms = 100;
    let econ = connect(&url, cfg).await.with_clock(clock.clone());
    econ.migrate().await.unwrap();
    grant(&econ, "p", 1).await.unwrap();

    let mut vacuum = econ.pool().begin().await.unwrap();
    stmt::query(&econ.sql("LOCK TABLE {{S}}.ledger_entries IN SHARE UPDATE EXCLUSIVE MODE"))
        .execute(&mut *vacuum)
        .await
        .unwrap();
    clock.advance(Duration::weeks(2));
    let report = econ.sweeper().maintain_singleton().await.unwrap();
    vacuum.rollback().await.unwrap();

    assert_eq!(report.partitions_created, 4, "two weeks of two tables");
    assert_eq!(report.idempotency_keys_pruned, 1);
    assert_eq!(report.step_errors.len(), 2);
    for failure in &report.step_errors {
        assert!(failure.step.starts_with("create_partition:ledger_entries_"));
        assert_eq!(failure.error.code(), "Busy");
    }

    let retry = econ.sweeper().maintain_singleton().await.unwrap();
    assert_eq!(retry.partitions_created, 2);
    assert!(retry.step_errors.is_empty());
    drop_schema(&econ).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn retention_prunes_in_batches_and_keeps_recent_rows() {
    let url = require_db!();
    let econ = migrated(&url, config("ret")).await;
    for (age, rows) in [("31 days", 23_000), ("29 days", 7)] {
        exec(
            &econ,
            &format!(
                "INSERT INTO {{{{S}}}}.rejected_attempts \
                 SELECT gen_random_uuid(), now() - interval '{age}', 'eu', gen_random_uuid(), \
                        NULL, NULL, NULL, NULL, 'x', 'x', '{{}}' FROM generate_series(1, {rows})"
            ),
        )
        .await
        .unwrap();
    }
    exec(
        &econ,
        "INSERT INTO {{S}}.idempotency_keys \
         SELECT 'eu', 'k' || g, 'h', 'completed', '{}', now(), now() - interval '1 hour' \
         FROM generate_series(1, 10000) g",
    )
    .await
    .unwrap();
    let report = econ.sweeper().maintain_singleton().await.unwrap();
    assert!(report.step_errors.is_empty(), "{report:?}");
    assert_eq!(report.rejected_attempts_pruned, 23_000);
    assert_eq!(report.idempotency_keys_pruned, 10_000);
    assert_eq!(
        count(&econ, "SELECT count(*) FROM {{S}}.rejected_attempts").await,
        7
    );
    drop_schema(&econ).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn only_empty_escrow_accounts_of_closed_trades_and_listings_are_pruned() {
    let url = require_db!();
    let clock = Arc::new(VirtualClock::new(Utc::now()));
    let mut cfg = config("esc");
    cfg.max_open_trades_per_character = 3;
    let econ = connect(&url, cfg).await.with_clock(clock.clone());
    econ.migrate().await.unwrap();
    grant(&econ, "p", 1_000).await.unwrap();

    let escrow_trade = async |amounts: &[i64]| {
        let trade = econ
            .player()
            .open_trade(
                &realm(),
                &account("p"),
                None,
                &account("q"),
                None,
                Duration::hours(1),
                &key(),
            )
            .await
            .unwrap();
        for amount in amounts {
            econ.player()
                .set_trade_currency(
                    &realm(),
                    &account("p"),
                    trade.trade_id,
                    &gold(),
                    *amount,
                    SpendPriority::default(),
                    &key(),
                )
                .await
                .unwrap();
        }
        trade.trade_id
    };
    let closed = escrow_trade(&[100]).await;
    let open_but_empty = escrow_trade(&[100, 0]).await;
    let open_and_funded = escrow_trade(&[100]).await;
    econ.player()
        .cancel_trade(&realm(), &account("p"), closed, &key())
        .await
        .unwrap();
    let listing = post_auction(&econ, "seller", Duration::hours(1))
        .await
        .unwrap();
    bid(&econ, listing.listing_id, "p", 50).await.unwrap();
    clock.advance(Duration::hours(2));
    assert_eq!(econ.sweeper().sweep_expired_auctions(5).await.unwrap(), 1);

    let report = econ.sweeper().maintain_singleton().await.unwrap();
    assert_eq!(report.escrow_accounts_pruned, 0, "closed too recently");
    clock.advance(Duration::days(8));
    let report = econ.sweeper().maintain_singleton().await.unwrap();
    assert!(report.step_errors.is_empty(), "{report:?}");
    assert_eq!(report.escrow_accounts_pruned, 2);

    let mut kept = texts(
        &econ,
        "SELECT account_key FROM {{S}}.currency_accounts WHERE account_id = 'escrow'",
    )
    .await;
    kept.sort();
    let mut expected = [open_but_empty, open_and_funded]
        .map(|id| escrow_trade_account_key(&realm(), id, &gold()))
        .to_vec();
    expected.sort();
    assert_eq!(kept, expected);
    let invariants = econ.admin().verify_invariants().await.unwrap();
    assert!(invariants.is_ok(), "{:?}", invariants.violations);
    drop_schema(&econ).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn contention_is_reported_as_retryable_busy() {
    let url = require_db!();
    let mut cfg = config("busy");
    cfg.lock_timeout_ms = 200;
    cfg.statement_timeout_ms = 1_000;
    let econ = migrated(&url, cfg.clone()).await;
    let item = mint(&econ, "p").await;
    let burn = async |econ: &PgEconomy| {
        econ.admin()
            .burn_item(&admin(), &realm(), item.instance_id, 1, &key())
            .await
    };

    // Lock timeout.
    let mut holder = econ.pool().begin().await.unwrap();
    stmt::query(&econ.sql("SELECT 1 FROM {{S}}.item_instances FOR UPDATE"))
        .execute(&mut *holder)
        .await
        .unwrap();
    let err = burn(&econ).await.unwrap_err();
    assert!(err.is_retryable(), "{err}");
    holder.rollback().await.unwrap();

    // Statement timeout.
    make_deletes_hang(&econ, "item_instances").await;
    let err = burn(&econ).await.unwrap_err();
    assert!(err.is_retryable(), "{err}");
    exec(&econ, "DROP TRIGGER hang ON {{S}}.item_instances")
        .await
        .unwrap();

    // No free connection.
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .acquire_timeout(StdDuration::from_millis(200))
        .connect(&url)
        .await
        .unwrap();
    let starved = PgEconomy::from_pool(pool.clone(), cfg).unwrap();
    let only = pool.acquire().await.unwrap();
    let err = burn(&starved).await.unwrap_err();
    assert!(err.is_retryable(), "{err}");
    drop(only);

    // Every failure rolled back completely, so the retry goes through.
    burn(&starved).await.unwrap();
    drop_schema(&econ).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn exhausted_transient_retries_are_busy() {
    let url = require_db!();
    let mut cfg = config("retry");
    cfg.max_transient_retries = 2;
    cfg.retry_base_backoff_ms = 1;
    let econ = migrated(&url, cfg).await;
    exec(
        &econ,
        "CREATE FUNCTION {{S}}.conflict() RETURNS TRIGGER LANGUAGE plpgsql AS \
            $$ BEGIN RAISE EXCEPTION 'conflict' USING ERRCODE = '40001'; END $$; \
         CREATE TRIGGER conflict BEFORE INSERT ON {{S}}.ledger_entries \
            FOR EACH ROW EXECUTE FUNCTION {{S}}.conflict();",
    )
    .await
    .unwrap();
    let err = grant(&econ, "p", 1).await.unwrap_err();
    assert_eq!(err.code(), "Busy", "{err}");
    drop_schema(&econ).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn caller_that_waited_past_the_deadline_is_judged_by_the_time_it_got_the_lock() {
    let url = require_db!();
    let econ = migrated(&url, config("wait")).await;
    grant(&econ, "p", 100).await.unwrap();
    let trade = econ
        .player()
        .open_trade(
            &realm(),
            &account("p"),
            None,
            &account("q"),
            None,
            Duration::seconds(2),
            &key(),
        )
        .await
        .unwrap();
    let listing = post_auction(&econ, "seller", Duration::seconds(2))
        .await
        .unwrap();

    let mut holder = econ.pool().begin().await.unwrap();
    stmt::query(
        &econ
            .sql("SELECT 1 FROM {{S}}.trade_sessions CROSS JOIN {{S}}.auction_listings FOR UPDATE"),
    )
    .execute(&mut *holder)
    .await
    .unwrap();
    let waiting = {
        let (a, b) = (econ.clone(), econ.clone());
        (
            tokio::spawn(async move {
                a.player()
                    .set_trade_currency(
                        &realm(),
                        &account("p"),
                        trade.trade_id,
                        &gold(),
                        10,
                        SpendPriority::default(),
                        &key(),
                    )
                    .await
            }),
            tokio::spawn(async move { bid(&b, listing.listing_id, "p", 10).await }),
        )
    };
    tokio::time::sleep(StdDuration::from_millis(3_000)).await;
    holder.rollback().await.unwrap();

    assert_eq!(
        waiting.0.await.unwrap().unwrap_err().code(),
        "InvalidTradeState"
    );
    assert_eq!(
        waiting.1.await.unwrap().unwrap_err().code(),
        "InvalidAuctionState"
    );
    assert_eq!(balance(&econ, "p").await, 100);
    drop_schema(&econ).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn contended_bids_appear_in_the_timeline_in_the_order_they_won() {
    let url = require_db!();
    let econ = migrated(&url, config("order")).await;
    let listing = post_auction(&econ, "seller", Duration::hours(1))
        .await
        .unwrap();
    for i in 0..16 {
        grant(&econ, &format!("b{i}"), 1_000_000).await.unwrap();
    }
    let bidders: Vec<_> = (0..16i64)
        .map(|i| {
            let econ = econ.clone();
            tokio::spawn(async move {
                for n in 0..5 {
                    let _ = bid(
                        &econ,
                        listing.listing_id,
                        &format!("b{i}"),
                        10 + n * 500 + i * 20,
                    )
                    .await;
                }
            })
        })
        .collect();
    for bidder in bidders {
        bidder.await.unwrap();
    }
    let bids: Vec<i64> = econ
        .debug()
        .debug_listing(&realm(), listing.listing_id, None, 500)
        .await
        .unwrap()
        .items
        .iter()
        .filter_map(|entry| match entry {
            TimelineEntry::Committed(e) if e.event_type == EventType::AuctionBidPlaced => {
                e.state_after.as_ref()?["highest_bid"].as_i64()
            }
            _ => None,
        })
        .collect();
    // The highest bidder alone may win every one of its five rounds.
    assert!(bids.len() >= 5);
    assert!(bids.is_sorted(), "{bids:?}");
    drop_schema(&econ).await;
}

#[test]
fn config_rejects_values_the_engine_cannot_honour() {
    type Spoil = fn(&mut PgConfig);
    let broken: [(&str, Spoil); 9] = [
        ("maintenance_statement_timeout_ms", |c| {
            c.maintenance_statement_timeout_ms = 0;
        }),
        ("maintenance_statement_timeout_ms", |c| {
            c.maintenance_statement_timeout_ms = u64::MAX;
        }),
        ("max_trade_ttl", |c| c.max_trade_ttl = Duration::zero()),
        ("max_auction_duration", |c| {
            c.max_auction_duration = Duration::MAX;
        }),
        ("outbox_retention", |c| {
            c.outbox_retention = Duration::days(-1);
        }),
        ("rejected_attempt_retention", |c| {
            c.rejected_attempt_retention = Duration::zero();
        }),
        ("auction_payout_review_window", |c| {
            c.auction_payout_review_window = Duration::seconds(-1);
        }),
        ("payout_screening.min_price_ratio_bps", |c| {
            c.payout_screening.min_price_ratio_bps = 9_999;
        }),
        ("payout_screening.min_cheaper_listings", |c| {
            c.payout_screening.min_cheaper_listings = 0;
        }),
    ];
    PgConfig::default().validate().unwrap();
    for (field, spoil) in broken {
        let mut cfg = PgConfig::default();
        spoil(&mut cfg);
        match cfg.validate() {
            Err(EconomyError::InvalidInput { field: got, .. }) => assert_eq!(got, field),
            other => panic!("{field}: {other:?}"),
        }
    }
}

#[test]
fn config_rejects_timeouts_postgres_cannot_hold_and_non_positive_ttls() {
    type Spoil = fn(&mut PgConfig);
    let broken: [(&str, Spoil); 6] = [
        ("lock_timeout_ms", |c| c.lock_timeout_ms = 0),
        ("lock_timeout_ms", |c| c.lock_timeout_ms = 1 << 40),
        ("statement_timeout_ms", |c| c.statement_timeout_ms = 0),
        ("statement_timeout_ms", |c| c.statement_timeout_ms = 1 << 40),
        ("idempotency_ttl", |c| c.idempotency_ttl = Duration::zero()),
        ("prepared_token_ttl", |c| {
            c.prepared_token_ttl = Duration::seconds(-1);
        }),
    ];
    for (field, spoil) in broken {
        let mut cfg = PgConfig::default();
        spoil(&mut cfg);
        match cfg.validate() {
            Err(EconomyError::InvalidInput { field: got, .. }) => assert_eq!(got, field),
            other => panic!("{field}: {other:?}"),
        }
    }
}

#[tokio::test]
async fn market_reset_refuses_a_discovery_window_outside_its_range() {
    let url = require_db!();
    let econ = migrated(&url, config("maint_reset")).await;
    let ctx = AdminContext::new(OperatorId::new("gm").unwrap(), "patch").unwrap();
    let realm = RealmId::new("r").unwrap();
    let templates = [TemplateId::new("ore").unwrap()];
    for window in [Duration::hours(-24), Duration::MAX] {
        let err = econ
            .admin()
            .reset_market_baseline(&ctx, &realm, &templates, window)
            .await
            .unwrap_err();
        assert!(
            matches!(&err, EconomyError::InvalidInput { field, .. } if field == "discovery_window"),
            "{err}"
        );
    }
    drop_schema(&econ).await;
}
