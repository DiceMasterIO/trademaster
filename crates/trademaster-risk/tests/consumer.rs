//! Delivery and mitigation guarantees of the risk consumer.
#![allow(clippy::unwrap_used, clippy::expect_used)]

#[path = "../../trademaster-pg/tests/common/mod.rs"]
mod common;
mod support;

use common::*;
use std::time::Duration as StdDuration;
use support::*;
use trademaster_risk::{ContextTags, RiskConfig, RiskEngine};

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_trade_that_commits_late_is_still_evaluated() {
    let url = require_db!();
    let econ = migrated(&url, config("late")).await;
    let risk = risk(&econ);
    grant(&econ, "mule_a", 900_000).await.unwrap();
    grant(&econ, "x", 10).await.unwrap();
    let player = econ.player();
    let open = player
        .open_trade(
            &realm(),
            &account("mule_a"),
            None,
            &account("mule_b"),
            None,
            Duration::minutes(5),
            &key(),
        )
        .await
        .unwrap();
    let offer = player
        .set_trade_currency(
            &realm(),
            &account("mule_a"),
            open.trade_id,
            &gold(),
            900_000,
            SpendPriority::default(),
            &key(),
        )
        .await
        .unwrap();
    for who in ["mule_a", "mule_b"] {
        player
            .confirm_trade(
                &realm(),
                &account(who),
                offer.trade_id,
                offer.revision,
                &key(),
            )
            .await
            .unwrap();
    }
    drain(&econ, &risk, "c").await;

    // The trade starts first, a later transfer commits first and is polled first.
    let (started, wait_started) = tokio::sync::oneshot::channel();
    let (finish, wait_finish) = tokio::sync::oneshot::channel::<()>();
    let gate = std::sync::Mutex::new(Some((started, wait_finish)));
    let (actor, commit_key, realm_id) = (account("mule_a"), key(), realm());
    let committing = player.commit_trade_with_hook(
        &realm_id,
        &actor,
        offer.trade_id,
        offer.revision,
        &commit_key,
        async |_conn, _trade, _items| {
            let gates = gate.lock().unwrap().take();
            if let Some((started, wait_finish)) = gates {
                started.send(()).unwrap();
                wait_finish.await.unwrap();
            }
            Ok(())
        },
    );
    let overtaking = async {
        wait_started.await.unwrap();
        transfer(&econ, "x", "y", 1).await.unwrap();
        risk.poll_outbox("c", 500).await.unwrap();
        finish.send(()).unwrap();
    };
    let (committed, ()) = tokio::join!(committing, overtaking);
    committed.unwrap();

    let flags = drain(&econ, &risk, "c").await;
    assert_eq!(
        rules(&flags),
        ["P2P_PURE_CURRENCY"],
        "the late trade is flagged"
    );
    drop_schema(&econ).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn replicas_sharing_a_consumer_flag_each_event_once() {
    let url = require_db!();
    let econ = migrated(&url, config("repl")).await;
    let events: usize = 20;
    grant(&econ, "whale", 10_000_000).await.unwrap();
    for i in 0..events {
        transfer(&econ, "whale", &format!("x{i}"), 60_000)
            .await
            .unwrap();
    }
    settle(&econ).await;

    let replicas: Vec<_> = (0..4)
        .map(|_| {
            let risk = risk(&econ);
            tokio::spawn(async move {
                let mut mine = Vec::new();
                for _ in 0..3 {
                    mine.extend(risk.poll_outbox("c", 500).await.unwrap());
                }
                mine
            })
        })
        .collect();
    let mut returned = Vec::new();
    for replica in replicas {
        returned.extend(replica.await.unwrap());
    }
    returned.extend(drain(&econ, &risk(&econ), "c").await);

    let transfers = "SELECT count(*) FROM {{S}}.risk_flags WHERE subject_type = 'p2p_trade'";
    assert_eq!(count(&econ, transfers).await, events as i64);
    assert_eq!(with_rule(&returned, "P2P_PURE_CURRENCY").len(), events);
    assert_eq!(
        returned.len() as i64,
        count(&econ, "SELECT count(*) FROM {{S}}.risk_flags").await
    );
    drop_schema(&econ).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_already_settled_payout_is_not_reported_as_held() {
    let url = require_db!();
    let econ = migrated(&url, unscreened("settled")).await;
    let sold = order_book_skip(&econ, Utc::now(), async |_| ()).await;
    let flags = drain(&econ, &risk(&econ), "c").await;

    let flag = with_rule(&flags, "AH_ORDERBOOK_SKIP")[0];
    assert_eq!(
        flag.action_taken.as_deref(),
        Some("payout_already_settled"),
        "{flag:?}"
    );
    let after = listing(&econ, sold).await;
    assert_eq!(after.payout_status, PayoutStatus::Settled);
    assert_eq!(
        after.payout_hold_until, None,
        "a settled payout gets no hold"
    );
    assert_eq!(
        count(
            &econ,
            "SELECT count(*) FROM {{S}}.outbox_events WHERE event_type = 'AuctionPayoutHeld'"
        )
        .await,
        0
    );
    drop_schema(&econ).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_payout_held_at_settlement_is_reported_as_held_and_stays_held() {
    let url = require_db!();
    let econ = migrated(&url, config("screened")).await;
    let sold = order_book_skip(&econ, Utc::now(), async |_| ()).await;
    let at_settlement = listing(&econ, sold).await;
    assert_eq!(at_settlement.payout_status, PayoutStatus::Held);

    let flags = drain(&econ, &risk(&econ), "c").await;
    assert_eq!(
        with_rule(&flags, "AH_ORDERBOOK_SKIP")[0]
            .action_taken
            .as_deref(),
        Some("payout_held")
    );
    let after = listing(&econ, sold).await;
    assert_eq!(after.payout_status, PayoutStatus::Held);
    assert!(after.payout_hold_until >= at_settlement.payout_hold_until);
    assert_eq!(balance(&econ, "gold_seller").await, 0);
    drop_schema(&econ).await;
}

async fn hold_after_flag(prefix: &str, url: &str, existing: Duration) -> Duration {
    let econ = migrated(url, unscreened(prefix)).await;
    let now = Utc::now();
    let sold = order_book_skip(&econ, now, async |id| {
        econ.admin()
            .set_auction_payout_hold(&admin(), &realm(), id, now + existing)
            .await
            .unwrap();
    })
    .await;
    let flags = drain(&econ, &risk(&econ), "c").await;
    assert_eq!(
        with_rule(&flags, "AH_ORDERBOOK_SKIP")[0]
            .action_taken
            .as_deref(),
        Some("payout_held")
    );
    let after = listing(&econ, sold).await;
    assert_eq!(after.payout_status, PayoutStatus::Held);
    drop_schema(&econ).await;
    after.payout_hold_until.unwrap() - now
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_automatic_hold_never_shortens_a_longer_one() {
    let url = require_db!();
    let kept = hold_after_flag("holdlong", &url, Duration::days(30)).await;
    assert!((kept - Duration::days(30)).abs() < Duration::seconds(1));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_automatic_hold_extends_a_shorter_one() {
    let url = require_db!();
    let extended = hold_after_flag("holdshort", &url, Duration::hours(1)).await;
    assert!(extended >= Duration::hours(24) && extended < Duration::hours(25));
}

fn quarantining() -> RiskConfig {
    RiskConfig {
        auto_quarantine_on_critical: true,
        ..RiskConfig::default()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn quarantine_keeps_the_reason_an_operator_gave() {
    let url = require_db!();
    let econ = migrated(&url, unscreened("quar")).await;
    order_book_skip(&econ, Utc::now(), async |_| ()).await;
    let manual = AdminContext::new(OperatorId::new("gm").unwrap(), "stolen account").unwrap();
    econ.admin()
        .set_account_quarantine(&manual, &realm(), &account("rmt_buyer"), true)
        .await
        .unwrap();

    let risk = RiskEngine::new(econ.clone(), quarantining());
    let flags = drain(&econ, &risk, "c").await;
    let taken = with_rule(&flags, "AH_ORDERBOOK_SKIP")[0]
        .action_taken
        .clone()
        .unwrap();
    assert_eq!(taken, "payout_already_settled,account_already_quarantined");
    let reasons = texts(
        &econ,
        "SELECT account_id || '=' || split_part(reason, ' ', 2) \
         FROM {{S}}.quarantined_accounts ORDER BY account_id",
    )
    .await;
    assert_eq!(reasons, ["rmt_buyer=account"]);
    drop_schema(&econ).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_mitigation_leaves_no_flag_claiming_it_happened() {
    let url = require_db!();
    let econ = migrated(&url, unscreened("atomic")).await;
    let sold = order_book_skip(&econ, Utc::now(), async |id| {
        econ.admin()
            .set_auction_payout_hold(&admin(), &realm(), id, Utc::now() + Duration::hours(1))
            .await
            .unwrap();
    })
    .await;
    let held_until = listing(&econ, sold).await.payout_hold_until;
    exec(
        &econ,
        "CREATE FUNCTION {{S}}.broken() RETURNS TRIGGER LANGUAGE plpgsql AS \
         $$ BEGIN RAISE EXCEPTION 'quarantine is broken'; END $$; \
         CREATE TRIGGER broken BEFORE INSERT ON {{S}}.quarantined_accounts \
         FOR EACH ROW EXECUTE FUNCTION {{S}}.broken()",
    )
    .await
    .unwrap();

    let risk = RiskEngine::new(econ.clone(), quarantining());
    let flags = drain(&econ, &risk, "c").await;
    assert!(
        with_rule(&flags, "AH_ORDERBOOK_SKIP").is_empty(),
        "{flags:?}"
    );
    assert_eq!(
        listing(&econ, sold).await.payout_hold_until,
        held_until,
        "the hold rolled back together with the flag"
    );
    assert_eq!(
        texts(
            &econ,
            "SELECT event_type || ': ' || error FROM {{S}}.risk_dead_letters"
        )
        .await
        .iter()
        .filter(|e| e.starts_with("AuctionBuyout: ") && e.contains("quarantine is broken"))
        .count(),
        1
    );
    drop_schema(&econ).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_new_consumer_reads_events_whose_partitions_were_detached() {
    let url = require_db!();
    let start = Utc::now() - Duration::days(150);
    let clock = Arc::new(VirtualClock::new(start));
    let econ = connect(&url, config("detached"))
        .await
        .with_clock(clock.clone());
    econ.migrate().await.unwrap();
    pay(&econ, "x", "y", "gold", 100_000).await;
    clock.advance(Duration::days(120));
    econ.migrate().await.unwrap();
    let detached = econ.sweeper().detach_expired_partitions(90).await.unwrap();
    assert!(!detached.is_empty());

    let flags = drain(&econ, &risk(&econ), "newcomer").await;
    assert_eq!(rules(&flags), ["P2P_PURE_CURRENCY"]);
    drop_schema(&econ).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn events_that_cannot_be_processed_are_set_aside_and_later_ones_still_run() {
    let url = require_db!();
    let econ = migrated(&url, config("poison")).await;
    exec(
        &econ,
        "CREATE FUNCTION {{S}}.unlucky() RETURNS TRIGGER LANGUAGE plpgsql AS \
         $$ BEGIN \
              IF NEW.evidence_json::TEXT LIKE '%66666%' THEN RAISE EXCEPTION 'unlucky amount'; END IF; \
              RETURN NEW; \
            END $$; \
         CREATE TRIGGER unlucky BEFORE INSERT ON {{S}}.risk_flags \
         FOR EACH ROW EXECUTE FUNCTION {{S}}.unlucky()",
    )
    .await
    .unwrap();
    pay(&econ, "a", "b", "gold", 60_000).await;
    let unknown = raw_event(&econ, "InventedByANewerRelease", json!({})).await;
    let malformed = raw_event(&econ, "AuctionBuyout", json!({ "unit_price": "a lot" })).await;
    pay(&econ, "c", "d", "gold", 66_666).await;
    pay(&econ, "e", "f", "gold", 70_000).await;

    let risk = risk(&econ);
    let flags = drain(&econ, &risk, "c").await;
    assert_eq!(rules(&flags), ["P2P_PURE_CURRENCY", "P2P_PURE_CURRENCY"]);

    let dead = "SELECT event_type FROM {{S}}.risk_dead_letters \
                WHERE consumer_id = 'c' AND error <> '' AND payload IS NOT NULL ORDER BY event_type";
    let expected = [
        "AuctionBuyout",
        "CurrencyTransferred",
        "InventedByANewerRelease",
    ];
    assert_eq!(texts(&econ, dead).await, expected);
    let ids = texts(
        &econ,
        "SELECT outbox_id::TEXT FROM {{S}}.risk_dead_letters WHERE event_type <> 'CurrencyTransferred'",
    )
    .await;
    assert!(ids.contains(&unknown.to_string()) && ids.contains(&malformed.to_string()));

    // Nothing is evaluated again.
    assert!(drain(&econ, &risk, "c").await.is_empty());
    assert_eq!(texts(&econ, dead).await, expected);
    drop_schema(&econ).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_blocked_listing_is_retried_later_instead_of_being_set_aside() {
    // Also when a lock could be waited for longer than a statement may run.
    for (lock_ms, statement_ms) in [(300, 15_000), (5_000, 1_000)] {
        blocked_listing(lock_ms, statement_ms).await;
    }
}

async fn blocked_listing(lock_ms: u64, statement_ms: u64) {
    let url = require_db!();
    let mut cfg = unscreened("busy");
    cfg.lock_timeout_ms = lock_ms;
    cfg.statement_timeout_ms = statement_ms;
    let econ = migrated(&url, cfg).await;
    let sold = order_book_skip(&econ, Utc::now(), async |_| ()).await;
    settle(&econ).await;

    let risk = risk(&econ);
    let mut blocker = econ.pool().begin().await.unwrap();
    stmt::query(&econ.sql("SELECT 1 FROM {{S}}.auction_listings WHERE listing_id = $1 FOR UPDATE"))
        .bind(sold.as_uuid())
        .execute(&mut *blocker)
        .await
        .unwrap();
    for _ in 0..5 {
        let err = risk.poll_outbox("c", 500).await.unwrap_err();
        assert!(err.is_retryable(), "{err}");
    }
    blocker.rollback().await.unwrap();

    let flags = drain(&econ, &risk, "c").await;
    assert_eq!(with_rule(&flags, "AH_ORDERBOOK_SKIP").len(), 1);
    assert_eq!(
        count(&econ, "SELECT count(*) FROM {{S}}.risk_dead_letters").await,
        0
    );
    drop_schema(&econ).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_engines_own_events_move_the_cursor_but_are_not_evaluated() {
    let url = require_db!();
    let econ = migrated(&url, config("own")).await;
    let risk = risk(&econ);
    pay(&econ, "a", "b", "gold", 60_000).await;
    assert_eq!(drain(&econ, &risk, "c").await.len(), 1);
    let calls = std::sync::atomic::AtomicUsize::new(0);
    settle(&econ).await;
    let flags = risk
        .poll_outbox_with_context("fresh", 500, |_, _| {
            calls.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            trademaster_risk::ContextTags::default()
        })
        .await
        .unwrap();
    assert_eq!(
        flags.len(),
        1,
        "consumers evaluate independently of each other"
    );
    assert_eq!(calls.into_inner(), 1);
    assert_eq!(
        count(
            &econ,
            "SELECT count(*) FROM {{S}}.outbox_events o JOIN {{S}}.outbox_consumers c \
             ON (o.tx_xid, o.outbox_id) > (c.last_tx_xid, c.last_outbox_id) \
             WHERE o.event_type NOT LIKE 'RiskFlag%'"
        )
        .await,
        0
    );
    tokio::time::sleep(StdDuration::from_millis(1)).await;
    drop_schema(&econ).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn quarantine_racing_an_erasure_does_not_bring_the_account_id_back() {
    let url = require_db!();
    let econ = migrated(&url, unscreened("erase")).await;
    order_book_skip(&econ, Utc::now(), async |_| ()).await;
    settle(&econ).await;

    // An erasure that has renamed the player and is about to commit.
    let mut erasure = econ.pool().begin().await.unwrap();
    stmt::query(&econ.sql(
        "UPDATE {{S}}.subject_identities \
         SET external_account_id = 'erased:' || subject_id, anonymized_at = now() \
         WHERE external_account_id = 'rmt_buyer'",
    ))
    .execute(&mut *erasure)
    .await
    .unwrap();
    let engine = RiskEngine::new(econ.clone(), quarantining());
    let polling = tokio::spawn(async move { engine.poll_outbox("c", 500).await.unwrap() });
    while count(
        &econ,
        "SELECT count(*) FROM pg_stat_activity \
         WHERE wait_event_type = 'Lock' AND query LIKE '%{{S}}.subject_identities%KEY SHARE%'",
    )
    .await
        == 0
    {
        assert!(!polling.is_finished(), "did not wait for the erasure");
        tokio::time::sleep(StdDuration::from_millis(10)).await;
    }
    erasure.commit().await.unwrap();

    let flags = polling.await.unwrap();
    let taken = with_rule(&flags, "AH_ORDERBOOK_SKIP")[0]
        .action_taken
        .clone()
        .unwrap();
    assert!(taken.contains("account_erased"), "{taken}");
    let frozen = texts(&econ, "SELECT account_id FROM {{S}}.quarantined_accounts").await;
    assert!(frozen.is_empty(), "{frozen:?}");
    drop_schema(&econ).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_event_rolled_back_before_it_was_read_raises_no_flag() {
    let url = require_db!();
    let econ = migrated(&url, config("undone")).await;
    let taken_back = pay(&econ, "a", "b", "gold", 60_000).await;
    pay(&econ, "c", "d", "gold", 60_000).await;
    let report = econ
        .admin()
        .rollback_tx(&admin(), &realm(), taken_back, RollbackMode::Strict, &key())
        .await
        .unwrap();
    assert!(report.executed);
    let flags = drain(&econ, &risk(&econ), "c").await;
    assert_eq!(rules(&flags), ["P2P_PURE_CURRENCY"]);
    assert_eq!(
        count(&econ, "SELECT count(*) FROM {{S}}.risk_transfer_edges").await,
        1
    );
    drop_schema(&econ).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_rollback_after_evaluation_removes_the_transfer_from_later_rules() {
    let url = require_db!();
    let econ = migrated(&url, config("later")).await;
    let engine = risk(&econ);
    let mut paid = Vec::new();
    for _ in 0..2 {
        paid.push(pay(&econ, "a", "b", "gold", 20_000).await);
    }
    assert!(drain(&econ, &engine, "c").await.is_empty());
    for tx in paid {
        econ.admin()
            .rollback_tx(&admin(), &realm(), tx, RollbackMode::Strict, &key())
            .await
            .unwrap();
    }
    pay(&econ, "a", "b", "gold", 20_000).await;
    let flags = drain(&econ, &engine, "c").await;
    assert!(flags.is_empty(), "{flags:?}");
    drop_schema(&econ).await;
}

/// Makes evaluating a payment of 66,666 fail, or stops doing so.
async fn break_evaluation(econ: &PgEconomy, broken: bool) {
    let sql = if broken {
        "CREATE FUNCTION {{S}}.unlucky() RETURNS TRIGGER LANGUAGE plpgsql AS \
         $$ BEGIN \
              IF NEW.amount = 66666 THEN RAISE EXCEPTION 'unlucky amount'; END IF; \
              RETURN NEW; \
            END $$; \
         CREATE TRIGGER unlucky BEFORE INSERT ON {{S}}.risk_transfer_edges \
         FOR EACH ROW EXECUTE FUNCTION {{S}}.unlucky()"
    } else {
        "DROP FUNCTION {{S}}.unlucky() CASCADE"
    };
    exec(econ, sql).await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_dead_letter_can_be_retried_and_takes_effect_once() {
    let url = require_db!();
    let econ = migrated(&url, config("retry")).await;
    let engine = risk(&econ);
    break_evaluation(&econ, true).await;
    pay(&econ, "a", "b", "gold", 66_666).await;
    raw_event(&econ, "InventedByANewerRelease", json!({})).await;
    assert!(drain(&econ, &engine, "c").await.is_empty());
    let letters = engine.list_dead_letters(false, 10).await.unwrap();
    let find = |kind: &str| {
        letters
            .iter()
            .find(|l| l.event_type == kind)
            .unwrap()
            .dead_letter_id
    };
    let (payment, unknown) = (find("CurrencyTransferred"), find("InventedByANewerRelease"));

    // Still broken: reported, counted, and kept.
    let err = engine.retry_dead_letter(payment).await.unwrap_err();
    assert!(err.to_string().contains("unlucky amount"), "{err}");
    assert!(engine.retry_dead_letter(unknown).await.is_err());
    let open = engine.list_dead_letters(false, 10).await.unwrap();
    assert_eq!(open.len(), 2);
    assert!(
        open.iter()
            .all(|l| l.retries == 1 && l.resolved_at.is_none())
    );

    // Repaired. The outbox row is gone by now, and several operators retry at once.
    break_evaluation(&econ, false).await;
    exec(&econ, "DELETE FROM {{S}}.outbox_events")
        .await
        .unwrap();
    let retries: Vec<_> = (0..6)
        .map(|_| {
            let engine = engine.clone();
            tokio::spawn(async move { engine.retry_dead_letter(payment).await.unwrap() })
        })
        .collect();
    let mut flags = Vec::new();
    for retry in retries {
        flags.extend(retry.await.unwrap());
    }
    assert_eq!(rules(&flags), ["P2P_PURE_CURRENCY"]);
    assert!(engine.retry_dead_letter(payment).await.unwrap().is_empty());
    assert_eq!(
        count(&econ, "SELECT count(*) FROM {{S}}.risk_flags").await,
        1
    );
    assert_eq!(engine.count_dead_letters(None).await.unwrap(), 1);
    assert_eq!(engine.count_dead_letters(Some("c")).await.unwrap(), 1);
    assert_eq!(engine.count_dead_letters(Some("d")).await.unwrap(), 0);
    let open = engine.list_dead_letters(false, 10).await.unwrap();
    assert_eq!(open.len(), 1);
    assert_eq!(open[0].dead_letter_id, unknown);
    assert_eq!(engine.list_dead_letters(true, 10).await.unwrap().len(), 2);
    assert_eq!(
        engine
            .retry_dead_letter(Uuid::now_v7())
            .await
            .unwrap_err()
            .code(),
        "NotFound"
    );
    drop_schema(&econ).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_dead_letter_retried_after_its_flag_exists_does_not_flag_twice() {
    let url = require_db!();
    let econ = migrated(&url, config("twice")).await;
    let engine = risk(&econ);
    break_evaluation(&econ, true).await;
    pay(&econ, "a", "b", "gold", 66_666).await;
    drain(&econ, &engine, "c").await;
    break_evaluation(&econ, false).await;
    // The outbox delivers everything again, as after a restore into another server.
    exec(
        &econ,
        "UPDATE {{S}}.outbox_consumers SET last_tx_xid = NULL, last_outbox_id = NULL",
    )
    .await
    .unwrap();
    assert_eq!(drain(&econ, &engine, "c").await.len(), 1);
    let letter = engine.list_dead_letters(false, 10).await.unwrap()[0].dead_letter_id;
    assert!(engine.retry_dead_letter(letter).await.unwrap().is_empty());
    assert_eq!(
        count(&econ, "SELECT count(*) FROM {{S}}.risk_flags").await,
        1
    );
    drop_schema(&econ).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn only_resolved_dead_letters_are_deleted_after_their_retention() {
    let url = require_db!();
    let clock = Arc::new(VirtualClock::new(Utc::now()));
    let econ = connect(&url, config("letters"))
        .await
        .with_clock(clock.clone());
    econ.migrate().await.unwrap();
    let engine = risk(&econ);
    break_evaluation(&econ, true).await;
    pay(&econ, "a", "b", "gold", 66_666).await;
    raw_event(&econ, "InventedByANewerRelease", json!({})).await;
    drain(&econ, &engine, "c").await;
    break_evaluation(&econ, false).await;
    for letter in engine.list_dead_letters(false, 10).await.unwrap() {
        let _ = engine.retry_dead_letter(letter.dead_letter_id).await;
    }
    for (days, kept) in [(29, 2), (2, 1), (400, 1)] {
        clock.advance(Duration::days(days));
        pay(&econ, "x", "y", "gold", 10).await;
        // A new engine tidies up at once.
        let engine = risk(&econ);
        drain(&econ, &engine, "c").await;
        let left = engine.list_dead_letters(true, 10).await.unwrap();
        assert_eq!(left.len(), kept, "after {days} more days");
        assert!(left.iter().any(|l| l.resolved_at.is_none()));
    }
    drop_schema(&econ).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_event_that_always_times_out_does_not_wedge_the_consumer() {
    let url = require_db!();
    let schema = unique_schema("slow");
    let econ = migrated(&url, PgConfig::with_schema(&schema)).await;
    exec(
        &econ,
        "CREATE FUNCTION {{S}}.slow() RETURNS TRIGGER LANGUAGE plpgsql AS \
         $$ BEGIN \
              IF NEW.amount = 66666 THEN PERFORM pg_sleep(30); END IF; RETURN NEW; \
            END $$; \
         CREATE TRIGGER slow BEFORE INSERT ON {{S}}.risk_transfer_edges \
         FOR EACH ROW EXECUTE FUNCTION {{S}}.slow()",
    )
    .await
    .unwrap();
    pay(&econ, "a", "b", "gold", 66_666).await;
    pay(&econ, "c", "d", "gold", 70_000).await;
    settle(&econ).await;

    let mut impatient = PgConfig::with_schema(&schema);
    impatient.statement_timeout_ms = 400;
    let impatient = connect(&url, impatient).await;
    // The attempts are counted across engines, that is across restarts.
    for _ in 0..2 {
        let err = risk(&impatient).poll_outbox("c", 500).await.unwrap_err();
        assert!(err.is_retryable(), "{err}");
    }
    let flags = risk(&impatient).poll_outbox("c", 500).await.unwrap();
    assert_eq!(rules(&flags), ["P2P_PURE_CURRENCY", "P2P_PURE_CURRENCY"]);
    let letters = risk(&econ).list_dead_letters(false, 10).await.unwrap();
    assert_eq!(letters.len(), 1);
    assert!(letters[0].error.contains("without the transfer rules"));
    assert_eq!(
        count(&econ, "SELECT count(*) FROM {{S}}.risk_event_timeouts").await,
        0
    );

    // Given time, a retry completes it without raising the first flag again.
    exec(&econ, "DROP FUNCTION {{S}}.slow() CASCADE")
        .await
        .unwrap();
    let retried = risk(&econ)
        .retry_dead_letter(letters[0].dead_letter_id)
        .await
        .unwrap();
    assert!(retried.is_empty(), "{retried:?}");
    assert_eq!(
        count(&econ, "SELECT count(*) FROM {{S}}.risk_transfer_edges").await,
        2
    );
    drop_schema(&econ).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failing_resolver_ends_the_batch_and_what_was_done_is_returned() {
    let url = require_db!();
    let econ = migrated(&url, config("resolver")).await;
    let engine = risk(&econ);
    for (from, to) in [("a", "b"), ("c", "d"), ("e", "f")] {
        pay(&econ, from, to, "gold", 60_000).await;
    }
    settle(&econ).await;
    let mut calls = 0;
    let poll = engine
        .poll_outbox_fallible("c", 500, |_, _| {
            calls += 1;
            if calls == 3 {
                Err("lookup failed")
            } else {
                Ok(trademaster_risk::ContextTags::default())
            }
        })
        .await
        .unwrap();
    assert_eq!((poll.flags.len(), poll.evaluated), (2, 2));
    assert_eq!(poll.stopped_by, Some("lookup failed"));
    assert_eq!(engine.poll_outbox("c", 500).await.unwrap().len(), 1);
    drop_schema(&econ).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_consumer_id_that_can_poll_can_be_unregistered() {
    let url = require_db!();
    let econ = migrated(&url, config("ids")).await;
    let engine = risk(&econ);
    for id in ["", "  ", "a\0b", &"x".repeat(124), &"x".repeat(128)] {
        let err = engine.poll_outbox(id, 1).await.unwrap_err();
        assert_eq!(err.code(), "InvalidInput", "{id:?}: {err}");
    }
    let longest = "x".repeat(123);
    engine.poll_outbox(&longest, 1).await.unwrap();
    assert!(
        econ.outbox()
            .unregister(&format!("risk:{longest}"))
            .await
            .unwrap()
    );
    assert!(econ.outbox().consumers().await.unwrap().is_empty());
    drop_schema(&econ).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_batch_the_database_cuts_short_says_so_and_loses_nothing() {
    let url = require_db!();
    let mut cfg = unscreened("cut");
    cfg.lock_timeout_ms = 200;
    let econ = migrated(&url, cfg).await;
    grant(&econ, "whale", 1_000_000).await.unwrap();
    transfer(&econ, "whale", "friend", 1).await.unwrap();
    transfer(&econ, "whale", "mule", 900_000).await.unwrap();
    settle(&econ).await;

    // Only raising a flag needs this table, so the first transfer still goes through.
    let mut holder = econ.pool().begin().await.unwrap();
    stmt::query(&econ.sql("LOCK TABLE {{S}}.risk_flags IN EXCLUSIVE MODE"))
        .execute(&mut *holder)
        .await
        .unwrap();
    let engine = RiskEngine::new(econ.clone(), RiskConfig::default());
    let untagged =
        |_: &RealmId, _: &[String]| Ok::<_, ()>(trademaster_risk::ContextTags::default());
    let cut = engine
        .poll_outbox_fallible("c", 500, untagged)
        .await
        .unwrap();
    assert!(cut.evaluated > 0);
    assert!(cut.flags.is_empty());
    assert_eq!(cut.interrupted_by.unwrap().code(), "Busy");
    holder.rollback().await.unwrap();
    settle(&econ).await;

    let rest = engine
        .poll_outbox_fallible("c", 500, untagged)
        .await
        .unwrap();
    assert!(rest.interrupted_by.is_none());
    assert_eq!(rest.flags.len(), 1);
    assert_eq!(rest.flags[0].rule_ids, ["P2P_PURE_CURRENCY"]);
    drop_schema(&econ).await;
}

/// Evaluation is strictly in order, so on many replicas all but one would only queue up.
#[tokio::test(flavor = "multi_thread")]
async fn a_worker_steps_aside_while_another_one_is_at_work() {
    let url = require_db!();
    let econ = migrated(&url, config("aside")).await;
    let engine = risk(&econ);
    grant(&econ, "a", 200_000).await.unwrap();
    engine.poll_outbox("c", 500).await.unwrap();
    transfer(&econ, "a", "b", 60_000).await.unwrap();
    settle(&econ).await;

    let mut other = econ.pool().begin().await.unwrap();
    stmt::query(&econ.sql("SELECT 1 FROM {{S}}.outbox_consumers FOR UPDATE"))
        .execute(&mut *other)
        .await
        .unwrap();
    let poll = engine
        .poll_outbox_fallible("c", 500, |_, _| Ok::<_, String>(ContextTags::default()))
        .await
        .unwrap();
    assert_eq!(poll.evaluated, 0);
    assert!(poll.interrupted_by.is_none(), "{:?}", poll.interrupted_by);

    other.rollback().await.unwrap();
    assert_eq!(drain(&econ, &engine, "c").await.len(), 1);
    drop_schema(&econ).await;
}
