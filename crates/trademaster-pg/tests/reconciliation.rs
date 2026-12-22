//! Every account's balance is reconciled with the ledger, including archived partitions.
#![allow(clippy::unwrap_used, clippy::expect_used)]

mod common;

use common::*;
use trademaster_pg::migrate::run_migrations_up_to;

async fn verify(econ: &PgEconomy) -> InvariantReport {
    econ.admin().verify_invariants().await.unwrap()
}

/// `(balance, ledger_total, possibly_shared)` of every listed account mismatch.
fn mismatches(report: &InvariantReport) -> Vec<(i64, i128, bool)> {
    report
        .violations
        .iter()
        .filter_map(|v| match v {
            InvariantViolation::AccountLedgerMismatch {
                balance,
                ledger_total,
                possibly_shared,
                ..
            } => Some((*balance, *ledger_total, *possibly_shared)),
            _ => None,
        })
        .collect()
}

async fn with_clock(url: &str, prefix: &str) -> (PgEconomy, Arc<VirtualClock>) {
    let clock = Arc::new(VirtualClock::new(Utc::now()));
    let econ = connect(url, config(prefix)).await.with_clock(clock.clone());
    econ.migrate().await.unwrap();
    (econ, clock)
}

#[tokio::test(flavor = "multi_thread")]
async fn moving_gold_without_a_ledger_entry_is_reported_for_both_accounts() {
    let url = require_db!();
    let econ = migrated(&url, config("rec")).await;
    grant(&econ, "alice", 1_000).await.unwrap();
    grant(&econ, "bob", 1_000).await.unwrap();
    econ.admin().write_balance_checkpoints().await.unwrap();
    assert!(econ.admin().verify_invariants().await.unwrap().is_ok());

    for (who, delta) in [("alice", -900), ("bob", 900)] {
        exec(
            &econ,
            &format!(
                "UPDATE {{{{S}}}}.currency_accounts SET balance = balance + {delta} \
                 WHERE account_id = (SELECT subject_id::TEXT FROM {{{{S}}}}.subject_identities \
                                     WHERE external_account_id = '{who}')"
            ),
        )
        .await
        .unwrap();
    }
    let report = verify(&econ).await;
    let mut found = mismatches(&report);
    found.sort();
    assert_eq!(found, [(100, 1_000, false), (1_900, 1_000, false)]);
    assert_eq!(report.violations.len(), 2, "{:?}", report.violations);
    drop_schema(&econ).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_long_list_of_violations_is_cut_but_counted() {
    let url = require_db!();
    let econ = migrated(&url, config("cap")).await;
    exec(
        &econ,
        "INSERT INTO {{S}}.currency_accounts \
            (account_key, realm_id, account_id, currency_id, bucket, balance) \
         SELECT 'player:eu:' || g || ':_:gold:free:none', 'eu', g::TEXT, 'gold', 'free', 5 \
         FROM generate_series(1, 250) g",
    )
    .await
    .unwrap();
    let report = verify(&econ).await;
    assert_eq!(mismatches(&report).len(), 100);
    assert_eq!(report.violation_counts["account_ledger_mismatch"], 250);
    assert_eq!(report.violation_counts["unbalanced_currency_accounts"], 1);
    assert_eq!(report.violations.len(), 101);
    drop_schema(&econ).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn escrow_of_realms_and_currencies_with_separators_is_not_misreported() {
    let url = require_db!();
    let econ = migrated(&url, config("sep")).await;
    let realm = RealmId::new("eu:west").unwrap();
    let gold = CurrencyId::new("gold%:x").unwrap();
    econ.admin()
        .grant_currency(
            &admin(),
            &realm,
            &account("p"),
            None,
            &gold,
            CurrencyBucket::Free,
            None,
            100,
            &key(),
        )
        .await
        .unwrap();
    let trade = econ
        .player()
        .open_trade(
            &realm,
            &account("p"),
            None,
            &account("q"),
            None,
            Duration::hours(1),
            &key(),
        )
        .await
        .unwrap();
    econ.player()
        .set_trade_currency(
            &realm,
            &account("p"),
            trade.trade_id,
            &gold,
            40,
            SpendPriority::default(),
            &key(),
        )
        .await
        .unwrap();
    let report = verify(&econ).await;
    assert!(report.is_ok(), "{:?}", report.violations);
    drop_schema(&econ).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn balances_stay_provable_after_their_ledger_partitions_are_detached() {
    let url = require_db!();
    let (econ, clock) = with_clock(&url, "arch").await;
    grant(&econ, "alice", 1_000).await.unwrap();
    for _ in 0..4 {
        transfer(&econ, "alice", "bob", 10).await.unwrap();
        clock.advance(Duration::weeks(1));
        transfer(&econ, "bob", "alice", 3).await.unwrap();
    }
    let detached = econ.sweeper().detach_partitions(8).await.unwrap();
    assert!(detached.failures.is_empty(), "{:?}", detached.failures);
    assert!(detached.detached.len() >= 9);
    let report = verify(&econ).await;
    assert!(report.is_ok(), "{:?}", report.violations);
    assert!(report.ledger_entries_checked < 18);

    let cps = econ.admin().write_balance_checkpoints().await.unwrap();
    assert_eq!((cps[0].net_account_sum, cps[0].net_ledger_sum), (0, 0));

    // Everything detached: only the archived totals are left to compare with.
    clock.advance(Duration::weeks(3));
    econ.sweeper().detach_partitions(8).await.unwrap();
    let report = verify(&econ).await;
    assert_eq!(report.ledger_entries_checked, 0);
    assert!(report.is_ok(), "{:?}", report.violations);
    exec(
        &econ,
        "UPDATE {{S}}.currency_accounts SET balance = balance + 5 WHERE balance = 28",
    )
    .await
    .unwrap();
    assert_eq!(mismatches(&verify(&econ).await), [(33, 28, false)]);
    drop_schema(&econ).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn audits_running_while_partitions_detach_never_raise_a_false_alarm() {
    let url = require_db!();
    let (econ, clock) = with_clock(&url, "race").await;
    grant(&econ, "alice", 1_000_000).await.unwrap();
    for _ in 0..10 {
        transfer(&econ, "alice", "bob", 10).await.unwrap();
        clock.advance(Duration::weeks(1));
    }
    econ.migrate().await.unwrap();

    let done = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let mut audits = Vec::new();
    for _ in 0..3 {
        let (econ, done) = (econ.clone(), done.clone());
        audits.push(tokio::spawn(async move {
            let mut runs = 0;
            while !done.load(std::sync::atomic::Ordering::Relaxed) {
                transfer(&econ, "alice", "bob", 1).await.unwrap();
                let report = verify(&econ).await;
                assert!(report.is_ok(), "{:?}", report.violations);
                runs += 1;
            }
            runs
        }));
    }
    let mut detached = 0;
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    while detached < 30 {
        // One week at a time keeps detaching while audits run.
        for days in (0..80).rev().step_by(7) {
            detached += econ
                .sweeper()
                .detach_partitions(days)
                .await
                .unwrap()
                .detached
                .len();
        }
        assert!(std::time::Instant::now() < deadline, "only {detached}");
    }
    done.store(true, std::sync::atomic::Ordering::Relaxed);
    for audit in audits {
        assert!(audit.await.unwrap() > 1);
    }
    drop_schema(&econ).await;
}

/// Wallets and ledger rows as version 2 wrote them, with unescaped keys.
async fn populate_unescaped(econ: &PgEconomy) {
    exec(
        econ,
        &format!(
            "INSERT INTO {{{{S}}}}.currency_accounts \
                (account_key, realm_id, account_id, character_id, currency_id, bucket, balance, allow_negative) VALUES \
                ('player:eu:west:{OWNER}:_:gold:free:none', 'eu:west', '{OWNER}', NULL, 'gold', 'free', 11, FALSE), \
                ('player:eu:west:{OWNER}:kni:ght:gold:free:none', 'eu:west', '{OWNER}', 'kni:ght', 'gold', 'free', 9, FALSE), \
                ('system:eu:west:mint:gold:7', 'eu:west', 'system', NULL, 'gold', 'free', -20, TRUE); \
             INSERT INTO {{{{S}}}}.ledger_entries \
                (entry_id, occurred_at, tx_id, realm_id, currency_id, account_key, delta) \
                SELECT gen_random_uuid(), now(), gen_random_uuid(), 'eu:west', 'gold', k, d FROM (VALUES \
                    ('player:eu:west:{OWNER}:_:gold:free:none', 11), \
                    ('player:eu:west:{OWNER}:kni:ght:gold:free:none', 9), \
                    ('system:eu:west:mint:gold:7', -20)) v(k, d);"
        ),
    )
    .await
    .unwrap();
}

const OWNER: &str = "0190a000-0000-7000-8000-000000000001";

#[tokio::test(flavor = "multi_thread")]
async fn entries_under_keys_used_before_escaping_count_for_the_same_wallet() {
    let url = require_db!();
    let clock = Arc::new(VirtualClock::new(Utc::now()));
    let econ = connect(&url, config("alias"))
        .await
        .with_clock(clock.clone());
    run_migrations_up_to(econ.pool(), econ.config(), 2)
        .await
        .unwrap();
    populate_unescaped(&econ).await;
    econ.migrate().await.unwrap();

    let report = verify(&econ).await;
    assert!(report.is_ok(), "{:?}", report.violations);
    assert_eq!(report.possibly_shared_accounts, 1);

    clock.advance(Duration::weeks(2));
    econ.sweeper().detach_partitions(1).await.unwrap();
    let report = verify(&econ).await;
    assert_eq!(report.ledger_entries_checked, 0);
    assert!(report.is_ok(), "{:?}", report.violations);

    exec(
        &econ,
        "UPDATE {{S}}.currency_accounts SET balance = balance + 1 WHERE balance > 0",
    )
    .await
    .unwrap();
    let mut found = mismatches(&verify(&econ).await);
    found.sort();
    assert_eq!(found, [(10, 9, true), (12, 11, false)]);
    drop_schema(&econ).await;
}

/// Version 3 database whose first weeks were detached and dropped, as its releases did.
async fn with_dropped_history(url: &str) -> (PgEconomy, Arc<VirtualClock>) {
    let clock = Arc::new(VirtualClock::new(Utc::now()));
    let econ = connect(url, config("rebase"))
        .await
        .with_clock(clock.clone());
    run_migrations_up_to(econ.pool(), econ.config(), 3)
        .await
        .unwrap();
    grant(&econ, "old", 700).await.unwrap();
    clock.advance(Duration::weeks(3));
    run_migrations_up_to(econ.pool(), econ.config(), 3)
        .await
        .unwrap();
    exec(
        &econ,
        "SELECT {{S}}.detach_expired_partitions(now() + interval '8 days'); \
         DO $$ DECLARE t REGCLASS; BEGIN \
            FOR t IN SELECT c.oid::REGCLASS FROM pg_class c \
                     WHERE c.relnamespace = '{{S}}'::REGNAMESPACE AND c.relkind = 'r' \
                       AND c.relname ~ '\\d{4}w\\d{2}$' AND NOT c.relispartition \
            LOOP EXECUTE 'DROP TABLE ' || t; END LOOP; END $$;",
    )
    .await
    .unwrap();
    grant(&econ, "new", 50).await.unwrap();
    transfer(&econ, "old", "new", 5).await.unwrap();
    econ.migrate().await.unwrap();
    (econ, clock)
}

#[tokio::test(flavor = "multi_thread")]
async fn history_dropped_before_the_upgrade_is_reported_until_an_operator_rebases_it() {
    let url = require_db!();
    let (econ, _) = with_dropped_history(&url).await;
    // Differences, not raw balances: both grants may draw on the same random mint stripe.
    let mut unexplained: Vec<(i128, bool)> = mismatches(&verify(&econ).await)
        .into_iter()
        .map(|(balance, ledger, shared)| (i128::from(balance) - ledger, shared))
        .collect();
    unexplained.sort();
    assert_eq!(unexplained, [(-700, false), (700, false)]);

    let plan = econ
        .admin()
        .rebase_ledger_totals(&admin(), &realm(), false)
        .await
        .unwrap();
    assert!(!plan.executed);
    assert_eq!((plan.accounts_adjusted, plan.accounts_not_eligible), (2, 0));
    assert_eq!(plan.adjustments.len(), 2);
    assert!(
        !verify(&econ).await.is_ok(),
        "a dry run must change nothing"
    );

    let done = econ
        .admin()
        .rebase_ledger_totals(&admin(), &realm(), true)
        .await
        .unwrap();
    assert!(done.executed);
    assert_eq!(done.adjustments, plan.adjustments);
    let report = verify(&econ).await;
    assert!(report.is_ok(), "{:?}", report.violations);
    transfer(&econ, "old", "new", 5).await.unwrap();
    assert!(verify(&econ).await.is_ok());

    assert_eq!(
        count(
            &econ,
            "SELECT count(*) FROM {{S}}.ledger_rebases WHERE operator_id = 'gm' AND reason = 'test'"
        )
        .await,
        2
    );
    assert_eq!(
        count(
            &econ,
            "SELECT count(*) FROM {{S}}.economy_event_log WHERE event_type = 'LedgerTotalsRebased'"
        )
        .await,
        1
    );
    let again = econ
        .admin()
        .rebase_ledger_totals(&admin(), &realm(), true)
        .await
        .unwrap();
    assert_eq!((again.executed, again.accounts_adjusted), (false, 0));
    drop_schema(&econ).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn rebasing_does_not_cover_up_what_dropped_history_cannot_explain() {
    let url = require_db!();
    let (econ, _) = with_dropped_history(&url).await;
    let set_balance = async |who: &str, delta: i64| {
        exec(
            &econ,
            &format!(
                "UPDATE {{{{S}}}}.currency_accounts SET balance = balance + {delta} \
                 WHERE account_id = (SELECT subject_id::TEXT FROM {{{{S}}}}.subject_identities \
                                     WHERE external_account_id = '{who}')"
            ),
        )
        .await
        .unwrap();
    };
    // Gold moved to a player whose whole history is known.
    set_balance("old", -100).await;
    set_balance("new", 100).await;
    let err = econ
        .admin()
        .rebase_ledger_totals(&admin(), &realm(), true)
        .await
        .unwrap_err();
    assert_eq!(err.code(), "InvalidInput", "{err}");

    set_balance("old", 100).await;
    let done = econ
        .admin()
        .rebase_ledger_totals(&admin(), &realm(), true)
        .await
        .unwrap();
    assert_eq!((done.accounts_adjusted, done.accounts_not_eligible), (2, 1));
    assert_eq!(mismatches(&verify(&econ).await), [(155, 55, false)]);
    drop_schema(&econ).await;
}
