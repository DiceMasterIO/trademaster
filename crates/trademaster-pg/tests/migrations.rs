//! Forward upgrades, migration locking, partition creation, and append-only protection.
#![allow(clippy::unwrap_used, clippy::expect_used)]

mod common;

use common::*;
use std::time::{Duration as StdDuration, Instant};
use trademaster_pg::migrate::{EMBEDDED_MIGRATIONS, TABLES_TO_ANALYZE, run_migrations_up_to};

const OWNER: &str = "0190a000-0000-7000-8000-000000000001";
const OTHER: &str = "0190a000-0000-7000-8000-000000000002";
const TRADE: &str = "0190b000-0000-7000-8000-000000000001";
const LISTING: &str = "0190c000-0000-7000-8000-000000000001";

fn sqlstate(result: std::result::Result<u64, sqlx::Error>) -> String {
    let err = result.expect_err("statement should have been rejected");
    err.as_database_error()
        .and_then(|e| e.code())
        .unwrap_or_default()
        .into_owned()
}

/// Wallets written with the version 2 key format, where separators were not escaped.
async fn populate_v2(econ: &PgEconomy) {
    grant(econ, "alice", 500).await.unwrap();
    legacy::open_trade(econ, "alice", "bob", 100).await;

    exec(
        econ,
        &format!(
            "INSERT INTO {{{{S}}}}.subject_identities VALUES \
                ('{OWNER}', 'eu:west', 'carol', NULL, now()), \
                ('{OTHER}', 'eu', 'dave', NULL, now()); \
             INSERT INTO {{{{S}}}}.item_instances \
                (instance_id, realm_id, template_id, account_id, character_id, container_id, quantity, binding_policy) \
                VALUES (gen_random_uuid(), 'eu', 'ore', 'dave', '_', 'bag', 1, 'unbound'); \
             INSERT INTO {{{{S}}}}.currency_accounts \
                (account_key, realm_id, account_id, character_id, currency_id, bucket, expires_at, balance, allow_negative) VALUES \
                ('player:eu:west:{OWNER}:_:gold:free:none', 'eu:west', '{OWNER}', NULL, 'gold', 'free', NULL, 11, FALSE), \
                ('player:eu%3Awest:{OWNER}:_:gold:free:none', 'eu%3Awest', '{OWNER}', NULL, 'gold', 'free', NULL, 12, FALSE), \
                ('player:eu:{OTHER}:knight:1:gold:paid:1900000000000', 'eu', '{OTHER}', 'knight:1', 'gold', 'paid', to_timestamp(1900000000), 13, FALSE), \
                ('player:eu:{OTHER}:_:gold:free:none', 'eu', '{OTHER}', NULL, 'gold', 'free', NULL, 14, FALSE), \
                ('player:eu:{OTHER}:_:gems:free:none', 'eu', '{OTHER}', '_', 'gems', 'free', NULL, 15, FALSE), \
                ('escrow:eu:west:trade:{TRADE}:50%', 'eu:west', 'escrow', NULL, '50%', 'free', NULL, 16, FALSE), \
                ('system:eu:west:craft_fee:gold:7', 'eu:west', 'system', NULL, 'gold', 'free', NULL, -81, TRUE); \
             INSERT INTO {{{{S}}}}.ledger_entries VALUES \
                (gen_random_uuid(), now(), gen_random_uuid(), 'eu:west', 'gold', 'player:eu:west:{OWNER}:_:gold:free:none', 11); \
             INSERT INTO {{{{S}}}}.trade_sessions \
                (trade_id, realm_id, status, expires_at, created_at, initiator_account_id, counterparty_account_id) \
                VALUES ('{TRADE}', 'eu:west', 'open', now() + interval '1 hour', now(), 'carol', 'erin'); \
             INSERT INTO {{{{S}}}}.trade_currency_escrow_legs VALUES \
                ('{TRADE}', 'initiator', '50%', 'player:eu:west:{OWNER}:_:gold:free:none', 'free', NULL, 16), \
                ('{TRADE}', 'initiator', '50%', 'player:eu%3Awest:{OWNER}:_:gold:free:none', 'free', NULL, 17); \
             INSERT INTO {{{{S}}}}.auction_listings \
                (listing_id, realm_id, seller_account_id, instance_id, template_id, quantity, currency_id, starting_bid, min_increment, status, created_at, expires_at) \
                VALUES ('{LISTING}', 'eu', 'dave', gen_random_uuid(), 'ore', 1, 'gems', 1, 1, 'expired', now(), now()); \
             INSERT INTO {{{{S}}}}.auction_escrow_legs VALUES \
                ('{LISTING}', 'bid', 'player:eu:{OTHER}:_:gems:free:none', 'free', NULL, 1);"
        ),
    )
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn populated_v2_schema_upgrades_and_rekeys_accounts_without_losing_a_coin() {
    let url = require_db!();
    let econ = connect(&url, config("upg")).await;
    run_migrations_up_to(econ.pool(), econ.config(), 2)
        .await
        .unwrap();
    populate_v2(&econ).await;

    let fingerprint = "SELECT format('%s %s %s', sum(balance), count(*), \
                              (SELECT count(*) FROM {{S}}.outbox_events)) FROM {{S}}.currency_accounts";
    let before = texts(&econ, fingerprint).await;
    econ.migrate().await.unwrap();
    assert_eq!(texts(&econ, fingerprint).await, before);

    // Each special wallet is found under its escaped key with its own balance.
    for (new_key, expected) in [
        (format!("player:eu%3Awest:{OWNER}:_:gold:free:none"), 11),
        (format!("player:eu%253Awest:{OWNER}:_:gold:free:none"), 12),
        (
            format!("player:eu:{OTHER}:knight%3A1:gold:paid:1900000000000"),
            13,
        ),
        (format!("player:eu:{OTHER}:_:gold:free:none"), 14),
        (format!("player:eu:{OTHER}:%5F:gems:free:none"), 15),
        (format!("escrow:eu%3Awest:trade:{TRADE}:50%25"), 16),
        ("system:eu%3Awest:craft_fee:gold:7".to_string(), -81),
    ] {
        let found = count(
            &econ,
            &format!("SELECT COALESCE((SELECT balance FROM {{{{S}}}}.currency_accounts WHERE account_key = '{new_key}'), -1)"),
        )
        .await;
        assert_eq!(found, expected, "{new_key}");
    }

    assert_eq!(
        texts(
            &econ,
            "SELECT source_account_key FROM {{S}}.trade_currency_escrow_legs \
             WHERE currency_id = '50%' ORDER BY amount"
        )
        .await,
        [
            format!("player:eu%3Awest:{OWNER}:_:gold:free:none"),
            format!("player:eu%253Awest:{OWNER}:_:gold:free:none"),
        ]
    );
    assert_eq!(
        texts(
            &econ,
            "SELECT source_account_key FROM {{S}}.auction_escrow_legs"
        )
        .await,
        [format!("player:eu:{OTHER}:%5F:gems:free:none")]
    );

    // The immutable ledger keeps the old key; the alias resolves it, but only for old rows.
    let old_key = format!("player:eu:west:{OWNER}:_:gold:free:none");
    assert_eq!(
        texts(
            &econ,
            &format!(
                "SELECT {{{{S}}}}.resolve_account_key(account_key, occurred_at) \
                 FROM {{{{S}}}}.ledger_entries WHERE account_key = '{old_key}'"
            )
        )
        .await,
        [format!("player:eu%3Awest:{OWNER}:_:gold:free:none")]
    );
    assert_eq!(
        texts(
            &econ,
            &format!(
                "SELECT {{{{S}}}}.resolve_account_key('{old_key}', now() + interval '1 minute')"
            )
        )
        .await,
        [old_key]
    );

    // Wallets whose old key two characters could have produced are listed for review.
    assert_eq!(
        texts(
            &econ,
            "SELECT new_key FROM {{S}}.currency_account_key_aliases \
             WHERE possibly_shared AND note IS NOT NULL ORDER BY new_key"
        )
        .await,
        [
            format!("player:eu:{OTHER}:%5F:gems:free:none"),
            format!("player:eu:{OTHER}:_:gold:free:none"),
            format!("player:eu:{OTHER}:knight%3A1:gold:paid:1900000000000"),
        ]
    );

    // Ordinary wallets are untouched and work, including escrow opened before the upgrade.
    assert_eq!(balance(&econ, "alice").await, 400);
    let trade_id: Uuid = stmt::query_scalar(
        &econ.sql("SELECT trade_id FROM {{S}}.trade_sessions WHERE initiator_account_id = 'alice'"),
    )
    .fetch_one(econ.pool())
    .await
    .unwrap();
    econ.player()
        .cancel_trade(
            &realm(),
            &account("alice"),
            TradeId::from_uuid(trade_id),
            &key(),
        )
        .await
        .unwrap();
    assert_eq!(balance(&econ, "alice").await, 500);

    // Events written before the upgrade reach a new consumer, in order.
    let pending = count(&econ, "SELECT count(*) FROM {{S}}.outbox_events").await;
    let deadline = Instant::now() + StdDuration::from_secs(60);
    loop {
        let events = econ.outbox().poll("audit", 1_000).await.unwrap();
        if events.len() as i64 == pending {
            assert!(events.is_sorted_by_key(|d| d.event.occurred_at));
            break;
        }
        assert!(Instant::now() < deadline, "{} of {pending}", events.len());
        tokio::time::sleep(StdDuration::from_millis(50)).await;
    }

    assert_eq!(
        count(
            &econ,
            "SELECT count(*) FROM {{S}}.engine_secrets \
             WHERE name = 'prepared_token_hmac' AND octet_length(secret) = 32"
        )
        .await,
        1
    );
    drop_schema(&econ).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn migrate_on_a_current_schema_locks_no_user_table() {
    let url = require_db!();
    let mut cfg = config("cur");
    cfg.lock_timeout_ms = 500;
    let econ = migrated(&url, cfg).await;

    let mut blocker = econ.pool().begin().await.unwrap();
    let tables = texts(
        &econ,
        "SELECT format('%I.%I', schemaname, tablename) FROM pg_tables \
         WHERE schemaname = '{{S}}' AND tablename NOT IN ('schema_migrations', 'outbox_origin')",
    )
    .await;
    assert!(tables.len() > 20);
    sqlx::raw_sql(&format!(
        "LOCK TABLE {} IN ACCESS EXCLUSIVE MODE",
        tables.join(", ")
    ))
    .execute(&mut *blocker)
    .await
    .unwrap();

    econ.migrate()
        .await
        .expect("an up-to-date migrate() must not wait for any table");
    blocker.rollback().await.unwrap();
    drop_schema(&econ).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn partitions_are_created_while_a_long_read_is_open() {
    let url = require_db!();
    let clock = Arc::new(VirtualClock::new(Utc::now()));
    let mut cfg = config("read");
    cfg.lock_timeout_ms = 1_000;
    let econ = connect(&url, cfg).await.with_clock(clock.clone());
    econ.migrate().await.unwrap();
    grant(&econ, "p", 10).await.unwrap();

    let mut reader = econ.pool().begin().await.unwrap();
    for table in ["ledger_entries", "economy_event_log", "event_entity_refs"] {
        stmt::query(&econ.sql(&format!("SELECT count(*) FROM {{{{S}}}}.{table}")))
            .execute(&mut *reader)
            .await
            .unwrap();
    }

    clock.advance(Duration::weeks(30));
    econ.migrate()
        .await
        .expect("creating partitions must not wait for readers");
    grant(&econ, "p", 5).await.unwrap();
    reader.rollback().await.unwrap();
    assert_eq!(balance(&econ, "p").await, 15);
    drop_schema(&econ).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn upgrade_blocked_by_a_reader_gives_up_as_busy_and_can_be_repeated() {
    let url = require_db!();
    let mut cfg = config("busy");
    cfg.lock_timeout_ms = 300;
    let econ = connect(&url, cfg).await;
    run_migrations_up_to(econ.pool(), econ.config(), 2)
        .await
        .unwrap();
    grant(&econ, "p", 10).await.unwrap();

    let mut reader = econ.pool().begin().await.unwrap();
    stmt::query(&econ.sql("SELECT count(*) FROM {{S}}.outbox_events"))
        .execute(&mut *reader)
        .await
        .unwrap();
    let started = Instant::now();
    let err = econ.migrate().await.unwrap_err();
    assert_eq!(err.code(), "Busy", "{err}");
    assert!(started.elapsed() < StdDuration::from_secs(10));
    let version = "SELECT max(version)::BIGINT FROM {{S}}.schema_migrations";
    assert_eq!(count(&econ, version).await, 2);
    assert!(econ.admin().verify_invariants().await.unwrap().is_ok());

    reader.rollback().await.unwrap();
    econ.migrate().await.unwrap();
    assert_eq!(
        count(&econ, version).await,
        i64::from(EMBEDDED_MIGRATIONS.last().unwrap().0)
    );
    drop_schema(&econ).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_first_starts_migrate_once() {
    let url = require_db!();
    let econ = connect(&url, config("race")).await;
    let starts: Vec<_> = (0..6)
        .map(|_| {
            let econ = econ.clone();
            tokio::spawn(async move { econ.migrate().await })
        })
        .collect();
    for start in starts {
        start.await.unwrap().unwrap();
    }
    assert_eq!(
        count(&econ, "SELECT count(*) FROM {{S}}.schema_migrations").await,
        EMBEDDED_MIGRATIONS.len() as i64
    );
    grant(&econ, "p", 1).await.unwrap();
    drop_schema(&econ).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn schema_newer_than_the_binary_is_refused() {
    let url = require_db!();
    let econ = migrated(&url, config("newer")).await;
    exec(
        &econ,
        "INSERT INTO {{S}}.schema_migrations VALUES (9999, '9999_future', now())",
    )
    .await
    .unwrap();
    let err = econ.migrate().await.unwrap_err();
    assert!(
        matches!(&err, EconomyError::InvalidInput { field, .. } if field == "schema_version"),
        "{err}"
    );
    drop_schema(&econ).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn append_only_tables_reject_truncate_update_and_delete_on_parent_and_every_partition() {
    let url = require_db!();
    let clock = Arc::new(VirtualClock::new(Utc::now()));
    let econ = connect(&url, config("trunc"))
        .await
        .with_clock(clock.clone());
    // Partitions from the old PARTITION OF path, from the upgrade, and from self-healing.
    run_migrations_up_to(econ.pool(), econ.config(), 2)
        .await
        .unwrap();
    grant(&econ, "p", 1).await.unwrap();
    econ.migrate().await.unwrap();
    clock.advance(Duration::weeks(20));
    grant(&econ, "p", 1).await.unwrap();

    for parent in ["ledger_entries", "economy_event_log"] {
        let mut targets = texts(
            &econ,
            &format!(
                "SELECT c.relname::TEXT FROM pg_inherits i JOIN pg_class c ON c.oid = i.inhrelid \
                 WHERE i.inhparent = '{{{{S}}}}.{parent}'::REGCLASS"
            ),
        )
        .await;
        assert!(targets.len() >= 17, "{parent}: {}", targets.len());
        targets.push(parent.to_string());
        for table in &targets {
            assert_eq!(
                sqlstate(exec(&econ, &format!("TRUNCATE {{{{S}}}}.{table}")).await),
                "55000",
                "{table}"
            );
        }

        let populated = texts(
            &econ,
            &format!("SELECT DISTINCT tableoid::REGCLASS::TEXT FROM {{{{S}}}}.{parent}"),
        )
        .await;
        assert_eq!(populated.len(), 2, "one old and one healed partition");
        for table in populated {
            for statement in [
                format!("DELETE FROM {table}"),
                format!("UPDATE {table} SET realm_id = 'x'"),
            ] {
                assert_eq!(
                    sqlstate(exec(&econ, &statement).await),
                    "55000",
                    "{statement}"
                );
            }
        }
    }
    drop_schema(&econ).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn writes_recreate_a_missing_partition_and_succeed() {
    let url = require_db!();
    let clock = Arc::new(VirtualClock::new(Utc::now()));
    let econ = connect(&url, config("heal"))
        .await
        .with_clock(clock.clone());
    econ.migrate().await.unwrap();
    grant(&econ, "p", 1_000).await.unwrap();

    // Maintenance has not run for half a year.
    clock.advance(Duration::weeks(26));
    let writers: Vec<_> = (0..16)
        .map(|i| {
            let econ = econ.clone();
            tokio::spawn(async move { transfer(&econ, "p", &format!("w{i}"), 1).await })
        })
        .collect();
    for writer in writers {
        writer.await.unwrap().unwrap();
    }
    assert_eq!(balance(&econ, "p").await, 984);
    assert!(econ.admin().verify_invariants().await.unwrap().is_ok());
    drop_schema(&econ).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn populated_v3_schema_upgrades_with_totals_of_detached_weeks_and_erased_players_aliased() {
    let url = require_db!();
    let clock = Arc::new(VirtualClock::new(Utc::now()));
    let econ = connect(&url, config("upg3"))
        .await
        .with_clock(clock.clone());
    run_migrations_up_to(econ.pool(), econ.config(), 3)
        .await
        .unwrap();
    legacy::lend_market_columns(&econ).await;
    grant(&econ, "alice", 500).await.unwrap();
    grant(&econ, "gone", 40).await.unwrap();
    let relic = mint(&econ, "gone").await.instance_id;
    econ.admin()
        .grant_currency_with_provider(
            &admin(),
            &realm(),
            &ProviderTxId::new("purchase").unwrap(),
            &account("gone"),
            None,
            &gold(),
            CurrencyBucket::Paid,
            None,
            9,
            &key(),
        )
        .await
        .unwrap();
    clock.advance(Duration::weeks(3));
    let listing = post_auction(&econ, "alice", Duration::weeks(3) + Duration::hours(1))
        .await
        .unwrap();
    grant(&econ, "bob", 100).await.unwrap();
    bid(&econ, listing.listing_id, "bob", 25).await.unwrap();
    legacy::take_back_market_columns(&econ).await;
    // What version 3 did to expire partitions and to erase a player.
    exec(
        &econ,
        "SELECT {{S}}.detach_expired_partitions(now() + interval '8 days'); \
         UPDATE {{S}}.subject_identities SET external_account_id = NULL, anonymized_at = now() \
            WHERE external_account_id = 'gone'; \
         UPDATE {{S}}.iap_currency_grants SET account_id = NULL;",
    )
    .await
    .unwrap();
    let fingerprint = "SELECT format('%s %s %s', sum(balance), count(*), \
                              (SELECT count(*) FROM {{S}}.ledger_entries)) FROM {{S}}.currency_accounts";
    let before = texts(&econ, fingerprint).await;

    econ.migrate().await.unwrap();
    assert_eq!(texts(&econ, fingerprint).await, before);
    let audit = econ.admin().verify_invariants().await.unwrap();
    assert!(audit.is_ok(), "{:?}", audit.violations);
    let detached = econ.sweeper().list_detached_partitions().await.unwrap();
    assert!(!detached.is_empty());
    assert_eq!(
        texts(
            &econ,
            "SELECT partition_name FROM {{S}}.archived_partitions ORDER BY 1"
        )
        .await,
        detached
    );
    let err = exec(
        &econ,
        &format!(
            "INSERT INTO {{{{S}}}}.{0} SELECT * FROM {{{{S}}}}.{0}",
            detached[0]
        ),
    )
    .await;
    assert_eq!(sqlstate(err), "55000");

    // The erased player has an alias; the item the old release forgot is still under the id,
    // and erasing it once more completes the job.
    let alias =
        "SELECT external_account_id FROM {{S}}.subject_identities WHERE anonymized_at IS NOT NULL";
    let aliases = texts(&econ, alias).await;
    assert_eq!(aliases.len(), 1);
    assert_eq!(
        texts(&econ, "SELECT account_id FROM {{S}}.iap_currency_grants").await,
        aliases
    );
    let again = econ
        .admin()
        .anonymize_subject(&admin(), &realm(), &account("gone"))
        .await
        .unwrap();
    let owner = econ
        .player()
        .get_item(&realm(), relic)
        .await
        .unwrap()
        .unwrap()
        .account_id;
    assert_eq!(owner.as_str(), format!("erased:{}", again.subject_id));

    clock.advance(Duration::hours(2));
    assert_eq!(econ.sweeper().sweep_expired_auctions(5).await.unwrap(), 1);
    assert_eq!(balance(&econ, "alice").await, 525);
    let audit = econ.admin().verify_invariants().await.unwrap();
    assert!(audit.is_ok(), "{:?}", audit.violations);
    drop_schema(&econ).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn upgrade_stops_when_something_is_held_under_an_id_with_surrounding_whitespace() {
    let url = require_db!();
    let econ = connect(&url, config("padown")).await;
    run_migrations_up_to(econ.pool(), econ.config(), 2)
        .await
        .unwrap();
    // Two players, " bob" with money and "bob" without. Whitespace inside an id is fine.
    exec(
        &econ,
        "INSERT INTO {{S}}.subject_identities VALUES \
             ('00000000-0000-4000-8000-000000000001', 'eu', ' bob', NULL, now()), \
             ('00000000-0000-4000-8000-000000000002', 'eu', 'bob', NULL, now()), \
             ('00000000-0000-4000-8000-000000000003', 'eu', 'big bob', NULL, now()); \
         INSERT INTO {{S}}.currency_accounts (account_key, realm_id, account_id, currency_id, bucket, balance) \
             SELECT 'player:eu:' || subject_id || ':_:gold:free:none', 'eu', subject_id, 'gold', 'free', \
                    CASE external_account_id WHEN 'bob' THEN 0 ELSE 95 END FROM {{S}}.subject_identities; \
         INSERT INTO {{S}}.currency_accounts (account_key, realm_id, account_id, currency_id, bucket, balance) \
             VALUES ('player:eu:00000000-0000-4000-8000-000000000003:_: gold:free:none', 'eu', \
                     '00000000-0000-4000-8000-000000000003', ' gold', 'free', 7); \
         INSERT INTO {{S}}.item_instances (instance_id, realm_id, template_id, account_id, container_id, quantity, binding_policy) \
             VALUES (gen_random_uuid(), 'eu', 'sword', E'eve\\u00a0', 'bag ', 1, 'unbound'); \
         INSERT INTO {{S}}.trade_sessions (trade_id, realm_id, status, expires_at, created_at, initiator_account_id, counterparty_account_id) \
             VALUES (gen_random_uuid(), 'eu', 'open', now() + INTERVAL '1 hour', now(), 'bob', 'dan ')",
    )
    .await
    .unwrap();
    let err = econ.migrate().await.unwrap_err().to_string();
    assert!(
        err.contains("95 of currency 'gold'") && err.contains("' bob'"),
        "{err}"
    );
    assert!(err.contains("'eve") && err.contains("'dan '"), "{err}");
    // Nothing can be done about the currency " gold", so it is no reason to stop.
    assert!(
        !err.contains("big bob") && !err.contains("' gold'"),
        "{err}"
    );
    let newest = "SELECT max(version)::BIGINT FROM {{S}}.schema_migrations";
    assert_eq!(count(&econ, newest).await, 2);

    exec(
        &econ,
        "UPDATE {{S}}.subject_identities SET external_account_id = 'bob-2' WHERE external_account_id = ' bob'; \
         UPDATE {{S}}.item_instances SET account_id = 'eve'; \
         UPDATE {{S}}.trade_sessions SET status = 'cancelled'",
    )
    .await
    .unwrap();
    econ.migrate().await.unwrap();
    assert_eq!(balance(&econ, "bob-2").await, 95);
    assert_eq!(balance(&econ, "bob").await, 0);
    drop_schema(&econ).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn upgrade_refuses_accounts_under_the_reserved_prefix() {
    let url = require_db!();
    let econ = connect(&url, config("resv")).await;
    run_migrations_up_to(econ.pool(), econ.config(), 3)
        .await
        .unwrap();
    exec(
        &econ,
        "INSERT INTO {{S}}.subject_identities VALUES (gen_random_uuid(), 'eu', 'erased:me', NULL, now())",
    )
    .await
    .unwrap();
    let err = econ.migrate().await.unwrap_err();
    assert!(err.to_string().contains("reserved"), "{err}");
    exec(
        &econ,
        "UPDATE {{S}}.subject_identities SET external_account_id = 'me'",
    )
    .await
    .unwrap();
    econ.migrate().await.unwrap();
    drop_schema(&econ).await;
}

/// Hooks may have effects outside the transaction, so a retry the engine can foresee must
/// happen before the hook runs.
#[tokio::test(flavor = "multi_thread")]
async fn hook_runs_once_when_the_current_partition_is_missing() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let url = require_db!();
    let clock = Arc::new(VirtualClock::new(Utc::now()));
    let econ = connect(&url, config("hook"))
        .await
        .with_clock(clock.clone());
    econ.migrate().await.unwrap();
    let calls = AtomicUsize::new(0);

    // Maintenance has not run for half a year. Preparing the trade creates the partitions
    // it needs, so the current one is removed again before the commit.
    clock.advance(Duration::weeks(26));
    let (alice, bob) = (account("alice"), account("bob"));
    let item = mint(&econ, "alice").await;
    let player = econ.player();
    let trade = player
        .open_trade(
            &realm(),
            &alice,
            None,
            &bob,
            None,
            Duration::hours(1),
            &key(),
        )
        .await
        .unwrap();
    let trade = player
        .add_trade_item(&realm(), &alice, trade.trade_id, item.instance_id, &key())
        .await
        .unwrap();
    for side in [&alice, &bob] {
        player
            .confirm_trade(&realm(), side, trade.trade_id, trade.revision, &key())
            .await
            .unwrap();
    }
    let week = clock.now().format("%Gw%V");
    exec(
        &econ,
        &format!(
            "ALTER TABLE {{{{S}}}}.economy_event_log \
                DETACH PARTITION {{{{S}}}}.economy_event_log_{week}; \
             ALTER TABLE {{{{S}}}}.economy_event_log_{week} RENAME TO set_aside"
        ),
    )
    .await
    .unwrap();
    player
        .commit_trade_with_hook(
            &realm(),
            &alice,
            trade.trade_id,
            trade.revision,
            &key(),
            async |_, _, _| {
                calls.fetch_add(1, Ordering::SeqCst);
                Ok(())
            },
        )
        .await
        .unwrap();
    assert_eq!(calls.swap(0, Ordering::SeqCst), 1);

    let ore = mint(&econ, "alice").await;
    clock.advance(Duration::weeks(26));
    let request = CraftRequest {
        realm_id: realm(),
        account_id: alice,
        character_id: None,
        recipe_id: "ingot".to_string(),
        inputs: vec![CraftItemInput {
            template_id: ore.template_id,
            instance_ids: vec![ore.instance_id],
            total_quantity: 1,
        }],
        catalysts: Vec::new(),
        currency_fees: Vec::new(),
        outputs: vec![CraftOutputSpec {
            template_id: TemplateId::new("ingot").unwrap(),
            quantity: 1,
            container_id: bag(),
            binding_policy: BindingPolicy::Unbound,
            metadata: json!({}),
        }],
        rng_seed: None,
    };
    player
        .craft_with_hook(&request, &key(), async |_, _, _| {
            calls.fetch_add(1, Ordering::SeqCst);
            Ok(())
        })
        .await
        .unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    drop_schema(&econ).await;
}

/// What release 1.0.0 runs on every start, in one transaction.
fn start_of_release_1(econ: &PgEconomy) -> String {
    let mut sql = "BEGIN;".to_string();
    for (version, name, migration) in &EMBEDDED_MIGRATIONS[..2] {
        sql += econ.sql(migration).text();
        sql += econ
            .sql(&format!(
                "; INSERT INTO {{{{S}}}}.schema_migrations VALUES ({version}, '{name}', now()) \
                 ON CONFLICT (version) DO NOTHING;"
            ))
            .text();
    }
    sql + "COMMIT;"
}

#[tokio::test(flavor = "multi_thread")]
async fn release_1_can_neither_write_nor_start_after_the_upgrade() {
    let url = require_db!();
    let econ = connect(&url, config("old")).await;
    run_migrations_up_to(econ.pool(), econ.config(), 2)
        .await
        .unwrap();
    let old = async |sql: String| {
        let mut conn = econ.pool().acquire().await.unwrap();
        let result = sqlx::raw_sql(&sql).execute(&mut *conn).await;
        sqlx::raw_sql("ROLLBACK").execute(&mut *conn).await.unwrap();
        result.map(|_| ()).map_err(|e| e.to_string())
    };
    let start = start_of_release_1(&econ);
    old(start.clone())
        .await
        .expect("the simulated start must work before the upgrade");
    econ.migrate().await.unwrap();
    grant(&econ, "alice", 1).await.unwrap();

    let functions = "SELECT string_agg(md5(prosrc), ',' ORDER BY proname) FROM pg_proc \
                     WHERE pronamespace = '{{S}}'::REGNAMESPACE";
    let before = texts(&econ, functions).await;
    let refused = |result: std::result::Result<(), String>| {
        let err = result.unwrap_err();
        assert!(err.contains("runs an older release"), "{err}");
    };
    refused(old(start).await);
    for insert in [
        "INSERT INTO {{S}}.idempotency_keys VALUES ('eu', 'k', 'h', 'in_progress', NULL, now(), now()) \
         ON CONFLICT (realm_id, idempotency_key) DO NOTHING",
        "INSERT INTO {{S}}.economy_event_log SELECT * FROM {{S}}.economy_event_log",
    ] {
        refused(old(econ.sql(insert).text().to_string()).await);
    }
    assert_eq!(texts(&econ, functions).await, before);
    drop_schema(&econ).await;
}

/// Keeps `TABLES_TO_ANALYZE` in step with the migrations.
#[test]
fn every_table_a_migration_alters_or_fills_is_analyzed_afterwards() {
    for (version, name, sql) in EMBEDDED_MIGRATIONS.iter().filter(|m| m.0 >= 3) {
        let listed: Vec<&str> = TABLES_TO_ANALYZE
            .iter()
            .filter(|(v, _)| v == version)
            .flat_map(|(_, tables)| tables.iter().copied())
            .collect();
        // Function bodies run later, on behalf of somebody else.
        let mut in_function = false;
        let words: Vec<&str> = sql
            .lines()
            .filter(|line| !line.trim_start().starts_with("--"))
            .filter(|line| {
                in_function |= line.contains("FUNCTION {{S}}.") && line.contains("CREATE");
                let keep = !in_function;
                in_function &= !(line.starts_with("$$;") || line.starts_with("$$ LANGUAGE"));
                keep
            })
            .flat_map(str::split_whitespace)
            .collect();
        let mut changed = std::collections::BTreeSet::new();
        for (i, window) in words.windows(3).enumerate() {
            let table = match window {
                ["INSERT", "INTO", table] => table,
                ["UPDATE", table, _] => table,
                ["ALTER", "TABLE", table] if words[i + 3..].starts_with(&["ADD", "COLUMN"]) => {
                    table
                }
                _ => continue,
            };
            if let Some(table) = table.strip_prefix("{{S}}.") {
                changed.insert(table);
            }
        }
        assert!(!changed.is_empty(), "{name}");
        for table in changed {
            assert!(listed.contains(&table), "{name} changes {table}");
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn upgrade_leaves_statistics_for_new_columns() {
    let url = require_db!();
    let econ = connect(&url, config("stats")).await;
    run_migrations_up_to(econ.pool(), econ.config(), 2)
        .await
        .unwrap();
    grant(&econ, "p", 1).await.unwrap();
    econ.migrate().await.unwrap();
    let known = "SELECT count(*) FROM pg_stats WHERE schemaname = '{{S}}' \
                 AND tablename = 'outbox_events' AND attname = 'tx_xid'";
    assert_eq!(count(&econ, known).await, 1);
    drop_schema(&econ).await;
}
