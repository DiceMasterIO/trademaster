//! Upgrading databases with history, and finding transactions in big tables.
#![allow(clippy::unwrap_used, clippy::expect_used)]

mod common;

use common::rollback::World;
use common::*;
use std::time::Instant;
use trademaster_pg::migrate::run_migrations_up_to;

const STRICT: RollbackMode = RollbackMode::Strict;
const CAROL: &str = "0190a000-0000-7000-8000-000000000001";

async fn world_at_version(url: &str, prefix: &str, version: i32) -> World {
    let clock = Arc::new(VirtualClock::new(Utc::now()));
    let econ = connect(url, config(prefix)).await.with_clock(clock.clone());
    run_migrations_up_to(econ.pool(), econ.config(), version)
        .await
        .unwrap();
    World { econ, clock }
}

/// Reverses the ledger rows of `target` the way releases before schema 4 did.
async fn rolled_back_by_old_release(w: &World, target: TxId) {
    exec(
        &w.econ,
        &format!(
            "WITH undone AS ( \
                 INSERT INTO {{{{S}}}}.ledger_entries \
                 SELECT gen_random_uuid(), now(), '{undo}', realm_id, currency_id, account_key, -delta \
                 FROM {{{{S}}}}.ledger_entries WHERE tx_id = '{target}' \
                 RETURNING account_key, delta), \
             applied AS ( \
                 UPDATE {{{{S}}}}.currency_accounts a \
                 SET balance = a.balance + u.delta, allow_negative = TRUE \
                 FROM (SELECT account_key, sum(delta)::BIGINT AS delta FROM undone GROUP BY 1) u \
                 WHERE a.account_key = u.account_key) \
             INSERT INTO {{{{S}}}}.economy_event_log \
             (event_id, occurred_at, realm_id, tx_id, correlation_id, source, event_type, state_after) \
             SELECT gen_random_uuid(), now(), 'eu', '{undo}', gen_random_uuid(), 'gm_cli', 'RollbackExecuted', \
                    jsonb_build_object('target_tx_id', '{target}', 'mode', 'compensating', \
                        'currency_reversals', (SELECT jsonb_agg(to_jsonb(undone)) FROM undone))",
            undo = Uuid::now_v7(),
        ),
    )
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn populated_v3_schema_upgrades_and_old_rollbacks_stay_final() {
    let url = require_db!();
    let w = world_at_version(&url, "rbupg", 3).await;
    legacy::lend_market_columns(&w.econ).await;
    w.grant("seller", 1_000).await;
    w.grant("buyer", 1_000).await;
    w.grant("smith", 1_000).await;

    let undone_grant = w.provider_grant("undone", "p", 100).await;
    rolled_back_by_old_release(&w, undone_grant).await;
    let standing_grant = w.provider_grant("standing", "q", 100).await;
    // Two concurrent rollbacks could both succeed in older releases.
    let twice = w.pay("buyer", "r", 10).await.unwrap();
    rolled_back_by_old_release(&w, twice).await;
    rolled_back_by_old_release(&w, twice).await;

    let item = w.mint("a", "sword", 1).await;
    let moved = w.move_item("a", item, "b").await.unwrap();
    let gift = w.mint("a", "sword", 1).await;
    let (trade, _) = w.open_trade("a", "buyer").await;
    w.offer_item(trade.trade_id, "a", gift).await;
    w.offer_gold(trade.trade_id, "buyer", 40).await;
    let traded = w.commit_trade(trade.trade_id, "a", "buyer").await;
    let ore = w.mint("smith", "ore", 3).await;
    let crafted = w.craft(ore, 3, 7).await.unwrap().tx_id;
    let listing = w.list("seller", 100).await.listing_id;
    let sale = w.buyout(listing, "buyer").await;
    let other = w.list("seller", 100).await.listing_id;
    w.buyout(other, "buyer").await;
    exec(
        &w.econ,
        &format!(
            "INSERT INTO {{{{S}}}}.economy_event_log \
             (event_id, occurred_at, realm_id, tx_id, correlation_id, source, event_type, state_after) \
             VALUES (gen_random_uuid(), now(), 'eu', gen_random_uuid(), gen_random_uuid(), 'gm_cli', \
                     'RollbackExecuted', '{{\"target_tx_id\": \"{sale}\", \"mode\": \"strict\"}}')"
        ),
    )
    .await
    .unwrap();
    // Events of schema 3 had none of the fields that rollback reads today.
    exec(
        &w.econ,
        "SET LOCAL session_replication_role = replica; \
         UPDATE {{S}}.economy_event_log SET state_after = state_after - 'consumed_items' - 'currency_fees' \
         WHERE event_type = 'ItemCrafted'; \
         UPDATE {{S}}.economy_event_log SET state_after = state_after - 'postings' \
         WHERE event_type = 'CurrencyGranted'; \
         UPDATE {{S}}.economy_event_log SET state_after = state_after #- '{item_moves,0,before_binding_policy}' \
         WHERE event_type IN ('TradeCommitted', 'AuctionBuyout')",
    )
    .await
    .unwrap();
    legacy::take_back_market_columns(&w.econ).await;
    let assets = w.assets().await;

    w.econ.migrate().await.unwrap();
    assert_eq!(w.assets().await, assets, "upgrading must not move assets");
    w.assert_ok().await;

    let claims = "SELECT count(*) FROM {{S}}.rolled_back_txs";
    assert_eq!(count(&w.econ, claims).await, 3);
    assert_eq!(
        w.chargeback("undone").await.unwrap_err().code(),
        "AlreadyClawedBack"
    );
    let again = w.rollback(undone_grant, STRICT).await.unwrap_err();
    assert_eq!(again.code(), "AlreadyClawedBack");
    w.assert_refused(twice, "rolled back before the upgrade")
        .await;
    w.assert_refused(sale, "sale rolled back before the upgrade")
        .await;
    assert_eq!(
        texts(
            &w.econ,
            "SELECT listing_id::TEXT FROM {{S}}.auction_sales_history WHERE rolled_back_at IS NULL"
        )
        .await,
        [other.to_string()]
    );

    // History of the old release is reversible where it recorded enough.
    w.assert_refused(crafted, "craft without snapshots").await;
    w.rollback(standing_grant, STRICT).await.unwrap();
    assert_eq!(w.balance("q").await, 0);
    assert_eq!(
        w.chargeback("standing").await.unwrap_err().code(),
        "AlreadyClawedBack"
    );
    w.rollback(moved, STRICT).await.unwrap();
    w.rollback(traded, STRICT).await.unwrap();
    for id in [item, gift] {
        assert_eq!(w.item(id).await.unwrap().account_id, account("a"));
    }
    assert_eq!(w.balance("a").await, 0);
    w.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn postings_recorded_under_rekeyed_accounts_are_reversed_on_todays_accounts() {
    let url = require_db!();
    let w = world_at_version(&url, "rbalias", 2).await;
    let west = RealmId::new("eu:west").unwrap();
    // The new key of realm `eu:west` is the old key of realm `eu%3Awest`.
    let (grant, pay) = (Uuid::now_v7(), Uuid::now_v7());
    exec(
        &w.econ,
        &format!(
            "INSERT INTO {{{{S}}}}.subject_identities VALUES \
                ('{CAROL}', 'eu:west', 'carol', NULL, now()); \
             INSERT INTO {{{{S}}}}.currency_accounts \
                (account_key, realm_id, account_id, currency_id, bucket, balance, allow_negative) VALUES \
                ('player:eu:west:{CAROL}:_:gold:free:none', 'eu:west', '{CAROL}', 'gold', 'free', 70, FALSE), \
                ('player:eu:west:{CAROL}:_:gold:paid:none', 'eu:west', '{CAROL}', 'gold', 'paid', 30, FALSE), \
                ('system:eu:west:mint:gold:7', 'eu:west', 'system', 'gold', 'free', -100, TRUE); \
             INSERT INTO {{{{S}}}}.ledger_entries VALUES \
                (gen_random_uuid(), now(), '{grant}', 'eu:west', 'gold', 'system:eu:west:mint:gold:7', -100), \
                (gen_random_uuid(), now(), '{grant}', 'eu:west', 'gold', 'player:eu:west:{CAROL}:_:gold:free:none', 100), \
                (gen_random_uuid(), now(), '{pay}', 'eu:west', 'gold', 'player:eu:west:{CAROL}:_:gold:free:none', -30), \
                (gen_random_uuid(), now(), '{pay}', 'eu:west', 'gold', 'player:eu:west:{CAROL}:_:gold:paid:none', 30); \
             INSERT INTO {{{{S}}}}.economy_event_log \
                (event_id, occurred_at, realm_id, tx_id, correlation_id, source, event_type, state_after) VALUES \
                (gen_random_uuid(), now(), 'eu:west', '{grant}', gen_random_uuid(), 'gm_cli', 'CurrencyGranted', \
                 '{{\"currency_id\": \"gold\", \"amount\": 100}}'), \
                (gen_random_uuid(), now(), 'eu:west', '{pay}', gen_random_uuid(), 'player_rpc', 'CurrencyTransferred', \
                 '{{\"currency_id\": \"gold\", \"amount\": 30, \"postings\": [ \
                    {{\"account_key\": \"player:eu:west:{CAROL}:_:gold:free:none\", \"delta\": -30}}, \
                    {{\"account_key\": \"player:eu:west:{CAROL}:_:gold:paid:none\", \"delta\": 30}}]}}')"
        ),
    )
    .await
    .unwrap();
    w.econ.migrate().await.unwrap();
    w.assert_ok().await;

    for (tx, free, paid) in [(pay, 100, 0), (grant, 0, 0)] {
        let report = w
            .econ
            .admin()
            .rollback_tx(&admin(), &west, TxId::from_uuid(tx), STRICT, &key())
            .await
            .unwrap();
        for delta in &report.currency_reversals {
            assert!(delta.account_key.contains(":eu%3Awest:"), "{delta:?}");
        }
        for (bucket, expected) in [("free", free), ("paid", paid)] {
            let sql = format!(
                "SELECT balance FROM {{{{S}}}}.currency_accounts \
                 WHERE account_key = 'player:eu%3Awest:{CAROL}:_:gold:{bucket}:none'"
            );
            assert_eq!(count(&w.econ, &sql).await, expected, "{bucket}");
        }
    }
    w.finish().await;
}

/// Partitions of the two append-only tables that lack a usable `tx_id` index of their own.
async fn unindexed(w: &World) -> Vec<String> {
    texts(
        &w.econ,
        "SELECT c.relname::TEXT FROM pg_inherits p JOIN pg_class c ON c.oid = p.inhrelid \
         WHERE p.inhparent IN ('{{S}}.ledger_entries'::REGCLASS, '{{S}}.economy_event_log'::REGCLASS) \
           AND (SELECT count(*) FROM pg_index i JOIN pg_attribute a \
                  ON a.attrelid = i.indrelid AND a.attnum = i.indkey[0] \
                WHERE i.indrelid = c.oid AND i.indisvalid AND a.attname = 'tx_id') <> 1 \
         ORDER BY 1",
    )
    .await
}

/// Plan and execution of the lookup by `tx_id` that a rollback starts with.
async fn explain(w: &World, table: &str, tx: TxId) -> String {
    texts(
        &w.econ,
        &format!(
            "EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF) SELECT * FROM {{{{S}}}}.{table} \
             WHERE realm_id = 'eu' AND tx_id = '{tx}'"
        ),
    )
    .await
    .join("\n")
}

#[tokio::test(flavor = "multi_thread")]
async fn transactions_are_found_by_index_in_populated_tables() {
    let url = require_db!();
    let w = world_at_version(&url, "rbindex", 3).await;
    let target = w.grant("p", 10).await;
    // Pairs that cancel out, spread over last week and this week.
    exec(
        &w.econ,
        "INSERT INTO {{S}}.ledger_entries \
         SELECT gen_random_uuid(), now() - (n % 2) * INTERVAL '7 days', md5((n / 4)::TEXT)::UUID, 'eu', 'gold', \
                'system:eu:mint:gold:0', CASE WHEN n % 4 < 2 THEN 1 ELSE -1 END \
         FROM generate_series(0, 199999) n",
    )
    .await
    .unwrap();
    exec(
        &w.econ,
        "INSERT INTO {{S}}.economy_event_log \
         (event_id, occurred_at, realm_id, tx_id, correlation_id, source, event_type) \
         SELECT gen_random_uuid(), now() - (n % 2) * INTERVAL '7 days', 'eu', md5(n::TEXT)::UUID, \
                gen_random_uuid(), 'player_rpc', 'TradeOpened' \
         FROM generate_series(0, 199999) n",
    )
    .await
    .unwrap();
    for table in ["ledger_entries", "economy_event_log"] {
        let plan = explain(&w, table, target).await;
        assert!(plan.contains("Rows Removed by Filter: 100000"), "{plan}");
    }

    let started = Instant::now();
    w.econ.migrate().await.unwrap();
    eprintln!("upgrade with 400,000 rows took {:?}", started.elapsed());
    exec(
        &w.econ,
        "ANALYZE {{S}}.ledger_entries, {{S}}.economy_event_log",
    )
    .await
    .unwrap();

    assert_eq!(unindexed(&w).await, Vec::<String>::new());
    for table in ["ledger_entries", "economy_event_log"] {
        let plan = explain(&w, table, target).await;
        let populated = texts(
            &w.econ,
            &format!(
                "SELECT c.relname::TEXT FROM pg_class c \
                 WHERE c.oid IN (SELECT tableoid FROM {{{{S}}}}.{table})"
            ),
        )
        .await;
        assert_eq!(populated.len(), 2);
        for partition in populated {
            let (index, scan) = (
                format!("{partition}_tx_id_idx"),
                format!("Seq Scan on {partition}"),
            );
            assert!(
                plan.contains(&index) && !plan.contains(&scan),
                "{table}: {plan}"
            );
        }
        assert!(!plan.contains("Rows Removed"), "{table}: {plan}");
    }

    // Partitions made later are born with exactly one such index.
    w.clock.advance(Duration::weeks(30));
    w.econ.migrate().await.unwrap();
    assert_eq!(unindexed(&w).await, Vec::<String>::new());
    w.rollback(target, STRICT).await.unwrap();
    assert_eq!(w.balance("p").await, 0);
    w.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn index_build_on_a_busy_partition_is_put_off_and_leftovers_are_replaced() {
    let url = require_db!();
    let mut cfg = config("rbbusy");
    cfg.lock_timeout_ms = 300;
    let clock = Arc::new(VirtualClock::new(Utc::now()));
    let econ = connect(&url, cfg).await.with_clock(clock.clone());
    run_migrations_up_to(econ.pool(), econ.config(), 3)
        .await
        .unwrap();
    let w = World { econ, clock };
    w.grant("p", 10).await;

    let week = |weeks: i64| {
        let at = w.now() - Duration::weeks(weeks);
        format!("ledger_entries_{}", at.format("%Gw%V"))
    };
    // Built ahead of the upgrade, once successfully and once not.
    exec(
        &w.econ,
        &format!(
            "CREATE INDEX {0}_tx_id_idx ON {{{{S}}}}.{0} (tx_id); \
             CREATE INDEX {1}_tx_id_idx ON {{{{S}}}}.{1} (tx_id); \
             UPDATE pg_index SET indisvalid = FALSE \
             WHERE indexrelid = '{{{{S}}}}.{1}_tx_id_idx'::REGCLASS",
            week(1),
            week(2)
        ),
    )
    .await
    .unwrap();

    // A long write in this week's partition.
    let mut writer = w.econ.pool().begin().await.unwrap();
    let lock = format!("LOCK TABLE {{{{S}}}}.{} IN ROW EXCLUSIVE MODE", week(0));
    stmt::query(&w.econ.sql(&lock))
        .execute(&mut *writer)
        .await
        .unwrap();
    w.econ
        .migrate()
        .await
        .expect("a busy current week must not fail the upgrade");
    assert_eq!(unindexed(&w).await, [week(0)]);
    writer.rollback().await.unwrap();

    let report = w.econ.sweeper().maintain_singleton().await.unwrap();
    assert!(report.step_errors.is_empty(), "{:?}", report.step_errors);
    assert_eq!(unindexed(&w).await, Vec::<String>::new());
    w.finish().await;
}
