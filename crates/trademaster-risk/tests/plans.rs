//! Right after an upgrade the planner knows nothing about new columns, and it stays that way
//! until the tables are analyzed. No regular operation may fall back to reading whole tables.
//!
//! Refreshing price baselines and auditing invariants read everything by design, and listing
//! flags sorts all flags of a realm, so they are not covered.
#![allow(clippy::unwrap_used, clippy::expect_used)]

#[path = "../../trademaster-pg/tests/common/mod.rs"]
mod common;

use common::*;
use std::collections::BTreeMap;
use trademaster_pg::migrate::run_migrations_up_to;
use trademaster_risk::{RiskConfig, RiskEngine};

/// Rows per table: enough that reading one page through an index is always cheaper.
const ROWS: i64 = 20_000;

async fn populate_v2(econ: &PgEconomy) {
    exec(
        econ,
        &format!(
            "CREATE TEMP TABLE g ON COMMIT DROP AS \
                SELECT n, md5('s' || n)::UUID AS id FROM generate_series(1, {ROWS}) n; \
             INSERT INTO {{{{S}}}}.subject_identities \
                SELECT id, 'eu', 'u' || n, NULL, now() FROM g; \
             INSERT INTO {{{{S}}}}.item_instances \
                (instance_id, realm_id, template_id, account_id, container_id, quantity, binding_policy) \
                SELECT id, 'eu', 'ore', 'u' || n, 'bag', 1, 'unbound' FROM g; \
             INSERT INTO {{{{S}}}}.currency_accounts \
                (account_key, realm_id, account_id, currency_id, bucket, balance, allow_negative) \
                SELECT 'player:eu:' || id || ':_:gold:free:none', 'eu', id::TEXT, 'gold', 'free', 1000, FALSE FROM g; \
             INSERT INTO {{{{S}}}}.trade_sessions \
                (trade_id, realm_id, status, expires_at, created_at, initiator_account_id, counterparty_account_id) \
                SELECT id, 'eu', 'committed', now() - interval '1 day', now(), 'u' || n, 'u' || n + 1 FROM g; \
             INSERT INTO {{{{S}}}}.idempotency_keys \
                SELECT 'eu', 'old' || n, 'h', 'completed', '{{}}', now(), now() + interval '1 day' FROM g; \
             INSERT INTO {{{{S}}}}.rejected_attempts \
                (attempt_id, occurred_at, realm_id, correlation_id, action, error_code, details) \
                SELECT id, now(), 'eu', id, 'x', 'x', '{{}}' FROM g; \
             INSERT INTO {{{{S}}}}.outbox_events \
                SELECT gen_random_uuid(), 1, now() - interval '1 day', 'eu', 'ItemMinted', 'item', id::TEXT, '{{}}', NULL FROM g; \
             INSERT INTO {{{{S}}}}.auction_listings \
                (listing_id, realm_id, seller_account_id, instance_id, template_id, quantity, currency_id, \
                 starting_bid, min_increment, status, payout_status, created_at, expires_at, closed_at) \
                SELECT id, 'eu', 'u' || n, id, 'ore', 1, 'gold', 1, 1, 'sold', 'settled', now(), now(), now() FROM g; \
             INSERT INTO {{{{S}}}}.auction_search_projection \
                SELECT id, 'eu', 'ore' || n, 'default', 1, 'gold', n, NULL, now() + interval '1 day', '{{}}' FROM g; \
             INSERT INTO {{{{S}}}}.auction_sales_history \
                SELECT gen_random_uuid(), id, 'eu', id, md5('s' || n + 1)::UUID, 'ore' || n, 'default', 'gold', 1, 5, 5, \
                       now() - interval '20 days', now() - interval '20 days', NULL, 0 FROM g; \
             INSERT INTO {{{{S}}}}.market_price_baselines (realm_id, template_id, currency_id, updated_at) \
                SELECT 'eu', 'ore' || n, 'gold', now() FROM g; \
             INSERT INTO {{{{S}}}}.risk_flags \
                (flag_id, realm_id, subject_type, subject_id, involved_accounts, score, severity, rule_ids, evidence_json, created_at) \
                SELECT id, 'eu', 'auction_sale', 'x', ARRAY[id::TEXT], 30, 'low', ARRAY['x'], '{{}}', now() FROM g; \
             INSERT INTO {{{{S}}}}.economy_event_log \
                (event_id, occurred_at, realm_id, tx_id, correlation_id, source, event_type) \
                SELECT id, now(), 'eu', id, id, 'gm_cli', 'ItemMinted' FROM g; \
             INSERT INTO {{{{S}}}}.event_entity_refs SELECT 'eu', 'item', id::TEXT, now(), id FROM g; \
             INSERT INTO {{{{S}}}}.entity_activity_bounds SELECT 'eu', 'item', id::TEXT, now(), now() FROM g; \
             INSERT INTO {{{{S}}}}.risk_consumer_state \
                SELECT 'legacy', occurred_at, outbox_id, now() FROM {{{{S}}}}.outbox_events ORDER BY outbox_id LIMIT 1;"
        ),
    )
    .await
    .unwrap();
}

/// Sequential scans so far per large table. Needs a pool of one connection, so that every
/// counter lives in the session that is told to publish them.
async fn seq_scans(econ: &PgEconomy) -> BTreeMap<String, i64> {
    sqlx::raw_sql("SELECT pg_stat_force_next_flush()")
        .execute(econ.pool())
        .await
        .unwrap();
    let rows: Vec<(String, i64)> = stmt::query_as(&econ.sql(
        "SELECT relname::TEXT, seq_scan FROM pg_stat_all_tables s \
         WHERE schemaname = '{{S}}' AND pg_relation_size(relid) > 200000",
    ))
    .fetch_all(econ.pool())
    .await
    .unwrap();
    rows.into_iter().collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn no_operation_reads_a_whole_table_after_an_upgrade_without_statistics() {
    let url = require_db!();
    let mut cfg = config("plans");
    cfg.max_connections = 1;
    let econ = connect(&url, cfg).await;
    run_migrations_up_to(econ.pool(), econ.config(), 2)
        .await
        .unwrap();
    populate_v2(&econ).await;
    let columns = "SELECT table_name || '.' || column_name FROM information_schema.columns \
                   WHERE table_schema = '{{S}}'";
    exec(
        &econ,
        "DO $$ DECLARE t TEXT; BEGIN \
            FOR t IN SELECT tablename FROM pg_tables WHERE schemaname = '{{S}}' \
            LOOP EXECUTE format('ANALYZE {{S}}.%I', t); END LOOP; END $$",
    )
    .await
    .unwrap();
    let old_columns = texts(&econ, columns).await;
    econ.migrate().await.unwrap();
    // The state after a crash between a migration and its ANALYZE.
    stmt::query(&econ.sql(
        "DELETE FROM pg_statistic s USING pg_class c, pg_attribute a \
         WHERE c.oid = s.starelid AND a.attrelid = s.starelid AND a.attnum = s.staattnum \
           AND c.relnamespace = '{{S}}'::REGNAMESPACE \
           AND c.relname || '.' || a.attname <> ALL($1)",
    ))
    .bind(old_columns)
    .execute(econ.pool())
    .await
    .unwrap();

    let risk = RiskEngine::new(econ.clone(), RiskConfig::default());
    let mut before = seq_scans(&econ).await;
    assert!(before.len() >= 12, "{:?}", before.keys());
    let mut offences = Vec::new();
    macro_rules! step {
        ($name:literal, $op:expr) => {{
            let result = $op;
            let after = seq_scans(&econ).await;
            for (table, scans) in &after {
                let new = scans - before.get(table).copied().unwrap_or_default();
                if new > 0 {
                    offences.push(format!("{}: {new} x {table}", $name));
                }
            }
            before = after;
            result
        }};
    }

    let (alice, bob) = (account("u1"), account("u2"));
    let outbox = econ.outbox();
    step!("adopt", econ.adopt_foreign_outbox_rows().await.unwrap());
    let batch = step!("poll", outbox.poll("c", 1_000).await.unwrap());
    if let Some(last) = batch.last() {
        step!("ack", outbox.ack("c", &last.cursor).await.unwrap());
        step!("poll on", outbox.poll("c", 10).await.unwrap());
    }
    step!("transfer", transfer(&econ, "u1", "u2", 5).await.unwrap());
    step!(
        "rejection",
        transfer(&econ, "u1", "u2", 1 << 40).await.unwrap_err()
    );
    step!("balance", balance(&econ, "u1").await);
    let item = step!("mint", mint(&econ, "u1").await);
    let player = econ.player();
    let trade = step!(
        "open trade",
        player
            .open_trade(
                &realm(),
                &alice,
                None,
                &bob,
                None,
                Duration::hours(1),
                &key()
            )
            .await
            .unwrap()
    );
    let trade = step!(
        "offer item",
        player
            .add_trade_item(&realm(), &alice, trade.trade_id, item.instance_id, &key())
            .await
            .unwrap()
    );
    let trade = step!(
        "offer currency",
        player
            .set_trade_currency(
                &realm(),
                &bob,
                trade.trade_id,
                &gold(),
                50,
                SpendPriority::default(),
                &key()
            )
            .await
            .unwrap()
    );
    for side in [&alice, &bob] {
        step!(
            "confirm",
            player
                .confirm_trade(&realm(), side, trade.trade_id, trade.revision, &key())
                .await
                .unwrap()
        );
    }
    step!(
        "commit trade",
        player
            .commit_trade(&realm(), &alice, trade.trade_id, trade.revision, &key())
            .await
            .unwrap()
    );
    let listing = step!(
        "post auction",
        post_auction(&econ, "u3", Duration::hours(3)).await.unwrap()
    );
    step!(
        "bid",
        bid(&econ, listing.listing_id, "u4", 10).await.unwrap()
    );
    step!(
        "timeline",
        econ.debug()
            .debug_player(&realm(), &alice, None, None, None, 50)
            .await
            .unwrap()
    );
    step!("sweep", econ.sweeper().sweep_all(50).await);
    let events = step!(
        "trace",
        econ.debug()
            .trace_item(&realm(), item.instance_id, None, 50)
            .await
            .unwrap()
    );
    let minted = events
        .items
        .iter()
        .find_map(|e| match e {
            TimelineEntry::Committed(e) if e.event_type == EventType::ItemMinted => Some(e.tx_id),
            _ => None,
        })
        .unwrap();
    step!(
        "rollback",
        econ.admin()
            .rollback_tx(&admin(), &realm(), minted, RollbackMode::DryRun, &key())
            .await
            .unwrap()
    );
    let maintenance = step!(
        "maintain",
        econ.sweeper().maintain_singleton().await.unwrap()
    );
    assert!(maintenance.step_errors.is_empty(), "{maintenance:?}");
    step!("poll risk", risk.poll_outbox("legacy", 500).await.unwrap());
    step!(
        "poll risk again",
        risk.poll_outbox("legacy", 500).await.unwrap()
    );
    step!(
        "erase",
        econ.admin()
            .anonymize_subject(&admin(), &realm(), &account("u9"))
            .await
            .unwrap()
    );
    let _ = before;
    assert!(offences.is_empty(), "{offences:#?}");
    drop_schema(&econ).await;
}
