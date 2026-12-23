//! Retention must stay cheap however much was closed recently.
#![allow(clippy::unwrap_used, clippy::expect_used)]

mod common;

use common::*;

/// Rows of `currency_accounts` read so far, in whatever way.
async fn rows_read(econ: &PgEconomy) -> i64 {
    // Counters are published by the connection that did the work; the pool has only one.
    texts(econ, "SELECT pg_stat_force_next_flush()::TEXT").await;
    texts(econ, "SELECT pg_stat_clear_snapshot()::TEXT").await;
    count(
        econ,
        "SELECT seq_tup_read + COALESCE(idx_tup_fetch, 0) FROM pg_stat_user_tables \
         WHERE schemaname = trim('\"' FROM '{{S}}') AND relname = 'currency_accounts'",
    )
    .await
}

#[tokio::test(flavor = "multi_thread")]
async fn only_escrow_accounts_past_their_retention_are_read_and_deleted() {
    let url = require_db!();
    let mut cfg = config("keep");
    cfg.max_connections = 1;
    let econ = migrated(&url, cfg).await;
    // A trade that ended 8 days ago and 20,000 that ended just now, each with an empty account.
    exec(
        &econ,
        "CREATE TEMP TABLE ended AS SELECT gen_random_uuid() AS id, \
             now() - CASE WHEN n <= 3 THEN INTERVAL '8 days' ELSE INTERVAL '1 minute' END AS at \
             FROM generate_series(1, 20003) n; \
         INSERT INTO {{S}}.trade_sessions (trade_id, realm_id, initiator_account_id, counterparty_account_id, \
             status, created_at, expires_at) \
             SELECT id, 'eu', 'a', 'b', 'cancelled', at, at FROM ended; \
         INSERT INTO {{S}}.currency_accounts (account_key, realm_id, account_id, currency_id, bucket, created_at) \
             SELECT 'eu:escrow:trade:' || id || ':gold', 'eu', 'escrow', 'gold', 'free', at FROM ended; \
         ANALYZE {{S}}.currency_accounts, {{S}}.trade_sessions",
    )
    .await
    .unwrap();
    let before = rows_read(&econ).await;
    let report = econ.sweeper().maintain_singleton().await.unwrap();
    let read = rows_read(&econ).await - before;
    assert!(report.step_errors.is_empty(), "{:?}", report.step_errors);
    let left = "SELECT count(*) FROM {{S}}.currency_accounts WHERE account_id = 'escrow'";
    assert_eq!(count(&econ, left).await, 20_000);
    assert!(read < 1_000, "read {read} rows to delete 3");
    drop_schema(&econ).await;
}
