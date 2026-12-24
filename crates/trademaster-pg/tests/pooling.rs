//! Statements must survive a transaction pooler and never accumulate on the server.
#![allow(clippy::unwrap_used, clippy::expect_used)]

mod common;

use common::pooler::Pooler;
use common::*;
use std::path::{Path, PathBuf};

async fn prepared_statements(econ: &PgEconomy) -> i64 {
    // A bare string is always unnamed, so counting does not change the count.
    stmt::query_scalar("SELECT count(*) FROM pg_prepared_statements")
        .fetch_one(econ.pool())
        .await
        .unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn server_side_statement_count_stays_flat_over_many_operations() {
    let url = require_db!();
    for pooled in [true, false] {
        let mut cfg = config("flat");
        // One connection: all statements land on the backend that is inspected, and any
        // operation that needs a second connection while holding one would hang.
        cfg.max_connections = 1;
        cfg.pgbouncer_transaction_pooling = pooled;
        let econ = migrated(&url, cfg).await;
        grant(&econ, "p", 1_000).await.unwrap();

        async fn round(econ: &PgEconomy) {
            transfer(econ, "p", "q", 1).await.unwrap();
            assert!(transfer(econ, "q", "p", 1_000_000).await.is_err());
            balance(econ, "p").await;
            econ.sweeper().sweep_expired_trades(5).await.unwrap();
            econ.debug()
                .debug_player(&realm(), &account("p"), None, None, None, 5)
                .await
                .unwrap();
        }
        round(&econ).await;
        let first = prepared_statements(&econ).await;
        for _ in 0..40 {
            round(&econ).await;
        }
        let last = prepared_statements(&econ).await;

        if pooled {
            assert_eq!((first, last), (0, 0), "pooled statements must stay unnamed");
        } else {
            assert!(first > 0, "a direct connection should cache its plans");
            assert_eq!(first, last, "every statement must be reused");
        }
        drop_schema(&econ).await;
    }
}

/// Exercises reads, writes, rejections, sweeps, maintenance, and audits concurrently.
async fn exercise(url: &str) {
    let mut cfg = config("pooled");
    cfg.max_connections = 12;
    let econ = migrated(url, cfg).await;
    grant(&econ, "p", 10_000).await.unwrap();
    let item = mint(&econ, "p").await;
    let listing = post_auction(&econ, "seller", Duration::hours(1))
        .await
        .unwrap();

    let mut workers = Vec::new();
    for w in 0..12i64 {
        let econ = econ.clone();
        workers.push(tokio::spawn(async move {
            let me = format!("w{w}");
            for i in 0..8 {
                transfer(&econ, "p", &me, 1).await.unwrap();
                balance(&econ, &me).await;
                econ.player()
                    .get_item(&realm(), item.instance_id)
                    .await
                    .unwrap()
                    .unwrap();
                econ.player()
                    .get_auction(&realm(), listing.listing_id)
                    .await
                    .unwrap()
                    .unwrap();
                econ.player()
                    .search_auctions(&AuctionSearchFilter {
                        realm_id: realm(),
                        template_id: None,
                        valuation_bucket: None,
                        currency_id: None,
                        max_buyout_price: None,
                        metadata_contains: None,
                        limit: 5,
                        after: None,
                    })
                    .await
                    .unwrap();
                let page = econ
                    .debug()
                    .debug_player(&realm(), &account(&me), None, None, None, 50)
                    .await
                    .unwrap();
                assert!(!page.items.is_empty());
                let err = transfer(&econ, &me, "p", 1_000_000).await.unwrap_err();
                assert_eq!(err.code(), "InsufficientFunds");
                if i == 0 {
                    econ.sweeper().sweep_expired_auctions(5).await.unwrap();
                    econ.outbox().poll(&me, 10).await.unwrap();
                }
            }
        }));
    }
    for worker in workers {
        worker.await.unwrap();
    }
    assert_eq!(balance(&econ, "p").await, 10_000 - 12 * 8);
    let maintenance = econ.sweeper().maintain_singleton().await.unwrap();
    assert!(maintenance.step_errors.is_empty(), "{maintenance:?}");
    econ.admin().write_balance_checkpoints().await.unwrap();
    assert!(econ.admin().verify_invariants().await.unwrap().is_ok());
    econ.sweeper().list_detached_partitions().await.unwrap();
    let mut tx = econ.pool().begin().await.unwrap();
    sqlx::raw_sql(econ.sql("DROP SCHEMA {{S}} CASCADE").text())
        .execute(&mut *tx)
        .await
        .unwrap();
    tx.commit().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn reads_and_writes_succeed_through_a_transaction_pooler() {
    let url = require_db!();
    let pooler = Pooler::start(&url, 3).await;
    exercise(&pooler.url).await;
    assert_eq!(pooler.named_statements(), 0);
    assert!(
        !pooler.startup_params().contains("extra_float_digits"),
        "PgBouncer rejects connections sending extra_float_digits"
    );

    // Control: the pooler really does break what the engine must avoid. Not every time, because
    // for a moment only one of its server connections may be free.
    let direct = connect(&pooler.url, config("control")).await;
    let mut broken = false;
    for _ in 0..20 {
        let autocommit: std::result::Result<i32, _> = stmt::query_scalar("SELECT $1::INT")
            .bind(1)
            .fetch_one(direct.pool())
            .await;
        broken |= autocommit.is_err();
    }
    assert!(broken, "pooler did not split the statement");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn reads_and_writes_succeed_through_real_pgbouncer() {
    let Ok(url) = std::env::var("PGBOUNCER_URL") else {
        eprintln!("skipped: PGBOUNCER_URL is not set");
        return;
    };
    exercise(&url).await;
}

fn rust_sources(dir: &Path, found: &mut Vec<PathBuf>) {
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            rust_sources(&path, found);
        } else if path.extension().is_some_and(|e| e == "rs") {
            found.push(path);
        }
    }
}

/// The one place that takes a connection, and only to open a transaction on it.
const OPENS_TRANSACTIONS: &str =
    "self.pool.acquire().await {Ok(conn) => {let begin = Some(statement.clone().into());";

/// A statement executed directly on the pool runs in autocommit mode, where a pooler may
/// split it. The pool may only be touched by the helpers that open transactions.
#[test]
fn engine_sources_never_execute_outside_a_transaction() {
    let allowed = [
        ("lib.rs", "&self.pool"),
        ("lib.rs", "Ok(Self { pool, config })"),
        ("internal.rs", OPENS_TRANSACTIONS),
    ];
    let crates = Path::new(env!("CARGO_MANIFEST_DIR")).parent().unwrap();
    let mut files = Vec::new();
    rust_sources(&crates.join("trademaster-pg/src"), &mut files);
    rust_sources(&crates.join("trademaster-risk/src"), &mut files);
    assert!(files.len() > 15, "source scan found only {files:?}");

    let mut offences = Vec::new();
    for file in files {
        let name = file.file_name().unwrap().to_str().unwrap().to_string();
        // Joined so that a call chain broken over lines is still seen.
        let code: String = std::fs::read_to_string(&file)
            .unwrap()
            .lines()
            .map(str::trim)
            .filter(|l| !l.starts_with("//"))
            .collect();
        let mut rest = code.as_str();
        while let Some(at) = rest.find(".pool") {
            let after = &rest[at + ".pool".len()..];
            let is_field = !after.starts_with(|c: char| c.is_alphanumeric() || c == '_');
            let start = (0..=at.saturating_sub(40))
                .rev()
                .find(|i| rest.is_char_boundary(*i))
                .unwrap();
            let context: String = rest[start..].chars().take(120).collect();
            let known = allowed
                .iter()
                .any(|(f, snippet)| *f == name && context.contains(snippet));
            if is_field && !known {
                offences.push(format!("{name}: ...{context}"));
            }
            rest = after;
        }
        for call in [
            ".execute(pool",
            ".fetch_one(pool",
            ".fetch_all(pool",
            "pool.acquire",
        ] {
            if code.replacen(OPENS_TRANSACTIONS, "", 1).contains(call) {
                offences.push(format!("{name}: {call}"));
            }
        }
    }
    assert!(offences.is_empty(), "{offences:#?}");
}
