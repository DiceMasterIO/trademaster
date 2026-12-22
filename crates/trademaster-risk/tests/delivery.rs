//! No event is lost or passed over when transactions overlap with polling.
#![allow(clippy::unwrap_used, clippy::expect_used)]

#[path = "../../trademaster-pg/tests/common/mod.rs"]
mod common;
mod support;

use common::*;
use sqlx::PgConnection;
use std::collections::BTreeSet;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration as StdDuration;
use support::*;
use trademaster_risk::RiskFlag;

/// Writes the gift numbered `n`, large enough to be flagged, and returns its transaction id.
/// Every gift has its own sender and receiver.
async fn gift(econ: &PgEconomy, conn: &mut PgConnection, n: u32) -> u64 {
    let player =
        |k: u32| Uuid::from_u128(0x0190_a000_0000_7000_8000_0000_0000_0000 + u128::from(k));
    let leg = |who: Uuid, delta: i64| json!({ "account_key": format!("player:eu:{who}:_:gold:free:none"), "delta": delta });
    let xid: String = stmt::query_scalar(&econ.sql(
        "INSERT INTO {{S}}.outbox_events \
         (outbox_id, schema_version, occurred_at, realm_id, event_type, aggregate_type, aggregate_id, payload) \
         VALUES ($1, 1, clock_timestamp(), 'eu', 'CurrencyTransferred', 'account', $2, $3) \
         RETURNING tx_xid::TEXT",
    ))
    .bind(Uuid::now_v7())
    .bind(n.to_string())
    .bind(json!({
        "event_id": Uuid::now_v7(),
        "tx_id": Uuid::now_v7(),
        "state_after": {
            "currency_id": "gold",
            "amount": 60_000,
            "postings": [leg(player(2 * n), -60_000), leg(player(2 * n + 1), 60_000)],
        },
    }))
    .fetch_one(conn)
    .await
    .unwrap();
    xid.parse().unwrap()
}

fn numbers(flags: &[RiskFlag]) -> Vec<u32> {
    flags
        .iter()
        .map(|f| f.subject_id.parse().unwrap())
        .collect()
}

/// One test holds a transaction open on purpose, which delays delivery for the whole server.
static ONE_AT_A_TIME: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn events_behind_an_open_transaction_wait_for_it_and_none_is_skipped() {
    let url = require_db!();
    let _alone = ONE_AT_A_TIME.lock().await;
    let econ = migrated(&url, config("held")).await;
    let engine = risk(&econ);
    let mut conn = econ.pool().acquire().await.unwrap();
    for n in 1..=95 {
        gift(&econ, &mut conn, n).await;
    }
    settle(&econ).await;

    // Any writer on the server holds back delivery, even one that writes no event at all.
    let mut unrelated = econ.pool().begin().await.unwrap();
    let held: String = stmt::query_scalar("SELECT pg_current_xact_id()::TEXT")
        .fetch_one(&mut *unrelated)
        .await
        .unwrap();
    for n in 96..=100 {
        assert!(gift(&econ, &mut conn, n).await > held.parse().unwrap());
    }

    // A poll may end early on a busy server, so the number of polls proves nothing.
    let mut seen = Vec::new();
    for _ in 0..50 {
        if seen.len() < 95 {
            seen.extend(numbers(&engine.poll_outbox("c", 500).await.unwrap()));
        }
    }
    assert_eq!(seen, (1..=95).collect::<Vec<_>>());
    assert!(engine.poll_outbox("c", 500).await.unwrap().is_empty());

    unrelated.commit().await.unwrap();
    seen.extend(numbers(&drain(&econ, &engine, "c").await));
    assert_eq!(seen, (1..=100).collect::<Vec<_>>());
    assert!(engine.poll_outbox("c", 500).await.unwrap().is_empty());
    drop(conn);
    drop_schema(&econ).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn commits_out_of_order_during_polling_leave_no_gap() {
    let url = require_db!();
    let _alone = ONE_AT_A_TIME.lock().await;
    let mut cfg = config("overlap");
    cfg.max_connections = 40;
    let econ = migrated(&url, cfg).await;
    let (writers, each) = (16_u32, 40_u32);
    let writing: Vec<_> = (0..writers)
        .map(|w| {
            let econ = econ.clone();
            tokio::spawn(async move {
                let mut committed = Vec::new();
                for i in 0..each {
                    let n = 1 + w * each + i;
                    let mut tx = econ.pool().begin().await.unwrap();
                    gift(&econ, &mut tx, n).await;
                    // Later transactions overtake this one, some of which never commit.
                    tokio::time::sleep(StdDuration::from_millis(u64::from(n * 7 % 23))).await;
                    if n % 9 == 0 {
                        tx.rollback().await.unwrap();
                    } else {
                        tx.commit().await.unwrap();
                        committed.push(n);
                    }
                }
                committed
            })
        })
        .collect();

    // A raw reader checks each batch while two workers of the risk engine take turns.
    let done = Arc::new(AtomicBool::new(false));
    let workers: Vec<_> = (0..2)
        .map(|_| {
            let (engine, done) = (risk(&econ), done.clone());
            tokio::spawn(async move {
                let mut flags = Vec::new();
                while !done.load(Ordering::Relaxed) {
                    flags.extend(engine.poll_outbox("c", 7).await.unwrap());
                }
                flags
            })
        })
        .collect();
    let (reader_econ, reader_done) = (econ.clone(), done.clone());
    let reader = tokio::spawn(async move {
        let mut order = Vec::new();
        while !reader_done.load(Ordering::Relaxed) {
            let batch = reader_econ.outbox().poll("raw", 5).await.unwrap();
            if let Some(last) = batch.last() {
                reader_econ.outbox().ack("raw", &last.cursor).await.unwrap();
            }
            order.extend(batch.into_iter().map(|d| d.cursor));
        }
        order
    });

    let mut committed = BTreeSet::new();
    for writer in writing {
        committed.extend(writer.await.unwrap());
    }
    settle(&econ).await;
    done.store(true, Ordering::Relaxed);
    let mut flags = Vec::new();
    for worker in workers {
        flags.extend(worker.await.unwrap());
    }
    flags.extend(drain(&econ, &risk(&econ), "c").await);
    let mut seen = numbers(&flags);
    seen.sort_unstable();
    assert_eq!(seen, committed.iter().copied().collect::<Vec<_>>());

    // What was read concurrently is exactly the beginning of the final order.
    let order = reader.await.unwrap();
    assert!(!order.is_empty());
    let expected = texts(
        &econ,
        "SELECT tx_xid::TEXT || ' ' || outbox_id FROM {{S}}.outbox_events ORDER BY tx_xid, outbox_id",
    )
    .await;
    for (read, expected) in order.iter().zip(&expected) {
        assert_eq!(&format!("{} {}", read.tx_xid, read.outbox_id), expected);
    }
    drop_schema(&econ).await;
}
