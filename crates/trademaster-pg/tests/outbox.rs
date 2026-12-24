//! Outbox consumers see every committed event exactly once in cursor order.
#![allow(clippy::unwrap_used, clippy::expect_used)]

mod common;

use common::*;
use std::collections::BTreeSet;
use std::time::{Duration as StdDuration, Instant};
use trademaster_pg::OutboxDelivery;

/// Polls and acknowledges until `done` accepts everything received so far. Any transaction
/// open anywhere on the shared test server delays delivery, hence the generous deadline.
async fn consume_until(
    econ: &PgEconomy,
    consumer: &str,
    mut done: impl FnMut(&[OutboxDelivery]) -> bool,
) -> Vec<OutboxDelivery> {
    let deadline = Instant::now() + StdDuration::from_secs(90);
    let mut seen: Vec<OutboxDelivery> = Vec::new();
    loop {
        let batch = econ.outbox().poll(consumer, 7).await.unwrap();
        if let Some(last) = batch.last() {
            assert!(econ.outbox().ack(consumer, &last.cursor).await.unwrap());
        }
        let idle = batch.is_empty();
        seen.extend(batch);
        if done(&seen) {
            return seen;
        }
        assert!(
            Instant::now() < deadline,
            "gave up after {} events",
            seen.len()
        );
        if idle {
            tokio::time::sleep(StdDuration::from_millis(50)).await;
        }
    }
}

fn has(events: &[OutboxDelivery], id: Uuid) -> bool {
    events.iter().any(|d| d.cursor.outbox_id == id)
}

async fn wait_for(econ: &PgEconomy, consumer: &str, total: i64) -> Vec<OutboxDelivery> {
    consume_until(econ, consumer, |seen| seen.len() as i64 >= total).await
}

const TOTAL: &str = "SELECT count(*) FROM {{S}}.outbox_events";

#[tokio::test(flavor = "multi_thread")]
async fn event_of_a_transaction_that_commits_late_is_still_delivered() {
    let url = require_db!();
    let econ = migrated(&url, config("late")).await;
    grant(&econ, "early", 1).await.unwrap();
    wait_for(&econ, "risk", 1).await;

    // Starts first, commits last.
    let late_id = EventId::new_v7(Utc::now()).as_uuid();
    let mut late = econ.pool().begin().await.unwrap();
    stmt::query(&econ.sql(
        "INSERT INTO {{S}}.outbox_events \
         (outbox_id, schema_version, occurred_at, realm_id, event_type, aggregate_type, aggregate_id, payload) \
         VALUES ($1, 1, now(), 'eu', 'CurrencyGranted', 'account', 'late', '{}')",
    ))
    .bind(late_id)
    .execute(&mut *late)
    .await
    .unwrap();
    for _ in 0..5 {
        grant(&econ, "overtaker", 1).await.unwrap();
    }

    // Delivering the overtakers now would move the cursor past the late event.
    assert!(econ.outbox().poll("risk", 100).await.unwrap().is_empty());

    late.commit().await.unwrap();
    let seen = wait_for(&econ, "risk", 6).await;
    assert_eq!(seen.len(), 6);
    assert_eq!(seen[0].cursor.outbox_id, late_id);
    drop_schema(&econ).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn consumer_running_against_concurrent_writers_misses_and_repeats_nothing() {
    let url = require_db!();
    let econ = migrated(&url, config("conc")).await;
    let writers: Vec<_> = (0..10)
        .map(|w| {
            let econ = econ.clone();
            tokio::spawn(async move {
                for _ in 0..15 {
                    grant(&econ, &format!("w{w}"), 1).await.unwrap();
                }
            })
        })
        .collect();
    let seen = wait_for(&econ, "c", 150).await;
    for writer in writers {
        writer.await.unwrap();
    }
    let ids: BTreeSet<_> = seen.iter().map(|d| d.cursor.outbox_id).collect();
    assert_eq!((seen.len(), ids.len()), (150, 150));
    assert!(seen.is_sorted_by_key(|d| d.cursor));
    drop_schema(&econ).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn cursor_moves_only_forward_and_unacknowledged_events_come_back() {
    let url = require_db!();
    let econ = migrated(&url, config("ack")).await;
    for _ in 0..4 {
        grant(&econ, "p", 1).await.unwrap();
    }
    // A throwaway consumer waits until everything is deliverable.
    wait_for(&econ, "probe", 4).await;

    let outbox = econ.outbox();
    let first = outbox.poll("c", 10).await.unwrap();
    assert_eq!(first.len(), 4);
    assert_eq!(outbox.poll("c", 10).await.unwrap(), first);

    assert!(outbox.ack("c", &first[2].cursor).await.unwrap());
    assert!(!outbox.ack("c", &first[0].cursor).await.unwrap());
    assert!(!outbox.ack("c", &first[2].cursor).await.unwrap());
    assert_eq!(outbox.poll("c", 10).await.unwrap(), first[3..]);

    let unknown = outbox.ack("nobody", &first[0].cursor).await.unwrap_err();
    assert_eq!(unknown.code(), "NotFound");
    let mut foreign = first[3].cursor;
    foreign.tx_xid += 1_000_000_000_000;
    assert_eq!(
        outbox.ack("c", &foreign).await.unwrap_err().code(),
        "InvalidInput"
    );
    for bad in ["", "  ", "a\0b", &"x".repeat(129)] {
        assert_eq!(
            outbox.poll(bad, 1).await.unwrap_err().code(),
            "InvalidInput"
        );
    }

    assert!(outbox.unregister("c").await.unwrap());
    assert!(!outbox.unregister("c").await.unwrap());
    drop_schema(&econ).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn dump_restored_into_a_new_server_is_redelivered_once_and_then_progresses() {
    let url = require_db!();
    let econ = migrated(&url, config("restore")).await;
    for _ in 0..3 {
        grant(&econ, "p", 1).await.unwrap();
    }
    wait_for(&econ, "c", 3).await;

    // What a restored dump looks like: ids from a server that had counted much further.
    exec(
        &econ,
        "UPDATE {{S}}.outbox_events SET tx_xid = (tx_xid::TEXT::BIGINT + 1000000000000)::TEXT::XID8; \
         UPDATE {{S}}.outbox_consumers SET last_tx_xid = (last_tx_xid::TEXT::BIGINT + 1000000000000)::TEXT::XID8",
    )
    .await
    .unwrap();
    grant(&econ, "p", 1).await.unwrap();
    let total = count(&econ, TOTAL).await;
    assert_eq!(total, 4);

    let seen = wait_for(&econ, "c", total).await;
    assert_eq!(seen.len(), 4);
    assert!(econ.outbox().poll("c", 10).await.unwrap().is_empty());

    grant(&econ, "p", 1).await.unwrap();
    assert_eq!(wait_for(&econ, "c", 1).await.len(), 1);
    drop_schema(&econ).await;
}

/// Turns the schema into one that was dumped on another server: ids `ahead` of this server's
/// counter, and an origin that is not this server.
async fn restore_from_server_ahead_by(econ: &PgEconomy, ahead: i64, origin: &str) {
    exec(
        econ,
        &format!(
            "UPDATE {{{{S}}}}.outbox_events \
                SET tx_xid = (pg_current_xact_id()::TEXT::BIGINT + {ahead})::TEXT::XID8; \
             UPDATE {{{{S}}}}.outbox_consumers c SET (last_tx_xid, last_outbox_id) = \
                (SELECT tx_xid, outbox_id FROM {{{{S}}}}.outbox_events \
                 ORDER BY tx_xid DESC, outbox_id DESC LIMIT 1); \
             UPDATE {{{{S}}}}.outbox_origin SET {origin}"
        ),
    )
    .await
    .unwrap();
}

/// The new server's counter passes the old cursor before anything polls, so the ids alone
/// look plausible and only the recorded origin tells that they mean nothing here.
#[tokio::test(flavor = "multi_thread")]
async fn restored_dump_whose_ids_were_overtaken_before_the_first_poll_loses_no_event() {
    let url = require_db!();
    for origin in [
        "system_identifier = '1'",
        "table_oid = 1",
        // As recorded by, or compared for, a role that may not read the system identifier.
        "system_identifier = NULL, table_created_by = '0'",
    ] {
        let econ = migrated(&url, config("gap")).await;
        grant(&econ, "p", 1).await.unwrap();
        wait_for(&econ, "c", 1).await;
        wait_for(&econ, "idle", 1).await;
        restore_from_server_ahead_by(&econ, 60, origin).await;
        for _ in 0..90 {
            grant(&econ, "p", 1).await.unwrap();
        }

        let seen = wait_for(&econ, "c", 91).await;
        let ids: BTreeSet<_> = seen.iter().map(|d| d.cursor.outbox_id).collect();
        assert_eq!((seen.len(), ids.len()), (91, 91), "{origin}");
        assert_eq!(wait_for(&econ, "idle", 91).await.len(), 91, "{origin}");
        assert!(econ.outbox().poll("c", 10).await.unwrap().is_empty());
        drop_schema(&econ).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn migrate_adopts_the_outbox_of_a_restored_dump() {
    let url = require_db!();
    let econ = migrated(&url, config("boot")).await;
    grant(&econ, "p", 1).await.unwrap();
    wait_for(&econ, "c", 1).await;
    let position = "SELECT count(*) FROM {{S}}.outbox_consumers WHERE last_tx_xid IS NOT NULL";
    econ.migrate().await.unwrap();
    assert_eq!(
        count(&econ, position).await,
        1,
        "same server: nothing moves"
    );

    restore_from_server_ahead_by(&econ, 60, "system_identifier = '1'").await;
    econ.migrate().await.unwrap();
    assert_eq!(count(&econ, position).await, 0);
    let ahead = "SELECT count(*) FROM {{S}}.outbox_events \
                 WHERE tx_xid >= pg_snapshot_xmax(pg_current_snapshot())";
    assert_eq!(count(&econ, ahead).await, 0);
    drop_schema(&econ).await;
}

/// A worker polled on the old server and acknowledges on the restored one.
#[tokio::test(flavor = "multi_thread")]
async fn cursor_from_before_a_restore_cannot_skip_events() {
    let url = require_db!();
    let econ = migrated(&url, config("stale")).await;
    grant(&econ, "p", 1).await.unwrap();
    let old = wait_for(&econ, "probe", 1).await[0].cursor;
    econ.outbox().register("c").await.unwrap();

    exec(
        &econ,
        "UPDATE {{S}}.outbox_origin SET system_identifier = '1'",
    )
    .await
    .unwrap();
    grant(&econ, "p", 1).await.unwrap();
    econ.outbox().poll("c", 1).await.unwrap();
    let err = econ.outbox().ack("c", &old).await.unwrap_err();
    assert_eq!(err.code(), "InvalidInput", "{err}");
    assert_eq!(wait_for(&econ, "c", 2).await.len(), 2);
    drop_schema(&econ).await;
}

/// Consumers that have acknowledged nothing yet, or do not exist yet, are not among the
/// positions adoption resets, but must not move to an old id while it runs either.
#[tokio::test(flavor = "multi_thread")]
async fn acknowledging_an_old_cursor_during_adoption_cannot_skip_events() {
    let url = require_db!();
    let econ = migrated(&url, config("race")).await;
    for _ in 0..3 {
        grant(&econ, "p", 1).await.unwrap();
    }
    let old = wait_for(&econ, "probe", 3).await[1].cursor;
    econ.outbox().register("fresh").await.unwrap();
    exec(
        &econ,
        "UPDATE {{S}}.outbox_origin SET system_identifier = '1'",
    )
    .await
    .unwrap();

    // Adoption stops at this event, with the consumers behind it already.
    let mut blocker = econ.pool().begin().await.unwrap();
    stmt::query(&econ.sql("SELECT 1 FROM {{S}}.outbox_events FOR UPDATE"))
        .execute(&mut *blocker)
        .await
        .unwrap();
    let adoption = tokio::spawn({
        let econ = econ.clone();
        async move { econ.adopt_foreign_outbox_rows().await }
    });
    let waiting = "SELECT count(*) FROM pg_stat_activity \
                   WHERE wait_event_type = 'Lock' AND query LIKE '%{{S}}.outbox_events SET tx_xid%'";
    while count(&econ, waiting).await == 0 {
        assert!(!adoption.is_finished());
        tokio::time::sleep(StdDuration::from_millis(10)).await;
    }

    let acks: Vec<_> = ["fresh", "newcomer"]
        .map(|consumer| {
            let econ = econ.clone();
            tokio::spawn(async move {
                econ.outbox().register(consumer).await?;
                econ.outbox().ack(consumer, &old).await
            })
        })
        .into_iter()
        .collect();
    tokio::time::sleep(StdDuration::from_millis(300)).await;
    blocker.rollback().await.unwrap();
    adoption.await.unwrap().unwrap();
    for ack in acks {
        assert_eq!(ack.await.unwrap().unwrap_err().code(), "InvalidInput");
    }
    for consumer in ["fresh", "newcomer"] {
        assert_eq!(wait_for(&econ, consumer, 3).await.len(), 3, "{consumer}");
    }
    drop_schema(&econ).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn processing_and_acknowledging_in_one_transaction_is_exactly_once() {
    let url = require_db!();
    let econ = migrated(&url, config("once")).await;
    grant(&econ, "p", 1).await.unwrap();
    wait_for(&econ, "probe", 1).await;

    let outbox = econ.outbox();
    let (mut tx, now) = econ.begin_tx().await.unwrap();
    let batch = outbox.poll_in_tx(&mut tx, "c", 10).await.unwrap();
    outbox
        .ack_in_tx(&mut tx, "c", &batch[0].cursor, now)
        .await
        .unwrap();
    tx.rollback().await.unwrap();
    assert_eq!(outbox.poll("c", 10).await.unwrap(), batch);

    let (mut tx, now) = econ.begin_tx().await.unwrap();
    let again = outbox.poll_in_tx(&mut tx, "c", 10).await.unwrap();
    outbox
        .ack_in_tx(&mut tx, "c", &again[0].cursor, now)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    assert!(outbox.poll("c", 10).await.unwrap().is_empty());
    drop_schema(&econ).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn pruning_keeps_what_any_registered_consumer_still_needs() {
    let url = require_db!();
    let clock = Arc::new(VirtualClock::new(Utc::now() - Duration::days(40)));
    let econ = connect(&url, config("keep"))
        .await
        .with_clock(clock.clone());
    econ.migrate().await.unwrap();
    for _ in 0..4 {
        grant(&econ, "p", 1).await.unwrap();
    }
    econ.outbox().register("slow").await.unwrap();
    let all = wait_for(&econ, "fast", 4).await;
    clock.advance(Duration::days(15));
    grant(&econ, "p", 1).await.unwrap();

    async fn pruned(econ: &PgEconomy) -> u64 {
        let report = econ.sweeper().maintain_singleton().await.unwrap();
        assert!(report.step_errors.is_empty(), "{report:?}");
        report.outbox_events_pruned
    }
    assert_eq!(pruned(&econ).await, 0, "`slow` has consumed nothing");
    assert!(econ.outbox().ack("slow", &all[1].cursor).await.unwrap());
    assert_eq!(pruned(&econ).await, 2);
    assert!(!has(
        &econ.outbox().poll("slow", 10).await.unwrap(),
        all[1].cursor.outbox_id
    ));

    // A risk consumer still using its timestamp cursor counts too.
    exec(
        &econ,
        "INSERT INTO {{S}}.risk_consumer_state VALUES ('legacy', NULL, NULL, now())",
    )
    .await
    .unwrap();
    econ.outbox().unregister("slow").await.unwrap();
    assert_eq!(pruned(&econ).await, 0);
    exec(&econ, "DELETE FROM {{S}}.risk_consumer_state")
        .await
        .unwrap();
    assert_eq!(pruned(&econ).await, 2);
    assert_eq!(count(&econ, TOTAL).await, 1, "younger than the retention");
    drop_schema(&econ).await;
}

/// Transaction ids compare as numbers. Sorted as text, "10" comes before "9", and a batch that
/// spans such a boundary would move the consumer past events it never returned.
#[tokio::test(flavor = "multi_thread")]
async fn no_event_is_skipped_when_transaction_ids_gain_a_digit() {
    let url = require_db!();
    let econ = migrated(&url, config("digits")).await;
    let ids = [8_i64, 9, 10, 11, 99, 100, 101];
    for n in 0..ids.len() {
        grant(&econ, &format!("p{n}"), 1).await.unwrap();
    }
    for xid in ids {
        exec(
            &econ,
            &format!(
                "UPDATE {{{{S}}}}.outbox_events SET tx_xid = '{xid}' WHERE outbox_id = ( \
                     SELECT outbox_id FROM {{{{S}}}}.outbox_events \
                     WHERE tx_xid > '101' ORDER BY tx_xid, outbox_id LIMIT 1)"
            ),
        )
        .await
        .unwrap();
    }

    let mut seen = Vec::new();
    for _ in 0..ids.len() {
        let batch = econ.outbox().poll("c", 3).await.unwrap();
        let Some(last) = batch.last() else { break };
        assert!(econ.outbox().ack("c", &last.cursor).await.unwrap());
        seen.extend(batch.iter().map(|d| d.cursor.tx_xid as i64));
    }
    assert_eq!(seen, ids);
    drop_schema(&econ).await;
}
