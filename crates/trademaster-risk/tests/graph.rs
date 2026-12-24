//! The database walks only a transfer's neighbourhood and must find what a search over every
//! transfer finds, at a cost that does not grow with the size of the market.
#![allow(clippy::unwrap_used, clippy::expect_used)]

#[path = "support/bulk.rs"]
mod bulk;
#[path = "../../trademaster-pg/tests/common/mod.rs"]
mod common;
#[path = "support/sim.rs"]
mod sim;
mod support;

use common::*;
use sim::{Market, Payment, labelled_day};
use sqlx::Row;
use std::collections::BTreeMap;
use std::time::Instant;
use support::*;
use trademaster_risk::{
    ContextTags, GraphSignals, RiskConfig, TransferEdge, evaluate_graph_signals,
};

fn edge(p: &Payment) -> TransferEdge {
    TransferEdge {
        from: bulk::subject(p.from).to_string(),
        to: bulk::subject(p.to).to_string(),
        currency_id: currency(p.currency),
        amount: p.amount,
        occurred_at: p.at,
        one_sided: !p.sale,
        auction: p.sale,
    }
}

async fn flagged_chains(econ: &PgEconomy) -> BTreeMap<usize, (i32, serde_json::Value)> {
    stmt::query(&econ.sql(
        "SELECT source_outbox_id, score, evidence_json FROM {{S}}.risk_flag_events \
         WHERE subject_type = 'transfer_chain' AND consumer_id = 'c'",
    ))
    .fetch_all(econ.pool())
    .await
    .unwrap()
    .iter()
    .map(|r| {
        (
            bulk::index_of(r.get("source_outbox_id")),
            (r.get("score"), r.get("evidence_json")),
        )
    })
    .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_indexed_walk_agrees_with_a_search_over_all_transfers() {
    let url = require_db!();
    let mut cfg = config("walk");
    cfg.pgbouncer_transaction_pooling = false;
    let econ = migrated(&url, cfg).await;
    let mut day = labelled_day(11, 150, 300);
    // Some transactions take minutes to commit and are delivered after newer ones.
    for i in (20..day.len()).step_by(37) {
        let late = day.remove(i - 15);
        day.insert(i, late);
    }
    bulk::load(&econ, &day, 0).await;
    drain(&econ, &risk(&econ), "c").await;

    let edges: Vec<TransferEdge> = day.iter().map(edge).collect();
    let rules = RiskConfig::default();
    let mut expected = BTreeMap::new();
    for (i, focus) in edges.iter().enumerate() {
        let signals = GraphSignals::from_edges(&rules, focus, &edges[..i]);
        let result = evaluate_graph_signals(
            &rules,
            &focus.currency_id,
            &signals,
            &ContextTags::default(),
        );
        if result.severity.is_some() {
            expected.insert(i, (result.score, result.evidence));
        }
    }
    assert!(expected.len() > 100, "{}", expected.len());
    let actual = flagged_chains(&econ).await;
    assert_eq!(
        actual.keys().collect::<Vec<_>>(),
        expected.keys().collect::<Vec<_>>()
    );
    for (i, (score, evidence)) in &expected {
        assert_eq!(actual[i].0, *score, "payment {i}");
        for number in ["pair_tx_count", "pair_net_value", "fan_out_counterparties"] {
            assert_eq!(actual[i].1.get(number), evidence.get(number), "payment {i}");
        }
        assert_eq!(
            actual[i].1.get("wash_cycle_path").is_some(),
            evidence.get("wash_cycle_path").is_some()
        );
    }
    // The next consumer replays the day long after, and must not see its future.
    drain(&econ, &risk(&econ), "again").await;
    assert_eq!(
        count(
            &econ,
            "SELECT count(*) FROM {{S}}.risk_flag_events \
             WHERE subject_type = 'transfer_chain' AND consumer_id = 'again'"
        )
        .await,
        expected.len() as i64
    );
    drop_schema(&econ).await;
}

/// Run with `--ignored --nocapture` to measure.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "measurement"]
async fn latency_per_event() {
    let url = require_db!();
    for (sales, players) in [(5_000, 2_000), (50_000, 10_000)] {
        for pooled in [false, true] {
            let mut cfg = config("lat");
            cfg.pgbouncer_transaction_pooling = pooled;
            let econ = migrated(&url, cfg).await;
            let mut market = Market::new(7, players);
            market.sales(sales);
            let mut day = market.finish();
            let measured = 1_000;
            let tail = day.split_off(day.len() - measured);
            bulk::load(&econ, &day, 0).await;
            // Edges of the day so far, as the consumer would have recorded them.
            exec(&econ, "INSERT INTO {{S}}.risk_transfer_edges \
                 (source_outbox_id, currency_id, realm_id, from_subject, to_subject, amount, occurred_at, tx_id, one_sided, auction) \
                 SELECT outbox_id, payload #>> '{state_after,currency_id}', realm_id, \
                        (payload #>> '{state_after,buyer_subject_id}')::UUID, \
                        (payload #>> '{state_after,seller_subject_id}')::UUID, \
                        (payload #>> '{state_after,sale_price}')::BIGINT, occurred_at, \
                        (payload ->> 'tx_id')::UUID, FALSE, TRUE \
                 FROM {{S}}.outbox_events ORDER BY outbox_id; \
                 DELETE FROM {{S}}.outbox_events; \
                 ANALYZE {{S}}.risk_transfer_edges").await.unwrap();
            bulk::load(&econ, &tail, day.len()).await;
            settle(&econ).await;
            let engine = risk(&econ);
            engine.refresh_baselines().await.unwrap();
            let begin = Instant::now();
            for _ in 0..measured / 500 {
                engine.poll_outbox("c", 500).await.unwrap();
            }
            let per_event = begin.elapsed().as_secs_f64() * 1_000.0 / measured as f64;
            let edges = count(&econ, "SELECT count(*) FROM {{S}}.risk_transfer_edges").await;
            // Tells a slow server from a slow engine.
            let mut tx = econ.pool().begin().await.unwrap();
            let begin = Instant::now();
            for _ in 0..500 {
                stmt::query(&econ.sql("SELECT 1"))
                    .execute(&mut *tx)
                    .await
                    .unwrap();
            }
            let round_trip = begin.elapsed().as_secs_f64() * 1_000.0 / 500.0;
            tx.rollback().await.unwrap();
            assert_eq!(edges as usize, sales);
            println!(
                "{sales} sales/24h, pooled={pooled}: {per_event:.2} ms per event \
                 (one round trip takes {round_trip:.2} ms)"
            );
            drop_schema(&econ).await;
        }
    }
}

/// One account pays, is paid, and trades back and forth 400,000 times within the day.
///
/// Run with `--ignored --nocapture` to measure.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "measurement"]
async fn latency_per_event_of_a_hub() {
    for pooled in [false, true] {
        hub_latency(pooled).await;
    }
}

async fn hub_latency(pooled: bool) {
    let url = require_db!();
    let mut cfg = config("hub");
    cfg.pgbouncer_transaction_pooling = pooled;
    let econ = migrated(&url, cfg).await;
    let hub = bulk::subject(0);
    exec(
        &econ,
        &format!(
            "INSERT INTO {{{{S}}}}.risk_transfer_edges \
             (source_outbox_id, currency_id, realm_id, from_subject, to_subject, amount, occurred_at, tx_id, one_sided, auction) \
             SELECT gen_random_uuid(), 'gold', 'eu', \
                    CASE WHEN i % 4 = 0 THEN p ELSE '{hub}' END, CASE WHEN i % 4 = 0 THEN '{hub}' ELSE p END, \
                    15000 + i % 9000, now() - interval '1 hour' - i * interval '100 milliseconds', \
                    gen_random_uuid(), i % 3 > 0, i % 3 = 0 \
             FROM generate_series(1, 400000) i, \
                  LATERAL (SELECT ('0190a000-0000-7000-8000-' || lpad(to_hex(1 + i % 5000), 12, '0'))::UUID AS p) x; \
             ANALYZE {{{{S}}}}.risk_transfer_edges"
        ),
    )
    .await
    .unwrap();
    let day: Vec<Payment> = (0..500)
        .map(|i| Payment {
            from: if i % 2 == 0 { 0 } else { 1 + i },
            to: if i % 2 == 0 { 1 + i } else { 0 },
            currency: "gold",
            amount: 20_000,
            at: Utc::now() - Duration::seconds(600 - i as i64),
            sale: i % 3 == 0,
            scheme: None,
        })
        .collect();
    bulk::load(&econ, &day, 0).await;
    settle(&econ).await;
    let engine = risk(&econ);
    let begin = Instant::now();
    engine.poll_outbox("c", 500).await.unwrap();
    println!(
        "hub with 400,000 payments/24h, pooled={pooled}: {:.2} ms per event",
        begin.elapsed().as_secs_f64() * 1_000.0 / day.len() as f64
    );
    drop_schema(&econ).await;
}
