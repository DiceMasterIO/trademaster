//! The risk engine must work behind a transaction pooler.
#![allow(clippy::unwrap_used, clippy::expect_used)]

#[path = "../../trademaster-pg/tests/common/mod.rs"]
mod common;
mod support;

use common::pooler::Pooler;
use common::*;
use support::settle;
use trademaster_risk::{RiskConfig, RiskEngine};

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn risk_engine_reads_and_writes_succeed_through_a_transaction_pooler() {
    let url = require_db!();
    let pooler = Pooler::start(&url, 3).await;
    let econ = migrated(&pooler.url, config("riskpool")).await;
    grant(&econ, "whale", 1_000_000_000).await.unwrap();
    transfer(&econ, "whale", "mule", 900_000_000).await.unwrap();

    let risk = RiskEngine::new(econ.clone(), RiskConfig::default());
    risk.refresh_baselines().await.unwrap();
    risk.get_baseline(
        &realm(),
        &TemplateId::new("sword").unwrap(),
        "default",
        &gold(),
    )
    .await
    .unwrap();
    let direct = connect(&url, PgConfig::with_schema(&econ.config().schema)).await;
    settle(&direct).await;
    let flags = risk.poll_outbox("risk", 100).await.unwrap();
    assert!(
        !flags.is_empty(),
        "a huge pure currency transfer is flagged"
    );
    let listed = risk.list_flags(&realm(), None, 10).await.unwrap();
    assert_eq!(listed.len(), flags.len());
    risk.resolve_flag(
        &admin(),
        &realm(),
        listed[0].flag_id,
        trademaster_risk::RiskFlagStatus::Dismissed,
    )
    .await
    .unwrap();
    assert_eq!(pooler.named_statements(), 0);
    drop_schema(&direct).await;
}
