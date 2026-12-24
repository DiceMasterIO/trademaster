//! Example 01: Escrow-backed P2P trade with an in-transaction studio sidecar table hook.
//!
//! Run against PostgreSQL 18:
//! ```bash
//! DATABASE_URL=postgres://trademaster:trademaster_dev_password@127.0.0.1:5439/trademaster \
//!   cargo run -p trademaster-pg --example 01_p2p_trade_and_sidecar_hook
//! ```

use chrono::Duration;
use serde_json::json;
use std::error::Error;
use trademaster_domain::{
    AccountId, AdminContext, BindingPolicy, ContainerId, CurrencyBucket, CurrencyId,
    IdempotencyKey, OperatorId, RealmId, SpendPriority, TemplateId,
};
use trademaster_pg::{PgConfig, PgEconomy};

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let Ok(database_url) = std::env::var("DATABASE_URL") else {
        eprintln!("Set DATABASE_URL to run this example.");
        return Ok(());
    };

    let raw = uuid::Uuid::new_v4().simple().to_string();
    let schema = format!("tm_ex1_{}", &raw[..8]);
    let econ = PgEconomy::connect(&database_url, PgConfig::with_schema(&schema)).await?;
    econ.migrate().await?;

    // Studio-owned sidecar table updated atomically inside Trademaster's locked trade transaction.
    sqlx::raw_sql(&format!(
        "CREATE TABLE IF NOT EXISTS {schema}.studio_trade_receipts (
            trade_id UUID PRIMARY KEY,
            item_count INT NOT NULL,
            recorded_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        )"
    ))
    .execute(econ.pool())
    .await?;

    let realm = RealmId::new("eu-west-1")?;
    let alice = AccountId::new("alice")?;
    let bob = AccountId::new("bob")?;
    let gold = CurrencyId::new("gold")?;
    let bag = ContainerId::new("backpack")?;
    let gm = AdminContext::new(OperatorId::new("gm_onboarding")?, "example_seed")?;

    // Seed Bob with paid + free currency buckets, and Alice with a stack of 2 mythic swords.
    econ.admin()
        .grant_currency(
            &gm,
            &realm,
            &bob,
            None,
            &gold,
            CurrencyBucket::Paid,
            None,
            1_000,
            &IdempotencyKey::new("ex1_grant_bob")?,
        )
        .await?;
    let swords = econ
        .admin()
        .mint_item(
            &gm,
            &realm,
            &TemplateId::new("starblade")?,
            &alice,
            None,
            &bag,
            2,
            BindingPolicy::Unbound,
            json!({ "tier": 5, "enchant": "frost" }),
            &IdempotencyKey::new("ex1_mint_sword")?,
        )
        .await?;

    // Split 1 sword off the stack to trade.
    let split = econ
        .player()
        .split_item(
            &realm,
            &alice,
            swords.instance_id,
            1,
            &IdempotencyKey::new("ex1_split")?,
        )
        .await?;

    // Open escrow-backed P2P trade, offer sword + 400 gold, confirm at matching revision.
    let trade = econ
        .player()
        .open_trade(
            &realm,
            &alice,
            None,
            &bob,
            None,
            Duration::minutes(5),
            &IdempotencyKey::new("ex1_open")?,
        )
        .await?;
    econ.player()
        .add_trade_item(
            &realm,
            &alice,
            trade.trade_id,
            split.child.instance_id,
            &IdempotencyKey::new("ex1_add_item")?,
        )
        .await?;
    let trade = econ
        .player()
        .set_trade_currency(
            &realm,
            &bob,
            trade.trade_id,
            &gold,
            400,
            SpendPriority::SoonestExpiringFirst,
            &IdempotencyKey::new("ex1_set_gold")?,
        )
        .await?;
    econ.player()
        .confirm_trade(
            &realm,
            &alice,
            trade.trade_id,
            trade.revision,
            &IdempotencyKey::new("ex1_confirm_a")?,
        )
        .await?;
    econ.player()
        .confirm_trade(
            &realm,
            &bob,
            trade.trade_id,
            trade.revision,
            &IdempotencyKey::new("ex1_confirm_b")?,
        )
        .await?;

    // Commit trade while inserting a studio receipt in the EXACT same SQL transaction!
    let schema_for_hook = schema.clone();
    let committed = econ
        .player()
        .commit_trade_with_hook(
            &realm,
            &alice,
            trade.trade_id,
            trade.revision,
            &IdempotencyKey::new("ex1_commit")?,
            async move |conn, session, locked_items| {
                let count = i32::try_from(locked_items.len()).unwrap_or(0);
                // `persistent(false)` keeps host SQL compatible with transaction pooling: sqlx
                // would otherwise leave a named prepared statement on the server connection.
                sqlx::QueryBuilder::<sqlx::Postgres>::new(format!(
                    "INSERT INTO {schema_for_hook}.studio_trade_receipts (trade_id, item_count) "
                ))
                .push_values([(session.trade_id.as_uuid(), count)], |mut row, (id, n)| {
                    row.push_bind(id).push_bind(n);
                })
                .build()
                .persistent(false)
                .execute(conn)
                .await
                .map_err(|e| trademaster_domain::EconomyError::Internal {
                    message: e.to_string(),
                })?;
                Ok(())
            },
        )
        .await?;

    let timeline = econ
        .debug()
        .debug_trade(&realm, committed.trade_id, None, 50)
        .await?;
    let report = econ.admin().verify_invariants().await?;

    println!(
        "Committed trade {} (status={:?}, timeline_entries={}, violations={})",
        committed.trade_id,
        committed.status,
        timeline.items.len(),
        report.violations.len()
    );

    sqlx::raw_sql(&format!("DROP SCHEMA IF EXISTS {schema} CASCADE"))
        .execute(econ.pool())
        .await?;
    Ok(())
}
