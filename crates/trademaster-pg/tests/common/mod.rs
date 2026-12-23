//! Shared helpers for PostgreSQL integration tests.
#![allow(dead_code, unused_imports)]
#![allow(clippy::unwrap_used, clippy::expect_used)]

pub mod legacy;
pub mod market;
pub mod pooler;
pub mod rollback;
pub mod wire;

pub use chrono::{DateTime, Duration, Utc};
pub use serde_json::json;
pub use std::sync::Arc;
pub use trademaster_domain::*;
pub use trademaster_pg::{PgConfig, PgEconomy, stmt};
pub use uuid::Uuid;

/// Database to test against. Panics in CI instead of letting the suite pass without running.
pub fn database_url() -> Option<String> {
    match std::env::var("DATABASE_URL") {
        Ok(url) if !url.trim().is_empty() => Some(url),
        _ => {
            assert!(
                std::env::var("CI").is_err(),
                "DATABASE_URL must be set in CI so PostgreSQL tests never silently skip"
            );
            eprintln!("skipped: DATABASE_URL is not set");
            None
        }
    }
}

/// Unwraps [`database_url`] or returns from the test.
#[macro_export]
macro_rules! require_db {
    () => {
        match common::database_url() {
            Some(url) => url,
            None => return,
        }
    };
}

pub fn unique_schema(prefix: &str) -> String {
    format!("tm_{prefix}_{}", &Uuid::new_v4().simple().to_string()[..12])
}

pub fn config(prefix: &str) -> PgConfig {
    PgConfig::with_schema(unique_schema(prefix))
}

pub async fn connect(url: &str, config: PgConfig) -> PgEconomy {
    PgEconomy::connect(url, config).await.unwrap()
}

pub async fn migrated(url: &str, config: PgConfig) -> PgEconomy {
    let econ = connect(url, config).await;
    econ.migrate().await.unwrap();
    econ
}

/// Runs parameterless SQL written against `{{S}}` in autocommit mode, as the current release.
pub async fn exec(econ: &PgEconomy, sql: &str) -> std::result::Result<u64, sqlx::Error> {
    let sql = format!("SET LOCAL trademaster.generation = '2'; {sql}");
    sqlx::raw_sql(econ.sql(&sql).text())
        .execute(econ.pool())
        .await
        .map(|r| r.rows_affected())
}

/// Reads one `BIGINT` with SQL written against `{{S}}`.
pub async fn count(econ: &PgEconomy, sql: &str) -> i64 {
    stmt::query_scalar(&econ.sql(sql))
        .fetch_one(econ.pool())
        .await
        .unwrap()
}

/// Reads one text column with SQL written against `{{S}}`.
pub async fn texts(econ: &PgEconomy, sql: &str) -> Vec<String> {
    stmt::query_scalar(&econ.sql(sql))
        .fetch_all(econ.pool())
        .await
        .unwrap()
}

pub async fn drop_schema(econ: &PgEconomy) {
    exec(econ, "DROP SCHEMA IF EXISTS {{S}} CASCADE")
        .await
        .unwrap();
}

pub fn realm() -> RealmId {
    RealmId::new("eu").unwrap()
}
pub fn account(id: &str) -> AccountId {
    AccountId::new(id).unwrap()
}
pub fn gold() -> CurrencyId {
    CurrencyId::new("gold").unwrap()
}
pub fn bag() -> ContainerId {
    ContainerId::new("bag").unwrap()
}
pub fn key() -> IdempotencyKey {
    IdempotencyKey::new(Uuid::new_v4().to_string()).unwrap()
}
pub fn admin() -> AdminContext {
    AdminContext::new(OperatorId::new("gm").unwrap(), "test").unwrap()
}

pub async fn grant(econ: &PgEconomy, who: &str, amount: i64) -> Result<()> {
    econ.admin()
        .grant_currency(
            &admin(),
            &realm(),
            &account(who),
            None,
            &gold(),
            CurrencyBucket::Free,
            None,
            amount,
            &key(),
        )
        .await
        .map(|_| ())
}

pub async fn transfer(econ: &PgEconomy, from: &str, to: &str, amount: i64) -> Result<()> {
    econ.player()
        .transfer_currency(
            &realm(),
            &account(from),
            None,
            &account(to),
            None,
            &gold(),
            amount,
            SpendPriority::default(),
            &key(),
        )
        .await
        .map(|_| ())
}

pub async fn balance(econ: &PgEconomy, who: &str) -> i64 {
    econ.player()
        .spendable_balance(&realm(), &account(who), None, &gold())
        .await
        .unwrap()
}

pub async fn mint(econ: &PgEconomy, who: &str) -> ItemInstance {
    mint_stack(econ, who, "sword", 1).await
}

pub async fn mint_stack(
    econ: &PgEconomy,
    who: &str,
    template: &str,
    quantity: i64,
) -> ItemInstance {
    econ.admin()
        .mint_item(
            &admin(),
            &realm(),
            &TemplateId::new(template).unwrap(),
            &account(who),
            None,
            &bag(),
            quantity,
            BindingPolicy::Unbound,
            json!({}),
            &key(),
        )
        .await
        .unwrap()
}

pub async fn post_auction(
    econ: &PgEconomy,
    seller: &str,
    lifetime: Duration,
) -> Result<AuctionListing> {
    let item = mint(econ, seller).await;
    econ.player()
        .create_auction(
            &PostAuctionRequest {
                realm_id: realm(),
                seller_account_id: account(seller),
                seller_character_id: None,
                instance_id: item.instance_id,
                valuation_bucket: None,
                currency_id: gold(),
                starting_bid: 1,
                min_increment: 1,
                buyout_price: None,
                listing_deposit: 0,
                deposit_spend_priority: SpendPriority::default(),
                tax_bps: 0,
                extend_on_late_bid_secs: 0,
                expires_at: Utc::now() + lifetime,
            },
            &key(),
        )
        .await
}

pub async fn bid(
    econ: &PgEconomy,
    listing: ListingId,
    who: &str,
    amount: i64,
) -> Result<AuctionBidResult> {
    econ.player()
        .place_bid(
            &realm(),
            listing,
            &account(who),
            None,
            &bag(),
            amount,
            SpendPriority::default(),
            &key(),
        )
        .await
}

/// Counts, for every text, json, and text array column of every table in the schema, the rows
/// that contain `needle`, and returns the columns where any do.
/// Attached partitions are read through their parent, detached ones on their own.
pub async fn columns_containing(econ: &PgEconomy, needle: &str) -> Vec<String> {
    let columns: Vec<(String, String)> = stmt::query_as(
        "SELECT c.table_name::TEXT, c.column_name::TEXT \
         FROM information_schema.columns c \
         JOIN information_schema.tables t USING (table_schema, table_name) \
         WHERE c.table_schema = $1 AND t.table_type = 'BASE TABLE' \
           AND NOT EXISTS (SELECT 1 FROM pg_inherits i \
                           WHERE i.inhrelid = format('%I.%I', c.table_schema, c.table_name)::REGCLASS) \
           AND c.data_type IN ('text', 'character varying', 'character', 'json', 'jsonb', 'ARRAY')",
    )
    .bind(&econ.config().schema)
    .fetch_all(econ.pool())
    .await
    .unwrap();
    assert!(columns.len() > 80, "only {} columns", columns.len());
    let mut hits = Vec::new();
    for (table, column) in columns {
        let sql = econ.sql(&format!(
            "SELECT count(*) FROM {{{{S}}}}.\"{table}\" WHERE strpos(\"{column}\"::TEXT, $1) > 0"
        ));
        let rows: i64 = stmt::query_scalar(&sql)
            .bind(needle)
            .fetch_one(econ.pool())
            .await
            .unwrap();
        if rows > 0 {
            hits.push(format!("{table}.{column}: {rows}"));
        }
    }
    hits
}
