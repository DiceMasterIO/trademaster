//! The independent count behind the numbers at the bottom of the screen.
//!
//! It asks the raw tables, over a connection of its own, and uses nothing of the engine. One
//! statement sees one moment of the database, so trades in progress do not blur it.

use crate::log::Log;
use anyhow::Result;
use serde_json::json;
use sqlx::PgPool;
use sqlx::postgres::PgPoolOptions;
use std::sync::Arc;
use std::time::{Duration, Instant};
use trademaster_pg::stmt::query_as;

/// Result of one count.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Count {
    /// Gold ever handed out, added up from the ledger's rows.
    pub gold_created: i64,
    /// Gold taken out of the world by taxes and fees, or by an operator.
    pub gold_burned: i64,
    /// Gold in wallets and in escrow, added up from the balances.
    pub gold_in_world: i64,
    /// Swords ever made, counted from the event log.
    pub swords_made: i64,
    /// Swords that exist.
    pub swords_in_world: i64,
}

impl Count {
    /// Gold that should exist and does not. Negative when there is too much.
    pub fn gold_missing(&self) -> i64 {
        self.gold_created - self.gold_burned - self.gold_in_world
    }

    /// Swords that exist and were never made. Negative when some are gone.
    pub fn swords_too_many(&self) -> i64 {
        self.swords_in_world - self.swords_made
    }
}

/// Counts everything once.
pub async fn count(pool: &PgPool, schema: &str) -> Result<Count> {
    let sql = format!(
        "SELECT \
           (SELECT coalesce(-sum(delta), 0)::BIGINT FROM {schema}.ledger_entries \
             WHERE currency_id = 'gold' AND account_key LIKE 'system:%' AND delta < 0), \
           (SELECT coalesce(sum(delta), 0)::BIGINT FROM {schema}.ledger_entries \
             WHERE currency_id = 'gold' AND account_key LIKE 'system:%' AND delta > 0), \
           (SELECT coalesce(sum(balance), 0)::BIGINT FROM {schema}.currency_accounts \
             WHERE currency_id = 'gold' AND account_id <> 'system'), \
           (SELECT count(*) FROM {schema}.economy_event_log \
             WHERE event_type IN ('ItemMinted', 'ItemCrafted') \
               AND (event_type = 'ItemCrafted' \
                    OR state_after->>'template_id' IN ('sword', 'longsword'))), \
           (SELECT count(*) FROM {schema}.item_instances \
             WHERE template_id IN ('sword', 'longsword'))"
    );
    let (gold_created, gold_burned, gold_in_world, swords_made, swords_in_world) =
        query_as(&sql).fetch_one(pool).await?;
    Ok(Count {
        gold_created,
        gold_burned,
        gold_in_world,
        swords_made,
        swords_in_world,
    })
}

/// A connection for counting. It gives up quickly, so that an outage shows.
pub async fn connect(url: &str) -> Result<PgPool> {
    Ok(PgPoolOptions::new()
        .max_connections(1)
        .acquire_timeout(Duration::from_secs(2))
        .connect(url)
        .await?)
}

/// Counts again and again and logs every result, also when the database cannot be reached.
pub async fn watch(log: Arc<Log>, pool: PgPool, schema: String, every: Duration) {
    loop {
        let started = Instant::now();
        let result = tokio::time::timeout(Duration::from_secs(5), count(&pool, &schema)).await;
        match result {
            Ok(Ok(c)) => log.now(
                "sum",
                json!({ "made": c.gold_created, "burned": c.gold_burned, "world": c.gold_in_world,
                        "missing": c.gold_missing(), "swords": c.swords_in_world,
                        "dupes": c.swords_too_many(),
                        "ms": u64::try_from(started.elapsed().as_millis()).unwrap_or(0) }),
            ),
            _ => log.now("sum", json!({ "down": true })),
        }
        tokio::time::sleep(every.saturating_sub(started.elapsed()).max(every / 4)).await;
    }
}
