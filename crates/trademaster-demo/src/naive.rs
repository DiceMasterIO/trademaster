//! The comparison: item trading the way it is usually written first.
//!
//! It checks, it uses a transaction, and it works in every test a single developer runs. It is
//! here to be attacked with exactly the traffic TradeMaster gets. There are several ways to
//! repair it; the point is that the bug is easy to write and hard to see.

use anyhow::Result;
use sqlx::postgres::PgPoolOptions;
use sqlx::{PgPool, Postgres, Transaction};
use std::time::Duration;
use trademaster_pg::stmt::{query, query_scalar};

use crate::log::unix_us;

type Tx<'a> = Transaction<'a, Postgres>;

/// A small game backend with one table of belongings.
#[derive(Clone)]
pub struct Naive {
    pool: PgPool,
}

/// When each step of one attempt was done, in Unix microseconds.
pub struct Steps {
    /// The check had its answer.
    pub checked: u64,
    /// Both changes were made.
    pub written: u64,
    /// The transaction was committed.
    pub committed: u64,
}

impl Naive {
    /// Connects with the same number of connections as the engine gets.
    pub async fn connect(url: &str) -> Result<Self> {
        let pool = PgPoolOptions::new()
            .max_connections(16)
            .min_connections(16)
            .acquire_timeout(Duration::from_secs(30))
            .connect(url)
            .await?;
        Ok(Self { pool })
    }

    /// Creates the table.
    pub async fn migrate(&self) -> Result<()> {
        for sql in [
            "CREATE SCHEMA IF NOT EXISTS naive",
            "CREATE TABLE IF NOT EXISTS naive.inventory (\
                 player TEXT, item TEXT, qty BIGINT NOT NULL, PRIMARY KEY (player, item))",
        ] {
            query(sql).execute(&self.pool).await?;
        }
        Ok(())
    }

    /// Gives every owner one item.
    pub async fn stock(&self, owners: &[String], items: &[String]) -> Result<()> {
        query("INSERT INTO naive.inventory SELECT *, 1 FROM unnest($1::TEXT[], $2::TEXT[])")
            .bind(owners)
            .bind(items)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    /// Moves one `item`. Returns `None` when `from` does not have it.
    pub async fn give(&self, from: &str, to: &str, item: &str) -> Result<Option<Steps>> {
        // film: naive.give
        let mut tx = self.pool.begin().await?;

        // SELECT qty FROM inventory WHERE ..
        let have = self.look(&mut tx, from, item).await?;
        // skip
        let checked = unix_us();
        // back
        if have < 1 {
            return Ok(None); // does not own it
        }

        // UPDATE inventory SET qty = $3 WHERE ..
        self.save(&mut tx, from, item, have - 1).await?;
        self.add_one(&mut tx, to, item).await?;
        // skip
        let written = unix_us();
        // back

        tx.commit().await?;
        // cut
        Ok(Some(Steps {
            checked,
            written,
            committed: unix_us(),
        }))
    }

    async fn look(&self, tx: &mut Tx<'_>, player: &str, item: &str) -> Result<i64> {
        let qty = query_scalar("SELECT qty FROM naive.inventory WHERE player = $1 AND item = $2")
            .bind(player)
            .bind(item)
            .fetch_optional(&mut **tx)
            .await?;
        Ok(qty.unwrap_or(0))
    }

    async fn save(&self, tx: &mut Tx<'_>, player: &str, item: &str, qty: i64) -> Result<()> {
        query("UPDATE naive.inventory SET qty = $3 WHERE player = $1 AND item = $2")
            .bind(player)
            .bind(item)
            .bind(qty)
            .execute(&mut **tx)
            .await?;
        Ok(())
    }

    async fn add_one(&self, tx: &mut Tx<'_>, player: &str, item: &str) -> Result<()> {
        query(
            "INSERT INTO naive.inventory VALUES ($1, $2, 1) \
             ON CONFLICT (player, item) DO UPDATE SET qty = inventory.qty + 1",
        )
        .bind(player)
        .bind(item)
        .execute(&mut **tx)
        .await?;
        Ok(())
    }

    /// How many items there are now of those whose name starts with `prefix`.
    pub async fn count(&self, prefix: &str) -> Result<i64> {
        Ok(query_scalar(
            "SELECT coalesce(sum(qty), 0)::BIGINT FROM naive.inventory \
             WHERE starts_with(item, $1)",
        )
        .bind(prefix)
        .fetch_one(&self.pool)
        .await?)
    }

    /// Everybody who holds `item`.
    pub async fn holders(&self, item: &str) -> Result<Vec<String>> {
        Ok(query_scalar(
            "SELECT player FROM naive.inventory WHERE item = $1 AND qty > 0 ORDER BY 1",
        )
        .bind(item)
        .fetch_all(&self.pool)
        .await?)
    }
}
