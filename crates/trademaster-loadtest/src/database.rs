//! What Postgres says about itself during a run.

use anyhow::Result;
use serde::Serialize;
use sqlx::PgPool;
use sqlx::postgres::PgPoolOptions;
use std::collections::BTreeMap;
use std::time::Duration;
use trademaster_pg::stmt;

/// Read-only observer with a connection of its own.
pub struct Observer {
    pool: PgPool,
    schema: String,
    statements: bool,
}

/// Counters that only grow.
#[derive(Debug, Clone, Copy, Default)]
pub struct Counters {
    /// Committed transactions of the database.
    pub commits: i64,
    /// Deadlocks of the database.
    pub deadlocks: i64,
    /// Bytes of write-ahead log written by the server.
    pub wal_bytes: i64,
    /// Times the write-ahead log was flushed to disk. Known from PostgreSQL 18 on.
    pub flushes: i64,
    /// Time spent on that in milliseconds. Needs `track_wal_io_timing`.
    pub flush_ms: f64,
}

/// One statement as `pg_stat_statements` saw it.
#[derive(Debug, Clone, Serialize)]
pub struct Statement {
    /// Shortened text.
    pub query: String,
    /// Executions.
    pub calls: i64,
    /// Total execution time in milliseconds.
    pub total_ms: f64,
    /// Mean execution time in milliseconds.
    pub mean_ms: f64,
}

/// Size of a table with its partitions and indexes.
#[derive(Debug, Clone, Serialize)]
pub struct TableSize {
    /// Table name without partition suffix.
    pub table: String,
    /// Bytes including indexes and TOAST.
    pub bytes: i64,
    /// Rows the statistics collector believes are live.
    pub live: i64,
    /// Rows not yet vacuumed.
    pub dead: i64,
}

impl Observer {
    /// Connects and enables `pg_stat_statements` when the server has it loaded.
    pub async fn connect(url: &str, schema: &str) -> Result<Self> {
        let pool = PgPoolOptions::new()
            .max_connections(2)
            .acquire_timeout(Duration::from_secs(60))
            .connect(url)
            .await?;
        let loaded: String =
            stmt::query_scalar("SELECT current_setting('shared_preload_libraries')")
                .fetch_one(&pool)
                .await
                .unwrap_or_default();
        let statements = loaded.contains("pg_stat_statements")
            && stmt::query("CREATE EXTENSION IF NOT EXISTS pg_stat_statements")
                .execute(&pool)
                .await
                .is_ok();
        Ok(Self {
            pool,
            schema: schema.to_string(),
            statements,
        })
    }

    /// Settings that decide what the numbers mean.
    pub async fn settings(&self) -> Result<BTreeMap<String, String>> {
        let rows: Vec<(String, String)> = stmt::query_as(
            "SELECT name, current_setting(name) FROM pg_settings WHERE name = ANY($1)",
        )
        .bind(vec![
            "server_version",
            "shared_buffers",
            "fsync",
            "synchronous_commit",
            "full_page_writes",
            "max_connections",
            "max_wal_size",
            "effective_cache_size",
            "checkpoint_timeout",
            "wal_compression",
            "jit",
            "track_wal_io_timing",
        ])
        .fetch_all(&self.pool)
        .await?;
        Ok(rows.into_iter().collect())
    }

    /// Starts counting statements from zero.
    pub async fn reset_statements(&self) -> Result<()> {
        if self.statements {
            stmt::query("SELECT pg_stat_statements_reset()")
                .execute(&self.pool)
                .await?;
        }
        Ok(())
    }

    /// Statements executed since the last reset, and the most expensive of them.
    pub async fn statements(&self) -> Result<Option<(i64, Vec<Statement>)>> {
        if !self.statements {
            return Ok(None);
        }
        let total: i64 = stmt::query_scalar(
            "SELECT coalesce(sum(calls), 0)::BIGINT FROM pg_stat_statements \
             WHERE dbid = (SELECT oid FROM pg_database WHERE datname = current_database())",
        )
        .fetch_one(&self.pool)
        .await?;
        let rows: Vec<(String, i64, f64, f64)> = stmt::query_as(
            "SELECT left(regexp_replace(query, '\\s+', ' ', 'g'), 110), calls, \
                    total_exec_time, mean_exec_time FROM pg_stat_statements \
             WHERE dbid = (SELECT oid FROM pg_database WHERE datname = current_database()) \
             ORDER BY total_exec_time DESC LIMIT 14",
        )
        .fetch_all(&self.pool)
        .await?;
        let top = rows
            .into_iter()
            .map(|(query, calls, total_ms, mean_ms)| Statement {
                query: query.replace(&format!("{}.", self.schema), ""),
                calls,
                total_ms,
                mean_ms,
            })
            .collect();
        Ok(Some((total, top)))
    }

    /// Current counters.
    pub async fn counters(&self) -> Result<Counters> {
        let (commits, deadlocks): (i64, i64) = stmt::query_as(
            "SELECT xact_commit, deadlocks FROM pg_stat_database WHERE datname = current_database()",
        )
        .fetch_one(&self.pool)
        .await?;
        let wal_bytes =
            stmt::query_scalar("SELECT (pg_current_wal_insert_lsn() - '0/0'::pg_lsn)::BIGINT")
                .fetch_one(&self.pool)
                .await?;
        // Fails on older servers, which do not count this.
        let (flushes, flush_ms): (i64, f64) = stmt::query_as(
            "SELECT coalesce(sum(fsyncs), 0)::BIGINT, coalesce(sum(fsync_time), 0)::FLOAT8 \
             FROM pg_stat_io WHERE object = 'wal'",
        )
        .fetch_one(&self.pool)
        .await
        .unwrap_or_default();
        Ok(Counters {
            commits,
            deadlocks,
            wal_bytes,
            flushes,
            flush_ms,
        })
    }

    /// What every connection of the database is doing right now.
    pub async fn activity(&self) -> Result<Vec<(String, i64)>> {
        Ok(stmt::query_as(
            "SELECT CASE \
                 WHEN state = 'active' AND wait_event IS NULL THEN 'running on a CPU' \
                 WHEN state = 'active' THEN 'waiting for ' || wait_event_type || ':' || wait_event \
                 ELSE state END, count(*) \
             FROM pg_stat_activity \
             WHERE datname = current_database() AND pid <> pg_backend_pid() \
               AND backend_type = 'client backend' AND state IS NOT NULL GROUP BY 1",
        )
        .fetch_all(&self.pool)
        .await?)
    }

    /// Sizes of the largest tables.
    pub async fn sizes(&self) -> Result<Vec<TableSize>> {
        let rows: Vec<(String, i64, i64, i64)> = stmt::query_as(
            "SELECT coalesce(p.relname, c.relname)::TEXT, sum(pg_total_relation_size(c.oid))::BIGINT, \
                    coalesce(sum(s.n_live_tup), 0)::BIGINT, coalesce(sum(s.n_dead_tup), 0)::BIGINT \
             FROM pg_class c \
             JOIN pg_namespace n ON n.oid = c.relnamespace \
             LEFT JOIN pg_inherits i ON i.inhrelid = c.oid \
             LEFT JOIN pg_class p ON p.oid = i.inhparent \
             LEFT JOIN pg_stat_all_tables s ON s.relid = c.oid \
             WHERE n.nspname = $1 AND c.relkind = 'r' \
             GROUP BY 1 ORDER BY 2 DESC LIMIT 12",
        )
        .bind(&self.schema)
        .fetch_all(&self.pool)
        .await?;
        Ok(rows
            .into_iter()
            .map(|(table, bytes, live, dead)| TableSize {
                table,
                bytes,
                live,
                dead,
            })
            .collect())
    }

    /// Events the risk consumer of the pods has not evaluated yet.
    pub async fn risk_backlog(&self) -> Result<i64> {
        let sql = format!(
            "SELECT count(*) FROM {0}.outbox_events o JOIN {0}.outbox_consumers c \
               ON c.consumer_id = 'risk:loadtest' \
             WHERE c.last_tx_xid IS NULL OR (o.tx_xid, o.outbox_id) > (c.last_tx_xid, c.last_outbox_id)",
            self.schema
        );
        Ok(stmt::query_scalar(&sql).fetch_one(&self.pool).await?)
    }

    /// Ends every other connection to the database, as an operator or a failover would.
    pub async fn terminate_others(&self) -> Result<()> {
        stmt::query(
            "SELECT pg_terminate_backend(pid) FROM pg_stat_activity \
             WHERE datname = current_database() AND pid <> pg_backend_pid() \
               AND backend_type = 'client backend'",
        )
        .execute(&self.pool)
        .await?;
        Ok(())
    }
}
