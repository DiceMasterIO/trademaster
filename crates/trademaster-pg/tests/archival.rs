//! Partition archival: durable, resumable, never overwriting, never losing ledger totals.
#![allow(clippy::unwrap_used, clippy::expect_used)]

mod common;

use common::*;
use std::path::{Path, PathBuf};
use trademaster_pg::{PartitionArchiveOptions, PartitionArchiveReport};

struct TempDir(PathBuf);

impl TempDir {
    fn new() -> Self {
        let dir = std::env::temp_dir().join(unique_schema("arch"));
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn options(dir: &Path, retention_days: i64, drop_after_export: bool) -> PartitionArchiveOptions {
    PartitionArchiveOptions {
        drop_after_export,
        ..PartitionArchiveOptions::new(retention_days, dir)
    }
}

async fn at(url: &str, cfg: PgConfig) -> (PgEconomy, Arc<VirtualClock>) {
    let clock = Arc::new(VirtualClock::new(Utc::now()));
    let econ = connect(url, cfg).await.with_clock(clock.clone());
    econ.migrate().await.unwrap();
    (econ, clock)
}

async fn archive(econ: &PgEconomy, options: &PartitionArchiveOptions) -> PartitionArchiveReport {
    econ.sweeper()
        .archive_expired_partitions(options)
        .await
        .unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn an_archived_week_is_neither_recreated_nor_overwritten() {
    let url = require_db!();
    let (econ, clock) = at(&url, config("again")).await;
    let dir = TempDir::new();
    grant(&econ, "p", 10).await.unwrap();
    clock.advance(Duration::weeks(2));

    let first = archive(&econ, &options(&dir.0, 1, true)).await;
    let ledger = first
        .archived
        .iter()
        .find(|a| a.table_name.starts_with("ledger_entries_") && a.row_count == 2)
        .unwrap();
    let before = std::fs::read(&ledger.file_path).unwrap();

    econ.migrate().await.unwrap();
    econ.sweeper().maintain_singleton().await.unwrap();
    let second = archive(&econ, &options(&dir.0, 1, true)).await;
    assert!(second.archived.is_empty(), "{:?}", second.archived);
    assert_eq!(std::fs::read(&ledger.file_path).unwrap(), before);
    drop_schema(&econ).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn export_uses_the_maintenance_timeout() {
    let url = require_db!();
    let mut cfg = config("slow");
    cfg.statement_timeout_ms = 200;
    cfg.maintenance_statement_timeout_ms = 60_000;
    let (econ, clock) = at(&url, cfg).await;
    let dir = TempDir::new();
    exec(
        &econ,
        "INSERT INTO {{S}}.event_entity_refs \
         SELECT 'eu', 'item', repeat('x', 200) || g, now(), gen_random_uuid() \
         FROM generate_series(1, 200000) g",
    )
    .await
    .unwrap();
    clock.advance(Duration::weeks(2));
    let report = archive(&econ, &options(&dir.0, 1, true)).await;
    assert!(report.archived.iter().any(|a| a.row_count == 200_000));
    drop_schema(&econ).await;
}

/// Name of the ledger partition of `at`'s week.
fn ledger_partition(at: DateTime<Utc>) -> String {
    format!("ledger_entries_{}", at.format("%Gw%V"))
}

fn artifact<'a>(
    report: &'a PartitionArchiveReport,
    table: &str,
) -> &'a trademaster_pg::ArchivedPartitionArtifact {
    report
        .archived
        .iter()
        .find(|a| a.table_name == table)
        .unwrap_or_else(|| panic!("{table} not in {report:?}"))
}

fn files(dir: &Path) -> Vec<String> {
    let mut names: Vec<String> = std::fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .collect();
    names.sort();
    names
}

/// One week of activity that expired two weeks ago. Returns the name of its ledger partition.
async fn with_expired_week(url: &str, prefix: &str) -> (PgEconomy, Arc<VirtualClock>, String) {
    let (econ, clock) = at(url, config(prefix)).await;
    grant(&econ, "alice", 100).await.unwrap();
    transfer(&econ, "alice", "bob", 30).await.unwrap();
    let table = ledger_partition(clock.now());
    clock.advance(Duration::weeks(2));
    (econ, clock, table)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_run_interrupted_after_any_step_is_completed_by_the_next_one() {
    let url = require_db!();
    let (econ, _, table) = with_expired_week(&url, "crash").await;
    let dir = TempDir::new();
    let schema_dir = dir.0.join(&econ.config().schema);

    // Stopped after exporting, before dropping.
    let exported = archive(&econ, &options(&dir.0, 1, false)).await;
    assert!(exported.failures.is_empty(), "{:?}", exported.failures);
    let file = PathBuf::from(&artifact(&exported, &table).file_path);
    let content = std::fs::read(&file).unwrap();
    // Stopped while publishing: the temporary name is still a second link to the archive, and
    // the manifest is missing.
    std::fs::hard_link(&file, schema_dir.join(format!("{table}.ndjson.gz.tmp"))).unwrap();
    std::fs::remove_file(&artifact(&exported, &table).manifest_path).unwrap();
    // Stopped while writing another table's export and manifest.
    let refs = table.replace("ledger_entries", "event_entity_refs");
    for name in [
        format!("{refs}.ndjson.gz.tmp"),
        format!("{refs}.manifest.json.tmp"),
    ] {
        std::fs::write(schema_dir.join(name), b"partial").unwrap();
    }

    let resumed = archive(&econ, &options(&dir.0, 1, true)).await;
    assert!(resumed.failures.is_empty(), "{:?}", resumed.failures);
    assert_eq!(resumed.dropped.len(), exported.archived.len());
    assert_eq!(std::fs::read(&file).unwrap(), content);
    for (before, after) in exported.archived.iter().zip(&resumed.archived) {
        assert_eq!(after.sha256, before.sha256, "{}", before.table_name);
        assert_eq!(after.file_path, before.file_path, "same content is reused");
    }
    assert!(
        files(&schema_dir)
            .iter()
            .all(|f| !f.contains(".tmp") && !f.contains(".2."))
    );

    // Stopped after dropping, before the manifest said so.
    let manifest_path = &artifact(&resumed, &table).manifest_path;
    let manifest = std::fs::read_to_string(manifest_path).unwrap();
    std::fs::write(
        manifest_path,
        manifest.replace("\"dropped\": true", "\"dropped\": false"),
    )
    .unwrap();
    exec(
        &econ,
        &format!(
            "UPDATE {{{{S}}}}.archived_partitions SET manifest_final_at = NULL \
             WHERE partition_name = '{table}'"
        ),
    )
    .await
    .unwrap();
    let last = archive(&econ, &options(&dir.0, 1, true)).await;
    assert!(
        last.archived.is_empty() && last.failures.is_empty(),
        "{last:?}"
    );
    assert_eq!(std::fs::read_to_string(manifest_path).unwrap(), manifest);

    let audit = econ.admin().verify_invariants().await.unwrap();
    assert!(audit.is_ok(), "{:?}", audit.violations);
    drop_schema(&econ).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn another_archive_of_the_same_name_is_kept_and_the_new_one_numbered() {
    let url = require_db!();
    let (econ, _, table) = with_expired_week(&url, "num").await;
    let dir = TempDir::new();
    let schema_dir = dir.0.join(&econ.config().schema);
    std::fs::create_dir_all(&schema_dir).unwrap();
    let foreign = schema_dir.join(format!("{table}.ndjson"));
    std::fs::write(&foreign, "{\"rows\":\"from an earlier life\"}\n").unwrap();
    // Truncated by something else; unreadable is not a reason to overwrite it either.
    let broken = schema_dir.join(format!("{table}.2.ndjson.gz"));
    std::fs::write(&broken, b"\x1f\x8b\x08").unwrap();

    let report = archive(&econ, &options(&dir.0, 1, false)).await;
    assert!(report.failures.is_empty(), "{:?}", report.failures);
    let written = artifact(&report, &table);
    assert!(written.file_path.ends_with(&format!("{table}.3.ndjson.gz")));
    assert!(
        written
            .manifest_path
            .ends_with(&format!("{table}.3.manifest.json"))
    );
    assert_eq!(written.row_count, 4);

    // The same rows without compression are still the same rows.
    let plain = PartitionArchiveOptions {
        compress_gzip: false,
        ..options(&dir.0, 1, true)
    };
    let again = archive(&econ, &plain).await;
    assert!(again.failures.is_empty(), "{:?}", again.failures);
    assert_eq!(artifact(&again, &table).file_path, written.file_path);
    assert!(artifact(&again, &table).dropped);
    assert_eq!(
        std::fs::read_to_string(&foreign).unwrap(),
        "{\"rows\":\"from an earlier life\"}\n"
    );
    assert_eq!(std::fs::read(&broken).unwrap(), b"\x1f\x8b\x08");
    drop_schema(&econ).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_table_with_more_rows_than_its_archive_is_not_dropped() {
    let url = require_db!();
    let (econ, _, table) = with_expired_week(&url, "rows").await;
    let dir = TempDir::new();
    archive(&econ, &options(&dir.0, 1, false)).await;
    // Stands in for a row that slips in between the export and the drop, which looks the
    // partition up again.
    exec(
        &econ,
        &format!(
            "ALTER TABLE {{{{S}}}}.{table} DISABLE TRIGGER USER; \
             CREATE SEQUENCE {{{{S}}}}.lookups; \
             CREATE OR REPLACE FUNCTION {{{{S}}}}.archive_partition(p_partition TEXT, p_now TIMESTAMPTZ) \
             RETURNS BIGINT LANGUAGE plpgsql AS $$ BEGIN \
                IF p_partition = '{table}' AND nextval('{{{{S}}}}.lookups') = 2 THEN \
                    INSERT INTO {{{{S}}}}.{table} \
                    SELECT gen_random_uuid(), occurred_at, tx_id, realm_id, currency_id, account_key, delta \
                    FROM {{{{S}}}}.{table} LIMIT 1; \
                END IF; \
                RETURN NULL; END $$;"
        ),
    )
    .await
    .unwrap();
    let report = archive(&econ, &options(&dir.0, 1, true)).await;
    let failed: Vec<_> = report
        .failures
        .iter()
        .map(|f| (f.table_name.as_str(), f.step.as_str()))
        .collect();
    assert_eq!(failed, [(table.as_str(), "drop")]);
    assert!(!artifact(&report, &table).dropped);
    assert_eq!(report.dropped.len(), report.archived.len() - 1);
    assert_eq!(
        econ.sweeper().list_detached_partitions().await.unwrap(),
        [table.as_str()]
    );
    drop_schema(&econ).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn partitions_that_cannot_be_detached_do_not_stop_the_others() {
    let url = require_db!();
    let (econ, _, table) = with_expired_week(&url, "part").await;
    let dir = TempDir::new();
    let mut reader = econ.pool().begin().await.unwrap();
    stmt::query(&econ.sql("SELECT count(*) FROM {{S}}.ledger_entries"))
        .execute(&mut *reader)
        .await
        .unwrap();

    let blocked = archive(&econ, &options(&dir.0, 1, true)).await;
    assert!(!blocked.failures.is_empty());
    for failure in &blocked.failures {
        assert!(failure.table_name.starts_with("ledger_entries_"));
        assert_eq!(
            (failure.step.as_str(), failure.error.code()),
            ("detach", "Busy")
        );
    }
    assert_eq!(blocked.dropped.len(), 2 * blocked.failures.len());
    // Nothing of the failed detach may remain, or its totals would count twice.
    assert_eq!(
        count(&econ, "SELECT count(*) FROM {{S}}.ledger_archived_totals").await,
        0
    );
    reader.rollback().await.unwrap();

    let retried = archive(&econ, &options(&dir.0, 1, true)).await;
    assert!(retried.failures.is_empty(), "{:?}", retried.failures);
    assert_eq!(artifact(&retried, &table).row_count, 4);
    let audit = econ.admin().verify_invariants().await.unwrap();
    assert!(audit.is_ok(), "{:?}", audit.violations);
    drop_schema(&econ).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_late_write_is_counted_or_refused_but_never_lost() {
    let url = require_db!();
    let (econ, clock, table) = with_expired_week(&url, "late").await;
    let week = clock.now() - Duration::weeks(2);
    let late_write = econ.sql(
        "WITH a AS (UPDATE {{S}}.currency_accounts SET balance = balance + \
                        CASE WHEN account_key LIKE 'system:%' THEN -7 ELSE 7 END \
                    WHERE account_key = ANY($1) RETURNING account_key) \
         INSERT INTO {{S}}.ledger_entries \
         SELECT gen_random_uuid(), $2, gen_random_uuid(), 'eu', 'gold', account_key, \
                CASE WHEN account_key LIKE 'system:%' THEN -7 ELSE 7 END FROM a",
    );
    let pair = texts(
        &econ,
        "(SELECT account_key FROM {{S}}.currency_accounts WHERE account_key LIKE 'system:%' LIMIT 1) \
         UNION ALL \
         (SELECT account_key FROM {{S}}.currency_accounts WHERE account_key LIKE 'player:%' LIMIT 1)",
    )
    .await;

    // Committed while the partition waits to be detached.
    let mut writer = econ.pool().begin().await.unwrap();
    stmt::query(&late_write)
        .bind(&pair)
        .bind(week)
        .execute(&mut *writer)
        .await
        .unwrap();
    let detaching = tokio::spawn({
        let econ = econ.clone();
        async move { econ.sweeper().detach_partitions(1).await.unwrap() }
    });
    tokio::time::sleep(std::time::Duration::from_millis(400)).await;
    writer.commit().await.unwrap();
    let report = detaching.await.unwrap();
    assert!(report.detached.contains(&table), "{report:?}");
    assert_eq!(
        count(
            &econ,
            &format!(
                "SELECT row_count FROM {{{{S}}}}.archived_partitions WHERE partition_name = '{table}'"
            )
        )
        .await,
        6
    );
    let audit = econ.admin().verify_invariants().await.unwrap();
    assert!(audit.is_ok(), "{:?}", audit.violations);

    // Directly into the detached table, before it is exported.
    let err = exec(
        &econ,
        &format!("DELETE FROM {{{{S}}}}.{table} WHERE delta > 0"),
    )
    .await
    .unwrap_err();
    assert!(err.to_string().contains("detached for archival"), "{err}");

    // By a node whose clock is behind.
    let behind = econ.clone().with_clock(Arc::new(VirtualClock::new(
        clock.now() - Duration::weeks(2),
    )));
    let dir = TempDir::new();
    for _ in 0..2 {
        let err = transfer(&behind, "alice", "bob", 1).await.unwrap_err();
        assert!(err.to_string().contains("was archived"), "{err}");
        archive(&econ, &options(&dir.0, 1, true)).await;
    }
    assert_eq!(
        balance(&econ, "bob").await + balance(&econ, "alice").await,
        107
    );
    assert!(
        texts(
            &econ,
            &format!(
                "SELECT relname::TEXT FROM pg_class WHERE relname = '{table}' \
                 AND relnamespace = '{{{{S}}}}'::REGNAMESPACE"
            )
        )
        .await
        .is_empty()
    );
    drop_schema(&econ).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn partitions_detached_by_hand_are_adopted_with_their_totals() {
    let url = require_db!();
    let (econ, _, table) = with_expired_week(&url, "hand").await;
    let dir = TempDir::new();
    let detach = |name: &str| {
        format!("ALTER TABLE {{{{S}}}}.ledger_entries DETACH PARTITION {{{{S}}}}.{name}")
    };
    exec(&econ, &detach(&table)).await.unwrap();
    assert!(!econ.admin().verify_invariants().await.unwrap().is_ok());
    let report = archive(&econ, &options(&dir.0, 10_000, true)).await;
    assert_eq!(report.dropped, [table.as_str()]);
    let audit = econ.admin().verify_invariants().await.unwrap();
    assert!(audit.is_ok(), "{:?}", audit.violations);

    // Dropping without exporting keeps the totals too.
    let now = ledger_partition(Utc::now() + Duration::weeks(2));
    transfer(&econ, "alice", "bob", 1).await.unwrap();
    exec(&econ, &detach(&now)).await.unwrap();
    assert!(econ.sweeper().drop_detached_partition(&now).await.unwrap());
    let audit = econ.admin().verify_invariants().await.unwrap();
    assert!(audit.is_ok(), "{:?}", audit.violations);
    drop_schema(&econ).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn weeks_dropped_before_archives_were_tracked_are_not_recreated() {
    let url = require_db!();
    let (econ, _) = at(&url, config("untracked")).await;
    let oldest =
        "SELECT count(*) FROM pg_inherits WHERE inhparent = '{{S}}.ledger_entries'::REGCLASS";
    let before = count(&econ, oldest).await;
    let table = ledger_partition(Utc::now() - Duration::weeks(4));
    exec(&econ, &format!("DROP TABLE {{{{S}}}}.{table}"))
        .await
        .unwrap();
    econ.migrate().await.unwrap();
    assert_eq!(count(&econ, oldest).await, before - 1);
    drop_schema(&econ).await;
}
