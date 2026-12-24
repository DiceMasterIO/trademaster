//! Archival of expired weekly partitions: detach, export to NDJSON, verify, drop.
//!
//! Each step of each partition commits on its own and is recorded in `archived_partitions`, so
//! an interrupted run is completed by the next one and one partition's failure costs no other.
//! Detaching a ledger partition adds its per-account sums to `ledger_archived_totals` in the
//! same transaction, which keeps every balance verifiable after the rows are gone.
//!
//! Files are published under names that do not exist yet and are never overwritten. A table is
//! dropped only after its file was read back and has the exact hash and number of rows.

use crate::PgEconomy;
use crate::error::map_sqlx_error;
use crate::internal::{TxFailure, TxResult};
use crate::migrate::advisory_lock_key;
use crate::stmt;
use crate::sweeper::SweeperOps;
use chrono::{DateTime, Duration, Utc};
use flate2::Compression;
use flate2::read::MultiGzDecoder;
use flate2::write::GzEncoder;
use futures_util::TryStreamExt;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use sqlx::{Postgres, Row, Transaction};
use std::collections::BTreeSet;
use std::fs::{self, File, OpenOptions};
use std::io::{self, BufReader, BufWriter, Read, Write};
use std::path::{Path, PathBuf};
use trademaster_domain::{EconomyError, Result};

const ARCHIVABLE_PREFIXES: [&str; 3] = [
    "ledger_entries_",
    "economy_event_log_",
    "event_entity_refs_",
];

/// Configuration for automated weekly partition archival (`SweeperOps::archive_expired_partitions`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PartitionArchiveOptions {
    /// Keep weekly partitions overlapping the last `retention_days` days (`>= 0`).
    pub retention_days: i64,
    /// Directory where `<schema>/<partition>.ndjson[.gz]` and `.manifest.json` files are written.
    /// When a different archive of the partition is already there, the new one is numbered
    /// (`<partition>.2.ndjson.gz`).
    pub output_dir: PathBuf,
    /// Write gzip-compressed `.ndjson.gz` when `true`, or uncompressed `.ndjson` when `false`.
    pub compress_gzip: bool,
    /// Drop detached partition tables (`DROP TABLE`) after durable write + SHA-256 verification.
    pub drop_after_export: bool,
    /// Also export (and optionally drop) partitions that were already detached in an earlier run.
    pub include_already_detached: bool,
}

impl PartitionArchiveOptions {
    /// Creates default archival options (90-day retention, gzip enabled, non-destructive unless opted in).
    pub fn new(retention_days: i64, output_dir: impl Into<PathBuf>) -> Self {
        Self {
            retention_days,
            output_dir: output_dir.into(),
            compress_gzip: true,
            drop_after_export: false,
            include_already_detached: true,
        }
    }
}

/// Metadata manifest written alongside every archived weekly partition file.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ArchivedPartitionArtifact {
    /// Source PostgreSQL schema namespace.
    pub schema: String,
    /// Detached weekly partition table name.
    pub table_name: String,
    /// Archive payload format (`"ndjson+gzip"` or `"ndjson"`).
    pub format: String,
    /// Absolute or output-relative path of the written archive data file.
    pub file_path: String,
    /// Path of the companion JSON manifest file.
    pub manifest_path: String,
    /// Exact number of rows streamed from the detached partition.
    pub row_count: u64,
    /// Exact byte size of the written archive data file.
    pub bytes_written: u64,
    /// Lowercase hex SHA-256 digest of the written archive data file.
    pub sha256: String,
    /// Lowercase hex SHA-256 digest of the uncompressed rows. Equal digests mean equal data,
    /// whatever the compression.
    #[serde(default)]
    pub content_sha256: String,
    /// Authoritative export timestamp.
    pub exported_at: DateTime<Utc>,
    /// True if the detached partition table was dropped after SHA-256 verification.
    pub dropped: bool,
}

/// A partition that one archival step failed for. It is picked up again by the next run.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PartitionFailure {
    /// Weekly partition table name.
    pub table_name: String,
    /// Step that failed: `detach`, `export`, `verify`, `drop`, or `manifest`.
    pub step: String,
    /// Why it failed.
    pub error: EconomyError,
}

impl PartitionFailure {
    fn new(table_name: &str, step: &str, error: EconomyError) -> Self {
        tracing::error!(partition = table_name, step, error = %error, "partition archival failed");
        Self {
            table_name: table_name.to_string(),
            step: step.to_string(),
            error,
        }
    }
}

/// Result of [`SweeperOps::detach_partitions`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PartitionDetachReport {
    /// Partitions detached by this call.
    pub detached: Vec<String>,
    /// Partitions that are due but could not be detached. The others were detached regardless.
    pub failures: Vec<PartitionFailure>,
}

/// Summary report returned by [`SweeperOps::archive_expired_partitions`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PartitionArchiveReport {
    /// Target PostgreSQL schema namespace.
    pub schema: String,
    /// Retention cutoff window in days.
    pub retention_days: i64,
    /// Partitions newly detached during this invocation.
    pub detached_now: Vec<String>,
    /// Exported partition artifacts (including resumed detached partitions when enabled).
    pub archived: Vec<ArchivedPartitionArtifact>,
    /// Detached partition tables dropped after verified export.
    pub dropped: Vec<String>,
    /// Steps that failed. Check this even when the call returns `Ok`.
    #[serde(default)]
    pub failures: Vec<PartitionFailure>,
}

/// Validates that `name` strictly matches an expected Trademaster weekly partition table name:
/// `<parent>_YYYYwWW` (matching `0001_initial.sql`'s `to_char(..., 'IYYY"w"IW')`).
/// Prevents any SQL identifier injection or accidental non-partition drops.
pub fn validate_weekly_partition_name(name: &str) -> Result<()> {
    let suffix = ARCHIVABLE_PREFIXES
        .iter()
        .find_map(|prefix| name.strip_prefix(prefix))
        .ok_or_else(|| EconomyError::InvalidInput {
            field: "partition_name".to_string(),
            reason: format!("`{name}` is not a recognized Trademaster weekly partition table"),
        })?;

    let bytes = suffix.as_bytes();
    let valid_week = bytes.len() == 7
        && bytes[0..4].iter().all(u8::is_ascii_digit)
        && bytes[4] == b'w'
        && bytes[5..7].iter().all(u8::is_ascii_digit);

    if !valid_week {
        return Err(EconomyError::InvalidInput {
            field: "partition_name".to_string(),
            reason: format!("`{name}` does not end with a valid `_YYYYwWW` ISO-week suffix"),
        });
    }
    Ok(())
}

/// Hashes and counts the bytes passing through a reader or writer.
struct Hashing<T> {
    inner: T,
    hasher: Sha256,
    bytes: u64,
}

impl<T> Hashing<T> {
    fn new(inner: T) -> Self {
        Self {
            inner,
            hasher: Sha256::new(),
            bytes: 0,
        }
    }

    fn update(&mut self, data: &[u8]) {
        self.hasher.update(data);
        self.bytes = self.bytes.saturating_add(data.len() as u64);
    }

    fn finish(self) -> (T, String, u64) {
        (self.inner, hex::encode(self.hasher.finalize()), self.bytes)
    }
}

impl<W: Write> Write for Hashing<W> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let n = self.inner.write(buf)?;
        self.update(&buf[..n]);
        Ok(n)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.inner.flush()
    }
}

impl<R: Read> Read for Hashing<R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let n = self.inner.read(buf)?;
        self.update(&buf[..n]);
        Ok(n)
    }
}

/// What an archive data file contains.
#[derive(Debug, Clone, PartialEq, Eq)]
struct ArchiveContent {
    rows: u64,
    content_sha256: String,
    file_sha256: String,
    file_bytes: u64,
}

impl ArchiveContent {
    /// Whether both hold the same rows, however compressed.
    fn same_rows(&self, other: &Self) -> bool {
        self.rows == other.rows && self.content_sha256 == other.content_sha256
    }
}

type ArchiveFile = Hashing<BufWriter<File>>;

enum Encoder {
    Gzip(GzEncoder<ArchiveFile>),
    Plain(ArchiveFile),
}

/// Writes rows to a new archive data file.
struct ArchiveWriter {
    encoder: Encoder,
    content: Sha256,
    rows: u64,
}

impl ArchiveWriter {
    fn create(path: &Path, gzip: bool) -> io::Result<Self> {
        // Never truncate: after a crash this name may still be a second link to a finished
        // archive.
        match fs::remove_file(path) {
            Err(e) if e.kind() != io::ErrorKind::NotFound => return Err(e),
            _ => {}
        }
        let file = OpenOptions::new().write(true).create_new(true).open(path)?;
        let file = Hashing::new(BufWriter::new(file));
        Ok(Self {
            encoder: if gzip {
                Encoder::Gzip(GzEncoder::new(file, Compression::default()))
            } else {
                Encoder::Plain(file)
            },
            content: Sha256::new(),
            rows: 0,
        })
    }

    fn write_row(&mut self, row: &str) -> io::Result<()> {
        for part in [row.as_bytes(), b"\n"] {
            self.content.update(part);
            match &mut self.encoder {
                Encoder::Gzip(w) => w.write_all(part)?,
                Encoder::Plain(w) => w.write_all(part)?,
            }
        }
        self.rows = self.rows.saturating_add(1);
        Ok(())
    }

    /// Completes the file and makes its content durable.
    fn finish(self) -> io::Result<ArchiveContent> {
        let file = match self.encoder {
            Encoder::Gzip(w) => w.finish()?,
            Encoder::Plain(w) => w,
        };
        let (writer, file_sha256, file_bytes) = file.finish();
        writer
            .into_inner()
            .map_err(io::IntoInnerError::into_error)?
            .sync_all()?;
        Ok(ArchiveContent {
            rows: self.rows,
            content_sha256: hex::encode(self.content.finalize()),
            file_sha256,
            file_bytes,
        })
    }
}

/// Reads a complete archive data file back from disk.
fn read_archive(path: &Path) -> io::Result<ArchiveContent> {
    fn drain(mut reader: impl Read) -> io::Result<(String, u64)> {
        let mut content = Sha256::new();
        let mut rows = 0u64;
        let mut buf = vec![0u8; 64 * 1024];
        loop {
            let n = reader.read(&mut buf)?;
            if n == 0 {
                return Ok((hex::encode(content.finalize()), rows));
            }
            content.update(&buf[..n]);
            rows += buf[..n].iter().filter(|b| **b == b'\n').count() as u64;
        }
    }

    let mut file = Hashing::new(BufReader::new(File::open(path)?));
    let (content_sha256, rows) = if path.extension().is_some_and(|e| e == "gz") {
        drain(MultiGzDecoder::new(&mut file))?
    } else {
        drain(&mut file)?
    };
    // The decoder stops at the end of the compressed data; the hash covers the whole file.
    io::copy(&mut file, &mut io::sink())?;
    let (_, file_sha256, file_bytes) = file.finish();
    Ok(ArchiveContent {
        rows,
        content_sha256,
        file_sha256,
        file_bytes,
    })
}

/// [`read_archive`] without blocking the async runtime.
async fn read_archive_off_thread(path: &Path) -> Result<ArchiveContent> {
    let path = path.to_path_buf();
    tokio::task::spawn_blocking(move || {
        read_archive(&path).map_err(|e| map_io_err(&format!("read `{}`", path.display()), e))
    })
    .await
    .map_err(|e| EconomyError::Internal {
        message: format!("archive reader stopped: {e}"),
    })?
}

/// Makes renames and new names in `dir` durable.
fn sync_dir(dir: &Path) -> io::Result<()> {
    if cfg!(unix) {
        let dir = if dir.as_os_str().is_empty() {
            Path::new(".")
        } else {
            dir
        };
        File::open(dir)?.sync_all()?;
    }
    Ok(())
}

/// Gives `tmp` the name `target` unless that exists. Returns `false` when it does.
fn publish_new(tmp: &Path, target: &Path) -> io::Result<bool> {
    match fs::hard_link(tmp, target) {
        Ok(()) => fs::remove_file(tmp)?,
        Err(e) if e.kind() == io::ErrorKind::AlreadyExists => return Ok(false),
        // Not every file system has hard links.
        Err(_) if target.exists() => return Ok(false),
        Err(_) => fs::rename(tmp, target)?,
    }
    Ok(true)
}

fn write_manifest(artifact: &ArchivedPartitionArtifact) -> Result<()> {
    let bytes = serde_json::to_vec_pretty(artifact).map_err(|e| EconomyError::Internal {
        message: format!("failed to encode archive manifest: {e}"),
    })?;
    let path = Path::new(&artifact.manifest_path);
    let tmp = path.with_extension("json.tmp");
    let write = || -> io::Result<()> {
        let mut file = File::create(&tmp)?;
        file.write_all(&bytes)?;
        file.sync_all()?;
        fs::rename(&tmp, path)?;
        path.parent().map_or(Ok(()), sync_dir)
    };
    write().map_err(|e| map_io_err("write manifest", e))
}

fn map_io_err(context: &str, err: io::Error) -> EconomyError {
    EconomyError::Internal {
        message: format!("partition archival I/O error ({context}): {err}"),
    }
}

async fn is_attached_in_tx(
    tx: &mut Transaction<'_, Postgres>,
    schema: &str,
    table_name: &str,
) -> TxResult<bool> {
    let attached: Option<bool> = stmt::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM pg_inherits i WHERE i.inhrelid = c.oid) \
         FROM pg_class c \
         JOIN pg_namespace n ON n.oid = c.relnamespace \
         WHERE n.nspname = $1 AND c.relname = $2 AND c.relkind = 'r'",
    )
    .bind(schema)
    .bind(table_name)
    .fetch_optional(&mut **tx)
    .await?;
    attached.ok_or_else(|| {
        TxFailure::Domain(EconomyError::NotFound {
            entity_type: "partition".to_string(),
            entity_id: format!("{schema}.{table_name}"),
        })
    })
}

async fn ensure_partition_is_detached_in_tx(
    tx: &mut Transaction<'_, Postgres>,
    schema: &str,
    table_name: &str,
) -> TxResult<()> {
    if is_attached_in_tx(tx, schema, table_name).await? {
        return Err(TxFailure::Domain(EconomyError::InvalidInput {
            field: "partition_name".to_string(),
            reason: format!(
                "partition `{schema}.{table_name}` is still attached to its parent table; detach it first"
            ),
        }));
    }
    Ok(())
}

impl SweeperOps<'_> {
    /// Lists all detached weekly partition tables currently residing in the configured schema
    /// (enabling crash-resumable export and cleanup).
    pub async fn list_detached_partitions(&self) -> Result<Vec<String>> {
        let (mut tx, _) = self.engine.begin_maintenance_read_tx().await?;
        let rows = stmt::query(
            "SELECT c.relname AS table_name \
             FROM pg_class c \
             JOIN pg_namespace n ON n.oid = c.relnamespace \
             WHERE n.nspname = $1 \
               AND c.relkind = 'r' \
               AND NOT EXISTS (SELECT 1 FROM pg_inherits i WHERE i.inhrelid = c.oid) \
               AND ( \
                   c.relname LIKE 'ledger\\_entries\\_%' ESCAPE '\\' \
                   OR c.relname LIKE 'economy\\_event\\_log\\_%' ESCAPE '\\' \
                   OR c.relname LIKE 'event\\_entity\\_refs\\_%' ESCAPE '\\' \
               ) \
             ORDER BY c.relname ASC",
        )
        .bind(&self.engine.config.schema)
        .fetch_all(&mut *tx)
        .await
        .map_err(map_sqlx_error)?;
        tx.commit().await.map_err(map_sqlx_error)?;

        let mut out = Vec::new();
        for row in rows {
            let name: String = row.try_get("table_name").map_err(map_sqlx_error)?;
            if validate_weekly_partition_name(&name).is_ok() {
                out.push(name);
            }
        }
        Ok(out)
    }

    /// Detaches every weekly partition whose upper bound is at or before `now - retention_days`,
    /// each in its own transaction.
    ///
    /// A ledger partition's per-account sums are added to `ledger_archived_totals` in the same
    /// transaction. Detaching briefly needs an exclusive lock on the parent table; a partition
    /// that does not get it within one second, for example because a long read is running, is
    /// reported in `failures` and left for the next run. A detached partition is never created
    /// again.
    ///
    /// # Errors
    /// Only when the expired partitions cannot be determined.
    pub async fn detach_partitions(&self, retention_days: i64) -> Result<PartitionDetachReport> {
        if retention_days < 0 {
            return Err(EconomyError::InvalidInput {
                field: "retention_days".to_string(),
                reason: "retention_days must be >= 0".to_string(),
            });
        }
        let expired: Vec<String> = self
            .engine
            .execute_with_retries(|_| async move {
                let (mut tx, now) = self.engine.begin_maintenance_read_tx().await?;
                let cutoff = Duration::try_days(retention_days)
                    .and_then(|kept| now.checked_sub_signed(kept))
                    .ok_or_else(|| EconomyError::InvalidInput {
                        field: "retention_days".to_string(),
                        reason: "retention_days is out of range".to_string(),
                    })?;
                let expired = stmt::query_scalar(
                    &self
                        .engine
                        .sql("SELECT partition_name FROM {{S}}.expired_partitions($1)"),
                )
                .bind(cutoff)
                .fetch_all(&mut *tx)
                .await?;
                tx.commit().await?;
                Ok(expired)
            })
            .await?;

        let mut report = PartitionDetachReport::default();
        for table_name in expired {
            match self.record_partition(&table_name, false).await {
                Ok(Some(true)) => report.detached.push(table_name),
                Ok(Some(false)) => {}
                Ok(None) => {
                    tracing::info!("another node is archiving partitions; leaving them to it");
                    break;
                }
                Err(error) => {
                    report
                        .failures
                        .push(PartitionFailure::new(&table_name, "detach", error));
                }
            }
        }
        Ok(report)
    }

    /// Detaches expired weekly partitions like [`Self::detach_partitions`] and returns their
    /// names.
    ///
    /// # Errors
    /// Fails when partitions were due and none could be detached. If only some failed, they are
    /// logged and left for the next run; use [`Self::detach_partitions`] to see them.
    pub async fn detach_expired_partitions(&self, retention_days: i64) -> Result<Vec<String>> {
        let report = self.detach_partitions(retention_days).await?;
        match report.failures.into_iter().next() {
            Some(failure) if report.detached.is_empty() => Err(failure.error),
            _ => Ok(report.detached),
        }
    }

    /// Detaches a partition, or adopts one somebody detached by hand, and records its totals.
    /// Returns `false` when that has been done before, and `None` when another node is busy
    /// archiving and `wait` is not set.
    async fn record_partition(&self, table_name: &str, wait: bool) -> Result<Option<bool>> {
        validate_weekly_partition_name(table_name)?;
        self.engine
            .execute_with_retries(|_| async move {
                let (mut tx, _) = self.engine.begin_maintenance_tx().await?;
                if wait {
                    self.lock_archival_in_tx(&mut tx).await?;
                } else {
                    let acquired: bool = stmt::query_scalar("SELECT pg_try_advisory_xact_lock($1)")
                        .bind(self.archival_lock_key())
                        .fetch_one(&mut *tx)
                        .await?;
                    if !acquired {
                        tx.commit().await?;
                        return Ok(None);
                    }
                }
                let recorded = self.record_partition_in_tx(&mut tx, table_name).await;
                PgEconomy::finish_tx(tx, recorded).await.map(Some)
            })
            .await
    }

    async fn record_partition_in_tx(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        table_name: &str,
    ) -> TxResult<bool> {
        // Fails with NotFound rather than an SQL error if another node dropped it.
        is_attached_in_tx(tx, &self.engine.config.schema, table_name).await?;
        let now = self.engine.refresh_now(tx).await?;
        let rows: Option<i64> =
            stmt::query_scalar(&self.engine.sql("SELECT {{S}}.archive_partition($1, $2)"))
                .bind(table_name)
                .bind(now)
                .fetch_one(&mut **tx)
                .await?;
        Ok(rows.is_some())
    }

    /// Serializes detaching and dropping between nodes, one partition at a time.
    async fn lock_archival_in_tx(&self, tx: &mut Transaction<'_, Postgres>) -> TxResult<()> {
        stmt::query("SELECT pg_advisory_xact_lock($1)")
            .bind(self.archival_lock_key())
            .execute(&mut **tx)
            .await?;
        Ok(())
    }

    fn archival_lock_key(&self) -> i64 {
        advisory_lock_key(&self.engine.config.schema, "partition_archival")
    }

    /// Writes every row of a **detached** weekly partition to a `.ndjson.gz` (or `.ndjson`) file
    /// with a `.manifest.json` holding row count, size, and SHA-256 digests.
    ///
    /// Existing archives are never overwritten. If one with the same rows exists, whatever its
    /// compression, it is kept and returned; if one with other rows exists, the new file gets
    /// the next free number. Files and directory entries are flushed to disk before this
    /// returns.
    ///
    /// Refuses to export live attached partitions.
    pub async fn export_detached_partition(
        &self,
        table_name: &str,
        output_dir: &Path,
        compress_gzip: bool,
    ) -> Result<ArchivedPartitionArtifact> {
        validate_weekly_partition_name(table_name)?;
        let schema = &self.engine.config.schema;

        let (mut tx, now) = self.engine.begin_snapshot_read_tx().await?;
        ensure_partition_is_detached_in_tx(&mut tx, schema, table_name).await?;
        // Two nodes sharing the directory would write the same temporary file.
        let exclusive: bool = stmt::query_scalar("SELECT pg_try_advisory_xact_lock($1)")
            .bind(advisory_lock_key(schema, &format!("export:{table_name}")))
            .fetch_one(&mut *tx)
            .await
            .map_err(map_sqlx_error)?;
        if !exclusive {
            return Err(EconomyError::Busy {
                message: format!("another node is exporting `{schema}.{table_name}`"),
            });
        }
        // Exporting the same table twice must produce the same bytes: row_to_json() formats
        // timestamps in the session's time zone, and both parallel and synchronized scans
        // return rows in varying order.
        stmt::query(
            "SELECT set_config('TimeZone', 'UTC', true), \
                    set_config('max_parallel_workers_per_gather', '0', true), \
                    set_config('synchronize_seqscans', 'off', true)",
        )
        .execute(&mut *tx)
        .await
        .map_err(map_sqlx_error)?;

        let dir = output_dir.join(schema);
        fs::create_dir_all(&dir)
            .and_then(|()| sync_dir(output_dir))
            .map_err(|e| map_io_err("create output dir", e))?;
        let extension = if compress_gzip { "ndjson.gz" } else { "ndjson" };
        let tmp_path = dir.join(format!("{table_name}.{extension}.tmp"));

        let query_sql = format!("SELECT row_to_json(t)::TEXT FROM \"{schema}\".\"{table_name}\" t");
        let written: Result<ArchiveContent> = async {
            let write_err = |e| map_io_err("write archive", e);
            let mut writer = ArchiveWriter::create(&tmp_path, compress_gzip).map_err(write_err)?;
            let mut rows = stmt::query_scalar::<String>(&query_sql).fetch(&mut *tx);
            while let Some(row) = rows.try_next().await.map_err(map_sqlx_error)? {
                writer.write_row(&row).map_err(write_err)?;
            }
            writer.finish().map_err(write_err)
        }
        .await;
        let artifact = match written {
            Ok(content) => {
                self.publish_archive(&dir, table_name, extension, &tmp_path, content, now)
                    .await
            }
            Err(err) => Err(err),
        };
        // Published files were renamed; this removes what a failure or a duplicate left.
        let _ = fs::remove_file(&tmp_path);
        let artifact = artifact?;
        // The export lock is held until the files are in place.
        tx.commit().await.map_err(map_sqlx_error)?;

        self.record_export(&artifact).await?;
        Ok(artifact)
    }

    /// Moves a finished temporary file to its permanent name and writes its manifest.
    async fn publish_archive(
        &self,
        dir: &Path,
        table_name: &str,
        extension: &str,
        tmp_path: &Path,
        content: ArchiveContent,
        exported_at: DateTime<Utc>,
    ) -> Result<ArchivedPartitionArtifact> {
        let mut number = 1u32;
        let (stem, extension, content) = 'search: loop {
            let stem = match number {
                1 => table_name.to_string(),
                n => format!("{table_name}.{n}"),
            };
            let mut taken = dir.join(format!("{stem}.manifest.json")).exists();
            for ext in ["ndjson.gz", "ndjson"] {
                let candidate = dir.join(format!("{stem}.{ext}"));
                if !candidate.exists() {
                    continue;
                }
                taken = true;
                match read_archive_off_thread(&candidate).await {
                    Ok(existing) if existing.same_rows(&content) => {
                        break 'search (stem, ext, existing);
                    }
                    Ok(_) => {}
                    Err(error) => {
                        tracing::warn!(file = %candidate.display(), error = %error, "existing archive is unreadable; keeping it and writing another");
                    }
                }
            }
            if !taken
                && publish_new(tmp_path, &dir.join(format!("{stem}.{extension}")))
                    .map_err(|e| map_io_err("publish archive", e))?
            {
                break (stem, extension, content);
            }
            if taken {
                number += 1;
            }
        };
        sync_dir(dir).map_err(|e| map_io_err("fsync output dir", e))?;

        let artifact = ArchivedPartitionArtifact {
            schema: self.engine.config.schema.clone(),
            table_name: table_name.to_string(),
            format: if extension == "ndjson.gz" {
                "ndjson+gzip".to_string()
            } else {
                "ndjson".to_string()
            },
            file_path: dir
                .join(format!("{stem}.{extension}"))
                .to_string_lossy()
                .into_owned(),
            manifest_path: dir
                .join(format!("{stem}.manifest.json"))
                .to_string_lossy()
                .into_owned(),
            row_count: content.rows,
            bytes_written: content.file_bytes,
            sha256: content.file_sha256,
            content_sha256: content.content_sha256,
            exported_at,
            dropped: false,
        };
        write_manifest(&artifact)?;
        Ok(artifact)
    }

    async fn record_export(&self, artifact: &ArchivedPartitionArtifact) -> Result<()> {
        self.engine
            .execute_with_retries(|_| async move {
                let (mut tx, _) = self.engine.begin_tx().await?;
                stmt::query(&self.engine.sql(
                    "UPDATE {{S}}.archived_partitions \
                     SET file_path = $2, manifest_path = $3, file_sha256 = $4, exported_at = $5 \
                     WHERE partition_name = $1",
                ))
                .bind(&artifact.table_name)
                .bind(&artifact.file_path)
                .bind(&artifact.manifest_path)
                .bind(&artifact.sha256)
                .bind(artifact.exported_at)
                .execute(&mut *tx)
                .await?;
                tx.commit().await?;
                Ok(())
            })
            .await
    }

    /// Drops a single **detached** weekly partition table (`DROP TABLE`), whether or not it was
    /// exported. [`Self::archive_expired_partitions`] verifies the export first.
    ///
    /// Refuses with `InvalidInput` if the partition is still attached to its parent table. If a
    /// ledger partition was detached by hand, its totals are recorded before it is dropped.
    pub async fn drop_detached_partition(&self, table_name: &str) -> Result<bool> {
        validate_weekly_partition_name(table_name)?;
        self.drop_partition(table_name, None).await?;
        Ok(true)
    }

    async fn drop_partition(&self, table_name: &str, expected_rows: Option<u64>) -> Result<()> {
        self.engine
            .execute_with_retries(|_| async move {
                let schema = &self.engine.config.schema;
                let (mut tx, now) = self.engine.begin_maintenance_tx().await?;
                self.lock_archival_in_tx(&mut tx).await?;
                ensure_partition_is_detached_in_tx(&mut tx, schema, table_name).await?;
                self.record_partition_in_tx(&mut tx, table_name).await?;
                let table = format!("\"{schema}\".\"{table_name}\"");
                stmt::query(&format!("LOCK TABLE {table} IN ACCESS EXCLUSIVE MODE"))
                    .execute(&mut *tx)
                    .await?;
                if let Some(expected) = expected_rows {
                    let rows: i64 = stmt::query_scalar(&format!("SELECT COUNT(*) FROM {table}"))
                        .fetch_one(&mut *tx)
                        .await?;
                    if u64::try_from(rows) != Ok(expected) {
                        return Err(EconomyError::Internal {
                            message: format!(
                                "not dropping {table}: it has {rows} rows, its archive {expected}"
                            ),
                        }
                        .into());
                    }
                }
                stmt::query(&format!("DROP TABLE {table}"))
                    .execute(&mut *tx)
                    .await?;
                stmt::query(&self.engine.sql(
                    "UPDATE {{S}}.archived_partitions SET dropped_at = $2 WHERE partition_name = $1",
                ))
                .bind(table_name)
                .bind(now)
                .execute(&mut *tx)
                .await?;
                tx.commit().await?;
                Ok(())
            })
            .await
    }

    /// Archives every weekly partition older than `options.retention_days`:
    ///
    /// 1. Detach the expired partitions ([`Self::detach_partitions`]).
    /// 2. Export each detached partition, including those of interrupted earlier runs when
    ///    `options.include_already_detached` is set ([`Self::export_detached_partition`]).
    /// 3. With `options.drop_after_export`, read the file back, compare its hashes and row count
    ///    with the export and its row count with the table, then drop the table.
    ///
    /// May be interrupted at any point and simply run again. A partition that fails at any step
    /// is listed in [`PartitionArchiveReport::failures`] and does not stop the others.
    ///
    /// # Errors
    /// Only when the partitions to process cannot be determined.
    pub async fn archive_expired_partitions(
        &self,
        options: &PartitionArchiveOptions,
    ) -> Result<PartitionArchiveReport> {
        let detach = self.detach_partitions(options.retention_days).await?;
        let mut report = PartitionArchiveReport {
            schema: self.engine.config.schema.clone(),
            retention_days: options.retention_days,
            detached_now: detach.detached,
            archived: Vec::new(),
            dropped: Vec::new(),
            failures: detach.failures,
        };
        self.finish_interrupted_manifests(&mut report).await?;

        let mut candidates: BTreeSet<String> = report.detached_now.iter().cloned().collect();
        if options.include_already_detached {
            candidates.extend(self.list_detached_partitions().await?);
        }
        for table_name in candidates {
            if let Err((step, error)) = self.archive_one(&table_name, options, &mut report).await {
                report
                    .failures
                    .push(PartitionFailure::new(&table_name, step, error));
            }
        }
        Ok(report)
    }

    async fn archive_one(
        &self,
        table_name: &str,
        options: &PartitionArchiveOptions,
        report: &mut PartitionArchiveReport,
    ) -> std::result::Result<(), (&'static str, EconomyError)> {
        self.record_partition(table_name, true)
            .await
            .map_err(|e| ("detach", e))?;
        let mut artifact = self
            .export_detached_partition(table_name, &options.output_dir, options.compress_gzip)
            .await
            .map_err(|e| ("export", e))?;
        let outcome = if options.drop_after_export {
            self.verify_and_drop(&mut artifact).await
        } else {
            Ok(())
        };
        if artifact.dropped {
            report.dropped.push(table_name.to_string());
        }
        report.archived.push(artifact);
        outcome
    }

    async fn verify_and_drop(
        &self,
        artifact: &mut ArchivedPartitionArtifact,
    ) -> std::result::Result<(), (&'static str, EconomyError)> {
        let found = read_archive_off_thread(Path::new(&artifact.file_path))
            .await
            .map_err(|e| ("verify", e))?;
        if found.file_sha256 != artifact.sha256
            || found.content_sha256 != artifact.content_sha256
            || found.file_bytes != artifact.bytes_written
            || found.rows != artifact.row_count
        {
            return Err((
                "verify",
                EconomyError::Internal {
                    message: format!(
                        "archive `{}` changed on disk: expected {} rows, {} bytes, sha256 {}; found {found:?}",
                        artifact.file_path,
                        artifact.row_count,
                        artifact.bytes_written,
                        artifact.sha256
                    ),
                },
            ));
        }
        self.drop_partition(&artifact.table_name, Some(artifact.row_count))
            .await
            .map_err(|e| ("drop", e))?;
        artifact.dropped = true;
        self.finish_manifest(artifact)
            .await
            .map_err(|e| ("manifest", e))
    }

    /// Notes in the manifest that the table is gone.
    async fn finish_manifest(&self, artifact: &ArchivedPartitionArtifact) -> Result<()> {
        write_manifest(artifact)?;
        self.engine
            .execute_with_retries(|_| async move {
                let (mut tx, now) = self.engine.begin_tx().await?;
                stmt::query(&self.engine.sql(
                    "UPDATE {{S}}.archived_partitions SET manifest_final_at = $2 \
                     WHERE partition_name = $1",
                ))
                .bind(&artifact.table_name)
                .bind(now)
                .execute(&mut *tx)
                .await?;
                tx.commit().await?;
                Ok(())
            })
            .await
    }

    /// Completes manifests of tables an earlier run dropped just before it was interrupted.
    async fn finish_interrupted_manifests(
        &self,
        report: &mut PartitionArchiveReport,
    ) -> Result<()> {
        let pending: Vec<(String, String)> = self
            .engine
            .execute_with_retries(|_| async move {
                let (mut tx, _) = self.engine.begin_maintenance_read_tx().await?;
                let pending = stmt::query_as(&self.engine.sql(
                    "SELECT partition_name, manifest_path FROM {{S}}.archived_partitions \
                     WHERE dropped_at IS NOT NULL AND manifest_final_at IS NULL \
                       AND manifest_path IS NOT NULL ORDER BY partition_name",
                ))
                .fetch_all(&mut *tx)
                .await?;
                tx.commit().await?;
                Ok(pending)
            })
            .await?;
        for (table_name, manifest_path) in pending {
            // Another node may have written it to a directory of its own.
            let Ok(bytes) = fs::read(&manifest_path) else {
                tracing::debug!(partition = %table_name, manifest_path, "manifest is not on this node");
                continue;
            };
            let finished = match serde_json::from_slice::<ArchivedPartitionArtifact>(&bytes) {
                Ok(mut artifact) => {
                    artifact.dropped = true;
                    self.finish_manifest(&artifact).await
                }
                Err(e) => Err(EconomyError::Internal {
                    message: format!("manifest `{manifest_path}` is unreadable: {e}"),
                }),
            };
            if let Err(error) = finished {
                report
                    .failures
                    .push(PartitionFailure::new(&table_name, "manifest", error));
            }
        }
        Ok(())
    }
}
