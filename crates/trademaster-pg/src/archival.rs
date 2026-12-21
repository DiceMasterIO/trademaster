//! Zero-vacuum weekly partition archival tooling:
//! - Discovers detached weekly partitions (enabling crash-resumable archival)
//! - Streams rows in constant memory (`SELECT row_to_json(t)::TEXT`) to gzipped or plain NDJSON
//!   (natively ingestible by DuckDB, ClickHouse, S3/Athena, and Spark)
//! - Writes atomic temp-file + `sync_all()` + rename archives with SHA-256 checksum manifests
//! - Drops verified detached partitions (`DROP TABLE`) only after confirming detachment via `pg_inherits`

use crate::error::map_sqlx_error;
use crate::migrate::advisory_lock_key;
use crate::sweeper::SweeperOps;
use chrono::{DateTime, Utc};
use flate2::Compression;
use flate2::write::GzEncoder;
use futures_util::TryStreamExt;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use sqlx::{Postgres, Row, Transaction};
use std::collections::BTreeSet;
use std::fs::{self, File};
use std::io::{self, BufWriter, Read, Write};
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
    /// Authoritative export timestamp.
    pub exported_at: DateTime<Utc>,
    /// True if the detached partition table was dropped after SHA-256 verification.
    pub dropped: bool,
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

struct HashingWriter<W: Write> {
    inner: W,
    hasher: Sha256,
    bytes_written: u64,
}

impl<W: Write> HashingWriter<W> {
    fn new(inner: W) -> Self {
        Self {
            inner,
            hasher: Sha256::new(),
            bytes_written: 0,
        }
    }

    fn finish(mut self) -> io::Result<(W, String, u64)> {
        self.inner.flush()?;
        let digest = hex::encode(self.hasher.finalize());
        Ok((self.inner, digest, self.bytes_written))
    }
}

impl<W: Write> Write for HashingWriter<W> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let n = self.inner.write(buf)?;
        self.hasher.update(&buf[..n]);
        self.bytes_written = self.bytes_written.saturating_add(n as u64);
        Ok(n)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.inner.flush()
    }
}

fn map_io_err(context: &str, err: io::Error) -> EconomyError {
    EconomyError::Internal {
        message: format!("partition archival I/O error ({context}): {err}"),
    }
}

fn verify_file_sha256(path: &Path, expected_sha256: &str, expected_bytes: u64) -> Result<()> {
    let mut file = File::open(path).map_err(|e| map_io_err("open archive for verification", e))?;
    let mut hasher = Sha256::new();
    let mut buf = [0u8; 64 * 1024];
    let mut total: u64 = 0;
    loop {
        let n = file
            .read(&mut buf)
            .map_err(|e| map_io_err("read archive for verification", e))?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
        total = total.saturating_add(n as u64);
    }
    let actual_sha = hex::encode(hasher.finalize());
    if total != expected_bytes || actual_sha != expected_sha256 {
        return Err(EconomyError::Internal {
            message: format!(
                "archive verification failed for `{}`: expected ({expected_bytes} bytes, {expected_sha256}), got ({total} bytes, {actual_sha})",
                path.display()
            ),
        });
    }
    Ok(())
}

async fn ensure_partition_is_detached_in_tx(
    tx: &mut Transaction<'_, Postgres>,
    schema: &str,
    table_name: &str,
) -> Result<()> {
    validate_weekly_partition_name(table_name)?;
    let row = sqlx::query(
        "SELECT EXISTS ( \
             SELECT 1 FROM pg_inherits i WHERE i.inhrelid = c.oid \
         ) AS is_attached \
         FROM pg_class c \
         JOIN pg_namespace n ON n.oid = c.relnamespace \
         WHERE n.nspname = $1 AND c.relname = $2 AND c.relkind = 'r'",
    )
    .bind(schema)
    .bind(table_name)
    .fetch_optional(&mut **tx)
    .await
    .map_err(map_sqlx_error)?;

    let Some(r) = row else {
        return Err(EconomyError::NotFound {
            entity_type: "partition".to_string(),
            entity_id: format!("{schema}.{table_name}"),
        });
    };
    let is_attached: bool = r.try_get("is_attached").map_err(map_sqlx_error)?;
    if is_attached {
        return Err(EconomyError::InvalidInput {
            field: "partition_name".to_string(),
            reason: format!(
                "partition `{schema}.{table_name}` is still attached to its parent table; detach it first"
            ),
        });
    }
    Ok(())
}

impl SweeperOps<'_> {
    /// Lists all detached weekly partition tables currently residing in the configured schema
    /// (enabling crash-resumable export and cleanup).
    pub async fn list_detached_partitions(&self) -> Result<Vec<String>> {
        let rows = sqlx::query(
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
        .fetch_all(&self.engine.pool)
        .await
        .map_err(map_sqlx_error)?;

        let mut out = Vec::new();
        for row in rows {
            let name: String = row.try_get("table_name").map_err(map_sqlx_error)?;
            if validate_weekly_partition_name(&name).is_ok() {
                out.push(name);
            }
        }
        Ok(out)
    }

    /// Streams every row of a **detached** weekly partition to an atomic `.ndjson.gz` (or `.ndjson`)
    /// file alongside a `.manifest.json` containing row count, byte length, and SHA-256 digest.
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

        let (mut tx, now) = self.engine.begin_tx().await.map_err(|e| match e {
            crate::internal::TxFailure::Domain(d) => d,
            crate::internal::TxFailure::Retryable(m) => EconomyError::Internal { message: m },
        })?;
        ensure_partition_is_detached_in_tx(&mut tx, schema, table_name).await?;

        let schema_dir = output_dir.join(schema);
        fs::create_dir_all(&schema_dir).map_err(|e| map_io_err("create output dir", e))?;

        let (ext, format_str) = if compress_gzip {
            ("ndjson.gz", "ndjson+gzip")
        } else {
            ("ndjson", "ndjson")
        };
        let final_path = schema_dir.join(format!("{table_name}.{ext}"));
        let tmp_path = schema_dir.join(format!("{table_name}.{ext}.tmp"));
        let manifest_path = schema_dir.join(format!("{table_name}.manifest.json"));
        let manifest_tmp = schema_dir.join(format!("{table_name}.manifest.json.tmp"));

        let query_sql = format!("SELECT row_to_json(t)::TEXT FROM \"{schema}\".\"{table_name}\" t");
        let mut row_count: u64 = 0;

        let write_result: Result<(String, u64)> = async {
            let file = File::create(&tmp_path).map_err(|e| map_io_err("create temp archive", e))?;
            let hashing = HashingWriter::new(BufWriter::new(file));

            if compress_gzip {
                let mut encoder = GzEncoder::new(hashing, Compression::default());
                let mut stream = sqlx::query_scalar::<_, String>(&query_sql).fetch(&mut *tx);
                while let Some(line) = stream.try_next().await.map_err(map_sqlx_error)? {
                    encoder
                        .write_all(line.as_bytes())
                        .map_err(|e| map_io_err("write gzip row", e))?;
                    encoder
                        .write_all(b"\n")
                        .map_err(|e| map_io_err("write gzip newline", e))?;
                    row_count = row_count.saturating_add(1);
                }
                drop(stream);
                let hashing = encoder
                    .finish()
                    .map_err(|e| map_io_err("finish gzip stream", e))?;
                let (buf_writer, sha256, bytes_written) = hashing
                    .finish()
                    .map_err(|e| map_io_err("flush archive", e))?;
                let inner_file = buf_writer
                    .into_inner()
                    .map_err(|e| map_io_err("flush buffered file", e.into_error()))?;
                inner_file
                    .sync_all()
                    .map_err(|e| map_io_err("fsync archive", e))?;
                Ok((sha256, bytes_written))
            } else {
                let mut writer = hashing;
                let mut stream = sqlx::query_scalar::<_, String>(&query_sql).fetch(&mut *tx);
                while let Some(line) = stream.try_next().await.map_err(map_sqlx_error)? {
                    writer
                        .write_all(line.as_bytes())
                        .map_err(|e| map_io_err("write ndjson row", e))?;
                    writer
                        .write_all(b"\n")
                        .map_err(|e| map_io_err("write ndjson newline", e))?;
                    row_count = row_count.saturating_add(1);
                }
                drop(stream);
                let (buf_writer, sha256, bytes_written) = writer
                    .finish()
                    .map_err(|e| map_io_err("flush archive", e))?;
                let inner_file = buf_writer
                    .into_inner()
                    .map_err(|e| map_io_err("flush buffered file", e.into_error()))?;
                inner_file
                    .sync_all()
                    .map_err(|e| map_io_err("fsync archive", e))?;
                Ok((sha256, bytes_written))
            }
        }
        .await;

        let (sha256, bytes_written) = match write_result {
            Ok(v) => v,
            Err(err) => {
                let _ = fs::remove_file(&tmp_path);
                return Err(err);
            }
        };

        tx.commit().await.map_err(map_sqlx_error)?;

        fs::rename(&tmp_path, &final_path).map_err(|e| map_io_err("rename archive file", e))?;

        let artifact = ArchivedPartitionArtifact {
            schema: schema.clone(),
            table_name: table_name.to_string(),
            format: format_str.to_string(),
            file_path: final_path.to_string_lossy().to_string(),
            manifest_path: manifest_path.to_string_lossy().to_string(),
            row_count,
            bytes_written,
            sha256,
            exported_at: now,
            dropped: false,
        };

        let manifest_bytes =
            serde_json::to_vec_pretty(&artifact).map_err(|e| EconomyError::Internal {
                message: format!("failed to encode archive manifest: {e}"),
            })?;
        {
            let mut mf =
                File::create(&manifest_tmp).map_err(|e| map_io_err("create temp manifest", e))?;
            mf.write_all(&manifest_bytes)
                .map_err(|e| map_io_err("write manifest", e))?;
            mf.sync_all().map_err(|e| map_io_err("fsync manifest", e))?;
        }
        fs::rename(&manifest_tmp, &manifest_path)
            .map_err(|e| map_io_err("rename manifest file", e))?;

        Ok(artifact)
    }

    /// Drops a single **detached** weekly partition table (`DROP TABLE`) under the schema-scoped
    /// archival advisory lock, eliminating vacuum bloat.
    ///
    /// Refuses with `InvalidInput` if the partition is still attached to its parent table.
    pub async fn drop_detached_partition(&self, table_name: &str) -> Result<bool> {
        validate_weekly_partition_name(table_name)?;
        let schema = self.engine.config.schema.clone();
        let target = table_name.to_string();

        self.engine
            .execute_with_retries(|_| {
                let schema = schema.clone();
                let target = target.clone();
                async move {
                    let (mut tx, _now) = self.engine.begin_tx().await?;
                    let key = advisory_lock_key(&schema, "partition_archival");
                    let acquired: bool = sqlx::query_scalar("SELECT pg_try_advisory_xact_lock($1)")
                        .bind(key)
                        .fetch_one(&mut *tx)
                        .await?;
                    if !acquired {
                        tx.commit().await?;
                        return Ok(false);
                    }

                    ensure_partition_is_detached_in_tx(&mut tx, &schema, &target).await?;
                    let drop_sql = format!("DROP TABLE \"{schema}\".\"{target}\"");
                    sqlx::query(&drop_sql).execute(&mut *tx).await?;
                    tx.commit().await?;
                    Ok(true)
                }
            })
            .await
    }

    /// End-to-end zero-vacuum partition archival pipeline:
    /// 1. Detaches expired weekly partitions older than `options.retention_days`.
    /// 2. Optionally resumes any previously detached partitions (`options.include_already_detached`).
    /// 3. Streams each detached partition to `<output_dir>/<schema>/<partition>.ndjson[.gz]` + `.manifest.json`.
    /// 4. When `options.drop_after_export` is `true`, re-reads and verifies each archive's SHA-256
    ///    checksum on disk before executing `DROP TABLE` on the detached partition.
    pub async fn archive_expired_partitions(
        &self,
        options: &PartitionArchiveOptions,
    ) -> Result<PartitionArchiveReport> {
        let detached_now = self
            .detach_expired_partitions(options.retention_days)
            .await?;

        let mut candidates: BTreeSet<String> = detached_now.iter().cloned().collect();
        if options.include_already_detached {
            for existing in self.list_detached_partitions().await? {
                candidates.insert(existing);
            }
        }

        let mut archived = Vec::with_capacity(candidates.len());
        let mut dropped = Vec::new();

        for table_name in candidates {
            let mut artifact = self
                .export_detached_partition(&table_name, &options.output_dir, options.compress_gzip)
                .await?;

            if options.drop_after_export {
                verify_file_sha256(
                    Path::new(&artifact.file_path),
                    &artifact.sha256,
                    artifact.bytes_written,
                )?;
                if self.drop_detached_partition(&table_name).await? {
                    artifact.dropped = true;
                    // Refresh companion manifest to record `dropped: true` durably.
                    let manifest_bytes = serde_json::to_vec_pretty(&artifact).map_err(|e| {
                        EconomyError::Internal {
                            message: format!("failed to encode updated archive manifest: {e}"),
                        }
                    })?;
                    let manifest_path = Path::new(&artifact.manifest_path);
                    let manifest_tmp = manifest_path.with_extension("json.tmp");
                    {
                        let mut mf = File::create(&manifest_tmp)
                            .map_err(|e| map_io_err("create updated manifest", e))?;
                        mf.write_all(&manifest_bytes)
                            .map_err(|e| map_io_err("write updated manifest", e))?;
                        mf.sync_all()
                            .map_err(|e| map_io_err("fsync updated manifest", e))?;
                    }
                    fs::rename(&manifest_tmp, manifest_path)
                        .map_err(|e| map_io_err("rename updated manifest", e))?;
                    dropped.push(table_name);
                }
            }

            archived.push(artifact);
        }

        Ok(PartitionArchiveReport {
            schema: self.engine.config.schema.clone(),
            retention_days: options.retention_days,
            detached_now,
            archived,
            dropped,
        })
    }
}
