//! Drop-in LiveOps & forensic debugging CLI for Trademaster.

use anyhow::{Context, Result, bail};
use chrono::{DateTime, Duration, Utc};
use clap::{Parser, Subcommand};
use std::path::PathBuf;
use std::str::FromStr;
use trademaster_domain::{
    AccountId, AdminContext, BindingPolicy, FlagId, IdempotencyKey, InstanceId, ListingId,
    OperatorId, ProviderTxId, RealmId, RollbackMode, TemplateId, TemplateRule, TradeId, TxId,
};
use trademaster_pg::{PartitionArchiveOptions, PgConfig, PgEconomy};
use trademaster_risk::{RiskConfig, RiskEngine, RiskFlagStatus};

#[derive(Debug, Parser)]
#[command(
    name = "trademaster-cli",
    version,
    about = "LiveOps, invariant verification, and forensic debugging CLI for Trademaster"
)]
struct Cli {
    /// PostgreSQL connection string (or set DATABASE_URL).
    #[arg(long, env = "DATABASE_URL")]
    database_url: String,

    /// Target PostgreSQL schema namespace (default: ledger).
    #[arg(long, env = "TRADEMASTER_SCHEMA", default_value = "ledger")]
    schema: String,

    #[command(subcommand)]
    command: Commands,
}

#[derive(Debug, Subcommand)]
enum Commands {
    /// Run embedded schema migrations and pre-create weekly partitions.
    Migrate,
    /// Run global conservation-of-mass and lock/escrow verification under REPEATABLE READ.
    VerifyInvariants,
    /// Write periodic REPEATABLE READ balance checkpoints per (realm, currency).
    Checkpoint,
    /// Replay a P2P trade timeline interleaving committed events and rejected attempts.
    DebugTrade {
        /// Target realm ID.
        realm_id: String,
        /// UUIDv7 trade identifier.
        trade_id: String,
        /// Optional keyset pagination cursor (`<rfc3339>|<uuid>`).
        #[arg(long)]
        cursor: Option<String>,
        /// Maximum entries to return.
        #[arg(long, default_value_t = 100)]
        limit: usize,
    },
    /// Replay an auction listing timeline (posting, bids, refunds, soft-close, payout holds, rejections).
    DebugListing {
        /// Target realm ID.
        realm_id: String,
        /// UUIDv7 auction listing identifier.
        listing_id: String,
        /// Optional keyset pagination cursor (`<rfc3339>|<uuid>`).
        #[arg(long)]
        cursor: Option<String>,
        /// Maximum entries to return.
        #[arg(long, default_value_t = 100)]
        limit: usize,
    },
    /// Trace an item instance lineage across mint, splits, merges, locks, and trades.
    TraceItem {
        /// Target realm ID.
        realm_id: String,
        /// UUIDv7 item instance identifier.
        instance_id: String,
        /// Optional keyset pagination cursor.
        #[arg(long)]
        cursor: Option<String>,
        /// Maximum entries to return.
        #[arg(long, default_value_t = 100)]
        limit: usize,
    },
    /// Unified timeline of a player account's committed events and rejected attempts.
    DebugPlayer {
        /// Target realm ID.
        realm_id: String,
        /// Player account ID (or opaque GDPR SubjectId UUID).
        account_id: String,
        /// Optional RFC3339 inclusive start bound.
        #[arg(long)]
        from: Option<String>,
        /// Optional RFC3339 inclusive end bound.
        #[arg(long)]
        to: Option<String>,
        /// Optional keyset pagination cursor.
        #[arg(long)]
        cursor: Option<String>,
        /// Maximum entries to return.
        #[arg(long, default_value_t = 100)]
        limit: usize,
    },
    /// Pause or unpause all trading in a realm.
    PauseTrading {
        /// Target realm ID.
        realm_id: String,
        /// Set to `true` to pause trading, `false` to resume.
        #[arg(action = clap::ArgAction::Set)]
        paused: bool,
        /// Operator ID recorded in the audit log.
        #[arg(long)]
        operator: String,
        /// Mandatory justification recorded in the audit log.
        #[arg(long)]
        reason: String,
    },
    /// Pause or unpause all auctions in a realm.
    PauseAuctions {
        /// Target realm ID.
        realm_id: String,
        /// Set to `true` to pause auctions, `false` to resume.
        #[arg(action = clap::ArgAction::Set)]
        paused: bool,
        /// Operator ID recorded in the audit log.
        #[arg(long)]
        operator: String,
        /// Mandatory justification recorded in the audit log.
        #[arg(long)]
        reason: String,
    },
    /// Quarantine or unquarantine an account from outbound transfers and trades.
    Quarantine {
        /// Target realm ID.
        realm_id: String,
        /// Account ID to freeze/unfreeze.
        account_id: String,
        /// Set to `true` to quarantine, `false` to lift quarantine.
        #[arg(action = clap::ArgAction::Set)]
        quarantined: bool,
        /// Operator ID recorded in the audit log.
        #[arg(long)]
        operator: String,
        /// Mandatory justification recorded in the audit log.
        #[arg(long)]
        reason: String,
    },
    /// Set or update live-patch rules for an item template (grandfathering safe).
    SetTemplateRule {
        /// Target realm ID.
        realm_id: String,
        /// Item template ID.
        template_id: String,
        /// Maximum stack size for new/growing stacks.
        #[arg(long, default_value_t = 999)]
        max_stack: i64,
        /// Binding policy (`unbound`, `bind_on_equip`, `account_bound`, `character_bound`).
        #[arg(long, default_value = "unbound")]
        binding: String,
        /// Prevent new mints/growth while allowing grandfathered splits/consumes.
        #[arg(long, default_value_t = false)]
        retired: bool,
        /// Emergency freeze blocking all player transfers/trades of this template.
        #[arg(long, default_value_t = false)]
        frozen: bool,
        /// Operator ID recorded in the audit log.
        #[arg(long)]
        operator: String,
        /// Mandatory justification recorded in the audit log.
        #[arg(long)]
        reason: String,
    },
    /// GDPR-anonymize an account's external identity without mutating append-only ledger rows.
    Anonymize {
        /// Target realm ID.
        realm_id: String,
        /// Account ID to scrub.
        account_id: String,
        /// Operator ID recorded in the audit log.
        #[arg(long)]
        operator: String,
        /// Mandatory justification recorded in the audit log.
        #[arg(long)]
        reason: String,
    },
    /// Run trade/auction/lock expiry sweepers and advisory-locked singleton maintenance.
    Sweep {
        /// Maximum expired rows processed per batch.
        #[arg(long, default_value_t = 100)]
        batch_size: i64,
    },
    /// Execute an audited 3-mode LiveOps rollback (`dry-run`, `strict`, `compensating`).
    Rollback {
        /// Target realm ID.
        realm_id: String,
        /// Target transaction UUIDv7 to reverse.
        tx_id: String,
        /// Rollback mode (`dry-run`, `strict`, `compensating`).
        #[arg(long, default_value = "dry-run")]
        mode: String,
        /// Optional idempotency key (auto-generated if omitted).
        #[arg(long)]
        idempotency_key: Option<String>,
        /// Operator ID recorded in the audit log.
        #[arg(long)]
        operator: String,
        /// Mandatory justification recorded in the audit log.
        #[arg(long)]
        reason: String,
    },
    /// Claw back an external IAP currency grant by provider transaction ID.
    Chargeback {
        /// Target realm ID.
        realm_id: String,
        /// External provider transaction ID (Steam, Apple, Stripe).
        provider_tx_id: String,
        /// Automatically quarantine the debited account.
        #[arg(long, default_value_t = false)]
        auto_quarantine: bool,
        /// Optional idempotency key (defaults to `chargeback:<provider_tx_id>`).
        #[arg(long)]
        idempotency_key: Option<String>,
        /// Operator ID recorded in the audit log.
        #[arg(long)]
        operator: String,
        /// Mandatory justification recorded in the audit log.
        #[arg(long)]
        reason: String,
    },
    /// Patch-day hook clearing stale market baselines and opening a discovery window.
    ResetBaseline {
        /// Target realm ID.
        realm_id: String,
        /// One or more item template IDs to reset.
        #[arg(required = true)]
        template_ids: Vec<String>,
        /// Discovery window duration in hours during which FMV asymmetry rules are suppressed.
        #[arg(long, default_value_t = 24)]
        discovery_hours: i64,
        /// Operator ID recorded in the audit log.
        #[arg(long)]
        operator: String,
        /// Mandatory justification recorded in the audit log.
        #[arg(long)]
        reason: String,
    },
    /// Recompute rolling 10% trimmed-median market price baselines from auction sales history.
    RefreshBaselines,
    /// Consume new outbox events through the async anti-RMT risk engine.
    PollRisk {
        /// Consumer cursor ID.
        #[arg(long, default_value = "default")]
        consumer_id: String,
        /// Maximum outbox events processed per poll.
        #[arg(long, default_value_t = 200)]
        batch_size: i64,
    },
    /// List anti-RMT risk flags for a realm.
    RiskFlags {
        /// Target realm ID.
        realm_id: String,
        /// Optional status filter (`open`, `investigating`, `dismissed`, `confirmed`).
        #[arg(long)]
        status: Option<String>,
        /// Maximum flags to return.
        #[arg(long, default_value_t = 100)]
        limit: i64,
    },
    /// Resolve or triage an anti-RMT risk flag.
    ResolveRiskFlag {
        /// Target realm ID.
        realm_id: String,
        /// UUIDv7 flag ID.
        flag_id: String,
        /// New status (`open`, `investigating`, `dismissed`, `confirmed`).
        status: String,
        /// Operator ID recorded in the audit log.
        #[arg(long)]
        operator: String,
        /// Mandatory justification recorded in the audit log.
        #[arg(long)]
        reason: String,
    },
    /// Detach expired weekly partitions, optionally streaming them to verified NDJSON/gzip
    /// archive files and dropping detached tables with zero vacuum bloat.
    ArchivePartitions {
        /// Keep weekly partitions overlapping the last `retention_days` days.
        #[arg(long, default_value_t = 90)]
        retention_days: i64,
        /// Optional output directory for streaming `.ndjson.gz` (or `.ndjson`) archives + SHA-256 manifests.
        #[arg(long)]
        output_dir: Option<PathBuf>,
        /// Write uncompressed `.ndjson` instead of gzip-compressed `.ndjson.gz`.
        #[arg(long, default_value_t = false)]
        no_gzip: bool,
        /// Drop detached partition tables ONLY after durable export and SHA-256 verification (requires `--output-dir`).
        #[arg(long, default_value_t = false)]
        drop_after_export: bool,
        /// Skip exporting partitions that were already detached in an earlier run.
        #[arg(long, default_value_t = false)]
        skip_already_detached: bool,
    },
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .with_target(false)
        .init();

    let cli = Cli::parse();
    let cfg = PgConfig::with_schema(cli.schema);
    let econ = PgEconomy::connect(&cli.database_url, cfg)
        .await
        .context("failed to connect to PostgreSQL")?;

    match cli.command {
        Commands::Migrate => {
            econ.migrate().await?;
            println!(
                "migrations applied cleanly to schema `{}`",
                econ.config().schema
            );
        }
        Commands::VerifyInvariants => {
            let report = econ.admin().verify_invariants().await?;
            println!("{}", serde_json::to_string_pretty(&report)?);
            if !report.is_ok() {
                bail!(
                    "invariant verification failed with {} violation(s)",
                    report.violations.len()
                );
            }
        }
        Commands::Checkpoint => {
            let cps = econ.admin().write_balance_checkpoints().await?;
            println!("{}", serde_json::to_string_pretty(&cps)?);
        }
        Commands::DebugTrade {
            realm_id,
            trade_id,
            cursor,
            limit,
        } => {
            let realm = RealmId::new(realm_id)?;
            let tid = TradeId::from_str(&trade_id)?;
            let page = econ
                .debug()
                .debug_trade(&realm, tid, cursor.as_deref(), limit)
                .await?;
            println!("{}", serde_json::to_string_pretty(&page)?);
        }
        Commands::DebugListing {
            realm_id,
            listing_id,
            cursor,
            limit,
        } => {
            let realm = RealmId::new(realm_id)?;
            let lid = ListingId::from_str(&listing_id)?;
            let page = econ
                .debug()
                .debug_listing(&realm, lid, cursor.as_deref(), limit)
                .await?;
            println!("{}", serde_json::to_string_pretty(&page)?);
        }
        Commands::TraceItem {
            realm_id,
            instance_id,
            cursor,
            limit,
        } => {
            let realm = RealmId::new(realm_id)?;
            let iid = InstanceId::from_str(&instance_id)?;
            let page = econ
                .debug()
                .trace_item(&realm, iid, cursor.as_deref(), limit)
                .await?;
            println!("{}", serde_json::to_string_pretty(&page)?);
        }
        Commands::DebugPlayer {
            realm_id,
            account_id,
            from,
            to,
            cursor,
            limit,
        } => {
            let realm = RealmId::new(realm_id)?;
            let acc = AccountId::new(account_id)?;
            let from_ts = from.as_deref().map(parse_rfc3339).transpose()?;
            let to_ts = to.as_deref().map(parse_rfc3339).transpose()?;
            let page = econ
                .debug()
                .debug_player(&realm, &acc, from_ts, to_ts, cursor.as_deref(), limit)
                .await?;
            println!("{}", serde_json::to_string_pretty(&page)?);
        }
        Commands::PauseTrading {
            realm_id,
            paused,
            operator,
            reason,
        } => {
            let ctx = AdminContext::new(OperatorId::new(operator)?, reason)?;
            let realm = RealmId::new(realm_id)?;
            econ.admin()
                .set_trading_paused(&ctx, &realm, paused)
                .await?;
            println!("realm `{realm}` trading_paused={paused}");
        }
        Commands::PauseAuctions {
            realm_id,
            paused,
            operator,
            reason,
        } => {
            let ctx = AdminContext::new(OperatorId::new(operator)?, reason)?;
            let realm = RealmId::new(realm_id)?;
            econ.admin()
                .set_auctions_paused(&ctx, &realm, paused)
                .await?;
            println!("realm `{realm}` auctions_paused={paused}");
        }
        Commands::Quarantine {
            realm_id,
            account_id,
            quarantined,
            operator,
            reason,
        } => {
            let ctx = AdminContext::new(OperatorId::new(operator)?, reason)?;
            let realm = RealmId::new(realm_id)?;
            let acc = AccountId::new(account_id)?;
            econ.admin()
                .set_account_quarantine(&ctx, &realm, &acc, quarantined)
                .await?;
            println!("realm `{realm}` account `{acc}` quarantined={quarantined}");
        }
        Commands::SetTemplateRule {
            realm_id,
            template_id,
            max_stack,
            binding,
            retired,
            frozen,
            operator,
            reason,
        } => {
            let ctx = AdminContext::new(OperatorId::new(operator)?, reason)?;
            let rule = TemplateRule {
                realm_id: RealmId::new(realm_id)?,
                template_id: TemplateId::new(template_id)?,
                max_stack_size: max_stack,
                binding_policy: BindingPolicy::from_str(&binding)?,
                retired,
                frozen,
            };
            econ.admin().set_template_rule(&ctx, &rule).await?;
            println!("{}", serde_json::to_string_pretty(&rule)?);
        }
        Commands::Anonymize {
            realm_id,
            account_id,
            operator,
            reason,
        } => {
            let ctx = AdminContext::new(OperatorId::new(operator)?, reason)?;
            let realm = RealmId::new(realm_id)?;
            let acc = AccountId::new(account_id)?;
            let identity = econ.admin().anonymize_subject(&ctx, &realm, &acc).await?;
            println!("{}", serde_json::to_string_pretty(&identity)?);
        }
        Commands::Sweep { batch_size } => {
            let expired_trades = econ.sweeper().sweep_expired_trades(batch_size).await?;
            let expired_locks = econ.sweeper().sweep_expired_locks(batch_size).await?;
            let expired_auctions = econ.sweeper().sweep_expired_auctions(batch_size).await?;
            let settled_payouts = econ.sweeper().sweep_due_auction_payouts(batch_size).await?;
            let maint = econ.sweeper().maintain_singleton().await?;
            println!(
                "{}",
                serde_json::to_string_pretty(&serde_json::json!({
                    "expired_trades": expired_trades,
                    "expired_locks": expired_locks,
                    "expired_auctions": expired_auctions,
                    "settled_payouts": settled_payouts,
                    "maintenance": maint,
                }))?
            );
        }
        Commands::Rollback {
            realm_id,
            tx_id,
            mode,
            idempotency_key,
            operator,
            reason,
        } => {
            let ctx = AdminContext::new(OperatorId::new(operator)?, reason)?;
            let realm = RealmId::new(realm_id)?;
            let target = TxId::from_str(&tx_id)?;
            let parsed_mode = RollbackMode::from_str(&mode)?;
            let idem = IdempotencyKey::new(
                idempotency_key.unwrap_or_else(|| format!("rollback:{target}:{parsed_mode}")),
            )?;
            let report = econ
                .admin()
                .rollback_tx(&ctx, &realm, target, parsed_mode, &idem)
                .await?;
            println!("{}", serde_json::to_string_pretty(&report)?);
        }
        Commands::Chargeback {
            realm_id,
            provider_tx_id,
            auto_quarantine,
            idempotency_key,
            operator,
            reason,
        } => {
            let ctx = AdminContext::new(OperatorId::new(operator)?, reason)?;
            let realm = RealmId::new(realm_id)?;
            let ptx = ProviderTxId::new(provider_tx_id)?;
            let idem = IdempotencyKey::new(
                idempotency_key.unwrap_or_else(|| format!("chargeback:{ptx}")),
            )?;
            let res = econ
                .admin()
                .execute_chargeback_clawback(&ctx, &realm, &ptx, auto_quarantine, &idem)
                .await?;
            println!("{}", serde_json::to_string_pretty(&res)?);
        }
        Commands::ResetBaseline {
            realm_id,
            template_ids,
            discovery_hours,
            operator,
            reason,
        } => {
            let ctx = AdminContext::new(OperatorId::new(operator)?, reason)?;
            let realm = RealmId::new(realm_id)?;
            let templates: Vec<TemplateId> = template_ids
                .into_iter()
                .map(TemplateId::new)
                .collect::<std::result::Result<_, _>>()?;
            let updated = econ
                .admin()
                .reset_market_baseline(&ctx, &realm, &templates, Duration::hours(discovery_hours))
                .await?;
            println!(
                "{}",
                serde_json::to_string_pretty(&serde_json::json!({
                    "realm_id": realm,
                    "templates_reset": templates,
                    "existing_rows_updated": updated,
                    "discovery_hours": discovery_hours,
                }))?
            );
        }
        Commands::RefreshBaselines => {
            let risk = RiskEngine::new(econ, RiskConfig::default());
            let updated = risk.refresh_baselines().await?;
            println!(
                "{}",
                serde_json::to_string_pretty(&serde_json::json!({
                    "baselines_updated": updated
                }))?
            );
        }
        Commands::PollRisk {
            consumer_id,
            batch_size,
        } => {
            let risk = RiskEngine::new(econ, RiskConfig::default());
            let flags = risk.poll_outbox(&consumer_id, batch_size).await?;
            println!("{}", serde_json::to_string_pretty(&flags)?);
        }
        Commands::RiskFlags {
            realm_id,
            status,
            limit,
        } => {
            let risk = RiskEngine::new(econ, RiskConfig::default());
            let realm = RealmId::new(realm_id)?;
            let st = status
                .as_deref()
                .map(RiskFlagStatus::from_str)
                .transpose()?;
            let flags = risk.list_flags(&realm, st, limit).await?;
            println!("{}", serde_json::to_string_pretty(&flags)?);
        }
        Commands::ResolveRiskFlag {
            realm_id,
            flag_id,
            status,
            operator,
            reason,
        } => {
            let risk = RiskEngine::new(econ, RiskConfig::default());
            let ctx = AdminContext::new(OperatorId::new(operator)?, reason)?;
            let realm = RealmId::new(realm_id)?;
            let fid = FlagId::from_str(&flag_id)?;
            let st = RiskFlagStatus::from_str(&status)?;
            let resolved = risk.resolve_flag(&ctx, &realm, fid, st).await?;
            println!("{}", serde_json::to_string_pretty(&resolved)?);
        }
        Commands::ArchivePartitions {
            retention_days,
            output_dir,
            no_gzip,
            drop_after_export,
            skip_already_detached,
        } => {
            if let Some(dir) = output_dir {
                let options = PartitionArchiveOptions {
                    retention_days,
                    output_dir: dir,
                    compress_gzip: !no_gzip,
                    drop_after_export,
                    include_already_detached: !skip_already_detached,
                };
                let report = econ.sweeper().archive_expired_partitions(&options).await?;
                println!("{}", serde_json::to_string_pretty(&report)?);
            } else {
                if drop_after_export {
                    bail!(
                        "--drop-after-export requires --output-dir so partitions are exported and verified before dropping"
                    );
                }
                let detached = econ
                    .sweeper()
                    .detach_expired_partitions(retention_days)
                    .await?;
                println!(
                    "{}",
                    serde_json::to_string_pretty(&serde_json::json!({
                        "retention_days": retention_days,
                        "detached_partitions": detached,
                    }))?
                );
            }
        }
    }

    Ok(())
}

fn parse_rfc3339(raw: &str) -> Result<DateTime<Utc>> {
    Ok(DateTime::parse_from_rfc3339(raw)
        .with_context(|| format!("invalid RFC3339 timestamp `{raw}`"))?
        .with_timezone(&Utc))
}

#[cfg(test)]
mod tests {
    use super::Cli;
    use clap::CommandFactory;

    #[test]
    fn cli_definition_is_valid() {
        Cli::command().debug_assert();
    }
}
