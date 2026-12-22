//! Drop-in LiveOps & forensic debugging CLI for Trademaster.
//!
//! Results go to stdout; logs, warnings and errors go to stderr.

mod redact;
mod risk_config;
mod worker;

use anyhow::{Context, Result, bail};
use chrono::{DateTime, Duration, Utc};
use clap::{Parser, Subcommand};
use redact::{RedactingStderr, Redactor, check_database_url};
use risk_config::RiskConfigArg;
use std::convert::Infallible;
use std::path::PathBuf;
use std::process::ExitCode;
use std::str::FromStr;
use trademaster_domain::{
    AccountId, AdminContext, BindingPolicy, FlagId, IdempotencyKey, InstanceId, ListingId,
    OperatorId, ProviderTxId, RealmId, RollbackMode, TemplateId, TradeId, TxId,
};
use trademaster_pg::{PartitionArchiveOptions, PgConfig, PgEconomy, TemplateRulePatch};
use trademaster_risk::{ContextTags, RiskConfig, RiskEngine, RiskFlagStatus};
use uuid::Uuid;

#[derive(Debug, Parser)]
#[command(
    name = "trademaster-cli",
    version,
    about = "LiveOps, invariant verification, and forensic debugging CLI for Trademaster"
)]
struct Cli {
    /// PostgreSQL connection string. Prefer setting DATABASE_URL: arguments are visible to
    /// other users of the machine.
    #[arg(long, env = "DATABASE_URL", hide_env_values = true)]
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
    /// Run sweeps, maintenance, risk polling and baseline refreshes until SIGTERM or SIGINT.
    Worker(worker::WorkerArgs),
    /// Run global conservation-of-mass and lock/escrow verification under REPEATABLE READ.
    VerifyInvariants,
    /// Write periodic REPEATABLE READ balance checkpoints per (realm, currency).
    Checkpoint,
    /// Accept current balances where the ledger history proving them was dropped before schema
    /// version 6. Shows what would change unless `--execute` is given.
    RebaseLedgerTotals {
        /// Target realm ID.
        realm_id: String,
        /// Operator ID recorded in the audit log.
        #[arg(long)]
        operator: String,
        /// Mandatory justification recorded in the audit log.
        #[arg(long)]
        reason: String,
        /// Apply the adjustments instead of only listing them.
        #[arg(long, default_value_t = false)]
        execute: bool,
    },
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
    /// Change live-patch rules for an item template. Only the given fields change; a template
    /// without a rule needs all of them.
    SetTemplateRule {
        /// Target realm ID.
        realm_id: String,
        /// Item template ID.
        template_id: String,
        /// Maximum stack size for new/growing stacks.
        #[arg(long)]
        max_stack: Option<i64>,
        /// Binding policy (`unbound`, `bind_on_equip`, `account_bound`, `character_bound`).
        #[arg(long)]
        binding: Option<String>,
        /// Prevent new mints/growth while allowing grandfathered splits/consumes
        /// (`--retired` means `true`).
        #[arg(long, num_args = 0..=1, default_missing_value = "true", action = clap::ArgAction::Set)]
        retired: Option<bool>,
        /// Emergency freeze blocking all player transfers/trades of this template
        /// (`--frozen` means `true`).
        #[arg(long, num_args = 0..=1, default_missing_value = "true", action = clap::ArgAction::Set)]
        frozen: Option<bool>,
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
        #[arg(long, default_value_t = 24, value_parser = clap::value_parser!(i64).range(0..=87_600))]
        discovery_hours: i64,
        /// Operator ID recorded in the audit log.
        #[arg(long)]
        operator: String,
        /// Mandatory justification recorded in the audit log.
        #[arg(long)]
        reason: String,
    },
    /// Recompute rolling 10% trimmed-median market price baselines from auction sales history.
    RefreshBaselines {
        /// Checked like for `poll-risk`; no threshold changes how prices are computed.
        #[command(flatten)]
        config: RiskConfigArg,
    },
    /// Consume new outbox events through the async anti-RMT risk engine.
    PollRisk {
        /// Consumer cursor ID.
        #[arg(long, default_value = "default")]
        consumer_id: String,
        /// Maximum outbox events processed per poll.
        #[arg(long, default_value_t = 200)]
        batch_size: i64,
        #[command(flatten)]
        config: RiskConfigArg,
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
    /// List events the risk engine could not evaluate, or not completely.
    RiskDeadLetters {
        /// Also list those a retry has resolved.
        #[arg(long)]
        include_resolved: bool,
        /// Maximum rows to return (1 to 500).
        #[arg(long, default_value_t = 100)]
        limit: i64,
    },
    /// Evaluate the event of a dead letter again and print the flags it raises.
    RetryRiskDeadLetter {
        /// ID as listed by `risk-dead-letters`.
        dead_letter_id: Uuid,
        #[command(flatten)]
        config: RiskConfigArg,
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
        /// Drop detached partition tables ONLY after durable export and SHA-256 verification.
        #[arg(long, default_value_t = false, requires_all = ["output_dir", "operator", "reason"])]
        drop_after_export: bool,
        /// Skip exporting partitions that were already detached in an earlier run.
        #[arg(long, default_value_t = false)]
        skip_already_detached: bool,
        /// Operator ID printed with the result. Required with `--drop-after-export`.
        #[arg(long, requires = "reason")]
        operator: Option<String>,
        /// Justification printed with the result. Required with `--drop-after-export`.
        #[arg(long, requires = "operator")]
        reason: Option<String>,
    },
    /// Hold a sold or active listing's seller payout until at least the given time. Never
    /// shortens a hold.
    ExtendPayoutHold {
        /// Target realm ID.
        realm_id: String,
        /// UUIDv7 auction listing identifier.
        listing_id: String,
        /// RFC3339 time before which the payout is not released.
        #[arg(long)]
        until: String,
        /// Operator ID recorded in the audit log.
        #[arg(long)]
        operator: String,
        /// Mandatory justification recorded in the audit log.
        #[arg(long)]
        reason: String,
    },
    /// Set the release time of a seller payout exactly, earlier or later than before. A past
    /// time releases a held payout at the next sweep.
    SetPayoutHold {
        /// Target realm ID.
        realm_id: String,
        /// UUIDv7 auction listing identifier.
        listing_id: String,
        /// RFC3339 release time.
        #[arg(long)]
        until: String,
        /// Operator ID recorded in the audit log.
        #[arg(long)]
        operator: String,
        /// Mandatory justification recorded in the audit log.
        #[arg(long)]
        reason: String,
    },
    /// List outbox consumers and how far behind each is. Events a consumer has not
    /// acknowledged are never pruned.
    OutboxConsumers,
    /// Remove an outbox consumer that will not come back, so pruning can proceed. Events it
    /// never acknowledged may then be deleted.
    UnregisterOutboxConsumer {
        /// Consumer ID as listed by `outbox-consumers`.
        consumer_id: String,
        /// Operator ID printed with the result.
        #[arg(long)]
        operator: String,
        /// Justification printed with the result.
        #[arg(long)]
        reason: String,
    },
    /// List rows that sweeps keep failing to complete.
    SweepFailures {
        /// Maximum rows to return (1 to 1000).
        #[arg(long, default_value_t = 100)]
        limit: i64,
    },
}

#[tokio::main]
async fn main() -> ExitCode {
    let mut redactor = Redactor::from_process();
    let panic_redactor = redactor.clone();
    std::panic::set_hook(Box::new(move |info| {
        eprintln!("{}", panic_redactor.redact(&info.to_string()));
    }));

    let cli = match Cli::try_parse() {
        Ok(cli) => cli,
        Err(err) => {
            let text = err.render().to_string();
            if err.use_stderr() {
                eprint!("{}", redactor.redact(&text));
                return ExitCode::from(2);
            }
            print!("{text}");
            return ExitCode::SUCCESS;
        }
    };
    redactor.add_url(&cli.database_url);

    let json_logs = matches!(
        &cli.command,
        Commands::Worker(args) if matches!(args.log_format, worker::LogFormat::Json)
    );
    let log_redactor = redactor.clone();
    let logs = tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .with_target(false)
        .with_writer(move || RedactingStderr(log_redactor.clone()));
    if json_logs {
        logs.json().flatten_event(true).init();
    } else {
        logs.init();
    }

    match run(cli).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            let err = redactor.redact(&format!("{err:?}"));
            if json_logs {
                tracing::error!(error = %err, "failed");
            } else {
                eprintln!("Error: {err}");
            }
            ExitCode::FAILURE
        }
    }
}

async fn run(cli: Cli) -> Result<()> {
    check_database_url(&cli.database_url).map_err(anyhow::Error::msg)?;
    // The worker connects by itself: it has to wait for a database that is not there yet.
    if let Commands::Worker(args) = cli.command {
        return worker::run(&cli.database_url, cli.schema, args).await;
    }
    let cfg = PgConfig::with_schema(cli.schema);
    let econ = PgEconomy::connect(&cli.database_url, cfg)
        .await
        .context("failed to connect to PostgreSQL")?;

    match cli.command {
        Commands::Worker(_) => bail!("the worker was not started"),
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
                    report.violation_counts.values().sum::<u64>()
                );
            }
        }
        Commands::Checkpoint => {
            let cps = econ.admin().write_balance_checkpoints().await?;
            println!("{}", serde_json::to_string_pretty(&cps)?);
        }
        Commands::RebaseLedgerTotals {
            realm_id,
            operator,
            reason,
            execute,
        } => {
            let ctx = AdminContext::new(OperatorId::new(operator)?, reason)?;
            let realm = RealmId::new(realm_id)?;
            let report = econ
                .admin()
                .rebase_ledger_totals(&ctx, &realm, execute)
                .await?;
            println!("{}", serde_json::to_string_pretty(&report)?);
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
            let patch = TemplateRulePatch {
                max_stack_size: max_stack,
                binding_policy: binding
                    .as_deref()
                    .map(BindingPolicy::from_str)
                    .transpose()?,
                retired,
                frozen,
            };
            if patch == TemplateRulePatch::default() {
                bail!("give at least one of --max-stack, --binding, --retired, --frozen");
            }
            let realm = RealmId::new(realm_id)?;
            let template = TemplateId::new(template_id)?;
            let rule = econ
                .admin()
                .patch_template_rule(&ctx, &realm, &template, patch)
                .await
                .context(
                    "rule not changed (a new rule needs --max-stack, --binding, --retired and --frozen)",
                )?;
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
            let done = econ.sweeper().sweep_all(batch_size).await;
            println!(
                "{}",
                serde_json::to_string_pretty(&serde_json::json!({
                    "expired_trades": done.trades.completed,
                    "expired_locks": done.locks.completed,
                    "expired_auctions": done.auctions.completed,
                    "settled_payouts": done.payouts.completed,
                    "maintenance": &done.maintenance,
                    "failures": {
                        "trades": &done.trades.failures,
                        "locks": &done.locks.failures,
                        "auctions": &done.auctions.failures,
                        "payouts": &done.payouts.failures,
                    },
                }))?
            );
            let stopped = [&done.trades, &done.auctions, &done.payouts, &done.locks]
                .into_iter()
                .filter_map(|step| step.error.as_ref())
                .chain(done.maintenance_error.as_ref())
                .next();
            if let Some(err) = stopped {
                anyhow::bail!("sweep stopped early: {err}");
            }
            if !done.is_ok() {
                anyhow::bail!(
                    "{} row(s) and {} maintenance step(s) failed",
                    [&done.trades, &done.auctions, &done.payouts, &done.locks]
                        .into_iter()
                        .map(|step| step.failures.len())
                        .sum::<usize>(),
                    done.maintenance.step_errors.len()
                );
            }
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
            if !report.tainted_items.is_empty() {
                tracing::warn!(
                    items = ?report.tainted_items,
                    "some items could not be given back and were only marked as tainted"
                );
            }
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
        Commands::RefreshBaselines { config } => {
            let risk = RiskEngine::new(econ, config.load()?.unwrap_or_default());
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
            config,
        } => {
            let risk = RiskEngine::new(econ, config.load_or_default()?);
            let poll = risk
                .poll_outbox_fallible(&consumer_id, batch_size, |_, _| {
                    Ok::<_, Infallible>(ContextTags::default())
                })
                .await?;
            if let Some(err) = &poll.interrupted_by {
                eprintln!("warning: the batch was interrupted, poll again: {err}");
            }
            println!(
                "{}",
                serde_json::to_string_pretty(&serde_json::json!({
                    "flags": poll.flags,
                    "evaluated": poll.evaluated,
                    "interrupted_by": poll.interrupted_by,
                }))?
            );
            let set_aside = risk.count_dead_letters(Some(&consumer_id)).await?;
            if set_aside > 0 {
                tracing::warn!(set_aside, "events await a retry, see `risk-dead-letters`");
            }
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
        Commands::RiskDeadLetters {
            include_resolved,
            limit,
        } => {
            let risk = RiskEngine::new(econ, RiskConfig::default());
            let letters = risk.list_dead_letters(include_resolved, limit).await?;
            println!("{}", serde_json::to_string_pretty(&letters)?);
        }
        Commands::RetryRiskDeadLetter {
            dead_letter_id,
            config,
        } => {
            let risk = RiskEngine::new(econ, config.load_or_default()?);
            let flags = risk.retry_dead_letter(dead_letter_id).await?;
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
            operator,
            reason,
        } => {
            let ctx = match (operator, reason) {
                (Some(operator), Some(reason)) => {
                    Some(AdminContext::new(OperatorId::new(operator)?, reason)?)
                }
                _ => None,
            };
            if let Some(dir) = output_dir {
                let options = PartitionArchiveOptions {
                    retention_days,
                    output_dir: dir,
                    compress_gzip: !no_gzip,
                    drop_after_export,
                    include_already_detached: !skip_already_detached,
                };
                let report = econ.sweeper().archive_expired_partitions(&options).await?;
                let mut printed = serde_json::to_value(&report)?;
                if let Some(ctx) = &ctx {
                    printed["operator"] = serde_json::to_value(&ctx.operator_id)?;
                    printed["reason"] = serde_json::to_value(&ctx.reason)?;
                    tracing::info!(
                        operator = %ctx.operator_id,
                        reason = %ctx.reason,
                        dropped = ?report.dropped,
                        "partition archival finished"
                    );
                }
                println!("{}", serde_json::to_string_pretty(&printed)?);
                if !report.failures.is_empty() {
                    bail!(
                        "{} partition(s) could not be archived; run the command again",
                        report.failures.len()
                    );
                }
            } else {
                let report = econ.sweeper().detach_partitions(retention_days).await?;
                println!(
                    "{}",
                    serde_json::to_string_pretty(&serde_json::json!({
                        "retention_days": retention_days,
                        "detached_partitions": report.detached,
                        "failures": report.failures,
                    }))?
                );
                if !report.failures.is_empty() {
                    bail!(
                        "{} partition(s) could not be detached; run the command again",
                        report.failures.len()
                    );
                }
            }
        }
        Commands::ExtendPayoutHold {
            realm_id,
            listing_id,
            until,
            operator,
            reason,
        } => {
            let ctx = AdminContext::new(OperatorId::new(operator)?, reason)?;
            let realm = RealmId::new(realm_id)?;
            let lid = ListingId::from_str(&listing_id)?;
            let (listing, changed) = econ
                .admin()
                .extend_auction_payout_hold_as_operator(&ctx, &realm, lid, parse_rfc3339(&until)?)
                .await?;
            if !changed {
                tracing::warn!("an equal or longer hold is already in place; nothing changed");
            }
            println!(
                "{}",
                serde_json::to_string_pretty(&serde_json::json!({
                    "changed": changed,
                    "listing": listing,
                }))?
            );
        }
        Commands::SetPayoutHold {
            realm_id,
            listing_id,
            until,
            operator,
            reason,
        } => {
            let ctx = AdminContext::new(OperatorId::new(operator)?, reason)?;
            let realm = RealmId::new(realm_id)?;
            let lid = ListingId::from_str(&listing_id)?;
            let listing = econ
                .admin()
                .set_auction_payout_hold(&ctx, &realm, lid, parse_rfc3339(&until)?)
                .await?;
            println!(
                "{}",
                serde_json::to_string_pretty(&serde_json::json!({
                    "changed": true,
                    "listing": listing,
                }))?
            );
        }
        Commands::OutboxConsumers => {
            let risk = RiskEngine::new(econ.clone(), RiskConfig::default());
            let mut listed = Vec::new();
            for consumer in econ.outbox().consumers().await? {
                let mut entry = serde_json::to_value(&consumer)?;
                if let Some(id) = consumer.consumer_id.strip_prefix("risk:") {
                    entry["risk_dead_letters"] = risk.count_dead_letters(Some(id)).await?.into();
                }
                listed.push(entry);
            }
            println!("{}", serde_json::to_string_pretty(&listed)?);
        }
        Commands::UnregisterOutboxConsumer {
            consumer_id,
            operator,
            reason,
        } => {
            let ctx = AdminContext::new(OperatorId::new(operator)?, reason)?;
            let consumer = econ
                .outbox()
                .consumers()
                .await?
                .into_iter()
                .find(|c| c.consumer_id == consumer_id);
            let Some(consumer) = consumer else {
                bail!("no outbox consumer `{consumer_id}`");
            };
            if !econ.outbox().unregister(&consumer_id).await? {
                bail!("outbox consumer `{consumer_id}` was already removed");
            }
            tracing::info!(
                operator = %ctx.operator_id,
                reason = %ctx.reason,
                consumer_id,
                pending_events = consumer.pending_events,
                "outbox consumer unregistered"
            );
            println!(
                "{}",
                serde_json::to_string_pretty(&serde_json::json!({
                    "unregistered": consumer,
                    "operator": ctx.operator_id,
                    "reason": ctx.reason,
                }))?
            );
        }
        Commands::SweepFailures { limit } => {
            let failures = econ.sweeper().failures(limit).await?;
            println!("{}", serde_json::to_string_pretty(&failures)?);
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
