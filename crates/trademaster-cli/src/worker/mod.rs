//! `trademaster-cli worker`: runs the background jobs of a deployment until told to stop.
//!
//! Every job has its own loop, so a slow or failing one does not delay the others. Any number
//! of workers may run against one database: the jobs coordinate through row locks and
//! advisory locks, and each step commits on its own, so a killed worker loses nothing.

mod http;
mod state;

use crate::risk_config::RiskConfigArg;
use anyhow::{Context, Result, bail};
use clap::{Args, ValueEnum};
use rand::Rng;
use state::{Job, State};
use std::convert::Infallible;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio::task::JoinSet;
use trademaster_domain::EconomyError;
use trademaster_pg::{PgConfig, PgEconomy};
use trademaster_risk::{ContextTags, RiskEngine};

const FIRST_BACKOFF: Duration = Duration::from_millis(500);
const PROBE_TIMEOUT: Duration = Duration::from_secs(5);
/// Longest pause before a job notices that the schema became current.
const SCHEMA_WAIT: Duration = Duration::from_millis(500);

/// How logs are written to stderr.
#[derive(Debug, Clone, Copy, ValueEnum)]
pub(crate) enum LogFormat {
    Text,
    Json,
}

/// Options of `worker`. Durations are written like `500ms`, `10s`, `5m` or `1h`.
#[derive(Debug, Args)]
pub(crate) struct WorkerArgs {
    /// Pause between sweeps of each kind (trades, auctions, payouts, locks) when idle.
    #[arg(long, default_value = "10s", value_parser = parse_duration)]
    sweep_interval: Duration,
    /// Pause between runs of singleton maintenance.
    #[arg(long, default_value = "5m", value_parser = parse_duration)]
    maintenance_interval: Duration,
    /// Pause between risk polls when no backlog remains.
    #[arg(long, default_value = "2s", value_parser = parse_duration)]
    risk_interval: Duration,
    /// Pause between price baseline refreshes.
    #[arg(long, default_value = "1h", value_parser = parse_duration)]
    baseline_interval: Duration,
    /// Pause between database health probes, which also refresh the metrics.
    #[arg(long, default_value = "10s", value_parser = parse_duration)]
    probe_interval: Duration,
    /// Rows one sweep completes before it is run again.
    #[arg(long, default_value_t = 100, value_parser = clap::value_parser!(i64).range(1..=10_000))]
    batch_size: i64,
    /// Outbox events one risk poll reads.
    #[arg(long, default_value_t = 200, value_parser = clap::value_parser!(i64).range(1..=500))]
    risk_batch_size: i64,
    /// Risk consumer cursor ID; workers sharing it share the work.
    #[arg(long, default_value = "default")]
    consumer_id: String,
    #[command(flatten)]
    risk_config: RiskConfigArg,
    /// Run neither risk polling nor baseline refreshes. A risk consumer registered earlier
    /// keeps events from being pruned until it is unregistered.
    #[arg(long)]
    no_risk: bool,
    /// Longest pause between attempts of a failing job.
    #[arg(long, default_value = "30s", value_parser = parse_duration)]
    max_backoff: Duration,
    /// How long running jobs may take to finish after SIGTERM or SIGINT. Jobs still running
    /// then are abandoned and their open transactions roll back.
    #[arg(long, default_value = "20s", value_parser = parse_duration)]
    shutdown_timeout: Duration,
    /// `/livez` fails when a job has run, or been overdue, for longer than this.
    #[arg(long, default_value = "1h", value_parser = parse_duration)]
    stuck_after: Duration,
    /// Serve `/livez`, `/readyz` and `/metrics` on this address, for example `0.0.0.0:8080`.
    #[arg(long, env = "TRADEMASTER_HEALTH_ADDR")]
    health_addr: Option<SocketAddr>,
    /// Database connections of this worker.
    #[arg(long, default_value_t = 10, value_parser = clap::value_parser!(u32).range(2..=1_000))]
    max_connections: u32,
    /// Log format on stderr.
    #[arg(long, value_enum, default_value_t = LogFormat::Text, env = "TRADEMASTER_LOG_FORMAT")]
    pub(crate) log_format: LogFormat,
}

fn parse_duration(raw: &str) -> Result<Duration, String> {
    let unit_at = raw.find(|c: char| !c.is_ascii_digit()).unwrap_or(raw.len());
    let (number, unit) = raw.split_at(unit_at);
    let millis_per_unit = match unit {
        "ms" => 1,
        "s" => 1_000,
        "m" => 60_000,
        "h" => 3_600_000,
        _ => return Err("expected a number followed by ms, s, m or h".to_string()),
    };
    number
        .parse::<u64>()
        .ok()
        .and_then(|n| n.checked_mul(millis_per_unit))
        .filter(|&ms| (1..=7 * 24 * 3_600_000).contains(&ms))
        .map(Duration::from_millis)
        .ok_or_else(|| "expected between 1ms and 7 days".to_string())
}

/// `interval` varied by a fifth either way, so that replicas drift apart.
fn jittered(interval: Duration) -> Duration {
    interval.mul_f64(rand::rng().random_range(0.8..1.2))
}

/// Exponential backoff after `failures` failures in a row, capped at `max`.
fn backoff(failures: u32, max: Duration) -> Duration {
    let doubled = FIRST_BACKOFF.saturating_mul(1 << failures.saturating_sub(1).min(20));
    doubled
        .min(max)
        .mul_f64(rand::rng().random_range(0.5..=1.0))
}

/// Cloned into every job run.
#[derive(Clone)]
struct Runner {
    economy: PgEconomy,
    risk: RiskEngine,
    batch_size: i64,
    risk_batch_size: i64,
    consumer_id: Arc<str>,
}

/// What one successful run did.
struct Done {
    items: u64,
    /// Work is left, so the next run should not wait.
    more: bool,
}

impl Runner {
    async fn run(self, job: Job) -> Result<Done, EconomyError> {
        let sweeper = self.economy.sweeper();
        let batch = self.batch_size;
        let full = |items: u64| Done {
            items,
            more: items >= batch.unsigned_abs(),
        };
        let count = |n: usize| u64::try_from(n).unwrap_or(u64::MAX);
        Ok(match job {
            Job::Trades => full(count(sweeper.sweep_expired_trades(batch).await?)),
            Job::Auctions => full(count(sweeper.sweep_expired_auctions(batch).await?)),
            Job::Payouts => full(count(sweeper.sweep_due_auction_payouts(batch).await?)),
            Job::Locks => full(sweeper.sweep_expired_locks(batch).await?),
            Job::Maintenance => {
                let report = sweeper.maintain_singleton().await?;
                if !report.step_errors.is_empty() {
                    for failed in &report.step_errors {
                        tracing::warn!(step = %failed.step, error = %failed.error, "maintenance step failed");
                    }
                    return Err(EconomyError::Internal {
                        message: format!("{} maintenance step(s) failed", report.step_errors.len()),
                    });
                }
                Done {
                    items: report.idempotency_keys_pruned
                        + report.rejected_attempts_pruned
                        + report.outbox_events_pruned
                        + report.escrow_accounts_pruned
                        + report.sweep_failures_pruned
                        + report.used_tokens_pruned
                        + report.erasures_completed,
                    more: false,
                }
            }
            Job::Risk => {
                let poll = self
                    .risk
                    .poll_outbox_fallible(&self.consumer_id, self.risk_batch_size, |_, _| {
                        Ok::<_, Infallible>(ContextTags::default())
                    })
                    .await?;
                if let Some(error) = poll.interrupted_by {
                    return Err(error);
                }
                Done {
                    items: count(poll.evaluated),
                    more: count(poll.read) >= self.risk_batch_size.unsigned_abs(),
                }
            }
            Job::Baselines => Done {
                items: count(self.risk.refresh_baselines().await?),
                more: false,
            },
        })
    }
}

/// Sleeps for `delay`, returning `true` early when the worker is stopping.
async fn stop_during(stop: &mut watch::Receiver<bool>, delay: Duration) -> bool {
    tokio::select! {
        _ = stop.wait_for(|&stopping| stopping) => true,
        () = tokio::time::sleep(delay) => false,
    }
}

async fn job_loop(
    job: Job,
    interval: Duration,
    max_backoff: Duration,
    runner: Runner,
    state: Arc<State>,
    mut stop: watch::Receiver<bool>,
) {
    let spread = interval.min(Duration::from_secs(2));
    let mut delay = spread.mul_f64(rand::rng().random_range(0.0..1.0));
    let mut failures = 0u32;
    loop {
        state.sleeping(job, delay);
        if stop_during(&mut stop, delay).await {
            return;
        }
        if !state.schema_is_current() {
            delay = interval.min(SCHEMA_WAIT);
            continue;
        }
        state.started(job);
        // A run of its own, so that a panic fails this run instead of ending the loop.
        let mut run = JoinSet::new();
        run.spawn(runner.clone().run(job));
        let outcome = match run.join_next().await {
            Some(Ok(outcome)) => outcome,
            _ => Err(EconomyError::Internal {
                message: "the job panicked".to_string(),
            }),
        };
        match outcome {
            Ok(done) => {
                if failures > 0 {
                    tracing::info!(job = job.name(), "job recovered");
                }
                failures = 0;
                state.finished(job, done.items, true);
                if done.items > 0 {
                    tracing::debug!(job = job.name(), items = done.items, "job did work");
                }
                delay = if done.more {
                    Duration::ZERO
                } else {
                    jittered(interval)
                };
            }
            Err(error) => {
                failures = failures.saturating_add(1);
                state.finished(job, 0, false);
                delay = backoff(failures, max_backoff);
                tracing::warn!(
                    job = job.name(),
                    %error,
                    failures,
                    retry_in_ms = u64::try_from(delay.as_millis()).unwrap_or(u64::MAX),
                    "job failed"
                );
            }
        }
    }
}

/// Keeps readiness and the database figures current.
async fn probe_loop(
    economy: PgEconomy,
    state: Arc<State>,
    interval: Duration,
    mut stop: watch::Receiver<bool>,
) {
    let mut last_problem = None;
    loop {
        match tokio::time::timeout(PROBE_TIMEOUT, economy.schema_version()).await {
            Ok(Ok(version)) => state.probed(version),
            Ok(Err(error)) => {
                tracing::warn!(%error, "database probe failed");
                state.database_down();
            }
            Err(_) => {
                tracing::warn!("database probe timed out");
                state.database_down();
            }
        }
        let problem = state.not_ready();
        if problem != last_problem {
            match problem {
                Some(why) => tracing::warn!(why, "not ready"),
                None => tracing::info!("ready"),
            }
            last_problem = problem;
        }
        if state.schema_is_current() && problem.is_none() {
            match tokio::time::timeout(PROBE_TIMEOUT, economy.operational_stats()).await {
                Ok(Ok(stats)) => state.set_stats(stats),
                Ok(Err(error)) => tracing::warn!(%error, "could not read database figures"),
                Err(_) => tracing::warn!("reading database figures timed out"),
            }
        }
        // Until the database answers with the right schema, jobs wait: look again soon.
        let wait = if problem.is_some() {
            interval.min(Duration::from_secs(1))
        } else {
            interval
        };
        if stop_during(&mut stop, jittered(wait)).await {
            return;
        }
    }
}

/// Connects, trying again while the database cannot be reached. `None` when told to stop.
async fn connect(
    url: &str,
    config: &PgConfig,
    max_backoff: Duration,
    stop: &mut watch::Receiver<bool>,
) -> Result<Option<PgEconomy>> {
    let mut failures = 0u32;
    loop {
        let attempt = tokio::select! {
            _ = stop.wait_for(|&stopping| stopping) => return Ok(None),
            attempt = PgEconomy::connect(url, config.clone()) => attempt,
        };
        match attempt {
            Ok(economy) => return Ok(Some(economy)),
            Err(error @ EconomyError::InvalidInput { .. }) => {
                return Err(error).context("invalid configuration");
            }
            Err(error) => {
                failures = failures.saturating_add(1);
                let delay = backoff(failures, max_backoff);
                tracing::warn!(%error, failures, "cannot connect to PostgreSQL yet");
                if stop_during(stop, delay).await {
                    return Ok(None);
                }
            }
        }
    }
}

/// Turns SIGTERM and SIGINT into `stop`. Signals are caught from the moment this returns.
#[cfg(unix)]
fn watch_signals() -> Result<watch::Receiver<bool>> {
    use tokio::signal::unix::{SignalKind, signal};
    let mut terminate = signal(SignalKind::terminate())?;
    let mut interrupt = signal(SignalKind::interrupt())?;
    let (send, stop) = watch::channel(false);
    tokio::spawn(async move {
        tokio::select! {
            _ = terminate.recv() => {}
            _ = interrupt.recv() => {}
        }
        tracing::info!("stopping");
        let _ = send.send(true);
    });
    Ok(stop)
}

#[cfg(not(unix))]
fn watch_signals() -> Result<watch::Receiver<bool>> {
    let (send, stop) = watch::channel(false);
    tokio::spawn(async move {
        if tokio::signal::ctrl_c().await.is_ok() {
            tracing::info!("stopping");
            let _ = send.send(true);
        }
    });
    Ok(stop)
}

/// Runs the worker until SIGTERM or SIGINT.
pub(crate) async fn run(database_url: &str, schema: String, args: WorkerArgs) -> Result<()> {
    let mut stop = watch_signals().context("cannot listen for signals")?;

    let mut jobs = vec![
        (Job::Trades, args.sweep_interval),
        (Job::Auctions, args.sweep_interval),
        (Job::Payouts, args.sweep_interval),
        (Job::Locks, args.sweep_interval),
        (Job::Maintenance, args.maintenance_interval),
    ];
    let risk_config = if args.no_risk {
        tracing::info!("risk polling and baseline refreshes are off (--no-risk)");
        None
    } else {
        jobs.push((Job::Risk, args.risk_interval));
        jobs.push((Job::Baselines, args.baseline_interval));
        let loaded = args.risk_config.load()?;
        if loaded.is_none() {
            tracing::warn!("using the default risk thresholds (no --risk-config)");
        }
        loaded
    };
    if args.consumer_id.is_empty() || args.consumer_id.len() > 123 {
        bail!("--consumer-id must be 1 to 123 bytes");
    }

    let kinds: Vec<Job> = jobs.iter().map(|&(job, _)| job).collect();
    let state = Arc::new(State::new(
        &kinds,
        args.stuck_after,
        args.probe_interval.saturating_mul(3) + PROBE_TIMEOUT,
    ));
    // Listening before connecting, so that probes are answered while the database is away.
    let server = match args.health_addr {
        Some(address) => {
            let listener = TcpListener::bind(address)
                .await
                .with_context(|| format!("cannot listen on {address}"))?;
            tracing::info!(%address, "health endpoint listening");
            Some(tokio::spawn(http::serve(listener, Arc::clone(&state))))
        }
        None => None,
    };

    let config = PgConfig {
        max_connections: args.max_connections,
        ..PgConfig::with_schema(schema)
    };
    let Some(economy) = connect(database_url, &config, args.max_backoff, &mut stop).await? else {
        return Ok(());
    };
    tracing::info!(jobs = kinds.len(), "worker started");

    let runner = Runner {
        economy: economy.clone(),
        risk: RiskEngine::new(economy.clone(), risk_config.unwrap_or_default()),
        batch_size: args.batch_size,
        risk_batch_size: args.risk_batch_size,
        consumer_id: args.consumer_id.into(),
    };
    let mut tasks = JoinSet::new();
    tasks.spawn(probe_loop(
        economy.clone(),
        Arc::clone(&state),
        args.probe_interval,
        stop.clone(),
    ));
    for (job, interval) in jobs {
        tasks.spawn(job_loop(
            job,
            interval,
            args.max_backoff,
            runner.clone(),
            Arc::clone(&state),
            stop.clone(),
        ));
    }

    let _ = stop.wait_for(|&stopping| stopping).await;
    let drain = async { while tasks.join_next().await.is_some() {} };
    if tokio::time::timeout(args.shutdown_timeout, drain)
        .await
        .is_err()
    {
        tracing::warn!("jobs did not finish in time; their open transactions roll back");
        tasks.shutdown().await;
    }
    let _ = tokio::time::timeout(Duration::from_secs(2), economy.pool().close()).await;
    if let Some(server) = server {
        server.abort();
    }
    tracing::info!("worker stopped");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{backoff, jittered, parse_duration};
    use std::time::Duration;

    #[test]
    fn durations_need_a_unit_and_a_sane_size() {
        assert_eq!(parse_duration("500ms"), Ok(Duration::from_millis(500)));
        assert_eq!(parse_duration("2m"), Ok(Duration::from_secs(120)));
        for bad in ["", "5", "0s", "-1s", "1d", "8760h", "99999999999999999999s"] {
            assert!(parse_duration(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn backoff_grows_to_the_cap_and_jitter_stays_near_the_interval() {
        let cap = Duration::from_secs(30);
        assert!(backoff(1, cap) <= Duration::from_millis(500));
        assert!(backoff(5, cap) >= Duration::from_secs(4));
        for failures in [10, 1_000, u32::MAX] {
            let delay = backoff(failures, cap);
            assert!(delay >= cap / 2 && delay <= cap, "{delay:?}");
        }
        for _ in 0..100 {
            let delay = jittered(Duration::from_secs(10));
            assert!(delay >= Duration::from_secs(8) && delay <= Duration::from_secs(12));
        }
    }
}
