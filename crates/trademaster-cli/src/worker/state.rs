//! What the worker's jobs report, and how that reads as health and Prometheus metrics.

use std::fmt::Write as _;
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use trademaster_pg::health::{OperationalStats, latest_schema_version};

/// A job the worker schedules.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Job {
    Trades,
    Auctions,
    Payouts,
    Locks,
    Maintenance,
    Risk,
    Baselines,
}

impl Job {
    pub(crate) const fn name(self) -> &'static str {
        match self {
            Self::Trades => "sweep_trades",
            Self::Auctions => "sweep_auctions",
            Self::Payouts => "sweep_payouts",
            Self::Locks => "sweep_locks",
            Self::Maintenance => "maintenance",
            Self::Risk => "risk_poll",
            Self::Baselines => "refresh_baselines",
        }
    }
}

#[derive(Debug, Default)]
struct JobState {
    runs: u64,
    failures: u64,
    items: u64,
    last_success: Option<SystemTime>,
    running_since: Option<Instant>,
    next_due: Option<Instant>,
}

#[derive(Debug, Default)]
struct Inner {
    jobs: Vec<(Job, JobState)>,
    database_up: bool,
    /// Last schema version read; kept while the database cannot be reached.
    schema: Option<Option<i32>>,
    probed_at: Option<Instant>,
    stats: OperationalStats,
}

/// State shared by the job loops, the database probe and the HTTP endpoint.
#[derive(Debug)]
pub(crate) struct State {
    inner: Mutex<Inner>,
    /// A job running, or overdue, longer than this counts as stuck.
    stuck_after: Duration,
    /// A database probe older than this no longer proves readiness.
    probe_valid_for: Duration,
}

impl State {
    pub(crate) fn new(jobs: &[Job], stuck_after: Duration, probe_valid_for: Duration) -> Self {
        Self {
            inner: Mutex::new(Inner {
                jobs: jobs.iter().map(|&job| (job, JobState::default())).collect(),
                ..Inner::default()
            }),
            stuck_after,
            probe_valid_for,
        }
    }

    fn lock(&self) -> MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn update(&self, job: Job, change: impl FnOnce(&mut JobState)) {
        if let Some((_, state)) = self.lock().jobs.iter_mut().find(|(j, _)| *j == job) {
            change(state);
        }
    }

    pub(crate) fn started(&self, job: Job) {
        self.update(job, |s| {
            s.running_since = Some(Instant::now());
            s.next_due = None;
        });
    }

    pub(crate) fn finished(&self, job: Job, items: u64, succeeded: bool) {
        self.update(job, |s| {
            s.running_since = None;
            s.runs += 1;
            s.items += items;
            if succeeded {
                s.last_success = Some(SystemTime::now());
            } else {
                s.failures += 1;
            }
        });
    }

    pub(crate) fn sleeping(&self, job: Job, delay: Duration) {
        self.update(job, |s| s.next_due = Instant::now().checked_add(delay));
    }

    pub(crate) fn probed(&self, schema: Option<i32>) {
        let mut inner = self.lock();
        inner.database_up = true;
        inner.schema = Some(schema);
        inner.probed_at = Some(Instant::now());
    }

    pub(crate) fn database_down(&self) {
        self.lock().database_up = false;
    }

    pub(crate) fn set_stats(&self, stats: OperationalStats) {
        self.lock().stats = stats;
    }

    /// Whether jobs may run: the schema was seen to be the one this release was built for.
    /// An unreachable database does not stop them; they fail and back off by themselves.
    pub(crate) fn schema_is_current(&self) -> bool {
        self.lock().schema == Some(Some(latest_schema_version()))
    }

    /// A probe that hangs has not failed yet, so an old success does not count.
    fn database_answers(&self, inner: &Inner) -> bool {
        inner.database_up
            && inner
                .probed_at
                .is_some_and(|at| at.elapsed() <= self.probe_valid_for)
    }

    /// Why the worker is not ready, if it is not.
    pub(crate) fn not_ready(&self) -> Option<&'static str> {
        let inner = self.lock();
        if !self.database_answers(&inner) {
            return Some("database unreachable");
        }
        match inner.schema.flatten() {
            Some(v) if v == latest_schema_version() => None,
            Some(v) if v > latest_schema_version() => Some("schema is newer than this release"),
            _ => Some("schema needs migration"),
        }
    }

    /// Name of a job that stopped making progress.
    pub(crate) fn stuck_job(&self) -> Option<&'static str> {
        let now = Instant::now();
        let late = |since: Instant| now.saturating_duration_since(since) > self.stuck_after;
        self.lock()
            .jobs
            .iter()
            .find(|(_, s)| s.running_since.is_some_and(late) || s.next_due.is_some_and(late))
            .map(|(job, _)| job.name())
    }

    /// The metrics in Prometheus text format.
    pub(crate) fn metrics(&self) -> String {
        let inner = self.lock();
        let mut out = String::new();
        let per_job = |out: &mut String,
                       name: &str,
                       kind: &str,
                       help: &str,
                       value: &dyn Fn(&JobState) -> u64| {
            header(out, name, kind, help);
            for (job, state) in &inner.jobs {
                let _ = writeln!(out, "{name}{{job=\"{}\"}} {}", job.name(), value(state));
            }
        };
        per_job(
            &mut out,
            "trademaster_worker_job_runs_total",
            "counter",
            "Finished job runs.",
            &|s| s.runs,
        );
        per_job(
            &mut out,
            "trademaster_worker_job_failures_total",
            "counter",
            "Job runs that failed.",
            &|s| s.failures,
        );
        per_job(
            &mut out,
            "trademaster_worker_job_items_total",
            "counter",
            "Rows completed, events evaluated, rows pruned or baselines computed.",
            &|s| s.items,
        );
        per_job(
            &mut out,
            "trademaster_worker_job_last_success_timestamp_seconds",
            "gauge",
            "Unix time of the last successful run, 0 before the first.",
            &|s| {
                s.last_success
                    .and_then(|at| at.duration_since(UNIX_EPOCH).ok())
                    .map_or(0, |d| d.as_secs())
            },
        );
        let single = |out: &mut String, name: &str, help: &str, value: f64| {
            header(out, name, "gauge", help);
            let _ = writeln!(out, "{name} {value}");
        };
        single(
            &mut out,
            "trademaster_database_up",
            "1 when the database answered a recent probe.",
            f64::from(u8::from(self.database_answers(&inner))),
        );
        single(
            &mut out,
            "trademaster_schema_current",
            "1 when the schema is the version this release needs.",
            f64::from(u8::from(
                inner.schema == Some(Some(latest_schema_version())),
            )),
        );
        let stats = &inner.stats;
        single(
            &mut out,
            "trademaster_sweep_failures",
            "Rows the sweeps keep failing to complete.",
            stats.sweep_failures as f64,
        );
        single(
            &mut out,
            "trademaster_risk_dead_letters",
            "Unresolved risk dead letters.",
            stats.risk_dead_letters as f64,
        );
        single(
            &mut out,
            "trademaster_oldest_write_transaction_age_seconds",
            "Age of the oldest writing transaction on the server.",
            stats.oldest_write_transaction_secs,
        );
        for (name, help) in [
            (
                "trademaster_outbox_pending_events",
                "Events a consumer has not acknowledged (counted up to 100000).",
            ),
            (
                "trademaster_outbox_oldest_pending_age_seconds",
                "Age of the next event a consumer has to receive.",
            ),
        ] {
            header(&mut out, name, "gauge", help);
            for consumer in &stats.consumers {
                let value = if name.ends_with("events") {
                    consumer.pending_events as f64
                } else {
                    consumer.oldest_pending_secs
                };
                let _ = writeln!(
                    out,
                    "{name}{{consumer=\"{}\"}} {value}",
                    escape_label(&consumer.consumer_id)
                );
            }
        }
        out
    }
}

fn header(out: &mut String, name: &str, kind: &str, help: &str) {
    let _ = writeln!(out, "# HELP {name} {help}\n# TYPE {name} {kind}");
}

fn escape_label(raw: &str) -> String {
    raw.replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n")
}

#[cfg(test)]
mod tests {
    use super::{Job, State, escape_label};
    use std::time::Duration;

    #[test]
    fn a_job_that_runs_or_is_overdue_too_long_is_stuck() {
        let state = State::new(&[Job::Trades], Duration::ZERO, Duration::from_secs(1));
        assert_eq!(state.stuck_job(), None);
        state.started(Job::Trades);
        std::thread::sleep(Duration::from_millis(2));
        assert_eq!(state.stuck_job(), Some("sweep_trades"));
        state.finished(Job::Trades, 0, true);
        assert_eq!(state.stuck_job(), None);
        state.sleeping(Job::Trades, Duration::ZERO);
        std::thread::sleep(Duration::from_millis(2));
        assert_eq!(state.stuck_job(), Some("sweep_trades"));
    }

    #[test]
    fn label_values_cannot_break_out_of_their_quotes() {
        assert_eq!(escape_label("a\"b\\c\nd"), "a\\\"b\\\\c\\nd");
    }
}
