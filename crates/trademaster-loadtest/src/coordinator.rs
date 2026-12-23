//! Seeds the economy, runs the pods, breaks things on schedule, and audits the result.

use crate::audit::{self, Model};
use crate::database::{Counters, Observer, Statement, TableSize};
use crate::ops::{Op, bag, gold, realm};
use crate::pod::{Scenario, Workload, player, unix_ms};
use crate::proxy::{self, Proxy};
use crate::report::{Collector, Numbers};
use anyhow::{Context, Result, bail, ensure};
use chrono::{TimeDelta, Utc};
use clap::Args;
use rand::Rng;
use serde::Serialize;
use serde_json::json;
use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::future::Future;
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, Command, Stdio};
use std::str::FromStr;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::{Semaphore, mpsc};
use trademaster_domain::{
    AccountId, AdminContext, BindingPolicy, CurrencyBucket, IdempotencyKey, InstanceId, OperatorId,
    TemplateId,
};
use trademaster_pg::{PgConfig, PgEconomy, stmt};
use uuid::Uuid;

/// Swords every player starts with.
pub const SWORDS: usize = 3;
/// Ore every player starts with.
pub const ORE: i64 = 1_000_000;
/// Listings that draw half of all bids in the mixed scenario.
const HOT_LISTINGS: usize = 5;
/// How long a pod may take to answer a command.
const POD_PATIENCE: Duration = Duration::from_secs(180);

/// Something to break.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Fault {
    /// SIGKILL a random pod and start another one for its players.
    KillPod,
    /// Replace every pod, one after the other, the way a rolling deployment does.
    Rolling,
    /// Close every database connection in the middle of whatever it is doing.
    Cut,
    /// Let every database connection go silent without closing it.
    Silence,
    /// `pg_terminate_backend` on every connection.
    Terminate,
    /// `docker restart` the database.
    RestartDb,
    /// `docker kill` (SIGKILL) and start the database, which then recovers from its log.
    KillDb,
}

const FAULTS: [(&str, Fault); 7] = [
    ("kill-pod", Fault::KillPod),
    ("rolling", Fault::Rolling),
    ("cut", Fault::Cut),
    ("silence", Fault::Silence),
    ("terminate", Fault::Terminate),
    ("restart-db", Fault::RestartDb),
    ("kill-db", Fault::KillDb),
];

impl Fault {
    fn name(self) -> &'static str {
        FAULTS
            .iter()
            .find(|(_, f)| *f == self)
            .map_or("unknown", |(name, _)| name)
    }
}

fn parse_fault(text: &str) -> std::result::Result<(Fault, u64), String> {
    let (name, every) = text.split_once('=').ok_or("expected FAULT=SECONDS")?;
    let fault = FAULTS
        .iter()
        .find(|(n, _)| *n == name)
        .map(|(_, f)| *f)
        .ok_or_else(|| {
            let names: Vec<&str> = FAULTS.iter().map(|(n, _)| *n).collect();
            format!("unknown fault, use one of {}", names.join(", "))
        })?;
    match u64::from_str(every) {
        Ok(secs) if secs > 0 => Ok((fault, secs)),
        _ => Err("the interval must be a positive number of seconds".to_string()),
    }
}

/// Arguments of a run.
#[derive(Debug, Clone, Args)]
pub struct RunArgs {
    /// Database to test against. A schema of its own is created and dropped again.
    #[arg(long, env = "DATABASE_URL", hide_env_values = true)]
    database_url: String,
    /// Number of game server processes.
    #[arg(long, default_value_t = 4)]
    pods: usize,
    /// Measured time in seconds.
    #[arg(long, default_value_t = 60)]
    secs: u64,
    /// Time before measuring starts, in seconds.
    #[arg(long, default_value_t = 10)]
    warmup_secs: u64,
    #[command(flatten)]
    workload: Workload,
    /// Break something at an interval, `FAULT=SECONDS`: kill-pod, rolling, cut, silence,
    /// terminate, restart-db, or kill-db. May be repeated.
    #[arg(long = "chaos", value_parser = parse_fault)]
    chaos: Vec<(Fault, u64)>,
    /// Docker container of the database, for restart-db and kill-db.
    #[arg(long)]
    db_container: Option<String>,
    /// Fail when the 99th percentile over all calls is above this many milliseconds.
    #[arg(long)]
    max_p99_ms: Option<f64>,
    /// Write all results to this file as JSON.
    #[arg(long)]
    json: Option<PathBuf>,
    /// Append memory of the pods and sizes of tables to this file as CSV every 10 seconds.
    #[arg(long)]
    samples: Option<PathBuf>,
    /// Directory for the journals; a temporary one by default, removed after a clean run.
    #[arg(long)]
    journal_dir: Option<PathBuf>,
    /// Keep the schema.
    #[arg(long)]
    keep: bool,
}

struct PodProcess {
    slot: usize,
    child: Child,
    stdin: ChildStdin,
    lines: mpsc::UnboundedReceiver<String>,
}

impl PodProcess {
    fn order(&mut self, command: &str) -> Result<()> {
        writeln!(self.stdin, "{command}")
            .and_then(|()| self.stdin.flush())
            .with_context(|| format!("pod {} is gone", self.slot))
    }

    async fn expect(&mut self, wanted: &str) -> Result<()> {
        let line = tokio::time::timeout(POD_PATIENCE, self.lines.recv())
            .await
            .with_context(|| format!("pod {} did not say `{wanted}` in time", self.slot))?;
        ensure!(
            line.as_deref() == Some(wanted),
            "pod {} said {line:?} instead of `{wanted}`",
            self.slot
        );
        Ok(())
    }

    async fn stop(mut self) -> Result<()> {
        self.order("stop")?;
        self.expect("stopped").await?;
        let status = self.child.wait()?;
        ensure!(status.success(), "pod {} ended with {status}", self.slot);
        Ok(())
    }

    fn resident_kib(&self) -> u64 {
        std::fs::read_to_string(format!("/proc/{}/status", self.child.id()))
            .ok()
            .and_then(|status| {
                let line = status.lines().find(|l| l.starts_with("VmRSS:"))?;
                line.split_whitespace().nth(1)?.parse().ok()
            })
            .unwrap_or(0)
    }
}

impl Drop for PodProcess {
    fn drop(&mut self) {
        // Already ended after a normal stop.
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

struct Fleet {
    pods: Vec<PodProcess>,
    generations: Vec<u32>,
    args: Vec<String>,
    url: String,
}

impl Fleet {
    /// Starts a process for `slot` and waits until it has connected and migrated.
    async fn launch(&mut self, slot: usize) -> Result<PodProcess> {
        let generation = self.generations[slot];
        self.generations[slot] += 1;
        let mut child = Command::new(std::env::current_exe()?)
            .arg("pod")
            .args(&self.args)
            .arg(format!("--slot={slot}"))
            .arg(format!("--generation={generation}"))
            // Not an argument: those are visible to every user of the machine.
            .env("TM_LOADTEST_DATABASE_URL", &self.url)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()?;
        let stdin = child.stdin.take().context("no stdin")?;
        let stdout = child.stdout.take().context("no stdout")?;
        let (send, lines) = mpsc::unbounded_channel();
        std::thread::spawn(move || {
            for line in BufReader::new(stdout).lines().map_while(Result::ok) {
                if send.send(line).is_err() {
                    break;
                }
            }
        });
        let mut pod = PodProcess {
            slot,
            child,
            stdin,
            lines,
        };
        pod.expect("ready").await?;
        Ok(pod)
    }

    async fn start(&mut self, slot: usize) -> Result<PodProcess> {
        let mut pod = self.launch(slot).await?;
        pod.order("go")?;
        pod.expect("serving").await?;
        Ok(pod)
    }

    async fn kill_one(&mut self) -> Result<()> {
        let slot = rand::rng().random_range(0..self.pods.len());
        self.pods[slot].child.kill()?;
        self.pods[slot].child.wait()?;
        self.pods[slot] = self.start(slot).await?;
        Ok(())
    }

    async fn replace_all(&mut self) -> Result<()> {
        for slot in 0..self.pods.len() {
            let mut fresh = self.launch(slot).await?;
            let old = &mut self.pods[slot];
            old.order("stop")?;
            old.expect("stopped").await?;
            fresh.order("go")?;
            fresh.expect("serving").await?;
            self.pods[slot] = fresh;
        }
        Ok(())
    }

    fn check_alive(&mut self) -> Result<()> {
        for pod in &mut self.pods {
            if let Some(status) = pod.child.try_wait()? {
                bail!("pod {} ended by itself with {status}", pod.slot);
            }
        }
        Ok(())
    }
}

async fn docker(args: Vec<String>) -> Result<()> {
    let output = tokio::task::spawn_blocking(move || Command::new("docker").args(args).output())
        .await?
        .context("cannot run docker")?;
    ensure!(
        output.status.success(),
        "docker failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    Ok(())
}

/// Repeats a seeding step until it succeeds, always with the same key.
async fn insist<T, F>(mut call: impl FnMut(IdempotencyKey) -> F) -> Result<(String, T)>
where
    F: Future<Output = trademaster_domain::Result<T>>,
{
    let name = Uuid::new_v4().to_string();
    let key = IdempotencyKey::new(&name)?;
    loop {
        match call(key.clone()).await {
            Ok(value) => return Ok((name, value)),
            Err(err) if err.is_retryable() => tokio::time::sleep(Duration::from_millis(50)).await,
            Err(err) => return Err(err.into()),
        }
    }
}

/// Hands out what players start with and remembers it for the audit.
struct Seeder {
    econ: PgEconomy,
    model: Mutex<Model>,
    permits: Semaphore,
}

impl Seeder {
    fn model(&self) -> std::sync::MutexGuard<'_, Model> {
        self.model
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn admin() -> Result<AdminContext> {
        Ok(AdminContext::new(OperatorId::new("loadtest")?, "seed")?)
    }

    async fn grant(&self, who: &str, bucket: CurrencyBucket, amount: i64) -> Result<()> {
        let (ctx, realm, account, gold) = (Self::admin()?, realm()?, AccountId::new(who)?, gold()?);
        let (key, _) = insist(|key| {
            let (ctx, realm, account, gold) = (&ctx, &realm, &account, &gold);
            async move {
                self.econ
                    .admin()
                    .grant_currency(ctx, realm, account, None, gold, bucket, None, amount, &key)
                    .await
            }
        })
        .await?;
        let mut model = self.model();
        model.seed_gold(who, amount);
        model.seeded(key);
        Ok(())
    }

    async fn mint(&self, who: &str, template: &str, quantity: i64) -> Result<InstanceId> {
        let (ctx, realm, account, bag) = (Self::admin()?, realm()?, AccountId::new(who)?, bag()?);
        let template_id = TemplateId::new(template)?;
        let (key, item) = insist(|key| {
            let (ctx, realm, account, bag) = (&ctx, &realm, &account, &bag);
            let template_id = &template_id;
            async move {
                self.econ
                    .admin()
                    .mint_item(
                        ctx,
                        realm,
                        template_id,
                        account,
                        None,
                        bag,
                        quantity,
                        BindingPolicy::Unbound,
                        json!({}),
                        &key,
                    )
                    .await
            }
        })
        .await?;
        let mut model = self.model();
        if template == "ore" {
            model.seed_ore(who, item.instance_id, quantity);
        } else {
            model.seed_sword(who, item.instance_id);
        }
        model.seeded(key);
        Ok(item.instance_id)
    }

    async fn equip(self: Arc<Self>, who: String, scenario: Scenario) -> Result<()> {
        let _permit = self.permits.acquire().await?;
        self.grant(&who, CurrencyBucket::Free, 1_000_000).await?;
        self.grant(&who, CurrencyBucket::Paid, 100_000).await?;
        if scenario == Scenario::Mixed {
            self.mint(&who, "ore", ORE).await?;
            for _ in 0..SWORDS {
                self.mint(&who, "sword", 1).await?;
            }
        }
        Ok(())
    }

    async fn post_hot(&self, lifetime: TimeDelta) -> Result<()> {
        let item = self.mint("auctioneer", "sword", 1).await?;
        let op = Op::Post {
            who: "auctioneer".to_string(),
            item,
            start: 1,
            buyout: None,
            deposit: 0,
            expires_at: Utc::now() + lifetime,
        };
        let (key, answer) = insist(|key| {
            let op = &op;
            async move { op.call(&self.econ, &key).await }
        })
        .await?;
        self.model().confirm(key, op, &answer);
        Ok(())
    }
}

async fn seed(econ: &PgEconomy, args: &RunArgs) -> Result<Model> {
    seed_players(econ, args.workload.players, args.workload.scenario).await
}

/// Gives `players` players money, ore, and swords, and posts the listings everyone wants.
pub async fn seed_players(econ: &PgEconomy, players: usize, scenario: Scenario) -> Result<Model> {
    let seeder = Arc::new(Seeder {
        econ: econ.clone(),
        model: Mutex::default(),
        permits: Semaphore::new(32),
    });
    let mut tasks = tokio::task::JoinSet::new();
    for index in 0..players {
        tasks.spawn(seeder.clone().equip(player(index), scenario));
    }
    while let Some(done) = tasks.join_next().await {
        done??;
    }
    let hot = match scenario {
        Scenario::Mixed => HOT_LISTINGS,
        Scenario::HotBid => 1,
        Scenario::PayOne | Scenario::Pay => 0,
    };
    // Still open when the run ends; the audit then lets them run out.
    let lifetime = TimeDelta::hours(20);
    for _ in 0..hot {
        seeder.post_hot(lifetime).await?;
    }
    let model = std::mem::take(&mut *seeder.model());
    Ok(model)
}

fn load_average() -> f64 {
    std::fs::read_to_string("/proc/loadavg")
        .ok()
        .and_then(|text| text.split(' ').next()?.parse().ok())
        .unwrap_or(-1.0)
}

/// Adds up `pg_stat_activity` samples until aborted.
async fn watch_activity(observer: Arc<Observer>, seen: Arc<Mutex<(u64, BTreeMap<String, i64>)>>) {
    loop {
        tokio::time::sleep(Duration::from_millis(200)).await;
        if let Ok(rows) = observer.activity().await {
            let mut seen = seen
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            seen.0 += 1;
            for (what, n) in rows {
                *seen.1.entry(what).or_default() += n;
            }
        }
    }
}

#[derive(Serialize)]
struct Results {
    machine: String,
    postgres: BTreeMap<String, String>,
    workload: String,
    load_average: (f64, f64),
    numbers: Numbers,
    faults: BTreeMap<String, u32>,
    commits_per_second: f64,
    wal_kib_per_write: f64,
    /// Flushes of the write-ahead log per second, and their average duration in milliseconds.
    /// Every change waits for one, so this is the disk's share in the latencies.
    wal_flushes: (f64, f64),
    deadlocks: i64,
    statements: Option<(i64, Vec<Statement>)>,
    /// Average number of connections in each state.
    activity: BTreeMap<String, f64>,
    tables: Vec<TableSize>,
    /// Events waiting for the risk consumer when the run ended.
    risk_backlog: i64,
    problems: Vec<String>,
}

/// Processor of this machine, for reports.
pub fn machine() -> String {
    let cpuinfo = std::fs::read_to_string("/proc/cpuinfo").unwrap_or_default();
    let model = cpuinfo
        .lines()
        .find_map(|l| l.strip_prefix("model name")?.split_once(": "))
        .map_or("unknown CPU", |(_, name)| name);
    let threads = std::thread::available_parallelism().map_or(0, usize::from);
    format!("{model}, {threads} threads, shared by pods and database")
}

/// Runs the whole test. Fails when anything was lost, duplicated, or unexpected.
pub async fn run(args: RunArgs) -> Result<()> {
    ensure!(args.pods > 0, "at least one pod is needed");
    ensure!(
        args.workload.players >= args.pods * 2,
        "at least two players per pod are needed"
    );
    let wants_docker = args
        .chaos
        .iter()
        .any(|(f, _)| matches!(f, Fault::RestartDb | Fault::KillDb));
    ensure!(
        !wants_docker || args.db_container.is_some(),
        "restart-db and kill-db need --db-container"
    );
    let schema = format!("tm_load_{}", &Uuid::new_v4().simple().to_string()[..12]);
    let config = PgConfig {
        max_connections: 32,
        pgbouncer_transaction_pooling: !args.workload.direct,
        ..PgConfig::with_schema(&schema)
    };
    let econ = PgEconomy::connect(&args.database_url, config).await?;
    econ.migrate().await?;
    let dir = args
        .journal_dir
        .clone()
        .unwrap_or_else(|| std::env::temp_dir().join(&schema));
    std::fs::create_dir_all(&dir)?;
    ensure!(
        crate::journal::list(&dir, None)?.is_empty(),
        "{} holds journals of another run",
        dir.display()
    );

    let outcome = measure(&args, &econ, &schema, &dir).await;
    let clean = matches!(&outcome, Ok(results) if results.problems.is_empty());
    if clean && args.journal_dir.is_none() {
        std::fs::remove_dir_all(&dir)?;
    } else {
        eprintln!("journals: {}", dir.display());
    }
    if !args.keep {
        let drop = format!("DROP SCHEMA IF EXISTS {schema} CASCADE");
        let dropped = patiently(|| async { Ok(stmt::query(&drop).execute(econ.pool()).await?) });
        if let Err(err) = dropped.await {
            eprintln!("schema {schema} was not dropped: {err}");
        }
    }
    let results = outcome?;
    if let Some(path) = &args.json {
        std::fs::write(path, serde_json::to_string_pretty(&results)?)?;
    }
    ensure!(
        results.problems.is_empty(),
        "{} problems, see above",
        results.problems.len()
    );
    if let Some(limit) = args.max_p99_ms {
        let p99 = results.numbers.all.p99_ms;
        ensure!(p99 <= limit, "p99 is {p99:.1} ms, allowed are {limit} ms");
    }
    Ok(())
}

async fn measure(args: &RunArgs, econ: &PgEconomy, schema: &str, dir: &Path) -> Result<Results> {
    let started = Instant::now();
    let mut model = seed(econ, args).await.context("seeding")?;
    println!(
        "seeded {} players in {:.0} s",
        args.workload.players,
        started.elapsed().as_secs_f64()
    );
    let observer = Arc::new(Observer::connect(&args.database_url, schema).await?);

    let through_proxy = args
        .chaos
        .iter()
        .any(|(f, _)| matches!(f, Fault::Cut | Fault::Silence));
    let proxy = if through_proxy {
        Some(Proxy::start(proxy::upstream(&args.database_url)?).await?)
    } else {
        None
    };
    let mut pod_args = args.workload.to_args();
    pod_args.extend([
        format!("--schema={schema}"),
        format!("--journal-dir={}", dir.display()),
        format!("--slots={}", args.pods),
    ]);
    let mut fleet = Fleet {
        pods: Vec::new(),
        generations: vec![0; args.pods],
        args: pod_args,
        url: match &proxy {
            Some(proxy) => proxy.url_through(&args.database_url)?,
            None => args.database_url.clone(),
        },
    };
    for slot in 0..args.pods {
        let pod = fleet.start(slot).await?;
        fleet.pods.push(pod);
    }

    tokio::time::sleep(Duration::from_secs(args.warmup_secs)).await;
    observer.reset_statements().await?;
    let before = observer.counters().await?;
    let seen = Arc::new(Mutex::new((0, BTreeMap::new())));
    let watcher = tokio::spawn(watch_activity(observer.clone(), seen.clone()));
    let from_ms = unix_ms();
    let mut load = (load_average(), load_average());
    let mut faults: BTreeMap<String, u32> = BTreeMap::new();
    let begun = Instant::now();
    let length = Duration::from_secs(args.secs);
    let mut due: Vec<(Instant, Fault, Duration)> = args
        .chaos
        .iter()
        .map(|(fault, every)| {
            let every = Duration::from_secs(*every);
            (begun + every, *fault, every)
        })
        .collect();
    let mut next_sample = begun;
    while begun.elapsed() < length {
        tokio::time::sleep(Duration::from_millis(100)).await;
        fleet.check_alive()?;
        for (at, fault, every) in &mut due {
            if Instant::now() >= *at {
                inject(*fault, args, &mut fleet, proxy.as_ref(), &observer).await?;
                *faults.entry(fault.name().to_string()).or_default() += 1;
                *at = Instant::now() + *every;
            }
        }
        if Instant::now() >= next_sample {
            next_sample += Duration::from_secs(10);
            let now = load_average();
            load = (load.0.min(now), load.1.max(now));
            if let Some(path) = &args.samples {
                sample(path, begun.elapsed(), now, &fleet, &observer).await?;
            }
        }
    }
    let to_ms = unix_ms();
    watcher.abort();
    // The counters may be out of reach for a moment after a fault.
    let after = patiently(|| observer.counters()).await?;
    let statements = patiently(|| observer.statements()).await?;
    let tables = patiently(|| observer.sizes()).await?;
    let risk_backlog = patiently(|| observer.risk_backlog()).await?;
    for pod in fleet.pods.drain(..) {
        pod.stop().await?;
    }

    let mut collector = Collector::new(from_ms, to_ms);
    model.read_journals(dir, |op, entry| collector.add(op, entry))?;
    let numbers = collector.finish();
    let (confirmed, refused) = model.answered();
    let audit = audit::run(econ, model).await?;
    let mut problems = audit.problems;
    problems.extend(
        numbers
            .unexpected
            .iter()
            .map(|(what, n)| format!("{n}x unexpected answer: {what}")),
    );
    let (samples, states) = std::mem::take(
        &mut *seen
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner),
    );
    let results = summarize(
        args,
        &observer,
        numbers,
        before,
        after,
        statements,
        tables,
        risk_backlog,
        load,
        faults,
        samples,
        states,
        problems,
        from_ms,
        to_ms,
    )
    .await?;
    print!("{}", render(&results));
    println!(
        "audit: {confirmed} confirmed and {refused} refused calls, {} ledger entries: {}",
        audit.ledger_entries,
        if results.problems.is_empty() {
            "everything adds up"
        } else {
            "PROBLEMS"
        }
    );
    for problem in &results.problems {
        println!("  {problem}");
    }
    Ok(results)
}

/// Repeats a query that may hit a database that is still recovering.
async fn patiently<T, F: Future<Output = Result<T>>>(mut call: impl FnMut() -> F) -> Result<T> {
    let mut left = 60;
    loop {
        match call().await {
            Err(_) if left > 0 => {
                left -= 1;
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
            other => return other,
        }
    }
}

async fn inject(
    fault: Fault,
    args: &RunArgs,
    fleet: &mut Fleet,
    proxy: Option<&Proxy>,
    observer: &Observer,
) -> Result<()> {
    let started = Instant::now();
    let container = || args.db_container.clone().unwrap_or_default();
    match fault {
        Fault::KillPod => fleet.kill_one().await?,
        Fault::Rolling => fleet.replace_all().await?,
        Fault::Cut => proxy.context("no proxy")?.cut(),
        Fault::Silence => proxy.context("no proxy")?.silence(),
        Fault::Terminate => patiently(|| observer.terminate_others()).await?,
        Fault::RestartDb => docker(vec!["restart".to_string(), container()]).await?,
        Fault::KillDb => {
            docker(vec!["kill".to_string(), container()]).await?;
            docker(vec!["start".to_string(), container()]).await?;
        }
    }
    println!(
        "{} took {:.1} s",
        fault.name(),
        started.elapsed().as_secs_f64()
    );
    Ok(())
}

async fn sample(
    path: &Path,
    at: Duration,
    load: f64,
    fleet: &Fleet,
    observer: &Observer,
) -> Result<()> {
    let (Ok(tables), Ok(backlog)) = (observer.sizes().await, observer.risk_backlog().await) else {
        return Ok(());
    };
    let mut out = String::new();
    if !path.exists() {
        out.push_str("seconds,what,name,kib_or_value,live_rows,dead_rows\n");
    }
    let secs = at.as_secs();
    let _ = writeln!(out, "{secs},load,1min,{load},,");
    let _ = writeln!(out, "{secs},risk,backlog,{backlog},,");
    for pod in &fleet.pods {
        let _ = writeln!(out, "{secs},pod,{},{},,", pod.slot, pod.resident_kib());
    }
    for t in tables {
        let _ = writeln!(
            out,
            "{secs},table,{},{},{},{}",
            t.table,
            t.bytes / 1024,
            t.live,
            t.dead
        );
    }
    std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)?
        .write_all(out.as_bytes())?;
    Ok(())
}

#[allow(clippy::too_many_arguments, clippy::cast_precision_loss)]
async fn summarize(
    args: &RunArgs,
    observer: &Observer,
    numbers: Numbers,
    before: Counters,
    after: Counters,
    statements: Option<(i64, Vec<Statement>)>,
    tables: Vec<TableSize>,
    risk_backlog: i64,
    load_average: (f64, f64),
    faults: BTreeMap<String, u32>,
    samples: u64,
    states: BTreeMap<String, i64>,
    problems: Vec<String>,
    from_ms: u64,
    to_ms: u64,
) -> Result<Results> {
    let seconds = to_ms.saturating_sub(from_ms).max(1) as f64 / 1_000.0;
    let w = &args.workload;
    Ok(Results {
        machine: machine(),
        postgres: observer.settings().await?,
        workload: format!(
            "{} players on {} pods with {} connections each, {:?}, {}, prepared statements {}, \
             background jobs {}, {} s after {} s warm-up",
            w.players,
            args.pods,
            w.pool,
            w.scenario,
            match w.rate {
                Some(rate) => format!("open loop at {rate}/s"),
                None => format!("think time {}-{} ms", w.think_ms.0, w.think_ms.1),
            },
            if w.direct { "on" } else { "off" },
            if w.jobs { "on every pod" } else { "off" },
            args.secs,
            args.warmup_secs
        ),
        load_average,
        // A crash of the server resets its counters.
        commits_per_second: (after.commits - before.commits).max(0) as f64 / seconds,
        wal_kib_per_write: (after.wal_bytes - before.wal_bytes) as f64
            / 1024.0
            / numbers.writes.max(1) as f64,
        wal_flushes: (
            (after.flushes - before.flushes).max(0) as f64 / seconds,
            (after.flush_ms - before.flush_ms).max(0.0)
                / (after.flushes - before.flushes).max(1) as f64,
        ),
        deadlocks: (after.deadlocks - before.deadlocks).max(0),
        numbers,
        faults,
        statements,
        activity: states
            .into_iter()
            .map(|(what, n)| (what, n as f64 / samples.max(1) as f64))
            .collect(),
        tables,
        risk_backlog,
        problems,
    })
}

#[allow(clippy::cast_precision_loss)]
fn render(r: &Results) -> String {
    let mut out = String::new();
    let _ = writeln!(out, "\nmachine: {}", r.machine);
    let settings: Vec<String> = r.postgres.iter().map(|(k, v)| format!("{k}={v}")).collect();
    let _ = writeln!(out, "postgres: {}", settings.join(" "));
    let _ = writeln!(out, "workload: {}", r.workload);
    let _ = writeln!(
        out,
        "load average during the run: {:.0} to {:.0}",
        r.load_average.0, r.load_average.1
    );
    if !r.faults.is_empty() {
        let _ = writeln!(out, "faults: {:?}", r.faults);
    }
    out.push_str(&r.numbers.render());
    let _ = writeln!(
        out,
        "{:.0} commits/s, {:.1} KiB of log per change, {:.0} log flushes/s of {:.1} ms on average, \
         {} deadlocks",
        r.commits_per_second, r.wal_kib_per_write, r.wal_flushes.0, r.wal_flushes.1, r.deadlocks
    );
    if let Some((total, top)) = &r.statements {
        let _ = writeln!(
            out,
            "\n{:.1} statements per call\n{:>10}{:>11}{:>9}  statement",
            *total as f64 / r.numbers.all.count.max(1) as f64,
            "calls",
            "total ms",
            "mean ms"
        );
        for s in top {
            let _ = writeln!(
                out,
                "{:>10}{:>11.0}{:>9.3}  {}",
                s.calls, s.total_ms, s.mean_ms, s.query
            );
        }
    }
    let mut states: Vec<_> = r.activity.iter().collect();
    states.sort_by(|a, b| b.1.total_cmp(a.1));
    let _ = writeln!(out, "\nconnections on average:");
    for (what, n) in states.iter().take(10) {
        let _ = writeln!(out, "{n:>8.1}  {what}");
    }
    if r.numbers.jobs.iter().any(|job| job.op == "risk poll") {
        let _ = writeln!(
            out,
            "\n{} events waiting for the risk consumer at the end",
            r.risk_backlog
        );
    }
    let _ = writeln!(out, "\nlargest tables:");
    for t in r.tables.iter().take(8) {
        let _ = writeln!(
            out,
            "{:>8.1} MiB  {} ({} live, {} dead rows)",
            t.bytes as f64 / 1_048_576.0,
            t.table,
            t.live,
            t.dead
        );
    }
    out
}
