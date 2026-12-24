//! One simulated game server: a process with its own connection pool, its own players, and
//! every background job.

use crate::journal::{self, Entry, Journal, Outcome, Timing};
use crate::ops::{Answer, Op, realm};
use anyhow::{Context, Result, bail};
use chrono::Utc;
use clap::Args;
use rand::Rng;
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::future::Future;
use std::io::{BufRead, Write};
use std::path::PathBuf;
use std::pin::Pin;
use std::str::FromStr;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use trademaster_domain::{EconomyError, IdempotencyKey, InstanceId, ListingId, TradeId};
use trademaster_pg::{PgConfig, PgEconomy, stmt};
use trademaster_risk::{ContextTags, RiskConfig, RiskEngine};
use uuid::Uuid;

/// What the players do.
#[derive(Debug, Clone, Copy, PartialEq, Eq, clap::ValueEnum)]
pub enum Scenario {
    /// Reads, transfers, trades, auctions, and crafting; some listings draw most of the bids.
    Mixed,
    /// Everyone bids on one listing.
    HotBid,
    /// Everyone pays the same account.
    PayOne,
    /// Everyone pays a random other player. Shows the cost of one write without contention.
    Pay,
}

/// Settings the coordinator passes on to every pod.
#[derive(Debug, Clone, Args)]
pub struct Workload {
    /// Players online at the same time, over all pods.
    #[arg(long, default_value_t = 3_000)]
    pub players: usize,
    /// Pause of a player between two actions, `MIN:MAX` milliseconds.
    #[arg(long, default_value = "5000:10000", value_parser = parse_range)]
    pub think_ms: (u64, u64),
    /// Start this many actions per second over all pods whether or not earlier ones have
    /// finished, instead of waiting for each player. Latency counts from the planned start.
    #[arg(long)]
    pub rate: Option<f64>,
    /// What the players do.
    #[arg(long, value_enum, default_value_t = Scenario::Mixed)]
    pub scenario: Scenario,
    /// Database connections per pod.
    #[arg(long, default_value_t = 16)]
    pub pool: u32,
    /// Keep server-side prepared statements, for connections that do not go through a
    /// transaction pooler (`pgbouncer_transaction_pooling = false`).
    #[arg(long)]
    pub direct: bool,
    /// Run sweeps, maintenance, risk polling, and baselines on every pod.
    #[arg(long)]
    pub jobs: bool,
    /// Shortest and longest auction, `MIN:MAX` seconds.
    #[arg(long, default_value = "60:240", value_parser = parse_range)]
    pub auction_secs: (u64, u64),
}

impl Workload {
    /// Renders the settings as command line arguments.
    pub fn to_args(&self) -> Vec<String> {
        let mut args = vec![
            format!("--players={}", self.players),
            format!("--think-ms={}:{}", self.think_ms.0, self.think_ms.1),
            format!(
                "--scenario={}",
                match self.scenario {
                    Scenario::Mixed => "mixed",
                    Scenario::HotBid => "hot-bid",
                    Scenario::PayOne => "pay-one",
                    Scenario::Pay => "pay",
                }
            ),
            format!("--pool={}", self.pool),
            format!(
                "--auction-secs={}:{}",
                self.auction_secs.0, self.auction_secs.1
            ),
        ];
        if let Some(rate) = self.rate {
            args.push(format!("--rate={rate}"));
        }
        if self.direct {
            args.push("--direct".to_string());
        }
        if self.jobs {
            args.push("--jobs".to_string());
        }
        args
    }

    /// Engine settings under test: the defaults, except for the pool.
    pub fn config(&self, schema: &str) -> PgConfig {
        let mut config = PgConfig::with_schema(schema);
        config.max_connections = self.pool;
        config.pgbouncer_transaction_pooling = !self.direct;
        config
    }
}

fn parse_range(text: &str) -> std::result::Result<(u64, u64), String> {
    let (min, max) = text.split_once(':').ok_or("expected MIN:MAX")?;
    let min = u64::from_str(min).map_err(|e| e.to_string())?;
    let max = u64::from_str(max).map_err(|e| e.to_string())?;
    if min > max {
        return Err("MIN is larger than MAX".to_string());
    }
    Ok((min, max))
}

/// Arguments of one pod process.
#[derive(Debug, Clone, Args)]
pub struct PodArgs {
    #[arg(long, env = "TM_LOADTEST_DATABASE_URL", hide_env_values = true)]
    pub database_url: String,
    #[arg(long)]
    pub schema: String,
    #[arg(long)]
    pub journal_dir: PathBuf,
    /// Which share of the players this pod serves.
    #[arg(long)]
    pub slot: usize,
    #[arg(long)]
    pub slots: usize,
    /// How many processes served this slot before.
    #[arg(long)]
    pub generation: u32,
    /// Start without players and serve those named by later commands: `take N,N,..`,
    /// `drop N,N,..`, `adopt SLOT` (finish the open calls of a dead server), and
    /// `think MIN:MAX`. Each is answered with its first word when done.
    #[arg(long)]
    pub empty: bool,
    #[command(flatten)]
    pub workload: Workload,
}

/// Name of player `index`.
pub fn player(index: usize) -> String {
    format!("p{index}")
}

/// Unix time in milliseconds.
pub fn unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// What the pod believes about the world. Allowed to be out of date.
#[derive(Default)]
struct View {
    swords: HashMap<String, Vec<InstanceId>>,
    ore: HashMap<String, InstanceId>,
    own_listings: HashMap<ListingId, String>,
    market: VecDeque<(ListingId, i64, Option<i64>)>,
    hot: Vec<ListingId>,
}

struct Pod {
    args: PodArgs,
    econ: PgEconomy,
    journal: Journal,
    view: Mutex<View>,
    stopping: AtomicBool,
    /// Players served here, each with the switch that makes them leave.
    serving: Mutex<BTreeMap<usize, Arc<AtomicBool>>>,
    think_ms: (AtomicU64, AtomicU64),
}

/// Announces a state change to the coordinator.
fn tell(line: &str) -> Result<()> {
    let mut out = std::io::stdout().lock();
    writeln!(out, "{line}")?;
    out.flush()?;
    Ok(())
}

/// Runs a pod until the coordinator says stop or goes away.
pub async fn run(args: PodArgs) -> Result<()> {
    let econ = connect(&args).await?;
    // Every pod migrates at start-up, as game servers in a rolling deployment do.
    loop {
        match econ.migrate().await {
            Ok(()) => break,
            Err(err) if err.is_retryable() => tokio::time::sleep(Duration::from_millis(200)).await,
            Err(err) => return Err(err).context("migrate"),
        }
    }
    let (send, mut commands) = tokio::sync::mpsc::unbounded_channel();
    std::thread::spawn(move || {
        for line in std::io::stdin().lock().lines() {
            let Ok(line) = line else { break };
            if send.send(line).is_err() {
                break;
            }
        }
    });
    tell("ready")?;
    if commands.recv().await.as_deref() != Some("go") {
        return Ok(());
    }

    let orphans = journal::unanswered(&args.journal_dir, args.slot)?;
    let file = args
        .journal_dir
        .join(journal::file_name(args.slot, args.generation));
    let pod = Arc::new(Pod {
        journal: Journal::create(&file)?,
        econ,
        view: Mutex::default(),
        stopping: AtomicBool::new(false),
        serving: Mutex::default(),
        think_ms: (
            AtomicU64::new(args.workload.think_ms.0),
            AtomicU64::new(args.workload.think_ms.1),
        ),
        args,
    });
    let first = if pod.args.empty {
        Vec::new()
    } else {
        (pod.args.slot..pod.args.workload.players)
            .step_by(pod.args.slots)
            .collect()
    };
    let first = pod.enroll(first);

    // Players whose server died repeat what they had asked for, then play on.
    pod.clone().repeat_all(orphans).await?;
    pod.look_around().await?;
    tell("serving")?;

    let mut background = tokio::task::JoinSet::new();
    background.spawn(pod.clone().keep_looking());
    if pod.args.workload.jobs {
        pod.clone().spawn_jobs(&mut background);
    }
    let mut players = tokio::task::JoinSet::new();
    match pod.args.workload.rate {
        Some(rate) => {
            players.spawn(pod.clone().arrivals(rate));
        }
        None => {
            for (index, leave) in first {
                players.spawn(pod.clone().play(index, leave));
            }
        }
    }

    loop {
        tokio::select! {
            command = commands.recv() => match command.as_deref() {
                Some("stop") | None => break,
                Some(command) => pod.clone().obey(command, &mut players).await?,
            },
            Some(done) = background.join_next() => {
                done??;
                bail!("a background task ended early");
            }
            Some(done) = players.join_next() => {
                done??;
            }
        }
    }
    pod.stopping.store(true, Ordering::SeqCst);
    while let Some(done) = players.join_next().await {
        done??;
    }
    background.shutdown().await;
    pod.econ.pool().close().await;
    tell("stopped")
}

async fn connect(args: &PodArgs) -> Result<PgEconomy> {
    let mut config = args.workload.config(&args.schema);
    config.server_node_id = Some(format!("pod-{}-{}", args.slot, args.generation));
    loop {
        match PgEconomy::connect(&args.database_url, config.clone()).await {
            Ok(econ) => return Ok(econ),
            Err(err) if err.is_retryable() => tokio::time::sleep(Duration::from_millis(200)).await,
            Err(err) => return Err(err).context("connect"),
        }
    }
}

type Task = Pin<Box<dyn Future<Output = Result<()>> + Send>>;

/// A player with the switch that makes them leave.
type Seat = (usize, Arc<AtomicBool>);

fn parse_indexes(text: &str) -> Result<Vec<usize>> {
    text.split(',')
        .filter(|part| !part.is_empty())
        .map(|part| part.parse().context("bad player number"))
        .collect()
}

impl Pod {
    fn stopping(&self) -> bool {
        self.stopping.load(Ordering::SeqCst)
    }

    fn enroll(&self, players: Vec<usize>) -> Vec<Seat> {
        let mut serving = lock(&self.serving);
        players
            .into_iter()
            .map(|index| {
                let leave = Arc::new(AtomicBool::new(false));
                serving.insert(index, leave.clone());
                (index, leave)
            })
            .collect()
    }

    /// Carries out a command given while serving.
    async fn obey(
        self: Arc<Self>,
        command: &str,
        players: &mut tokio::task::JoinSet<Result<()>>,
    ) -> Result<()> {
        let (verb, rest) = command.split_once(' ').unwrap_or((command, ""));
        match verb {
            "take" => {
                let seats = self.enroll(parse_indexes(rest)?);
                self.look_around().await?;
                for (index, leave) in seats {
                    players.spawn(self.clone().play(index, leave));
                }
            }
            "drop" => {
                let mut serving = lock(&self.serving);
                for index in parse_indexes(rest)? {
                    if let Some(leave) = serving.remove(&index) {
                        leave.store(true, Ordering::SeqCst);
                    }
                }
            }
            "adopt" => {
                let slot = rest.parse().context("bad slot")?;
                let orphans = journal::unanswered(&self.args.journal_dir, slot)?;
                self.clone().repeat_all(orphans).await?;
            }
            "think" => {
                let (min, max) = parse_range(rest).map_err(anyhow::Error::msg)?;
                self.think_ms.0.store(min, Ordering::SeqCst);
                self.think_ms.1.store(max, Ordering::SeqCst);
            }
            _ => bail!("unknown command `{command}`"),
        }
        tell(verb)
    }

    /// Repeats calls another process never got an answer to, with their old keys.
    async fn repeat_all(self: Arc<Self>, calls: Vec<(String, Op)>) -> Result<()> {
        let mut retried = tokio::task::JoinSet::new();
        for (key, op) in calls {
            let pod = self.clone();
            retried.spawn(async move { pod.finish(&key, &op, None).await });
        }
        while let Some(done) = retried.join_next().await {
            done??;
        }
        Ok(())
    }

    fn my_players(&self) -> Vec<usize> {
        lock(&self.serving).keys().copied().collect()
    }

    fn random_local(&self) -> String {
        let serving = lock(&self.serving);
        let nth = rand::rng().random_range(0..serving.len().max(1));
        player(serving.keys().nth(nth).copied().unwrap_or(self.args.slot))
    }

    fn random_player(&self) -> String {
        player(rand::rng().random_range(0..self.args.workload.players))
    }

    /// Sleeps in short steps so that stopping does not take a whole pause.
    async fn pause(&self, length: Duration, leave: &AtomicBool) {
        let until = Instant::now() + length;
        while !self.stopping() && !leave.load(Ordering::SeqCst) {
            let left = until.saturating_duration_since(Instant::now());
            if left.is_zero() {
                break;
            }
            tokio::time::sleep(left.min(Duration::from_millis(250))).await;
        }
    }

    fn think(&self) -> (u64, u64) {
        let max = self.think_ms.1.load(Ordering::SeqCst);
        (self.think_ms.0.load(Ordering::SeqCst).min(max), max)
    }

    async fn play(self: Arc<Self>, index: usize, leave: Arc<AtomicBool>) -> Result<()> {
        let who = player(index);
        let gone = || self.stopping() || leave.load(Ordering::SeqCst);
        let first = rand::rng().random_range(0..=self.think().1);
        self.pause(Duration::from_millis(first), &leave).await;
        while !gone() {
            self.act(&who, Instant::now()).await?;
            let (min, max) = self.think();
            let think = rand::rng().random_range(min..=max);
            self.pause(Duration::from_millis(think), &leave).await;
        }
        Ok(())
    }

    /// Open loop: actions start on schedule however slow the previous ones are.
    async fn arrivals(self: Arc<Self>, total_rate: f64) -> Result<()> {
        #[allow(clippy::cast_precision_loss)]
        let gap = Duration::from_secs_f64(self.args.slots as f64 / total_rate);
        let mut due = Instant::now() + gap.mul_f64(rand::rng().random());
        let mut running = tokio::task::JoinSet::new();
        while !self.stopping() {
            tokio::time::sleep_until(due.into()).await;
            while due <= Instant::now() {
                let pod = self.clone();
                let planned = due;
                running.spawn(async move { pod.act(&pod.random_local(), planned).await });
                due += gap;
            }
            while let Some(done) = running.try_join_next() {
                done??;
            }
        }
        while let Some(done) = running.join_next().await {
            done??;
        }
        Ok(())
    }

    /// Makes one call for a player and retries it until there is a final answer.
    async fn perform(&self, op: Op, wanted: Instant) -> Result<Option<Answer>> {
        let key = Uuid::new_v4().to_string();
        if !op.is_read() {
            self.journal.write(&Entry::Intent {
                key: key.clone(),
                op: op.clone(),
            })?;
        }
        self.finish(&key, &op, Some(wanted)).await
    }

    async fn finish(&self, key: &str, op: &Op, wanted: Option<Instant>) -> Result<Option<Answer>> {
        let idempotency_key = IdempotencyKey::new(key)?;
        let mut retries = 0u32;
        let result = loop {
            match Box::pin(op.call(&self.econ, &idempotency_key)).await {
                Err(err) if err.is_retryable() => {
                    self.journal.write(&Entry::Retry {
                        reason: err.to_string(),
                    })?;
                    retries += 1;
                    let cap = 50u64 << retries.min(5);
                    let wait = rand::rng().random_range(cap / 2..=cap);
                    tokio::time::sleep(Duration::from_millis(wait)).await;
                }
                other => break other,
            }
        };
        let timing = Timing {
            at_ms: unix_ms(),
            took: wanted.map(|w| w.elapsed()),
            retries,
        };
        let (answer, outcome) = match result {
            Ok(answer) => (Some(answer.clone()), Outcome::Done(answer)),
            Err(err) => (None, Outcome::Refused(describe(op, &err))),
        };
        self.journal.write(&if op.is_read() {
            Entry::Read {
                op: op.name().to_string(),
                timing,
                code: match outcome {
                    Outcome::Done(_) => "ok".to_string(),
                    Outcome::Refused(code) => code,
                },
            }
        } else {
            Entry::Final {
                key: key.to_string(),
                timing,
                outcome,
            }
        })?;
        Ok(answer)
    }

    async fn act(&self, who: &str, wanted: Instant) -> Result<()> {
        let who = who.to_string();
        match self.args.workload.scenario {
            Scenario::Mixed => self.act_mixed(who, wanted).await,
            Scenario::HotBid => {
                let hot = lock(&self.view).hot.first().copied();
                if let Some(listing) = hot {
                    self.bid(who, listing, None, wanted).await?;
                }
                Ok(())
            }
            Scenario::PayOne => {
                let op = Op::Pay {
                    from: who,
                    to: "shop".to_string(),
                    amount: 1,
                };
                self.perform(op, wanted).await.map(drop)
            }
            Scenario::Pay => self.pay(who, wanted).await,
        }
    }

    async fn pay(&self, from: String, wanted: Instant) -> Result<()> {
        let to = self.random_player();
        if to == from {
            return Ok(());
        }
        let amount = rand::rng().random_range(1..=50);
        self.perform(Op::Pay { from, to, amount }, wanted)
            .await
            .map(drop)
    }

    async fn act_mixed(&self, who: String, wanted: Instant) -> Result<()> {
        let choice = rand::rng().random_range(0..100);
        match choice {
            0..25 => self.perform(Op::Balance { who }, wanted).await.map(drop),
            25..38 => {
                let item = lock(&self.view)
                    .swords
                    .get(&who)
                    .and_then(|owned| owned.first().copied());
                match item {
                    Some(item) => self.perform(Op::Item { item }, wanted).await.map(drop),
                    None => self.perform(Op::Balance { who }, wanted).await.map(drop),
                }
            }
            38..53 => self.search(wanted).await,
            53..58 => match self.pick_listing(&who) {
                Some((listing, _, _)) => self
                    .perform(Op::Listing { listing }, wanted)
                    .await
                    .map(drop),
                None => self.search(wanted).await,
            },
            58..69 => self.pay(who, wanted).await,
            69..73 => self.give(who, wanted).await,
            73..76 => self.trade(who, wanted).await,
            76..86 => {
                let hot = {
                    let view = lock(&self.view);
                    let mut rng = rand::rng();
                    (rng.random_bool(0.5) && !view.hot.is_empty())
                        .then(|| view.hot[rng.random_range(0..view.hot.len())])
                };
                match hot.map(|l| (l, None)).or_else(|| {
                    self.pick_listing(&who)
                        .map(|(listing, price, _)| (listing, Some(price)))
                }) {
                    Some((listing, price)) => self.bid(who, listing, price, wanted).await,
                    None => self.search(wanted).await,
                }
            }
            86..89 => match self.pick_listing(&who) {
                Some((listing, _, Some(_))) => {
                    self.perform(Op::Buyout { who, listing }, wanted).await?;
                    lock(&self.view).market.retain(|(l, _, _)| *l != listing);
                    Ok(())
                }
                _ => self.search(wanted).await,
            },
            89..95 => self.post(who, wanted).await,
            95..98 => self.craft(who, wanted).await,
            _ => self.cancel(who, wanted).await,
        }
    }

    async fn search(&self, wanted: Instant) -> Result<()> {
        let max_price = rand::rng()
            .random_bool(0.5)
            .then(|| rand::rng().random_range(200..2_000));
        let found = self.perform(Op::Search { max_price }, wanted).await?;
        if let Some(answer) = found {
            let mut view = lock(&self.view);
            view.market.extend(answer.found);
            let surplus = view.market.len().saturating_sub(500);
            view.market.drain(..surplus);
        }
        Ok(())
    }

    fn pick_listing(&self, who: &str) -> Option<(ListingId, i64, Option<i64>)> {
        let view = lock(&self.view);
        if view.market.is_empty() {
            return None;
        }
        let picked = view.market[rand::rng().random_range(0..view.market.len())];
        (view.own_listings.get(&picked.0).map(String::as_str) != Some(who)).then_some(picked)
    }

    /// Bids a little more than `price`, or than the current price when it is not known.
    async fn bid(
        &self,
        who: String,
        listing: ListingId,
        price: Option<i64>,
        wanted: Instant,
    ) -> Result<()> {
        let price = match price {
            Some(price) => price,
            None => {
                // The player looks at the listing first; this read is not part of the bid.
                let shown = self.econ.player().get_auction(&realm()?, listing).await;
                match shown {
                    Ok(Some(l)) if l.seller_account_id.as_str() != who => {
                        l.highest_bid.unwrap_or(l.starting_bid)
                    }
                    Ok(_) => return Ok(()),
                    Err(err) if err.is_retryable() => return Ok(()),
                    Err(err) => bail!("could not read listing {listing}: {err}"),
                }
            }
        };
        let amount = price + rand::rng().random_range(1..=20);
        self.perform(
            Op::Bid {
                who,
                listing,
                amount,
            },
            wanted,
        )
        .await
        .map(drop)
    }

    fn take_sword(&self, who: &str) -> Option<InstanceId> {
        lock(&self.view).swords.get_mut(who)?.pop()
    }

    async fn give(&self, from: String, wanted: Instant) -> Result<()> {
        let to = self.random_local();
        if to == from {
            return Ok(());
        }
        let Some(item) = self.take_sword(&from) else {
            return self.search(wanted).await;
        };
        let op = Op::Give {
            from,
            to: to.clone(),
            item,
        };
        if self.perform(op, wanted).await?.is_some() {
            lock(&self.view).swords.entry(to).or_default().push(item);
        }
        Ok(())
    }

    async fn post(&self, who: String, wanted: Instant) -> Result<()> {
        let Some(item) = self.take_sword(&who) else {
            return self.search(wanted).await;
        };
        let op = {
            let mut rng = rand::rng();
            let start = rng.random_range(50..500);
            let (min, max) = self.args.workload.auction_secs;
            Op::Post {
                who: who.clone(),
                item,
                start,
                buyout: rng.random_bool(0.7).then(|| start * rng.random_range(2..5)),
                deposit: rng.random_range(0..10),
                expires_at: Utc::now() + Duration::from_secs(rng.random_range(min..=max)),
            }
        };
        if let Some(listing) = self.perform(op, wanted).await?.and_then(|a| a.listing) {
            lock(&self.view).own_listings.insert(listing, who);
        }
        Ok(())
    }

    async fn cancel(&self, who: String, wanted: Instant) -> Result<()> {
        let own = lock(&self.view)
            .own_listings
            .iter()
            .find(|(_, owner)| **owner == who)
            .map(|(listing, _)| *listing);
        match own {
            Some(listing) => {
                lock(&self.view).own_listings.remove(&listing);
                self.perform(Op::Cancel { who, listing }, wanted)
                    .await
                    .map(drop)
            }
            None => self.search(wanted).await,
        }
    }

    async fn craft(&self, who: String, wanted: Instant) -> Result<()> {
        let Some(ore) = lock(&self.view).ore.get(&who).copied() else {
            return self.search(wanted).await;
        };
        let op = Op::Craft {
            who: who.clone(),
            ore,
        };
        if let Some(item) = self.perform(op, wanted).await?.and_then(|a| a.item) {
            lock(&self.view).swords.entry(who).or_default().push(item);
        }
        Ok(())
    }

    /// Sells a sword to another player of this pod face to face.
    async fn trade(&self, seller: String, wanted: Instant) -> Result<()> {
        let buyer = self.random_local();
        if buyer == seller {
            return Ok(());
        }
        let Some(item) = self.take_sword(&seller) else {
            return self.search(wanted).await;
        };
        let open = Op::TradeOpen {
            who: seller.clone(),
            with: buyer.clone(),
        };
        let Some((trade, _)) = self.perform(open, wanted).await?.and_then(|a| a.trade) else {
            return Ok(());
        };
        if self
            .trade_steps(&seller, &buyer, trade, item)
            .await?
            .is_some()
        {
            lock(&self.view).swords.entry(buyer).or_default().push(item);
        } else {
            let cancel = Op::TradeCancel { who: seller, trade };
            self.perform(cancel, Instant::now()).await?;
        }
        Ok(())
    }

    async fn trade_steps(
        &self,
        seller: &str,
        buyer: &str,
        trade: TradeId,
        item: InstanceId,
    ) -> Result<Option<()>> {
        let amount = rand::rng().random_range(10..=300);
        let offer = Op::TradeItem {
            who: seller.to_string(),
            trade,
            item,
        };
        if self.perform(offer, Instant::now()).await?.is_none() {
            return Ok(None);
        }
        let pay = Op::TradeGold {
            who: buyer.to_string(),
            trade,
            amount,
        };
        let Some((_, revision)) = self
            .perform(pay, Instant::now())
            .await?
            .and_then(|a| a.trade)
        else {
            return Ok(None);
        };
        for who in [seller, buyer] {
            let confirm = Op::TradeConfirm {
                who: who.to_string(),
                trade,
                revision,
            };
            if self.perform(confirm, Instant::now()).await?.is_none() {
                return Ok(None);
            }
        }
        let commit = Op::TradeCommit {
            seller: seller.to_string(),
            buyer: buyer.to_string(),
            trade,
            revision,
            item,
            amount,
        };
        Ok(self.perform(commit, Instant::now()).await?.map(drop))
    }

    async fn keep_looking(self: Arc<Self>) -> Result<()> {
        loop {
            tokio::time::sleep(Duration::from_secs(20)).await;
            self.look_around().await?;
        }
    }

    /// Refreshes what this pod's players own. A game server would know this from its sessions.
    async fn look_around(&self) -> Result<()> {
        loop {
            match self.load_view().await {
                Ok(view) => {
                    let mut current = lock(&self.view);
                    let market = std::mem::take(&mut current.market);
                    *current = View { market, ..view };
                    return Ok(());
                }
                Err(err) if err.is_retryable() => {
                    tokio::time::sleep(Duration::from_millis(200)).await;
                }
                Err(err) => return Err(err).context("cannot load inventories"),
            }
        }
    }

    async fn load_view(&self) -> trademaster_domain::Result<View> {
        let db = trademaster_pg::error::map_sqlx_error;
        let players: Vec<String> = self.my_players().into_iter().map(player).collect();
        let (mut tx, _) = self.econ.begin_read_tx().await?;
        let items: Vec<(Uuid, String, String)> = stmt::query_as(&self.econ.sql(
            "SELECT instance_id, account_id, template_id FROM {{S}}.item_instances \
             WHERE realm_id = 'load' AND account_id = ANY($1) AND lock_kind IS NULL \
             ORDER BY instance_id DESC",
        ))
        .bind(&players)
        .fetch_all(&mut *tx)
        .await
        .map_err(db)?;
        let listings: Vec<(Uuid, String)> = stmt::query_as(&self.econ.sql(
            "SELECT listing_id, seller_account_id FROM {{S}}.auction_listings \
             WHERE realm_id = 'load' AND status = 'active' AND seller_account_id = ANY($1)",
        ))
        .bind(&players)
        .fetch_all(&mut *tx)
        .await
        .map_err(db)?;
        let hot: Vec<Uuid> = stmt::query_scalar(&self.econ.sql(
            "SELECT listing_id FROM {{S}}.auction_listings \
             WHERE realm_id = 'load' AND status = 'active' AND seller_account_id = 'auctioneer' \
             ORDER BY listing_id",
        ))
        .fetch_all(&mut *tx)
        .await
        .map_err(db)?;
        tx.commit().await.map_err(db)?;
        let mut view = View {
            hot: hot.into_iter().map(ListingId::from_uuid).collect(),
            ..View::default()
        };
        for (id, owner, template) in items {
            let id = InstanceId::from_uuid(id);
            if template == "ore" {
                view.ore.insert(owner, id);
            } else {
                view.swords.entry(owner).or_default().push(id);
            }
        }
        for (id, seller) in listings {
            view.own_listings.insert(ListingId::from_uuid(id), seller);
        }
        Ok(view)
    }

    /// Runs every background job on this pod, although one pod would be enough.
    fn spawn_jobs(self: Arc<Self>, tasks: &mut tokio::task::JoinSet<Result<()>>) {
        let risk = Arc::new(RiskEngine::new(self.econ.clone(), RiskConfig::default()));
        let sweeper = self.clone();
        tasks.spawn(self.clone().repeat(2_000, move || {
            let pod = sweeper.clone();
            Box::pin(async move { pod.sweep().await })
        }));
        let poller = risk.clone();
        let pod = self.clone();
        tasks.spawn(self.clone().repeat(500, move || {
            let (pod, risk) = (pod.clone(), poller.clone());
            Box::pin(async move {
                // As long as there was something to evaluate, there may be more.
                loop {
                    let started = Instant::now();
                    let poll = risk
                        .poll_outbox_fallible("loadtest", 500, |_, _| {
                            Ok::<_, std::convert::Infallible>(ContextTags::default())
                        })
                        .await;
                    let more = matches!(&poll, Ok(p) if p.evaluated > 0);
                    pod.job_done("risk poll", started, poll.map(drop))?;
                    if !more {
                        return Ok(());
                    }
                }
            })
        }));
        let pod = self.clone();
        tasks.spawn(self.repeat(30_000, move || {
            let (pod, risk) = (pod.clone(), risk.clone());
            Box::pin(async move {
                let started = Instant::now();
                let result = risk.refresh_baselines().await.map(drop);
                pod.job_done("risk baselines", started, result)
            })
        }));
    }

    async fn repeat(self: Arc<Self>, every_ms: u64, job: impl Fn() -> Task + Send) -> Result<()> {
        loop {
            let wait = rand::rng().random_range(every_ms / 2..=every_ms * 3 / 2);
            tokio::time::sleep(Duration::from_millis(wait)).await;
            job().await?;
        }
    }

    fn job_done(
        &self,
        name: &str,
        started: Instant,
        result: trademaster_domain::Result<()>,
    ) -> Result<()> {
        self.journal.write(&Entry::Job {
            name: name.to_string(),
            took: started.elapsed(),
            error: result.err().map(|e| (e.code().to_string(), e.to_string())),
        })
    }

    async fn sweep(&self) -> Result<()> {
        let started = Instant::now();
        let done = self.econ.sweeper().sweep_all(200).await;
        for step in [&done.trades, &done.auctions, &done.payouts, &done.locks] {
            for failure in &step.failures {
                self.job_done("sweep row", started, Err(failure.error.clone()))?;
            }
            if let Some(err) = &step.error {
                self.job_done("sweep step", started, Err(err.clone()))?;
            }
        }
        for step in &done.maintenance.step_errors {
            self.job_done("maintenance", started, Err(step.error.clone()))?;
        }
        if let Some(err) = done.maintenance_error {
            self.job_done("maintenance", started, Err(err))?;
        }
        self.job_done("sweep all", started, Ok(()))
    }
}

fn describe(op: &Op, err: &EconomyError) -> String {
    // Under faults, a short auction may be over before the call to post it gets through.
    let too_late = matches!(op, Op::Post { expires_at, .. } if *expires_at <= Utc::now())
        && err.code() == "InvalidInput";
    // Players forget a listing when they cancel it, and may still find it in an old search.
    let own_listing = matches!(op, Op::Bid { .. } | Op::Buyout { .. })
        && matches!(err, EconomyError::InvalidInput { reason, .. } if reason.starts_with("seller cannot"));
    if too_late || own_listing || op.may_be_refused_with(err.code()) {
        err.code().to_string()
    } else {
        format!(
            "{}: {}",
            err.code(),
            err.to_string().replace(['\t', '\n'], " ")
        )
    }
}
