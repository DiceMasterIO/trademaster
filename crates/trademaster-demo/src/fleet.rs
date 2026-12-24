//! The game servers: processes of the load test, whose players this module moves around.

use crate::log::{Log, lock, unix_us};
use anyhow::{Context, Result, bail, ensure};
use serde_json::{Value, json};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs::File;
use std::io::{BufRead, BufReader, Read, Write};
use std::path::PathBuf;
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::mpsc;
use trademaster_loadtest::journal::{self, Entry, Outcome};
use trademaster_loadtest::ops::Op;
use trademaster_loadtest::pod::Workload;

const PATIENCE: Duration = Duration::from_secs(120);

struct Server {
    child: Child,
    stdin: ChildStdin,
    lines: mpsc::UnboundedReceiver<String>,
    players: Vec<usize>,
}

impl Server {
    fn send(&mut self, command: &str) -> Result<()> {
        writeln!(self.stdin, "{command}")?;
        self.stdin.flush()?;
        Ok(())
    }

    async fn order(&mut self, command: &str, answer: &str) -> Result<()> {
        self.send(command)?;
        self.expect(answer).await
    }

    async fn expect(&mut self, wanted: &str) -> Result<()> {
        let line = tokio::time::timeout(PATIENCE, self.lines.recv())
            .await
            .with_context(|| format!("no `{wanted}` from a server in time"))?;
        ensure!(
            line.as_deref() == Some(wanted),
            "a server said {line:?} instead of `{wanted}`"
        );
        Ok(())
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        // Already ended after a normal stop.
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// Waiting to kill a server the moment one of its trades is on its way to the database.
struct Ambush {
    slot: usize,
    pid: u32,
    /// How long the trade is to have been on its way: long enough that nobody can tell whether
    /// the database has carried it out.
    in_flight: Duration,
    journals: PathBuf,
}

/// What the journals said so far.
#[derive(Default)]
struct Seen {
    /// Announced calls without an answer yet, with the server that made them.
    open: HashMap<String, (usize, Op)>,
    /// Keys of changes the players were told have happened.
    confirmed: HashSet<String>,
    ambush: Option<Ambush>,
    /// When the ambush struck, in Unix microseconds.
    struck: Option<u64>,
}

/// All game servers and the thread that reads their journals.
pub struct Fleet {
    log: Arc<Log>,
    url: String,
    schema: String,
    journals: PathBuf,
    workload: Workload,
    servers: BTreeMap<usize, Server>,
    generations: BTreeMap<usize, u32>,
    seen: Arc<Mutex<Seen>>,
    reading: Arc<AtomicBool>,
    /// Players of a killed server.
    homeless: Vec<usize>,
}

impl Fleet {
    /// Prepares a fleet without servers.
    pub fn new(
        log: Arc<Log>,
        url: String,
        schema: String,
        journals: PathBuf,
        workload: Workload,
    ) -> Self {
        let seen = Arc::new(Mutex::new(Seen::default()));
        let reading = Arc::new(AtomicBool::new(true));
        let tail = Tail {
            log: log.clone(),
            dir: journals.clone(),
            seen: seen.clone(),
            files: BTreeMap::new(),
        };
        let go_on = reading.clone();
        std::thread::spawn(move || tail.run(&go_on));
        Self {
            log,
            url,
            schema,
            journals,
            workload,
            servers: BTreeMap::new(),
            generations: BTreeMap::new(),
            seen,
            reading,
            homeless: Vec::new(),
        }
    }

    /// Numbers of the servers that are running.
    pub fn slots(&self) -> Vec<usize> {
        self.servers.keys().copied().collect()
    }

    /// Where the servers write their journals.
    pub fn journals(&self) -> &std::path::Path {
        &self.journals
    }

    /// Players on `slot`.
    pub fn players(&self, slot: usize) -> usize {
        self.servers.get(&slot).map_or(0, |s| s.players.len())
    }

    fn state(&self, slot: usize, state: &str, more: Value) {
        let mut fields = json!({ "s": slot, "st": state });
        if let (Value::Object(fields), Value::Object(more)) = (&mut fields, more) {
            fields.extend(more);
        }
        self.log.now("srv", fields);
    }

    fn server(&mut self, slot: usize) -> Result<&mut Server> {
        self.servers
            .get_mut(&slot)
            .with_context(|| format!("server {slot} is not running"))
    }

    /// Starts a process for `slot`, which then serves nobody yet.
    pub async fn start(&mut self, slot: usize) -> Result<()> {
        let generation = self.generations.entry(slot).or_insert(0);
        let mine = *generation;
        *generation += 1;
        let mut child = Command::new(std::env::current_exe()?)
            .arg("pod")
            .args(self.workload.to_args())
            .arg("--empty")
            .arg(format!("--schema={}", self.schema))
            .arg(format!("--journal-dir={}", self.journals.display()))
            .arg(format!("--slot={slot}"))
            .arg("--slots=1")
            .arg(format!("--generation={mine}"))
            .env("TM_LOADTEST_DATABASE_URL", &self.url)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()?;
        self.state(slot, "starting", json!({ "pid": child.id(), "gen": mine }));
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
        let mut server = Server {
            child,
            stdin,
            lines,
            players: Vec::new(),
        };
        server.expect("ready").await?;
        server.order("go", "serving").await?;
        let pid = server.child.id();
        self.servers.insert(slot, server);
        self.state(slot, "serving", json!({ "pid": pid, "gen": mine }));
        Ok(())
    }

    fn list(players: &[usize]) -> String {
        let all: Vec<String> = players.iter().map(ToString::to_string).collect();
        all.join(",")
    }

    /// Lets `players` join `slot`.
    pub async fn take(&mut self, slot: usize, players: Vec<usize>) -> Result<()> {
        if players.is_empty() {
            return Ok(());
        }
        let command = format!("take {}", Self::list(&players));
        self.server(slot)?.order(&command, "take").await?;
        self.log.now("home", json!({ "s": slot, "p": players }));
        self.server(slot)?.players.extend(players);
        Ok(())
    }

    /// Lets the last `count` players of `slot` leave and returns them.
    async fn release(&mut self, slot: usize, count: usize) -> Result<Vec<usize>> {
        let server = self.server(slot)?;
        let keep = server.players.len().saturating_sub(count);
        let gone = server.players.split_off(keep);
        if !gone.is_empty() {
            let command = format!("drop {}", Self::list(&gone));
            server.order(&command, "drop").await?;
        }
        Ok(gone)
    }

    /// Spreads `players` over all servers except `except`.
    async fn spread(&mut self, players: Vec<usize>, except: Option<usize>) -> Result<()> {
        let targets: Vec<usize> = self
            .slots()
            .into_iter()
            .filter(|s| Some(*s) != except)
            .collect();
        ensure!(!targets.is_empty(), "no server is left for the players");
        for (nth, slot) in targets.iter().enumerate() {
            let share = players
                .iter()
                .skip(nth)
                .step_by(targets.len())
                .copied()
                .collect();
            self.take(*slot, share).await?;
        }
        Ok(())
    }

    /// Moves players until every server has about the same number.
    pub async fn balance(&mut self) -> Result<()> {
        let slots = self.slots();
        let total: usize = slots.iter().map(|s| self.players(*s)).sum();
        let fair = total.div_ceil(slots.len().max(1));
        let mut homeless = Vec::new();
        for slot in &slots {
            let surplus = self.players(*slot).saturating_sub(fair);
            homeless.extend(self.release(*slot, surplus).await?);
        }
        for slot in slots {
            let room = fair.saturating_sub(self.players(slot)).min(homeless.len());
            let share = homeless.split_off(homeless.len() - room);
            self.take(slot, share).await?;
        }
        Ok(())
    }

    /// Drains `slot` and ends its process the orderly way.
    pub async fn retire(&mut self, slot: usize) -> Result<()> {
        self.state(slot, "draining", json!({}));
        let everyone = self.players(slot);
        let players = self.release(slot, everyone).await?;
        self.spread(players, Some(slot)).await?;
        let mut server = self
            .servers
            .remove(&slot)
            .context("the server is not running")?;
        server.order("stop", "stopped").await?;
        let status = server.child.wait()?;
        ensure!(status.success(), "server {slot} ended with {status}");
        self.state(slot, "stopped", json!({}));
        Ok(())
    }

    /// Changes how long players pause between two actions.
    pub async fn think(&mut self, min_ms: u64, max_ms: u64) -> Result<()> {
        for slot in self.slots() {
            let command = format!("think {min_ms}:{max_ms}");
            self.server(slot)?.order(&command, "think").await?;
        }
        Ok(())
    }

    /// Kills `slot` with SIGKILL as soon as one of its trades has been sent to the database and
    /// not been answered. Returns the time of the kill and the calls left open.
    pub async fn kill_mid_trade(&mut self, slot: usize) -> Result<(u64, Vec<(String, Op)>)> {
        let pid = self.server(slot)?.child.id();
        {
            let mut seen = lock(&self.seen);
            seen.struck = None;
            seen.ambush = Some(Ambush {
                slot,
                pid,
                in_flight: Duration::from_millis(24),
                journals: self.journals.clone(),
            });
        }
        let mut server = self
            .servers
            .remove(&slot)
            .context("the server is not running")?;
        let status = tokio::task::spawn_blocking(move || {
            let status = server.child.wait();
            (server, status)
        });
        let (server, status) = tokio::time::timeout(PATIENCE, status)
            .await
            .context("no trade to interrupt")??;
        let players = server.players.clone();
        let status = status?;
        let at = lock(&self.seen)
            .struck
            .context("the server ended by itself")?;
        self.log.put(
            at,
            "srv",
            json!({ "s": slot, "st": "killed", "pid": pid, "why": status.to_string(),
                    "players": players.len() }),
        );
        let open = journal::unanswered(&self.journals, slot)?;
        self.homeless = players;
        Ok((at, open))
    }

    /// Lets the players of the killed `slot` reconnect to the other servers, which first repeat
    /// every call that had no answer, with its old key.
    pub async fn rescue(&mut self, slot: usize) -> Result<()> {
        let first = *self.servers.keys().next().context("no server is left")?;
        self.server(first)?
            .order(&format!("adopt {slot}"), "adopt")
            .await?;
        let players = std::mem::take(&mut self.homeless);
        self.spread(players, None).await
    }

    /// Changes the players were told have happened.
    pub fn confirmed(&self) -> HashSet<String> {
        lock(&self.seen).confirmed.clone()
    }

    /// Stops every server and waits until its journal has been read.
    pub async fn stop_all(&mut self) -> Result<()> {
        for slot in self.slots() {
            self.state(slot, "stopping", json!({}));
        }
        while let Some((slot, mut server)) = self.servers.pop_first() {
            server.order("stop", "stopped").await?;
            server.child.wait()?;
            self.state(slot, "stopped", json!({}));
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
        Ok(())
    }

    /// Fails when a server ended without being told to.
    pub fn check_alive(&mut self) -> Result<()> {
        for (slot, server) in &mut self.servers {
            if let Some(status) = server.child.try_wait()? {
                bail!("server {slot} ended by itself with {status}");
            }
        }
        Ok(())
    }
}

impl Drop for Fleet {
    fn drop(&mut self) {
        self.reading.store(false, Ordering::SeqCst);
    }
}

/// Kills the server if the trade `key` still has no answer, or waits for the next trade, for
/// which it is quicker: on a fast machine trades are answered within a few milliseconds.
fn strike(seen: &Mutex<Seen>, ambush: Ambush, key: &str) {
    let signal = |name: &str| {
        Command::new("kill")
            .args([name, &ambush.pid.to_string()])
            .status()
            .is_ok_and(|s| s.success())
    };
    std::thread::sleep(ambush.in_flight);
    // The server is held still while its journal is read, or the answer could arrive between the
    // look and the kill.
    if lock(seen).open.contains_key(key) && signal("-STOP") {
        let open = journal::unanswered(&ambush.journals, ambush.slot).unwrap_or_default();
        if open.iter().any(|(k, _)| k == key) {
            // Locked until it is noted, because the end of the process is waited for elsewhere.
            let mut seen = lock(seen);
            let at = unix_us();
            seen.struck = signal("-KILL").then_some(at);
            return;
        }
        signal("-CONT");
    }
    lock(seen).ambush = Some(Ambush {
        in_flight: ambush.in_flight * 2 / 3,
        ..ambush
    });
}

/// Follows every journal and turns its lines into log entries.
struct Tail {
    log: Arc<Log>,
    dir: PathBuf,
    seen: Arc<Mutex<Seen>>,
    files: BTreeMap<PathBuf, Open>,
}

struct Open {
    slot: usize,
    file: File,
    rest: Vec<u8>,
}

fn index_of(player: &str) -> Value {
    player
        .strip_prefix('p')
        .and_then(|n| n.parse::<u32>().ok())
        .map_or(Value::Null, Value::from)
}

/// Who acts, who else is involved, the amount of gold, and the item.
fn cast_of(op: &Op) -> (&str, Option<&str>, Option<i64>, Option<String>) {
    match op {
        Op::Pay { from, to, amount } => (from, Some(to), Some(*amount), None),
        Op::Give { from, to, item } => (from, Some(to), None, Some(item.to_string())),
        Op::TradeOpen { who, with } => (who, Some(with), None, None),
        Op::TradeItem { who, item, .. } => (who, None, None, Some(item.to_string())),
        Op::TradeGold { who, amount, .. } => (who, None, Some(*amount), None),
        Op::TradeCommit {
            seller,
            buyer,
            item,
            amount,
            ..
        } => (seller, Some(buyer), Some(*amount), Some(item.to_string())),
        Op::Post {
            who, item, start, ..
        } => (who, None, Some(*start), Some(item.to_string())),
        Op::Bid { who, amount, .. } => (who, None, Some(*amount), None),
        Op::TradeConfirm { who, .. }
        | Op::TradeCancel { who, .. }
        | Op::Buyout { who, .. }
        | Op::Cancel { who, .. }
        | Op::Craft { who, .. }
        | Op::Balance { who } => (who, None, None, None),
        Op::Item { .. } | Op::Search { .. } | Op::Listing { .. } => ("", None, None, None),
    }
}

impl Tail {
    fn run(mut self, go_on: &AtomicBool) {
        let mut rounds = 0u32;
        while go_on.load(Ordering::SeqCst) {
            if rounds.is_multiple_of(16) {
                self.look_for_files();
            }
            rounds = rounds.wrapping_add(1);
            let mut files = std::mem::take(&mut self.files);
            for open in files.values_mut() {
                self.read(open);
            }
            self.files = files;
            std::thread::sleep(Duration::from_millis(2));
        }
    }

    fn look_for_files(&mut self) {
        for path in journal::list(&self.dir, None).unwrap_or_default() {
            if self.files.contains_key(&path) {
                continue;
            }
            let slot = path
                .file_name()
                .and_then(|n| n.to_str())
                .and_then(|n| n.split('-').nth(1)?.parse().ok());
            if let (Some(slot), Ok(file)) = (slot, File::open(&path)) {
                let rest = Vec::new();
                self.files.insert(path, Open { slot, file, rest });
            }
        }
    }

    fn read(&self, open: &mut Open) {
        if open.file.read_to_end(&mut open.rest).unwrap_or(0) == 0 {
            return;
        }
        let Some(end) = open.rest.iter().rposition(|b| *b == b'\n') else {
            return;
        };
        let complete: Vec<u8> = open.rest.drain(..=end).collect();
        let mut busy = 0;
        for line in String::from_utf8_lossy(&complete).lines() {
            match journal::parse(line) {
                Ok(Entry::Retry { .. }) => busy += 1,
                Ok(entry) => self.note(open.slot, entry),
                Err(err) => self.log.now("problem", json!({ "what": err.to_string() })),
            }
        }
        if busy > 0 {
            self.log.now("busy", json!({ "s": open.slot, "n": busy }));
        }
    }

    fn note(&self, slot: usize, entry: Entry) {
        match entry {
            Entry::Intent { key, op } => {
                let mut seen = lock(&self.seen);
                if matches!(op, Op::TradeCommit { .. })
                    && let Some(ambush) = seen.ambush.take_if(|a| a.slot == slot)
                {
                    let (seen, key) = (self.seen.clone(), key.clone());
                    std::thread::spawn(move || strike(&seen, ambush, &key));
                }
                seen.open.insert(key, (slot, op));
            }
            Entry::Final {
                key,
                timing,
                outcome,
            } => {
                let mut seen = lock(&self.seen);
                let Some((origin, op)) = seen.open.remove(&key) else {
                    return;
                };
                let code = match &outcome {
                    Outcome::Done(_) => {
                        seen.confirmed.insert(key.clone());
                        "ok"
                    }
                    Outcome::Refused(code) => code,
                };
                drop(seen);
                let (who, with, gold, item) = cast_of(&op);
                let took = timing.took.map(|d| d.as_micros() / 1_000);
                let end = timing.at_ms * 1_000;
                let start = end.saturating_sub(
                    timing
                        .took
                        .map_or(0, |d| u64::try_from(d.as_micros()).unwrap_or(0)),
                );
                let mut line = json!({ "s": slot, "o": op.name(), "p": index_of(who),
                                       "d": took, "c": code });
                if let Value::Object(line) = &mut line {
                    let made = match &outcome {
                        Outcome::Done(answer) => answer.item.map(|i| i.to_string()),
                        Outcome::Refused(_) => None,
                    };
                    let price = match &outcome {
                        Outcome::Done(answer) => answer.price,
                        Outcome::Refused(_) => None,
                    };
                    for (name, value) in [
                        ("q", with.map(index_of)),
                        ("g", gold.or(price).map(Value::from)),
                        ("i", item.or(made).map(Value::from)),
                        ("r", (timing.retries > 0).then(|| timing.retries.into())),
                        ("from", (origin != slot).then(|| origin.into())),
                        ("key", (origin != slot).then(|| key.into())),
                    ] {
                        if let Some(value) = value {
                            line.insert(name.to_string(), value);
                        }
                    }
                }
                self.log.put(start, "op", line);
            }
            Entry::Read { op, timing, code } => {
                let end = timing.at_ms * 1_000;
                let micros = timing
                    .took
                    .map_or(0, |d| u64::try_from(d.as_micros()).unwrap_or(0));
                self.log.put(
                    end.saturating_sub(micros),
                    "op",
                    json!({ "s": slot, "o": op, "d": micros / 1_000, "c": code }),
                );
            }
            Entry::Job { error, name, .. } => {
                if let Some((code, message)) = error
                    && code != "Busy"
                {
                    self.log.now(
                        "problem",
                        json!({ "what": format!("{name}: {code}: {message}") }),
                    );
                }
            }
            Entry::Retry { .. } => {}
        }
    }
}
