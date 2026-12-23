//! Two processes that send the same item to two people at the same instant.
//!
//! Each is a game server of its own, with its own connections. They agree on the time of every
//! round beforehand and otherwise know nothing of each other.

use crate::log::unix_us;
use crate::naive::Naive;
use crate::story::{WORLD, engine_config};
use anyhow::{Context, Result, ensure};
use clap::Args;
use serde::{Deserialize, Serialize};
use std::io::{BufRead, BufReader, Write};
use std::process::{Child, Command, Stdio};
use std::time::Duration;
use trademaster_domain::{AccountId, ContainerId, IdempotencyKey, InstanceId, RealmId};
use trademaster_pg::PgEconomy;

/// Which backend is attacked.
#[derive(Debug, Clone, Copy, PartialEq, Eq, clap::ValueEnum, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Target {
    /// [`Naive`].
    Naive,
    /// TradeMaster.
    Engine,
}

/// Arguments of one attacking process.
#[derive(Debug, Clone, Args)]
pub struct AttackArgs {
    #[arg(long, env = "TM_DEMO_DATABASE_URL", hide_env_values = true)]
    database_url: String,
    #[arg(long)]
    schema: String,
    #[arg(long, value_enum)]
    target: Target,
    /// Which of the two receivers this process sends to, 0 or 1.
    #[arg(long)]
    side: usize,
    /// Pause between two rounds in microseconds.
    #[arg(long)]
    gap_us: u64,
}

/// One item, its owner, and the two people it is sent to.
///
/// Every item has an owner of its own. All transfers of one account wait for each other, so a
/// single owner would turn this into a test of one busy account.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Round {
    /// Name or id of the item.
    pub item: String,
    /// Its owner.
    pub from: String,
    /// Who the first and the second process send it to.
    pub to: [String; 2],
}

/// What happened to one attempt.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Attempt {
    /// Round, which is also the number of the item.
    pub round: usize,
    /// Unix microseconds when the request was made.
    pub start: u64,
    /// Unix microseconds when the answer arrived.
    pub end: u64,
    /// How often the engine asked to try again; the key stays the same.
    #[serde(default)]
    pub retries: u32,
    /// `ok`, `no` from the naive backend, or the code of the engine's error.
    pub code: String,
    /// The engine's error in words.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
    /// For the naive backend: checked, written, committed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub steps: Option<[u64; 3]>,
}

enum Backend {
    Naive(Naive),
    Engine(Box<PgEconomy>),
}

/// Waits until `at`, the last part without giving up the processor.
async fn wait_until(at: u64) {
    let left = at.saturating_sub(unix_us());
    if left > 1_500 {
        tokio::time::sleep(Duration::from_micros(left - 1_500)).await;
    }
    while unix_us() < at {
        std::hint::spin_loop();
    }
}

/// Runs one attacking process: reads the items, says `ready`, reads the start time.
pub async fn run(args: AttackArgs) -> Result<()> {
    let backend = std::sync::Arc::new(match args.target {
        Target::Naive => Backend::Naive(Naive::connect(&args.database_url).await?),
        Target::Engine => {
            let mut config = engine_config(&args.schema);
            config.max_connections = 16;
            config.min_connections = 16;
            Backend::Engine(Box::new(
                PgEconomy::connect(&args.database_url, config).await?,
            ))
        }
    });
    let mut input = std::io::stdin().lock().lines();
    let mut next = || {
        input
            .next()
            .context("no more input")?
            .map_err(anyhow::Error::from)
    };
    let items: Vec<Round> = serde_json::from_str(&next()?)?;
    // Opens every connection, so that the first rounds are not slower than the others.
    let mut warm = tokio::task::JoinSet::new();
    for _ in 0..16 {
        let backend = backend.clone();
        let nothing = Round {
            item: "no such item".to_string(),
            from: "nobody".to_string(),
            to: ["nobody-a".to_string(), "nobody-b".to_string()],
        };
        warm.spawn(async move { attempt(&backend, 0, 0, &nothing).await });
    }
    while let Some(done) = warm.join_next().await {
        done?;
    }
    println!("ready");
    let start: u64 = next()?.parse()?;
    let mut rounds = tokio::task::JoinSet::new();
    for (round, item) in items.into_iter().enumerate() {
        wait_until(start + args.gap_us * round as u64).await;
        let (backend, side) = (backend.clone(), args.side);
        rounds.spawn(async move { attempt(&backend, side, round, &item).await });
    }
    let mut all = Vec::new();
    while let Some(done) = rounds.join_next().await {
        all.push(done?);
    }
    all.sort_by_key(|a| a.round);
    let mut out = std::io::stdout().lock();
    writeln!(out, "{}", serde_json::to_string(&all)?)?;
    out.flush()?;
    Ok(())
}

async fn attempt(backend: &Backend, side: usize, round: usize, what: &Round) -> Attempt {
    let to = &what.to[side.min(1)];
    let start = unix_us();
    let mut done = Attempt {
        round,
        start,
        end: 0,
        retries: 0,
        code: "ok".to_string(),
        message: None,
        steps: None,
    };
    match backend {
        Backend::Naive(naive) => match naive.give(&what.from, to, &what.item).await {
            Ok(Some(s)) => done.steps = Some([s.checked, s.written, s.committed]),
            Ok(None) => done.code = "no".to_string(),
            Err(err) => {
                done.code = "error".to_string();
                done.message = Some(err.to_string());
            }
        },
        Backend::Engine(econ) => {
            let key = uuid::Uuid::new_v4().to_string();
            let result = loop {
                match give(econ, &what.from, to, &what.item, &key).await {
                    Err(err) if err.is_retryable() && done.retries < 100 => {
                        done.retries += 1;
                        tokio::time::sleep(Duration::from_millis(50)).await;
                    }
                    other => break other,
                }
            };
            if let Err(err) = result {
                done.code = err.code().to_string();
                done.message = Some(err.to_string());
            }
        }
    }
    done.end = unix_us();
    done
}

async fn give(
    econ: &PgEconomy,
    from: &str,
    to: &str,
    item: &str,
    key: &str,
) -> trademaster_domain::Result<()> {
    let (realm, from) = (RealmId::new(WORLD)?, AccountId::new(from)?);
    let (to, bag) = (AccountId::new(to)?, ContainerId::new("backpack")?);
    let item = item
        .parse::<uuid::Uuid>()
        .map(InstanceId::from_uuid)
        .unwrap_or_else(|_| InstanceId::from_uuid(uuid::Uuid::nil()));
    let key = IdempotencyKey::new(key)?;
    let (from, to, player) = (&from, &to, econ.player());
    // film: engine.give
    let gift = player.transfer_item(&realm, from, item, to, None, &bag, None, &key);
    // cut
    gift.await.map(drop)
}

/// A started process, and the items it was told about.
struct Attacker {
    child: Child,
    out: BufReader<std::process::ChildStdout>,
}

/// Runs both processes over `items` and returns what each of them experienced.
pub async fn duel(
    url: &str,
    schema: &str,
    target: Target,
    items: &[Round],
    gap: Duration,
) -> Result<[Vec<Attempt>; 2]> {
    let mut attackers = Vec::new();
    for side in 0..2 {
        let mut child = Command::new(std::env::current_exe()?)
            .arg("attack")
            .arg(format!("--schema={schema}"))
            .arg(match target {
                Target::Naive => "--target=naive",
                Target::Engine => "--target=engine",
            })
            .arg(format!("--side={side}"))
            .arg(format!("--gap-us={}", gap.as_micros()))
            .env("TM_DEMO_DATABASE_URL", url)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()?;
        let input = child.stdin.as_mut().context("no stdin")?;
        writeln!(input, "{}", serde_json::to_string(items)?)?;
        let out = BufReader::new(child.stdout.take().context("no stdout")?);
        attackers.push(Attacker { child, out });
    }
    let result = tokio::task::spawn_blocking(move || {
        for a in &mut attackers {
            let mut line = String::new();
            a.out.read_line(&mut line)?;
            ensure!(line == "ready\n", "an attacker said {line:?}");
        }
        let start = unix_us() + 300_000;
        for a in &mut attackers {
            let input = a.child.stdin.as_mut().context("no stdin")?;
            writeln!(input, "{start}")?;
        }
        let mut results = Vec::new();
        for a in &mut attackers {
            let mut line = String::new();
            a.out.read_line(&mut line)?;
            results.push(serde_json::from_str::<Vec<Attempt>>(&line)?);
            a.child.wait()?;
        }
        Ok(results)
    })
    .await??;
    <[Vec<Attempt>; 2]>::try_from(result).map_err(|_| anyhow::anyhow!("two results expected"))
}
