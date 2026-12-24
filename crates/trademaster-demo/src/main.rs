//! Live demo of TradeMaster: a small world of players, faults, and attacks.
//!
//! `run` is the interactive version, `capture` plays every chapter and saves what happened, and
//! `render` makes a film from such a log. See `docs/demo.md`.

mod attack;
mod chapters;
mod db;
mod fleet;
mod ledger;
mod log;
mod naive;
mod narration;
mod render;
mod score;
mod story;
mod web;

use anyhow::{Context, Result, bail};
use chapters::CHAPTERS;
use clap::{Args, Parser, Subcommand};
use db::Database;
use fleet::Fleet;
use log::Log;
use serde_json::json;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use story::World;
use tokio::sync::mpsc;
use trademaster_loadtest::audit::Model;
use trademaster_loadtest::coordinator::{machine, seed_players};
use trademaster_loadtest::pod::{self, Scenario, Workload};
use trademaster_pg::PgEconomy;

#[derive(Parser)]
#[command(version, about)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Starts the world and a page with a button for every chapter.
    Run(RunArgs),
    /// Plays chapters in order and saves everything that happened.
    Capture(CaptureArgs),
    /// Makes a film from a saved log.
    Render(render::RenderArgs),
    /// One game server process. Started by the others.
    #[command(hide = true)]
    Pod(Box<pod::PodArgs>),
    /// One attacking process. Started by the others.
    #[command(hide = true)]
    Attack(attack::AttackArgs),
}

#[derive(Debug, Clone, Args)]
struct WorldArgs {
    /// Simulated players online at the same time.
    #[arg(long, default_value_t = 3_000)]
    players: usize,
    /// Game server processes.
    #[arg(long, default_value_t = 4)]
    servers: usize,
    /// Game server processes at the end of the scaling chapter.
    #[arg(long, default_value_t = 8)]
    most_servers: usize,
    /// Rounds of the double-spending attack.
    #[arg(long, default_value_t = 2_000)]
    rounds: usize,
    /// Length of every pause, 1 is made for watching.
    #[arg(long, default_value_t = 1.0)]
    pace: f64,
}

#[derive(Debug, Clone, Args)]
struct RunArgs {
    #[command(flatten)]
    world: WorldArgs,
    /// Port of the page.
    #[arg(long, default_value_t = 7_474)]
    port: u16,
    /// Take the page from this directory.
    #[arg(long)]
    web_dir: Option<PathBuf>,
}

#[derive(Debug, Clone, Args)]
struct CaptureArgs {
    #[command(flatten)]
    world: WorldArgs,
    /// Log to write.
    #[arg(long)]
    out: PathBuf,
    /// Chapters to play, in this order; all by default. One that goes on from
    /// another runs that first.
    #[arg(long, value_delimiter = ',')]
    chapters: Vec<String>,
    /// Seconds of ordinary life before the first chapter ends, as background for act one.
    #[arg(long, default_value_t = 0)]
    living_secs: u64,
}

/// Everything that has to stay alive while the demo runs. Dropped in this order.
struct Stage {
    watcher: tokio::task::JoinHandle<()>,
    world: World,
    model: Option<Model>,
    db: Database,
    journals: PathBuf,
}

impl Drop for Stage {
    fn drop(&mut self) {
        self.watcher.abort();
        // Leftovers in the temporary directory do no harm.
        let _ = std::fs::remove_dir_all(&self.journals);
    }
}

async fn set_the_stage(args: &WorldArgs, log: Arc<Log>) -> Result<Stage> {
    if args.servers < 2 || args.players < args.servers * 2 || args.rounds < 2 {
        bail!("at least 2 servers, 2 players for each of them, and 2 rounds are needed");
    }
    log.now("boot", json!({ "step": "database" }));
    let db = Database::start().await?;
    let schema = "ledger".to_string();
    let econ = PgEconomy::connect(&db.url(), story::engine_config(&schema)).await?;
    econ.migrate().await?;
    log.now("boot", json!({ "step": "players" }));
    let model = seed_players(&econ, args.players, Scenario::Mixed).await?;
    let journals = std::env::temp_dir().join(format!("tm-demo-{}", std::process::id()));
    std::fs::create_dir_all(&journals)?;
    let workload = Workload {
        players: args.players,
        think_ms: (5_000, 10_000),
        rate: None,
        scenario: Scenario::Mixed,
        pool: 16,
        direct: true,
        jobs: true,
        auction_secs: (60, 240),
    };
    let fleet = Fleet::new(
        log.clone(),
        db.url(),
        schema.clone(),
        journals.clone(),
        workload,
    );
    let raw = ledger::connect(&db.url()).await?;
    let counting = ledger::connect(&db.url()).await?;
    let watcher = tokio::spawn(ledger::watch(
        log.clone(),
        counting,
        schema.clone(),
        Duration::from_millis(500),
    ));
    let mut world = World {
        log: log.clone(),
        econ,
        raw,
        url: db.url(),
        schema,
        fleet,
        pace: args.pace,
        rounds: args.rounds,
        players: args.players,
        servers: args.servers,
        most_servers: args.most_servers.max(1),
        sword: None,
    };
    world.prepare_story().await?;
    log.now(
        "setup",
        json!({ "players": args.players, "servers": args.servers, "machine": machine(),
                "postgres": "PostgreSQL 18, fsync on, synchronous_commit on, one Docker container",
                "date": chrono::Utc::now().format("%Y-%m-%d").to_string() }),
    );
    for slot in 0..args.servers {
        world.fleet.start(slot).await?;
    }
    let share = |slot: usize| (slot..args.players).step_by(args.servers).collect();
    for slot in 0..args.servers {
        world.fleet.take(slot, share(slot)).await?;
    }
    log.now("boot", json!({ "step": "open" }));
    Ok(Stage {
        watcher,
        world,
        model: Some(model),
        db,
        journals,
    })
}

async fn capture(args: CaptureArgs) -> Result<()> {
    let log = Arc::new(Log::create(&args.out)?);
    let mut stage = set_the_stage(&args.world, log.clone()).await?;
    let names: Vec<String> = if args.chapters.is_empty() {
        CHAPTERS
            .iter()
            .map(|(name, _)| (*name).to_string())
            .collect()
    } else {
        args.chapters.clone()
    };
    let opened = std::time::Instant::now();
    stage.world.beat(6.0).await;
    let mut failed = Vec::new();
    for name in names {
        eprintln!("chapter {name}");
        let Stage {
            world, model, db, ..
        } = &mut stage;
        if let Err(err) = world.chapter(&name, db, model).await {
            eprintln!("  FAILED: {err:#}");
            failed.push(name.clone());
        }
        if name == "day" {
            let left = Duration::from_secs(args.living_secs).saturating_sub(opened.elapsed());
            tokio::time::sleep(left).await;
        }
        world.beat(2.0).await;
    }
    log.now("end", json!({ "failed": failed }));
    log.flush()?;
    drop(stage);
    if !failed.is_empty() {
        bail!("chapters failed: {}", failed.join(", "));
    }
    Ok(())
}

async fn interactive(args: RunArgs) -> Result<()> {
    let path = std::env::temp_dir().join(format!("tm-demo-{}.jsonl", std::process::id()));
    let log = Arc::new(Log::create(&path)?);
    let (orders, mut inbox) = mpsc::unbounded_channel();
    let chapters: Vec<_> = CHAPTERS
        .iter()
        .map(|(id, title)| json!({ "id": id, "title": title }))
        .collect();
    let site = web::Site {
        source: web::Source::Live(log.clone()),
        state: json!({ "mode": "live", "chapters": chapters }),
        chapters: Some(orders),
        posts: None,
        dir: args.web_dir.clone(),
    };
    let (port, _server) = web::serve(site, args.port)
        .await
        .context("cannot open the port of the page")?;
    println!("Open http://127.0.0.1:{port}/ and choose a chapter. Ctrl+C ends the demo.");
    let mut stage = set_the_stage(&args.world, log.clone()).await?;
    loop {
        tokio::select! {
            order = inbox.recv() => {
                let Some(name) = order else { break };
                let Stage { world, model, db, .. } = &mut stage;
                if let Err(err) = world.chapter(&name, db, model).await {
                    eprintln!("chapter {name}: {err:#}");
                }
                // Clicks made meanwhile.
                while inbox.try_recv().is_ok() {}
            }
            _ = tokio::signal::ctrl_c() => break,
        }
    }
    log.flush()?;
    println!("Everything that happened is in {}", path.display());
    Ok(())
}

fn main() -> Result<()> {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()?;
    runtime.block_on(async {
        match Cli::parse().command {
            Command::Run(args) => interactive(args).await,
            Command::Capture(args) => {
                tokio::select! {
                    done = capture(args) => done,
                    _ = tokio::signal::ctrl_c() => bail!("interrupted"),
                }
            }
            Command::Render(args) => render::run(args).await,
            Command::Pod(args) => pod::run(*args).await,
            Command::Attack(args) => attack::run(args).await,
        }
    })
}
