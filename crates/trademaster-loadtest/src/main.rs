//! Load, scaling, and crash tests for the Trademaster PostgreSQL engine.
//!
//! See `docs/load-testing.md` for how to run it and how to read the results.

mod audit;
mod coordinator;
mod database;
mod journal;
mod ops;
mod pod;
mod proxy;
mod report;

use clap::{Parser, Subcommand};

#[derive(Parser)]
#[command(version, about)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Simulates players on several game server processes and audits the database afterwards.
    Run(Box<coordinator::RunArgs>),
    /// One game server process. Started by `run`.
    #[command(hide = true)]
    Pod(Box<pod::PodArgs>),
}

fn main() -> anyhow::Result<()> {
    let threads = match std::env::var("TM_LOADTEST_THREADS") {
        Ok(n) => n.parse()?,
        Err(_) => 4,
    };
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(threads)
        .enable_all()
        .build()?;
    runtime.block_on(async {
        match Cli::parse().command {
            Command::Run(args) => coordinator::run(*args).await,
            Command::Pod(args) => pod::run(*args).await,
        }
    })
}
