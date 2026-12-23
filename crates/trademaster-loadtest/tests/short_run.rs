//! About a minute of load with faults. See `docs/load-testing.md` for full runs.
#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::process::Command;

fn run(extra: &[&str]) {
    let Ok(url) = std::env::var("DATABASE_URL") else {
        assert!(
            std::env::var("CI").is_err(),
            "DATABASE_URL must be set in CI so PostgreSQL tests never silently skip"
        );
        eprintln!("skipped: DATABASE_URL is not set");
        return;
    };
    let status = Command::new(env!("CARGO_BIN_EXE_trademaster-loadtest"))
        .args([
            "run",
            "--players=300",
            "--pods=3",
            "--pool=8",
            "--warmup-secs=3",
            "--think-ms=500:1500",
            "--auction-secs=10:30",
            "--jobs",
        ])
        .args(extra)
        .env("DATABASE_URL", url)
        .status()
        .unwrap();
    assert!(status.success(), "the load test failed: {status}");
}

#[test]
fn nothing_is_lost_or_doubled_while_pods_and_connections_die() {
    run(&[
        "--secs=45",
        "--chaos=kill-pod=7",
        "--chaos=cut=5",
        "--chaos=terminate=11",
        "--chaos=silence=19",
        "--chaos=rolling=23",
    ]);
}

/// Restarts the database, so it only runs when told which container it may stop.
#[test]
fn nothing_is_lost_or_doubled_while_the_database_restarts() {
    let Ok(container) = std::env::var("TM_LOADTEST_DB_CONTAINER") else {
        eprintln!("skipped: TM_LOADTEST_DB_CONTAINER is not set");
        return;
    };
    run(&[
        "--secs=45",
        "--chaos=restart-db=14",
        "--chaos=kill-db=18",
        "--chaos=kill-pod=11",
        &format!("--db-container={container}"),
    ]);
}
