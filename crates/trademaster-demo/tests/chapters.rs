//! Plays every chapter quickly and checks what it claims, from the log alone.
//!
//! Needs Docker, because the demo starts a database of its own and kills it.
#![allow(clippy::unwrap_used, clippy::expect_used)]

use serde_json::Value;
use std::collections::HashMap;
use std::process::{Command, Stdio};

fn docker_works() -> bool {
    Command::new("docker")
        .arg("info")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .is_ok_and(|s| s.success())
}

#[test]
fn every_chapter_holds() {
    if !docker_works() {
        assert!(
            std::env::var("CI").is_err(),
            "Docker must work in CI so that this test never silently skips"
        );
        eprintln!("skipped: Docker does not work here");
        return;
    }
    let path = std::env::temp_dir().join(format!("tm-demo-test-{}.jsonl", std::process::id()));
    let status = Command::new(env!("CARGO_BIN_EXE_trademaster-demo"))
        .args([
            "capture",
            "--players=240",
            "--servers=3",
            "--most-servers=4",
            "--rounds=120",
            "--pace=0.12",
        ])
        .arg(format!("--out={}", path.display()))
        .status()
        .unwrap();
    let text = std::fs::read_to_string(&path).unwrap();
    let log: Vec<Value> = text
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    let of = |kind: &'static str| log.iter().filter(move |e| e["k"] == kind);
    let problems: Vec<&Value> = of("problem").collect();
    assert!(problems.is_empty(), "{problems:?}");
    for end in of("chapter").filter(|c| c["st"] == "end") {
        assert!(end["error"].is_null(), "{end}");
    }
    assert!(status.success(), "the run failed: {status}");
    std::fs::remove_file(&path).unwrap();

    let marks: HashMap<&str, &Value> = of("mark")
        .map(|m| (m["id"].as_str().unwrap(), &m["v"]))
        .collect();
    let proofs: HashMap<&str, &Value> = of("proof")
        .inspect(|p| assert_eq!(p["ok"], true, "{p}"))
        .map(|p| (p["id"].as_str().unwrap(), &p["v"]))
        .collect();
    let number = |chapter: &str, name: &str| {
        proofs[chapter][name]
            .as_f64()
            .unwrap_or_else(|| panic!("{chapter}: no number {name}"))
    };

    // Act one: what the player sees next to the calls.
    assert_eq!(marks["trade.after"]["owner"], "tobin");
    assert_eq!(marks["auction.sold"]["owner"], "isolde");
    assert!(marks["trace"].as_array().unwrap().len() >= 10);
    let refusal = |id: &str| of("call").find(|c| c["id"] == id).unwrap()["code"].clone();
    assert_eq!(refusal("trade.stale"), "StaleTradeRevision");
    assert_eq!(refusal("bind.refused"), "ItemBound");
    assert_eq!(refusal("lock.refused"), "ItemAlreadyLocked");
    assert_eq!(refusal("rule.refused"), "CircuitBreakerActive");

    // Act two. The naive version must really fail, or the comparison would show nothing.
    assert!(marks["dupe.naive"]["twice"].as_u64().unwrap() > 0);
    assert_eq!(number("dupe", "attempts"), 240.0);
    assert_eq!(number("dupe", "delivered"), 120.0);
    assert_eq!(number("retry", "transactions"), 1.0);
    assert!(number("kill", "open") >= 1.0);
    assert_eq!(number("kill", "twice"), 0.0);
    assert!(number("database", "confirmed") > 100.0);
    assert_eq!(number("database", "lost"), 0.0);
    assert_eq!(number("rolling", "servers"), 3.0);
    assert_eq!(proofs["sellers"]["held"], true);
    assert_eq!(refusal("stolen.refused"), "RollbackBlocked");
    assert_eq!(proofs["stolen"]["owner"], "isolde");

    // Act three. The counter must notice the money that was added behind the engine's back.
    assert_eq!(proofs["scale"]["steps"].as_array().unwrap().len(), 3);
    assert_eq!(number("tamper", "found"), 1_000_000.0);
    assert_eq!(number("tamper", "after"), 0.0);
    assert!(number("audit", "confirmed") > 1_000.0);
    for nothing in ["problems", "missing", "dupes"] {
        assert_eq!(number("audit", nothing), 0.0);
    }
}

/// On the page, people click whatever sounds best first.
#[test]
fn a_chapter_runs_what_it_goes_on_from_first() {
    if !docker_works() {
        assert!(std::env::var("CI").is_err(), "Docker must work in CI");
        eprintln!("skipped: Docker does not work here");
        return;
    }
    let path = std::env::temp_dir().join(format!("tm-demo-order-{}.jsonl", std::process::id()));
    let status = Command::new(env!("CARGO_BIN_EXE_trademaster-demo"))
        .args([
            "capture",
            "--players=60",
            "--servers=2",
            "--rounds=60",
            "--pace=0.12",
            "--chapters=stolen,tamper,dupe",
        ])
        .arg(format!("--out={}", path.display()))
        .status()
        .unwrap();
    assert!(status.success(), "the run failed: {status}");
    let text = std::fs::read_to_string(&path).unwrap();
    std::fs::remove_file(&path).unwrap();
    let begun: Vec<String> = text
        .lines()
        .map(|l| serde_json::from_str::<Value>(l).unwrap())
        .filter(|e| e["k"] == "chapter" && e["st"] == "begin")
        .map(|e| e["id"].as_str().unwrap().to_string())
        .collect();
    let expected = ["day", "dupe", "stolen", "sellers", "tamper", "dupe"];
    assert_eq!(begun, expected);
}
