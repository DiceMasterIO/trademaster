//! Black-box process-level End-to-End tests for the `trademaster-cli` binary.
//!
//! Spawns the real compiled `trademaster-cli` executable against isolated PostgreSQL 18 schemas,
//! exercises EVERY subcommand (`migrate`, `verify-invariants`, `checkpoint`, `debug-trade`,
//! `trace-item`, `debug-player`, `pause-trading`, `pause-auctions`, `quarantine`,
//! `set-template-rule`, `sweep`, `anonymize`), parses JSON outputs, and asserts non-zero exit
//! codes on invariant violations and malformed arguments.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use chrono::{Duration, Utc};
use serde_json::{Value, json};
use std::process::{Command, Output};
use trademaster_domain::{
    AccountId, AdminContext, BindingPolicy, ContainerId, CurrencyBucket, CurrencyId,
    IdempotencyKey, OperatorId, PostAuctionRequest, ProviderTxId, RealmId, SpendPriority,
    TemplateId,
};
use trademaster_pg::{PgConfig, PgEconomy};

const CLI_BIN: &str = env!("CARGO_BIN_EXE_trademaster-cli");

fn test_db_url() -> Option<String> {
    match std::env::var("DATABASE_URL") {
        Ok(url) if !url.trim().is_empty() => Some(url),
        _ => {
            assert!(
                std::env::var("CI").is_err(),
                "DATABASE_URL must be set when running in CI so CLI E2E tests never skip"
            );
            None
        }
    }
}

fn unique_schema(prefix: &str) -> String {
    let raw = uuid::Uuid::new_v4().simple().to_string();
    format!("{prefix}_{}", &raw[..12])
}

fn run_cli(database_url: &str, schema: &str, args: &[&str]) -> Output {
    // Trace logging proves no log line reaches stdout, which is parsed as JSON.
    Command::new(CLI_BIN)
        .env("RUST_LOG", "trace")
        .arg("--database-url")
        .arg(database_url)
        .arg("--schema")
        .arg(schema)
        .args(args)
        .output()
        .expect("failed to spawn trademaster-cli")
}

fn assert_cli_ok(output: &Output, label: &str) -> String {
    let stdout = String::from_utf8_lossy(&output.stdout).to_string();
    let stderr = String::from_utf8_lossy(&output.stderr).to_string();
    assert!(
        output.status.success(),
        "CLI `{label}` failed (status={:?})\nstdout:\n{stdout}\nstderr:\n{stderr}",
        output.status.code()
    );
    stdout
}

/// Zero-DB black-box argument validation test (always runs, even without PostgreSQL).
#[test]
fn cli_rejects_invalid_arguments_and_prints_help() {
    let help = Command::new(CLI_BIN).arg("--help").output().unwrap();
    assert!(help.status.success());
    let help_text = String::from_utf8_lossy(&help.stdout);
    for cmd in [
        "migrate",
        "verify-invariants",
        "checkpoint",
        "debug-trade",
        "debug-listing",
        "trace-item",
        "debug-player",
        "pause-trading",
        "pause-auctions",
        "quarantine",
        "set-template-rule",
        "anonymize",
        "sweep",
        "rollback",
        "chargeback",
        "reset-baseline",
        "refresh-baselines",
        "poll-risk",
        "risk-flags",
        "resolve-risk-flag",
        "risk-dead-letters",
        "retry-risk-dead-letter",
        "archive-partitions",
        "extend-payout-hold",
        "set-payout-hold",
        "outbox-consumers",
        "unregister-outbox-consumer",
        "sweep-failures",
        "rebase-ledger-totals",
    ] {
        assert!(help_text.contains(cmd), "help missing subcommand `{cmd}`");
    }

    // Missing required --database-url must exit non-zero.
    let no_url = Command::new(CLI_BIN)
        .env_remove("DATABASE_URL")
        .arg("verify-invariants")
        .output()
        .unwrap();
    assert!(!no_url.status.success());

    // Invalid boolean value for positional `paused` must exit non-zero.
    let bad_bool = Command::new(CLI_BIN)
        .arg("--database-url")
        .arg("postgres://localhost:5432/unused")
        .args([
            "pause-trading",
            "eu-1",
            "not_a_bool",
            "--operator",
            "gm",
            "--reason",
            "test",
        ])
        .output()
        .unwrap();
    assert!(!bad_bool.status.success());
}

/// Full black-box E2E walkthrough of EVERY `trademaster-cli` subcommand against live PostgreSQL 18,
/// including cursor-paginated forensic queries, LiveOps controls, GDPR erasure, and non-zero exit
/// verification when an invariant violation is detected!
#[tokio::test]
async fn cli_e2e_all_subcommands_live_postgres_and_tamper_exit_code() {
    let Some(url) = test_db_url() else {
        return;
    };
    let schema = unique_schema("tm_cli_e2e");

    // 1. Run `trademaster-cli migrate` (twice to prove idempotency).
    let mig1 = assert_cli_ok(&run_cli(&url, &schema, &["migrate"]), "migrate_1");
    assert!(mig1.contains(&schema));
    assert_cli_ok(&run_cli(&url, &schema, &["migrate"]), "migrate_2");

    // Connect a PgEconomy handle to the exact CLI-migrated schema and seed realistic player activity.
    let econ = PgEconomy::connect(&url, PgConfig::with_schema(&schema))
        .await
        .unwrap();
    let realm = RealmId::new("cli-live").unwrap();
    let alice = AccountId::new("cli_alice_pii").unwrap();
    let bob = AccountId::new("cli_bob").unwrap();
    let gold = CurrencyId::new("gold").unwrap();
    let bag = ContainerId::new("backpack").unwrap();
    let ctx = AdminContext::new(OperatorId::new("gm_seed").unwrap(), "seed_cli_e2e").unwrap();

    econ.admin()
        .grant_currency(
            &ctx,
            &realm,
            &bob,
            None,
            &gold,
            CurrencyBucket::Free,
            None,
            1_000,
            &IdempotencyKey::new("cli_g1").unwrap(),
        )
        .await
        .unwrap();
    let sword = econ
        .admin()
        .mint_item(
            &ctx,
            &realm,
            &TemplateId::new("starblade").unwrap(),
            &alice,
            None,
            &bag,
            2,
            BindingPolicy::Unbound,
            json!({ "tier": 5 }),
            &IdempotencyKey::new("cli_m1").unwrap(),
        )
        .await
        .unwrap();
    let split = econ
        .player()
        .split_item(
            &realm,
            &alice,
            sword.instance_id,
            1,
            &IdempotencyKey::new("cli_sp1").unwrap(),
        )
        .await
        .unwrap();

    let trade = econ
        .player()
        .open_trade(
            &realm,
            &alice,
            None,
            &bob,
            None,
            Duration::minutes(5),
            &IdempotencyKey::new("cli_open").unwrap(),
        )
        .await
        .unwrap();
    econ.player()
        .add_trade_item(
            &realm,
            &alice,
            trade.trade_id,
            split.child.instance_id,
            &IdempotencyKey::new("cli_add").unwrap(),
        )
        .await
        .unwrap();
    let trade = econ
        .player()
        .set_trade_currency(
            &realm,
            &bob,
            trade.trade_id,
            &gold,
            400,
            SpendPriority::SoonestExpiringFirst,
            &IdempotencyKey::new("cli_cur").unwrap(),
        )
        .await
        .unwrap();
    // Force a rejected stale commit so `debug-trade` proves interleaving of committed + rejected entries.
    let _ = econ
        .player()
        .commit_trade(
            &realm,
            &alice,
            trade.trade_id,
            trade.revision - 1,
            &IdempotencyKey::new("cli_stale").unwrap(),
        )
        .await
        .unwrap_err();
    econ.player()
        .confirm_trade(
            &realm,
            &alice,
            trade.trade_id,
            trade.revision,
            &IdempotencyKey::new("cli_ca").unwrap(),
        )
        .await
        .unwrap();
    econ.player()
        .confirm_trade(
            &realm,
            &bob,
            trade.trade_id,
            trade.revision,
            &IdempotencyKey::new("cli_cb").unwrap(),
        )
        .await
        .unwrap();
    econ.player()
        .commit_trade(
            &realm,
            &alice,
            trade.trade_id,
            trade.revision,
            &IdempotencyKey::new("cli_com").unwrap(),
        )
        .await
        .unwrap();

    // 2. `verify-invariants` returns exit 0 and clean JSON report with non-zero counts.
    let inv_out = assert_cli_ok(
        &run_cli(&url, &schema, &["verify-invariants"]),
        "verify-invariants",
    );
    let inv_json: Value = serde_json::from_str(&inv_out).unwrap();
    assert_eq!(inv_json["violations"].as_array().unwrap().len(), 0);
    assert_eq!(inv_json["items_checked"].as_u64().unwrap(), 2);
    assert_eq!(inv_json["trades_checked"].as_u64().unwrap(), 1);
    assert!(inv_json["ledger_entries_checked"].as_u64().unwrap() >= 6);

    // 3. `checkpoint` returns exit 0 with balanced gold checkpoint.
    let cp_out = assert_cli_ok(&run_cli(&url, &schema, &["checkpoint"]), "checkpoint");
    let cp_json: Value = serde_json::from_str(&cp_out).unwrap();
    let cps = cp_json.as_array().unwrap();
    assert_eq!(cps.len(), 1);
    assert_eq!(cps[0]["currency_id"], "gold");
    assert_eq!(cps[0]["net_account_sum"], 0);
    assert_eq!(cps[0]["net_ledger_sum"], 0);

    // 4. `debug-trade` cursor pagination across page 1 -> page 2 via `--cursor`.
    let tid_str = trade.trade_id.to_string();
    let dt1_out = assert_cli_ok(
        &run_cli(
            &url,
            &schema,
            &["debug-trade", "cli-live", &tid_str, "--limit", "3"],
        ),
        "debug-trade_p1",
    );
    let dt1: Value = serde_json::from_str(&dt1_out).unwrap();
    assert_eq!(dt1["items"].as_array().unwrap().len(), 3);
    let cursor1 = dt1["next_cursor"]
        .as_str()
        .expect("expected next_cursor on page 1");
    let dt2_out = assert_cli_ok(
        &run_cli(
            &url,
            &schema,
            &[
                "debug-trade",
                "cli-live",
                &tid_str,
                "--cursor",
                cursor1,
                "--limit",
                "50",
            ],
        ),
        "debug-trade_p2",
    );
    let dt2: Value = serde_json::from_str(&dt2_out).unwrap();
    let mut all_trade_items = dt1["items"].as_array().unwrap().clone();
    all_trade_items.extend(dt2["items"].as_array().unwrap().clone());
    assert!(
        all_trade_items
            .iter()
            .any(|e| e["kind"] == "rejected" && e["error_code"] == "StaleTradeRevision")
    );
    assert!(
        all_trade_items
            .iter()
            .any(|e| e["kind"] == "committed" && e["event_type"] == "TradeCommitted")
    );

    // 5. `trace-item` shows split -> trade add -> trade commit lineage.
    let child_str = split.child.instance_id.to_string();
    let ti_out = assert_cli_ok(
        &run_cli(&url, &schema, &["trace-item", "cli-live", &child_str]),
        "trace-item",
    );
    let ti: Value = serde_json::from_str(&ti_out).unwrap();
    assert!(ti["items"].as_array().unwrap().len() >= 3);

    // 6. `debug-player` with `--limit` returns Alice's timeline.
    let dp_out = assert_cli_ok(
        &run_cli(
            &url,
            &schema,
            &["debug-player", "cli-live", "cli_alice_pii", "--limit", "50"],
        ),
        "debug-player",
    );
    let dp: Value = serde_json::from_str(&dp_out).unwrap();
    assert!(dp["items"].as_array().unwrap().len() >= 5);

    // 7. LiveOps circuit breakers, quarantine, and template rule commands.
    assert_cli_ok(
        &run_cli(
            &url,
            &schema,
            &[
                "pause-trading",
                "cli-live",
                "true",
                "--operator",
                "gm_cli",
                "--reason",
                "incident_42",
            ],
        ),
        "pause-trading_true",
    );
    assert_cli_ok(
        &run_cli(
            &url,
            &schema,
            &[
                "pause-auctions",
                "cli-live",
                "true",
                "--operator",
                "gm_cli",
                "--reason",
                "incident_42",
            ],
        ),
        "pause-auctions_true",
    );
    assert_cli_ok(
        &run_cli(
            &url,
            &schema,
            &[
                "quarantine",
                "cli-live",
                "cli_alice_pii",
                "true",
                "--operator",
                "gm_cli",
                "--reason",
                "audit_hold",
            ],
        ),
        "quarantine_true",
    );
    let rule_out = assert_cli_ok(
        &run_cli(
            &url,
            &schema,
            &[
                "set-template-rule",
                "cli-live",
                "starblade",
                "--max-stack",
                "10",
                "--binding",
                "account_bound",
                "--retired",
                "--frozen",
                "--operator",
                "gm_cli",
                "--reason",
                "hotfix_1",
            ],
        ),
        "set-template-rule",
    );
    let rule_json: Value = serde_json::from_str(&rule_out).unwrap();
    assert_eq!(rule_json["max_stack_size"], 10);
    assert_eq!(rule_json["binding_policy"], "account_bound");
    assert_eq!(rule_json["retired"], true);
    assert_eq!(rule_json["frozen"], true);

    // Verify circuit breaker actually blocks player open_trade!
    let paused_err = econ
        .player()
        .open_trade(
            &realm,
            &alice,
            None,
            &bob,
            None,
            Duration::minutes(5),
            &IdempotencyKey::new("cli_blocked_open").unwrap(),
        )
        .await
        .unwrap_err();
    assert_eq!(paused_err.code(), "CircuitBreakerActive");

    // Lift breakers & quarantine via CLI.
    assert_cli_ok(
        &run_cli(
            &url,
            &schema,
            &[
                "pause-trading",
                "cli-live",
                "false",
                "--operator",
                "gm_cli",
                "--reason",
                "resolved",
            ],
        ),
        "pause-trading_false",
    );
    assert_cli_ok(
        &run_cli(
            &url,
            &schema,
            &[
                "pause-auctions",
                "cli-live",
                "false",
                "--operator",
                "gm_cli",
                "--reason",
                "resolved",
            ],
        ),
        "pause-auctions_false",
    );
    assert_cli_ok(
        &run_cli(
            &url,
            &schema,
            &[
                "quarantine",
                "cli-live",
                "cli_alice_pii",
                "false",
                "--operator",
                "gm_cli",
                "--reason",
                "cleared",
            ],
        ),
        "quarantine_false",
    );

    // 8. `sweep` runs cleanly and returns valid JSON report including Phase 2 auction fields.
    let sw_out = assert_cli_ok(
        &run_cli(&url, &schema, &["sweep", "--batch-size", "50"]),
        "sweep",
    );
    let sw_json: Value = serde_json::from_str(&sw_out).unwrap();
    assert_eq!(sw_json["maintenance"]["acquired_lock"], true);
    assert!(sw_json["expired_auctions"].is_u64());
    assert!(sw_json["settled_payouts"].is_u64());

    // 8b. Phase 2 & LiveOps CLI subcommands: auction + debug-listing, IAP chargeback,
    //     3-mode rollback (dry-run), baseline reset/refresh, risk polling/triage, and partition archival.
    // Unfreeze starblade so Alice can list the remaining sword on the Auction House.
    assert_cli_ok(
        &run_cli(
            &url,
            &schema,
            &[
                "set-template-rule",
                "cli-live",
                "starblade",
                "--max-stack",
                "10",
                "--binding",
                "unbound",
                "--retired",
                "false",
                "--frozen",
                "false",
                "--operator",
                "gm_cli",
                "--reason",
                "unfreeze_for_ah",
            ],
        ),
        "unfreeze_starblade",
    );
    let listing = econ
        .player()
        .create_auction(
            &PostAuctionRequest {
                realm_id: realm.clone(),
                seller_account_id: alice.clone(),
                seller_character_id: None,
                instance_id: sword.instance_id,
                valuation_bucket: Some("mythic".to_string()),
                currency_id: gold.clone(),
                starting_bid: 100,
                min_increment: 10,
                buyout_price: Some(250),
                listing_deposit: 10,
                deposit_spend_priority: SpendPriority::SoonestExpiringFirst,
                tax_bps: 500,
                extend_on_late_bid_secs: 300,
                expires_at: Utc::now() + Duration::hours(1),
            },
            &IdempotencyKey::new("cli_ah_post").unwrap(),
        )
        .await
        .unwrap();
    // Bob buys out the listing.
    econ.player()
        .buyout_auction(
            &realm,
            listing.listing_id,
            &bob,
            None,
            &bag,
            SpendPriority::SoonestExpiringFirst,
            &IdempotencyKey::new("cli_ah_buyout").unwrap(),
        )
        .await
        .unwrap();

    // `debug-listing` replays the auction lifecycle.
    let dl_out = assert_cli_ok(
        &run_cli(
            &url,
            &schema,
            &[
                "debug-listing",
                "cli-live",
                &listing.listing_id.to_string(),
                "--limit",
                "50",
            ],
        ),
        "debug-listing",
    );
    let dl_json: Value = serde_json::from_str(&dl_out).unwrap();
    assert!(dl_json["items"].as_array().unwrap().len() >= 2);

    // `rollback` in dry-run mode against the committed P2P trade tx.
    let trade_tx_id = all_trade_items
        .iter()
        .find(|e| e["kind"] == "committed" && e["event_type"] == "TradeCommitted")
        .and_then(|e| e["tx_id"].as_str())
        .expect("TradeCommitted tx_id");
    let rb_out = assert_cli_ok(
        &run_cli(
            &url,
            &schema,
            &[
                "rollback",
                "cli-live",
                trade_tx_id,
                "--mode",
                "dry-run",
                "--operator",
                "gm_cli",
                "--reason",
                "audit_dry_run",
            ],
        ),
        "rollback_dry_run",
    );
    let rb_json: Value = serde_json::from_str(&rb_out).unwrap();
    assert_eq!(rb_json["mode"], "dry_run");
    assert_eq!(rb_json["executed"], false);

    // `chargeback` claws back an IAP currency grant via provider transaction ID.
    let ptx = ProviderTxId::new("stripe_cli_tx_001").unwrap();
    econ.admin()
        .grant_currency_with_provider(
            &ctx,
            &realm,
            &ptx,
            &bob,
            None,
            &gold,
            CurrencyBucket::Paid,
            None,
            500,
            &IdempotencyKey::new("cli_iap_grant").unwrap(),
        )
        .await
        .unwrap();
    let cb_out = assert_cli_ok(
        &run_cli(
            &url,
            &schema,
            &[
                "chargeback",
                "cli-live",
                "stripe_cli_tx_001",
                "--operator",
                "billing_bot",
                "--reason",
                "fraud_dispute",
            ],
        ),
        "chargeback",
    );
    let cb_json: Value = serde_json::from_str(&cb_out).unwrap();
    assert_eq!(cb_json["clawed_back_amount"], 500);

    // `refresh-baselines`, `reset-baseline`, `poll-risk`, `risk-flags`, and `archive-partitions`.
    let ref_out = assert_cli_ok(
        &run_cli(&url, &schema, &["refresh-baselines"]),
        "refresh-baselines",
    );
    let ref_json: Value = serde_json::from_str(&ref_out).unwrap();
    assert!(ref_json["baselines_updated"].is_u64());

    let rst_out = assert_cli_ok(
        &run_cli(
            &url,
            &schema,
            &[
                "reset-baseline",
                "cli-live",
                "starblade",
                "--discovery-hours",
                "24",
                "--operator",
                "gm_cli",
                "--reason",
                "patch_1_0",
            ],
        ),
        "reset-baseline",
    );
    let rst_json: Value = serde_json::from_str(&rst_out).unwrap();
    assert_eq!(rst_json["discovery_hours"], 24);

    let pr_out = assert_cli_ok(
        &run_cli(
            &url,
            &schema,
            &[
                "poll-risk",
                "--consumer-id",
                "cli_test",
                "--batch-size",
                "500",
            ],
        ),
        "poll-risk",
    );
    let pr_json: Value = serde_json::from_str(&pr_out).unwrap();
    assert!(pr_json["flags"].is_array());
    assert!(pr_json["interrupted_by"].is_null());

    let rf_out = assert_cli_ok(
        &run_cli(&url, &schema, &["risk-flags", "cli-live", "--limit", "50"]),
        "risk-flags",
    );
    let rf_json: Value = serde_json::from_str(&rf_out).unwrap();
    assert!(rf_json.is_array());

    // If any flag was emitted, resolve it via `resolve-risk-flag`.
    if let Some(first_flag_id) = rf_json
        .as_array()
        .and_then(|arr| arr.first())
        .and_then(|f| f["flag_id"].as_str())
    {
        let res_out = assert_cli_ok(
            &run_cli(
                &url,
                &schema,
                &[
                    "resolve-risk-flag",
                    "cli-live",
                    first_flag_id,
                    "dismissed",
                    "--operator",
                    "gm_cli",
                    "--reason",
                    "test_triage",
                ],
            ),
            "resolve-risk-flag",
        );
        let res_json: Value = serde_json::from_str(&res_out).unwrap();
        assert_eq!(res_json["status"], "dismissed");
    }

    let arch_out = assert_cli_ok(
        &run_cli(
            &url,
            &schema,
            &["archive-partitions", "--retention-days", "90"],
        ),
        "archive-partitions",
    );
    let arch_json: Value = serde_json::from_str(&arch_out).unwrap();
    assert_eq!(arch_json["retention_days"], 90);
    assert!(arch_json["detached_partitions"].is_array());

    // Safety guard: `--drop-after-export` without `--output-dir` must exit non-zero.
    let bad_drop = run_cli(
        &url,
        &schema,
        &[
            "archive-partitions",
            "--retention-days",
            "90",
            "--drop-after-export",
        ],
    );
    assert!(!bad_drop.status.success());

    // Full detach + stream .ndjson.gz + SHA-256 manifest + drop via CLI against historical partitions.
    let cli_arch_dir = std::env::temp_dir().join(format!("tm_cli_arch_{schema}"));
    let cli_arch_dir_str = cli_arch_dir.to_string_lossy().to_string();
    let full_arch_out = assert_cli_ok(
        &run_cli(
            &url,
            &schema,
            &[
                "archive-partitions",
                "--retention-days",
                "0",
                "--output-dir",
                &cli_arch_dir_str,
                "--drop-after-export",
                "--operator",
                "gm_cli",
                "--reason",
                "retention",
            ],
        ),
        "archive-partitions_full",
    );
    let full_arch_json: Value = serde_json::from_str(&full_arch_out).unwrap();
    let archived_arr = full_arch_json["archived"].as_array().unwrap();
    let dropped_arr = full_arch_json["dropped"].as_array().unwrap();
    assert!(
        !archived_arr.is_empty(),
        "expected pre-created past weekly partitions to be archived and dropped"
    );
    assert_eq!(archived_arr.len(), dropped_arr.len());
    for entry in archived_arr {
        assert_eq!(entry["dropped"], true);
        assert!(std::path::Path::new(entry["file_path"].as_str().unwrap()).exists());
        assert!(std::path::Path::new(entry["manifest_path"].as_str().unwrap()).exists());
    }
    let _ = std::fs::remove_dir_all(&cli_arch_dir);

    // 9. `anonymize` scrubs Alice's external PII and returns her opaque SubjectId.
    let an_out = assert_cli_ok(
        &run_cli(
            &url,
            &schema,
            &[
                "anonymize",
                "cli-live",
                "cli_alice_pii",
                "--operator",
                "dpo_bot",
                "--reason",
                "gdpr_art17",
            ],
        ),
        "anonymize",
    );
    let an_json: Value = serde_json::from_str(&an_out).unwrap();
    assert!(an_json["external_account_id"].is_null());
    assert!(an_json["anonymized_at"].is_string());
    let subject_id_str = an_json["subject_id"].as_str().unwrap();

    // Post-anonymization `debug-player` works by opaque SubjectId UUID!
    let dp_anon = assert_cli_ok(
        &run_cli(
            &url,
            &schema,
            &["debug-player", "cli-live", subject_id_str, "--limit", "50"],
        ),
        "debug-player_post_anon",
    );
    let dp_anon_json: Value = serde_json::from_str(&dp_anon).unwrap();
    assert!(dp_anon_json["items"].as_array().unwrap().len() >= 6);

    // Nothing needs re-basing on a database whose history is complete.
    let rebase = assert_cli_ok(
        &run_cli(
            &url,
            &schema,
            &[
                "rebase-ledger-totals",
                "cli-live",
                "--operator",
                "gm",
                "--reason",
                "check",
                "--execute",
            ],
        ),
        "rebase-ledger-totals",
    );
    let rebase: Value = serde_json::from_str(&rebase).unwrap();
    assert_eq!(rebase["accounts_adjusted"], 0);
    assert_eq!(rebase["executed"], false);

    // 10. Negative CLI test: empty `--reason` rejected with non-zero exit code.
    let empty_reason = run_cli(
        &url,
        &schema,
        &[
            "pause-trading",
            "cli-live",
            "true",
            "--operator",
            "gm",
            "--reason",
            "   ",
        ],
    );
    assert!(!empty_reason.status.success());

    // 11. Negative CLI test: corrupt an invariant in SQL and prove `verify-invariants` EXITS NON-ZERO!
    trademaster_pg::stmt::query(&format!(
        "UPDATE {schema}.currency_accounts SET balance = balance + 1 WHERE account_key LIKE 'player:%'"
    ))
    .execute(econ.pool())
    .await
    .unwrap();
    let bad_inv = run_cli(&url, &schema, &["verify-invariants"]);
    assert!(
        !bad_inv.status.success(),
        "verify-invariants MUST exit non-zero when an invariant violation exists!"
    );
    let bad_stdout = String::from_utf8_lossy(&bad_inv.stdout);
    let bad_json: Value = serde_json::from_str(&bad_stdout).unwrap();
    assert!(
        !bad_json["violations"].as_array().unwrap().is_empty(),
        "violations array must be populated on tamper"
    );

    // Cleanup isolated schema.
    let _ = trademaster_pg::stmt::query(&format!("DROP SCHEMA IF EXISTS {schema} CASCADE"))
        .execute(econ.pool())
        .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn sweep_exits_nonzero_and_names_the_rows_it_could_not_complete() {
    let Some(url) = test_db_url() else { return };
    let schema = unique_schema("cli_sweep");
    let econ = PgEconomy::connect(&url, PgConfig::with_schema(&schema))
        .await
        .unwrap();
    econ.migrate().await.unwrap();
    // An expired lock on an item whose owner is unreadable.
    trademaster_pg::stmt::query(&format!(
        "INSERT INTO {schema}.item_instances \
            (instance_id, realm_id, template_id, account_id, container_id, quantity, binding_policy, \
             lock_kind, lock_ref, lock_expires_at) \
            VALUES (gen_random_uuid(), 'eu', 'ore', '', 'bag', 1, 'unbound', 'mail', 'm', now() - interval '1 hour')"
    ))
    .execute(econ.pool())
    .await
    .unwrap();
    let out = run_cli(&url, &schema, &["sweep"]);
    assert!(!out.status.success());
    let report: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(report["failures"]["locks"][0]["realm_id"], "eu");
    assert_eq!(report["expired_locks"], 0);
    trademaster_pg::stmt::query(&format!("DROP SCHEMA {schema} CASCADE"))
        .execute(econ.pool())
        .await
        .unwrap();
}
