//! Process-level tests for operator safety: partial updates, secrets, confirmation
//! requirements, and the commands for stuck consumers, sweeps and payout holds.

#![allow(clippy::unwrap_used, clippy::expect_used)]

mod common;

use chrono::{Duration, Utc};
use common::{Db, run_cli, stderr_of, stdout_json};
use serde_json::{Value, json};
use std::process::{Command, Output, Stdio};
use trademaster_domain::{
    AccountId, AdminContext, BindingPolicy, ContainerId, IdempotencyKey, OperatorId,
    PostAuctionRequest, RealmId, SpendPriority, TemplateId,
};

const OPS: [&str; 4] = ["--operator", "gm", "--reason", "test"];

fn rule(db: &Db, args: &[&str]) -> Output {
    let mut all = vec!["set-template-rule", "eu", "sword"];
    all.extend_from_slice(args);
    all.extend_from_slice(&OPS);
    db.run(&all)
}

async fn stored_rule(db: &Db) -> Option<(i64, String, bool, bool)> {
    let schema = &db.schema;
    trademaster_pg::stmt::query_as(&format!(
        "SELECT max_stack_size, binding_policy, retired, frozen FROM {schema}.template_rules \
         WHERE realm_id = 'eu' AND template_id = 'sword'"
    ))
    .fetch_optional(db.econ.pool())
    .await
    .unwrap()
}

#[tokio::test]
async fn set_template_rule_changes_only_the_given_fields() {
    let Some(db) = Db::create("cli_rule").await else {
        return;
    };
    stdout_json(&rule(
        &db,
        &[
            "--max-stack",
            "5",
            "--binding",
            "character_bound",
            "--retired",
            "true",
            "--frozen",
            "false",
        ],
    ));

    let out = stdout_json(&rule(&db, &["--frozen"]));
    assert_eq!(out["max_stack_size"], 5);
    assert_eq!(out["binding_policy"], "character_bound");
    assert_eq!(out["retired"], true);
    assert_eq!(out["frozen"], true);

    stdout_json(&rule(&db, &["--frozen", "false", "--retired=false"]));
    assert_eq!(
        stored_rule(&db).await,
        Some((5, "character_bound".to_string(), false, false))
    );
    db.drop_schema().await;
}

#[tokio::test]
async fn set_template_rule_needs_every_field_to_create_a_rule_and_one_to_change_it() {
    let Some(db) = Db::create("cli_rule_new").await else {
        return;
    };
    let out = rule(&db, &["--frozen"]);
    assert!(!out.status.success());
    let err = stderr_of(&out);
    for flag in ["--max-stack", "--binding", "--retired"] {
        assert!(err.contains(flag), "{err}");
    }
    assert_eq!(stored_rule(&db).await, None);

    let out = rule(&db, &[]);
    assert!(!out.status.success());
    db.drop_schema().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn set_template_rule_keeps_a_change_committed_while_it_was_waiting() {
    let Some(db) = Db::create("cli_rule_race").await else {
        return;
    };
    stdout_json(&rule(
        &db,
        &[
            "--max-stack",
            "5",
            "--binding",
            "unbound",
            "--retired",
            "false",
            "--frozen",
            "false",
        ],
    ));
    let schema = db.schema.clone();
    let mut other = db.econ.pool().begin().await.unwrap();
    trademaster_pg::stmt::query(&format!(
        "UPDATE {schema}.template_rules SET max_stack_size = 2 WHERE template_id = 'sword'"
    ))
    .execute(&mut *other)
    .await
    .unwrap();

    let child = db
        .command(&["set-template-rule", "eu", "sword", "--frozen"])
        .args(OPS)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(800)).await;
    other.commit().await.unwrap();

    let out = child.wait_with_output().unwrap();
    assert!(out.status.success(), "{}", stderr_of(&out));
    assert_eq!(
        stored_rule(&db).await,
        Some((2, "unbound".to_string(), false, true))
    );
    db.drop_schema().await;
}

fn assert_no_secret(out: &Output, secrets: &[&str]) {
    let all = format!("{}{}", String::from_utf8_lossy(&out.stdout), stderr_of(out));
    for secret in secrets {
        assert!(!all.contains(secret), "`{secret}` leaked:\n{all}");
    }
    assert!(!all.contains("panicked"), "{all}");
}

#[test]
fn help_never_prints_the_database_password() {
    for args in [&["--help"][..], &["sweep", "--help"], &["help"]] {
        let out = Command::new(env!("CARGO_BIN_EXE_trademaster-cli"))
            .args(args)
            .env(
                "DATABASE_URL",
                "postgres://ops:Sup3rSecretPw@db.internal:5432/economy",
            )
            .output()
            .unwrap();
        assert!(out.status.success());
        assert_no_secret(&out, &["Sup3rSecretPw"]);
    }
}

#[test]
fn errors_never_print_the_database_password() {
    let cases = [
        // Not a number where the port belongs.
        "postgres://ops:Sup3rSecretPw@localhost:notaport/economy",
        // Unencoded reserved characters shift the password into the host or database name.
        "postgres://ops:Sup3r#SecretPw@localhost:1/economy",
        "postgres://ops:Sup3r/SecretPw@localhost:1/economy",
        "postgres://ops:Sup3r?SecretPw@localhost:1/economy",
        "postgres://ops:Sup3rSecretPw@localhost:1/economy?sslmode=nonsense",
        "postgres://localhost:1/economy?password=Sup3rSecretPw&sslmode=nonsense",
    ];
    for url in cases {
        let out = run_cli(url, "ledger", &["verify-invariants"]);
        assert!(!out.status.success(), "{url}");
        assert_no_secret(&out, &["Sup3r", "SecretPw"]);
    }

    let stray = Command::new(env!("CARGO_BIN_EXE_trademaster-cli"))
        .args(["sweep", "postgres://ops:Sup3rSecretPw@localhost/economy"])
        .env_remove("DATABASE_URL")
        .output()
        .unwrap();
    assert!(!stray.status.success());
    assert_no_secret(&stray, &["Sup3rSecretPw"]);
}

#[test]
fn no_query_parameter_value_is_printed() {
    // sqlx warns about parameters it does not know and repeats their value.
    for name in [
        "PASSWORD",
        "Password",
        "pass%57ord",
        "sslpassword",
        "SSLPASSWORD",
        "pwd",
    ] {
        // The invalid `sslmode` ends parsing right after the parameter under test.
        let url =
            format!("postgres://localhost:1/economy?{name}=hunter2%2Bsecret+tail&sslmode=nonsense");
        let out = run_cli(&url, "ledger", &["verify-invariants"]);
        assert!(!out.status.success(), "{name}");
        assert_no_secret(&out, &["hunter2", "secret+tail", "secret tail"]);
    }
}

#[test]
fn an_unreachable_server_is_reported_without_the_password() {
    let out = run_cli(
        "postgres://ops:Sup3rSecretPw@127.0.0.1:1/economy",
        "ledger",
        &["verify-invariants"],
    );
    assert!(!out.status.success());
    assert!(stderr_of(&out).contains("failed to connect"));
    assert_no_secret(&out, &["Sup3rSecretPw"]);
}

#[tokio::test]
async fn a_rejected_password_is_not_printed() {
    let Some(url) = common::database_url() else {
        return;
    };
    let (scheme, rest) = url.split_once("://").unwrap();
    let (userinfo, host) = rest.rsplit_once('@').unwrap();
    let user = userinfo.split(':').next().unwrap();
    let wrong = format!("{scheme}://{user}:Wr0ngSecretPw@{host}");
    let out = run_cli(&wrong, "ledger_that_does_not_exist", &["checkpoint"]);
    assert!(!out.status.success());
    assert_no_secret(&out, &["Wr0ngSecretPw"]);
}

#[tokio::test]
async fn dropping_partitions_needs_an_operator_and_reason_and_reports_them() {
    let Some(db) = Db::create("cli_drop").await else {
        return;
    };
    let dir = std::env::temp_dir().join(format!("tm_cli_drop_{}", db.schema));
    let dir_arg = dir.to_string_lossy().to_string();
    let base = [
        "archive-partitions",
        "--retention-days",
        "0",
        "--output-dir",
        dir_arg.as_str(),
        "--drop-after-export",
    ];
    let out = db.run(&base);
    assert!(!out.status.success());
    assert!(!dir.exists(), "nothing may be written before confirmation");

    let mut confirmed = base.to_vec();
    confirmed.extend_from_slice(&OPS);
    let report = stdout_json(&db.run(&confirmed));
    assert_eq!(report["operator"], "gm");
    assert_eq!(report["reason"], "test");
    assert!(!report["dropped"].as_array().unwrap().is_empty());
    let _ = std::fs::remove_dir_all(&dir);
    db.drop_schema().await;
}

#[tokio::test]
async fn absurd_durations_are_refused_instead_of_crashing() {
    let Some(db) = Db::create("cli_range").await else {
        return;
    };
    for hours in ["9223372036854775807", "-1"] {
        let out = db.run(&[
            "reset-baseline",
            "eu",
            "sword",
            &format!("--discovery-hours={hours}"),
            "--operator",
            "gm",
            "--reason",
            "test",
        ]);
        assert!(!out.status.success());
        assert!(!stderr_of(&out).contains("panicked"), "{}", stderr_of(&out));
    }
    db.drop_schema().await;
}

#[tokio::test]
async fn a_stuck_outbox_consumer_can_be_seen_and_removed() {
    let Some(db) = Db::create("cli_outbox").await else {
        return;
    };
    db.econ.outbox().register("dead-webhook").await.unwrap();
    db.grant("alice", 100, "g1").await;
    db.grant("alice", 100, "g2").await;

    let list = stdout_json(&db.run(&["outbox-consumers"]));
    assert_eq!(list[0]["consumer_id"], "dead-webhook");
    assert_eq!(list[0]["pending_events"], 2);
    assert!(list[0]["oldest_pending_at"].is_string());
    assert!(list[0]["last_acknowledged"].is_null());

    // Delivery waits for every transaction open on the server, including other tests'.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    let delivered = loop {
        let events = db.econ.outbox().poll("dead-webhook", 1).await.unwrap();
        if !events.is_empty() || std::time::Instant::now() > deadline {
            break events;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    };
    db.econ
        .outbox()
        .ack("dead-webhook", &delivered[0].cursor)
        .await
        .unwrap();
    let list = stdout_json(&db.run(&["outbox-consumers"]));
    assert_eq!(list[0]["pending_events"], 1);

    assert!(
        !db.run(&["unregister-outbox-consumer", "dead-webhook"])
            .status
            .success()
    );
    let mut args = vec!["unregister-outbox-consumer", "dead-webhook"];
    args.extend_from_slice(&OPS);
    let removed = stdout_json(&db.run(&args));
    assert_eq!(removed["unregistered"]["consumer_id"], "dead-webhook");
    assert_eq!(removed["unregistered"]["pending_events"], 1);
    assert_eq!(stdout_json(&db.run(&["outbox-consumers"])), json!([]));
    assert!(!db.run(&args).status.success(), "unknown consumer");
    db.drop_schema().await;
}

#[tokio::test]
async fn sweep_failures_are_listed_until_the_row_completes() {
    let Some(db) = Db::create("cli_failures").await else {
        return;
    };
    assert_eq!(stdout_json(&db.run(&["sweep-failures"])), json!([]));
    let schema = &db.schema;
    trademaster_pg::stmt::query(&format!(
        "INSERT INTO {schema}.item_instances \
            (instance_id, realm_id, template_id, account_id, container_id, quantity, binding_policy, \
             lock_kind, lock_ref, lock_expires_at) \
            VALUES (gen_random_uuid(), 'eu', 'ore', '', 'bag', 1, 'unbound', 'mail', 'm', now() - interval '1 hour')"
    ))
    .execute(db.econ.pool())
    .await
    .unwrap();
    assert!(!db.run(&["sweep"]).status.success());

    let list = stdout_json(&db.run(&["sweep-failures", "--limit", "10"]));
    assert_eq!(list.as_array().unwrap().len(), 1);
    assert_eq!(list[0]["step"], "locks");
    assert_eq!(list[0]["realm_id"], "eu");
    assert_eq!(list[0]["attempts"], 1);
    assert!(list[0]["error_code"].is_string());
    assert!(list[0]["next_attempt_at"].is_string());
    db.drop_schema().await;
}

#[tokio::test]
async fn a_payout_hold_can_be_extended_but_not_shortened_without_saying_so() {
    let Some(db) = Db::create("cli_hold").await else {
        return;
    };
    let realm = RealmId::new("eu").unwrap();
    let ctx = AdminContext::new(OperatorId::new("seed").unwrap(), "seed").unwrap();
    let seller = AccountId::new("seller").unwrap();
    let item = db
        .econ
        .admin()
        .mint_item(
            &ctx,
            &realm,
            &TemplateId::new("sword").unwrap(),
            &seller,
            None,
            &ContainerId::new("bag").unwrap(),
            1,
            BindingPolicy::Unbound,
            Value::Null,
            &IdempotencyKey::new("mint").unwrap(),
        )
        .await
        .unwrap();
    let listing = db
        .econ
        .player()
        .create_auction(
            &PostAuctionRequest {
                realm_id: realm.clone(),
                seller_account_id: seller,
                seller_character_id: None,
                instance_id: item.instance_id,
                valuation_bucket: None,
                currency_id: common::gold(),
                starting_bid: 100,
                min_increment: 10,
                buyout_price: None,
                listing_deposit: 0,
                deposit_spend_priority: SpendPriority::SoonestExpiringFirst,
                tax_bps: 0,
                extend_on_late_bid_secs: 0,
                expires_at: Utc::now() + Duration::hours(1),
            },
            &IdempotencyKey::new("post").unwrap(),
        )
        .await
        .unwrap();
    let id = listing.listing_id.to_string();
    let hold = |command: &str, until: &str| {
        let mut args = vec![command, "eu", id.as_str(), "--until", until];
        args.extend_from_slice(&OPS);
        db.run(&args)
    };

    let out = stdout_json(&hold("extend-payout-hold", "2031-01-02T00:00:00Z"));
    assert_eq!(out["changed"], true);
    assert_eq!(out["listing"]["payout_hold_until"], "2031-01-02T00:00:00Z");

    let out = stdout_json(&hold("extend-payout-hold", "2030-01-01T00:00:00Z"));
    assert_eq!(out["changed"], false);
    assert_eq!(out["listing"]["payout_hold_until"], "2031-01-02T00:00:00Z");

    let out = stdout_json(&hold("set-payout-hold", "2030-01-01T00:00:00Z"));
    assert_eq!(out["listing"]["payout_hold_until"], "2030-01-01T00:00:00Z");

    let schema = &db.schema;
    let sources: Vec<String> = trademaster_pg::stmt::query_scalar(&format!(
        "SELECT DISTINCT source FROM {schema}.economy_event_log \
         WHERE event_type = 'AuctionPayoutHeld'"
    ))
    .fetch_all(db.econ.pool())
    .await
    .unwrap();
    assert_eq!(sources, ["gm_cli"]);
    db.drop_schema().await;
}

#[tokio::test]
async fn resolving_a_risk_flag_prints_the_flag_as_json() {
    let Some(db) = Db::create("cli_flag").await else {
        return;
    };
    let schema = &db.schema;
    let flag = "0190b3c4-7a00-7000-8000-000000000001";
    trademaster_pg::stmt::query(&format!(
        "INSERT INTO {schema}.risk_flags (flag_id, realm_id, subject_type, subject_id, \
             involved_accounts, score, severity, rule_ids, evidence_json, created_at) \
         VALUES ('{flag}', 'eu', 'account', 'x', ARRAY['x'], 50, 'medium', \
             ARRAY['WASH_CYCLE'], '{{}}', now())"
    ))
    .execute(db.econ.pool())
    .await
    .unwrap();
    let mut args = vec!["resolve-risk-flag", "eu", flag, "dismissed"];
    args.extend_from_slice(&OPS);
    assert_eq!(stdout_json(&db.run(&args))["status"], "dismissed");
    assert_eq!(
        stdout_json(&db.run(&["risk-flags", "eu"]))[0]["flag_id"],
        flag
    );
    db.drop_schema().await;
}

#[tokio::test]
async fn an_event_the_risk_engine_set_aside_can_be_seen_and_retried() {
    let Some(db) = Db::create("cli_letters").await else {
        return;
    };
    let schema = &db.schema;
    // A currency transfer whose payload lost its amount.
    let (alice, bob) = (uuid::Uuid::now_v7(), uuid::Uuid::now_v7());
    let leg = |who: uuid::Uuid, delta: i64| json!({ "account_key": format!("player:eu:{who}:_:gold:free:none"), "delta": delta });
    trademaster_pg::stmt::query(&format!(
        "INSERT INTO {schema}.outbox_events \
         (outbox_id, schema_version, occurred_at, realm_id, event_type, aggregate_type, aggregate_id, payload) \
         VALUES ($1, 1, now(), 'eu', 'CurrencyTransferred', 'account', $2, $3)"
    ))
    .bind(uuid::Uuid::now_v7())
    .bind(alice.to_string())
    .bind(json!({ "tx_id": alice, "state_after": {
        "currency_id": "gold", "postings": [leg(alice, -90_000), leg(bob, 90_000)],
    } }))
    .execute(db.econ.pool())
    .await
    .unwrap();

    // Delivery waits for older transactions of other tests on the server.
    let mut letters = json!([]);
    for _ in 0..100 {
        let poll = db.run(&["poll-risk"]);
        assert_eq!(stdout_json(&poll)["flags"], json!([]));
        letters = stdout_json(&db.run(&["risk-dead-letters"]));
        if letters != json!([]) {
            assert!(stderr_of(&poll).contains("risk-dead-letters"));
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(100));
    }
    assert!(letters[0]["error"].as_str().unwrap().contains("amount"));
    let consumers = stdout_json(&db.run(&["outbox-consumers"]));
    assert_eq!(consumers[0]["consumer_id"], "risk:default");
    assert_eq!(consumers[0]["risk_dead_letters"], 1);

    let id = letters[0]["dead_letter_id"].as_str().unwrap();
    assert!(!db.run(&["retry-risk-dead-letter", id]).status.success());
    trademaster_pg::stmt::query(&format!(
        "UPDATE {schema}.risk_dead_letters \
         SET payload = jsonb_set(payload, '{{state_after,amount}}', '90000')"
    ))
    .execute(db.econ.pool())
    .await
    .unwrap();
    let flags = stdout_json(&db.run(&["retry-risk-dead-letter", id]));
    assert_eq!(flags[0]["rule_ids"], json!(["P2P_PURE_CURRENCY"]));
    assert_eq!(stdout_json(&db.run(&["risk-dead-letters"])), json!([]));
    let kept = stdout_json(&db.run(&["risk-dead-letters", "--include-resolved"]));
    assert_eq!(kept[0]["retries"], 2);
    db.drop_schema().await;
}

/// Two gifts from `alice`, of 111 and 222 gold.
async fn two_transfers(db: &Db) {
    db.grant("alice", 1_000, "fund").await;
    for (amount, key) in [(111, "t1"), (222, "t2")] {
        db.econ
            .player()
            .transfer_currency(
                &RealmId::new("eu").unwrap(),
                &AccountId::new("alice").unwrap(),
                None,
                &AccountId::new("bob").unwrap(),
                None,
                &common::gold(),
                amount,
                SpendPriority::SoonestExpiringFirst,
                &IdempotencyKey::new(key).unwrap(),
            )
            .await
            .unwrap();
    }
}

/// Polls until delivery, which waits for older transactions on the server, has happened.
fn poll_until_evaluated(mut command: impl FnMut() -> Output) -> (Value, String) {
    for _ in 0..100 {
        let out = command();
        let printed = stdout_json(&out);
        if printed["evaluated"] != 0 {
            return (printed, stderr_of(&out));
        }
        std::thread::sleep(std::time::Duration::from_millis(100));
    }
    panic!("nothing was delivered");
}

fn config_file(name: &str, content: &str) -> std::path::PathBuf {
    let path = std::env::temp_dir().join(format!("tm_{name}_{}.json", uuid::Uuid::new_v4()));
    std::fs::write(&path, content).unwrap();
    path
}

#[tokio::test]
async fn risk_thresholds_come_from_the_given_file_or_environment() {
    let Some(db) = Db::create("cli_riskcfg").await else {
        return;
    };
    two_transfers(&db).await;
    let path = config_file("risk", r#"{ "p2p_pure_currency_threshold": 100 }"#);
    let file = path.to_str().unwrap();

    let (defaults, note) = poll_until_evaluated(|| db.run(&["poll-risk", "--consumer-id", "a"]));
    assert_eq!(defaults["flags"], json!([]));
    assert!(note.contains("default risk thresholds"), "{note}");

    let (tuned, note) = poll_until_evaluated(|| {
        db.run(&["poll-risk", "--consumer-id", "b", "--risk-config", file])
    });
    assert_eq!(tuned["flags"][0]["rule_ids"], json!(["P2P_PURE_CURRENCY"]));
    assert!(tuned["interrupted_by"].is_null());
    assert!(!note.contains("default risk thresholds"), "{note}");

    let (from_env, _) = poll_until_evaluated(|| {
        db.command(&["poll-risk", "--consumer-id", "c"])
            .env("TRADEMASTER_RISK_CONFIG", file)
            .output()
            .unwrap()
    });
    assert_eq!(from_env["flags"].as_array().unwrap().len(), 1);
    std::fs::remove_file(path).unwrap();
    db.drop_schema().await;
}

#[tokio::test]
async fn an_unusable_risk_config_is_refused_by_name() {
    let Some(db) = Db::create("cli_badcfg").await else {
        return;
    };
    let cases = [
        (
            r#"{ "p2p_pure_curency_threshold": 100 }"#,
            "p2p_pure_curency_threshold",
        ),
        (
            r#"{ "currency_overrides": { "gold": { "typo": 1 } } }"#,
            "typo",
        ),
        (r#"{ "wash_cycle_max_hops": 40 }"#, "wash_cycle_max_hops"),
        (r#"{ "currency_overrides": { "gold": [1, 2] } }"#, "object"),
        ("[]", "object"),
        ("{", "EOF"),
    ];
    for (content, named) in cases {
        let path = config_file("bad", content);
        let file = path.to_str().unwrap();
        for command in [
            &["poll-risk"][..],
            &["refresh-baselines"],
            &[
                "retry-risk-dead-letter",
                "0190b3c4-7a00-7000-8000-000000000001",
            ],
        ] {
            let mut args = command.to_vec();
            args.extend_from_slice(&["--risk-config", file]);
            let out = db.run(&args);
            assert!(!out.status.success(), "{content}");
            assert!(out.stdout.is_empty());
            let err = stderr_of(&out);
            assert!(
                err.contains(named) && err.contains(file),
                "{content}: {err}"
            );
        }
        std::fs::remove_file(path).unwrap();
    }
    let out = db.run(&["poll-risk", "--risk-config", "/nonexistent/risk.json"]);
    assert!(!out.status.success());
    assert!(stderr_of(&out).contains("/nonexistent/risk.json"));
    db.drop_schema().await;
}

#[tokio::test]
async fn a_poll_the_database_cut_short_says_so() {
    let Some(db) = Db::create("cli_interrupted").await else {
        return;
    };
    two_transfers(&db).await;
    let schema = db.schema.clone();
    // The second transfer finds its row locked, as far as the engine can tell.
    for sql in [
        format!(
            "CREATE FUNCTION {schema}.busy() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN \
             IF NEW.amount = 222 THEN RAISE EXCEPTION 'busy' USING ERRCODE = '55P03'; END IF; \
             RETURN NEW; END $$"
        ),
        format!(
            "CREATE TRIGGER busy BEFORE INSERT ON {schema}.risk_transfer_edges \
             FOR EACH ROW EXECUTE FUNCTION {schema}.busy()"
        ),
    ] {
        trademaster_pg::stmt::query(&sql)
            .execute(db.econ.pool())
            .await
            .unwrap();
    }
    // Both transfers have to be in the batch: wait until the grant and they are deliverable.
    for _ in 0..100 {
        if db.econ.outbox().poll("probe", 10).await.unwrap().len() == 3 {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(100));
    }
    let out = db.run(&["poll-risk"]);
    let (printed, err) = (stdout_json(&out), stderr_of(&out));
    assert!(printed["evaluated"].as_u64().unwrap() >= 1);
    assert_eq!(printed["interrupted_by"]["code"], "busy");
    assert!(err.contains("poll again"), "{err}");
    db.drop_schema().await;
}
