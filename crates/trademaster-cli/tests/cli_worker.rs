//! Process-level tests of `trademaster-cli worker` against PostgreSQL.

#![allow(clippy::unwrap_used, clippy::expect_used)]

mod common;

use chrono::{Duration, Utc};
use common::{Db, database_url, gold};
use serde_json::{Value, json};
use std::fs::File;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::PathBuf;
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration as StdDuration, Instant};
use trademaster_domain::{
    AccountId, AdminContext, BindingPolicy, ContainerId, IdempotencyKey, LockKind, LockRef,
    OperatorId, PostAuctionRequest, RealmId, SpendPriority, TemplateId, VirtualClock,
};
use trademaster_pg::PgEconomy;

const FAST: &[&str] = &[
    "--probe-interval",
    "200ms",
    "--risk-interval",
    "200ms",
    "--max-backoff",
    "500ms",
];

struct Worker {
    child: Child,
    log: PathBuf,
    health: SocketAddr,
}

impl Drop for Worker {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        let _ = std::fs::remove_file(&self.log);
    }
}

fn free_address() -> SocketAddr {
    TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
}

impl Worker {
    fn start(url: &str, schema: &str, extra: &[&str]) -> Self {
        Self::start_paced(url, schema, "100ms", extra)
    }

    fn start_paced(url: &str, schema: &str, sweep_interval: &str, extra: &[&str]) -> Self {
        let health = free_address();
        let log = std::env::temp_dir().join(format!("tm-worker-test-{}.log", uuid::Uuid::new_v4()));
        let child = Command::new(env!("CARGO_BIN_EXE_trademaster-cli"))
            .env("RUST_LOG", "info")
            .env("DATABASE_URL", url)
            .env_remove("TRADEMASTER_RISK_CONFIG")
            .env_remove("TRADEMASTER_LOG_FORMAT")
            .args(["--schema", schema, "worker", "--health-addr"])
            .arg(health.to_string())
            .args(["--sweep-interval", sweep_interval])
            .args(FAST)
            .args(extra)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(File::create(&log).unwrap())
            .spawn()
            .unwrap();
        Self { child, log, health }
    }

    fn logs(&self) -> String {
        std::fs::read_to_string(&self.log).unwrap_or_default()
    }

    fn get(&self, path: &str) -> Option<(u16, String)> {
        let request = format!("GET {path} HTTP/1.1\r\nHost: worker\r\n\r\n");
        send(self.health, request.as_bytes())
    }

    fn status(&self, path: &str) -> u16 {
        self.get(path).map_or(0, |(status, _)| status)
    }

    fn signal(&self, name: &str) {
        let sent = Command::new("kill")
            .args([format!("-{name}"), self.child.id().to_string()])
            .status()
            .unwrap();
        assert!(sent.success());
    }

    async fn exit_within(&mut self, limit: StdDuration) -> ExitStatus {
        let started = Instant::now();
        loop {
            if let Some(status) = self.child.try_wait().unwrap() {
                return status;
            }
            assert!(
                started.elapsed() < limit,
                "worker still runs:\n{}",
                self.logs()
            );
            tokio::time::sleep(StdDuration::from_millis(20)).await;
        }
    }

    async fn ready(&self) {
        wait_for("readiness", || async { self.status("/readyz") == 200 }).await;
    }
}

/// Sends raw bytes and returns the status code and body of the answer.
fn send(address: SocketAddr, request: &[u8]) -> Option<(u16, String)> {
    let mut stream = TcpStream::connect_timeout(&address, StdDuration::from_secs(2)).ok()?;
    stream
        .set_read_timeout(Some(StdDuration::from_secs(10)))
        .ok()?;
    let _ = stream.write_all(request);
    let _ = stream.shutdown(std::net::Shutdown::Write);
    let mut response = String::new();
    stream.read_to_string(&mut response).ok()?;
    let status = response.split(' ').nth(1)?.parse().ok()?;
    let body = response.split_once("\r\n\r\n")?.1.to_string();
    Some((status, body))
}

async fn wait_for<F, Fut>(what: &str, mut condition: F)
where
    F: FnMut() -> Fut,
    Fut: Future<Output = bool>,
{
    let started = Instant::now();
    while !condition().await {
        assert!(
            started.elapsed() < StdDuration::from_secs(60),
            "timed out waiting for {what}"
        );
        tokio::time::sleep(StdDuration::from_millis(50)).await;
    }
}

async fn count(db: &Db, sql: &str) -> i64 {
    let sql = sql.replace("{S}", &db.schema);
    trademaster_pg::stmt::query_scalar(&sql)
        .fetch_one(db.econ.pool())
        .await
        .unwrap()
}

const OVERDUE: &str = "SELECT (SELECT COUNT(*) FROM {S}.trade_sessions WHERE status = 'open') \
     + (SELECT COUNT(*) FROM {S}.auction_listings WHERE status = 'active') \
     + (SELECT COUNT(*) FROM {S}.item_instances WHERE lock_kind NOT IN ('trade', 'auction'))";

fn key(text: String) -> IdempotencyKey {
    IdempotencyKey::new(text).unwrap()
}

fn account(text: String) -> AccountId {
    AccountId::new(text).unwrap()
}

/// Creates `n` overdue trades, auctions with a bid, and custom locks, as of two days ago.
async fn seed_overdue(db: &Db, n: usize) {
    let past: PgEconomy = db
        .econ
        .clone()
        .with_clock(Arc::new(VirtualClock::new(Utc::now() - Duration::days(2))));
    let realm = RealmId::new("eu").unwrap();
    let bag = ContainerId::new("backpack").unwrap();
    let ctx = AdminContext::new(OperatorId::new("seed").unwrap(), "seed").unwrap();
    let mint = async |owner: &AccountId, tag: String| {
        past.admin()
            .mint_item(
                &ctx,
                &realm,
                &TemplateId::new("ore").unwrap(),
                owner,
                None,
                &ContainerId::new("backpack").unwrap(),
                1,
                BindingPolicy::Unbound,
                json!({}),
                &key(tag),
            )
            .await
            .unwrap()
            .instance_id
    };
    for i in 0..n {
        let (trader, partner) = (account(format!("t{i}")), account(format!("p{i}")));
        let (seller, bidder) = (account(format!("s{i}")), account(format!("b{i}")));
        db.grant(seller.as_str(), 100, &format!("gs{i}")).await;
        db.grant(bidder.as_str(), 100, &format!("gb{i}")).await;

        let offered = mint(&trader, format!("mt{i}")).await;
        let trade = past
            .player()
            .open_trade(
                &realm,
                &trader,
                None,
                &partner,
                None,
                Duration::minutes(5),
                &key(format!("open{i}")),
            )
            .await
            .unwrap();
        past.player()
            .add_trade_item(
                &realm,
                &trader,
                trade.trade_id,
                offered,
                &key(format!("add{i}")),
            )
            .await
            .unwrap();

        let sold = mint(&seller, format!("ms{i}")).await;
        let listing = past
            .player()
            .create_auction(
                &PostAuctionRequest {
                    realm_id: realm.clone(),
                    seller_account_id: seller.clone(),
                    seller_character_id: None,
                    instance_id: sold,
                    valuation_bucket: None,
                    currency_id: gold(),
                    starting_bid: 50,
                    min_increment: 1,
                    buyout_price: None,
                    listing_deposit: 5,
                    deposit_spend_priority: SpendPriority::SoonestExpiringFirst,
                    tax_bps: 0,
                    extend_on_late_bid_secs: 0,
                    expires_at: Utc::now() - Duration::days(1),
                },
                &key(format!("post{i}")),
            )
            .await
            .unwrap();
        past.player()
            .place_bid(
                &realm,
                listing.listing_id,
                &bidder,
                None,
                &bag,
                60,
                SpendPriority::SoonestExpiringFirst,
                &key(format!("bid{i}")),
            )
            .await
            .unwrap();

        let locked = mint(&trader, format!("ml{i}")).await;
        past.player()
            .lock_item(
                &realm,
                &trader,
                locked,
                LockKind::Custom("mail".to_string()),
                &LockRef::new(format!("m{i}")).unwrap(),
                Some(Utc::now() - Duration::days(1)),
                &key(format!("lock{i}")),
            )
            .await
            .unwrap();
    }
}

async fn assert_each_completed_once(db: &Db, n: i64) {
    for event in ["TradeExpired", "AuctionExpired", "ItemUnlocked"] {
        let sql =
            format!("SELECT COUNT(*) FROM {{S}}.economy_event_log WHERE event_type = '{event}'");
        assert_eq!(count(db, &sql).await, n, "{event}");
    }
    assert_eq!(count(db, OVERDUE).await, 0);
    let report = db.econ.admin().verify_invariants().await.unwrap();
    assert!(report.is_ok(), "{:?}", report.violations);
}

async fn stop(worker: &mut Worker) {
    worker.signal("TERM");
    let status = worker.exit_within(StdDuration::from_secs(30)).await;
    assert!(status.success(), "{status}:\n{}", worker.logs());
}

#[tokio::test(flavor = "multi_thread")]
async fn two_workers_complete_every_overdue_row_exactly_once() {
    let Some(db) = Db::create("wk_two").await else {
        return;
    };
    seed_overdue(&db, 25).await;
    let mut first = Worker::start(&db.url, &db.schema, &["--batch-size", "4"]);
    let mut second = Worker::start(&db.url, &db.schema, &["--batch-size", "4"]);
    wait_for("the backlog", || async { count(&db, OVERDUE).await == 0 }).await;
    assert_each_completed_once(&db, 25).await;
    stop(&mut first).await;
    stop(&mut second).await;
    db.drop_schema().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_backlog_larger_than_a_batch_is_cleared_without_waiting_for_the_interval() {
    let Some(db) = Db::create("wk_backlog").await else {
        return;
    };
    seed_overdue(&db, 9).await;
    // Only "work remains" can get through the backlog before the next interval.
    let mut worker = Worker::start_paced(&db.url, &db.schema, "1h", &["--batch-size", "2"]);
    wait_for("the backlog", || async { count(&db, OVERDUE).await == 0 }).await;
    assert_each_completed_once(&db, 9).await;
    stop(&mut worker).await;
    db.drop_schema().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn the_work_of_a_killed_worker_is_done_by_another() {
    let Some(db) = Db::create("wk_kill").await else {
        return;
    };
    seed_overdue(&db, 6).await;
    let mut blocker = db.econ.pool().begin().await.unwrap();
    trademaster_pg::stmt::query(&format!(
        "SELECT 1 FROM {}.item_instances FOR UPDATE",
        db.schema
    ))
    .execute(&mut *blocker)
    .await
    .unwrap();

    let mut first = Worker::start(&db.url, &db.schema, &[]);
    wait_for("a worker blocked mid-transaction", || async {
        blocked(&db).await > 0
    })
    .await;
    first.child.kill().unwrap();
    first.child.wait().unwrap();
    blocker.rollback().await.unwrap();

    let mut second = Worker::start(&db.url, &db.schema, &[]);
    wait_for("the backlog", || async { count(&db, OVERDUE).await == 0 }).await;
    assert_each_completed_once(&db, 6).await;
    stop(&mut second).await;
    db.drop_schema().await;
}

/// Sessions of this schema waiting for a row lock.
async fn blocked(db: &Db) -> i64 {
    count(
        db,
        "SELECT COUNT(*) FROM pg_stat_activity \
         WHERE wait_event_type = 'Lock' AND query LIKE '%{S}.%' AND pid <> pg_backend_pid()",
    )
    .await
}

#[tokio::test(flavor = "multi_thread")]
async fn sigterm_lets_the_running_transaction_finish_or_abandons_it_within_the_deadline() {
    let Some(db) = Db::create("wk_term").await else {
        return;
    };
    for (finishes, timeout) in [(true, "20s"), (false, "300ms")] {
        seed_overdue_locks_and_trade(&db, finishes).await;
        let mut blocker = db.econ.pool().begin().await.unwrap();
        trademaster_pg::stmt::query(&format!(
            "SELECT 1 FROM {}.item_instances FOR UPDATE",
            db.schema
        ))
        .execute(&mut *blocker)
        .await
        .unwrap();
        let mut worker = Worker::start(&db.url, &db.schema, &["--shutdown-timeout", timeout]);
        wait_for("a blocked sweep", || async { blocked(&db).await > 0 }).await;
        let asked = Instant::now();
        worker.signal("TERM");
        if finishes {
            tokio::time::sleep(StdDuration::from_millis(300)).await;
            assert!(worker.child.try_wait().unwrap().is_none(), "did not wait");
            blocker.rollback().await.unwrap();
        }
        let status = worker.exit_within(StdDuration::from_secs(30)).await;
        assert!(status.success(), "{status}:\n{}", worker.logs());
        let open = count(
            &db,
            "SELECT COUNT(*) FROM {S}.trade_sessions WHERE status = 'open'",
        )
        .await;
        if finishes {
            assert_eq!(open, 0, "{}", worker.logs());
        } else {
            // The blocked statement would have waited for the 5 s lock timeout.
            assert!(asked.elapsed() < StdDuration::from_secs(4));
            assert_eq!(open, 1, "an abandoned transaction changed something");
        }
    }
    db.drop_schema().await;
}

/// One overdue trade holding one item.
async fn seed_overdue_locks_and_trade(db: &Db, first: bool) {
    let past = db
        .econ
        .clone()
        .with_clock(Arc::new(VirtualClock::new(Utc::now() - Duration::days(2))));
    let realm = RealmId::new("eu").unwrap();
    let tag = if first { "a" } else { "b" };
    let (trader, partner) = (account(format!("t{tag}")), account(format!("p{tag}")));
    let ctx = AdminContext::new(OperatorId::new("seed").unwrap(), "seed").unwrap();
    let item = past
        .admin()
        .mint_item(
            &ctx,
            &realm,
            &TemplateId::new("ore").unwrap(),
            &trader,
            None,
            &ContainerId::new("backpack").unwrap(),
            1,
            BindingPolicy::Unbound,
            json!({}),
            &key(format!("m{tag}")),
        )
        .await
        .unwrap();
    let trade = past
        .player()
        .open_trade(
            &realm,
            &trader,
            None,
            &partner,
            None,
            Duration::minutes(5),
            &key(format!("o{tag}")),
        )
        .await
        .unwrap();
    past.player()
        .add_trade_item(
            &realm,
            &trader,
            trade.trade_id,
            item.instance_id,
            &key(format!("a{tag}")),
        )
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn sigterm_before_the_database_is_reachable_exits_cleanly() {
    if database_url().is_none() {
        return;
    }
    let url = format!("postgres://nobody:secret-pw@{}/none", free_address());
    let mut worker = Worker::start(&url, "ledger", &[]);
    wait_for("liveness", || async { worker.status("/livez") == 200 }).await;
    assert_eq!(worker.status("/readyz"), 503);
    stop(&mut worker).await;
    assert!(!worker.logs().contains("secret-pw"), "{}", worker.logs());
}

/// Forwards connections to PostgreSQL until it is told to be down.
struct Proxy {
    address: SocketAddr,
    down: Arc<AtomicBool>,
    links: Arc<std::sync::Mutex<Vec<tokio::task::JoinHandle<()>>>>,
}

impl Proxy {
    async fn start(target: String) -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let down = Arc::new(AtomicBool::new(false));
        let links = Arc::new(std::sync::Mutex::new(Vec::new()));
        let (is_down, open) = (Arc::clone(&down), Arc::clone(&links));
        tokio::spawn(async move {
            loop {
                let (mut client, _) = listener.accept().await.unwrap();
                if is_down.load(Ordering::SeqCst) {
                    continue;
                }
                let target = target.clone();
                open.lock().unwrap().push(tokio::spawn(async move {
                    if let Ok(mut server) = tokio::net::TcpStream::connect(target).await {
                        let _ = tokio::io::copy_bidirectional(&mut client, &mut server).await;
                    }
                }));
            }
        });
        Self {
            address,
            down,
            links,
        }
    }

    fn cut(&self) {
        self.down.store(true, Ordering::SeqCst);
        for link in self.links.lock().unwrap().drain(..) {
            link.abort();
        }
    }

    fn restore(&self) {
        self.down.store(false, Ordering::SeqCst);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_worker_rides_out_a_database_outage_without_a_restart() {
    let Some(db) = Db::create("wk_outage").await else {
        return;
    };
    let (head, tail) = db.url.rsplit_once('@').unwrap();
    let (target, database) = tail.split_once('/').unwrap();
    let proxy = Proxy::start(target.to_string()).await;
    let url = format!("{head}@{}/{database}", proxy.address);
    let mut worker = Worker::start(&url, &db.schema, &[]);
    worker.ready().await;

    proxy.cut();
    wait_for("unreadiness", || async { worker.status("/readyz") == 503 }).await;
    wait_for("a failed job", || async {
        worker.logs().contains("job failed")
    })
    .await;
    assert_eq!(worker.status("/livez"), 200);
    assert!(
        worker
            .get("/metrics")
            .unwrap()
            .1
            .contains("trademaster_database_up 0")
    );
    seed_overdue_locks_and_trade(&db, true).await;

    proxy.restore();
    worker.ready().await;
    wait_for("the overdue trade", || async {
        count(
            &db,
            "SELECT COUNT(*) FROM {S}.trade_sessions WHERE status = 'open'",
        )
        .await
            == 0
    })
    .await;
    assert!(worker.child.try_wait().unwrap().is_none());
    stop(&mut worker).await;
    db.drop_schema().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn jobs_wait_until_the_schema_is_migrated() {
    let Some(url) = database_url() else { return };
    let schema = format!(
        "wk_unmigrated_{}",
        &uuid::Uuid::new_v4().simple().to_string()[..12]
    );
    let mut worker = Worker::start(&url, &schema, &[]);
    wait_for("the probe", || async {
        worker.get("/readyz") == Some((503, "schema needs migration\n".to_string()))
    })
    .await;
    assert!(
        worker
            .get("/metrics")
            .unwrap()
            .1
            .contains("trademaster_worker_job_runs_total{job=\"sweep_trades\"} 0")
    );
    let migrated = common::run_cli(&url, &schema, &["migrate"]);
    assert!(
        migrated.status.success(),
        "{}",
        common::stderr_of(&migrated)
    );
    worker.ready().await;
    wait_for("a sweep", || async {
        !worker
            .get("/metrics")
            .unwrap()
            .1
            .contains("trademaster_worker_job_runs_total{job=\"sweep_trades\"} 0")
    })
    .await;
    stop(&mut worker).await;
    let econ = PgEconomy::connect(&url, trademaster_pg::PgConfig::with_schema(&schema))
        .await
        .unwrap();
    trademaster_pg::stmt::query(&format!("DROP SCHEMA {schema} CASCADE"))
        .execute(econ.pool())
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn the_health_endpoint_survives_bad_input() {
    let Some(db) = Db::create("wk_http").await else {
        return;
    };
    let mut worker = Worker::start(&db.url, &db.schema, &["--no-risk"]);
    worker.ready().await;
    let address = worker.health;
    let status = |request: &[u8]| send(address, request).map(|(status, _)| status);

    assert_eq!(status(b"GET /livez?x=1 HTTP/1.0\n\n"), Some(200));
    assert_eq!(
        send(address, b"HEAD /metrics HTTP/1.1\r\n\r\n"),
        Some((200, String::new()))
    );
    assert_eq!(status(b"POST /livez HTTP/1.1\r\n\r\n"), Some(405));
    assert_eq!(status(b"GET /nothing HTTP/1.1\r\n\r\n"), Some(404));
    assert_eq!(status(b"\x00\xff\xfe\r\n\r\n"), Some(400));
    assert_eq!(status(b"GET\r\n\r\n"), Some(400));
    assert_eq!(status(b"GET /livez HTTP/1.1"), Some(400));
    assert_eq!(status(b""), Some(400));
    assert_eq!(status(&vec![b'a'; 9_000]), Some(431));
    // Far more than the endpoint reads; it must neither buffer nor choke on it.
    let _ = status(&vec![b'a'; 4 << 20]);

    // Idle connections fill every slot, then are dropped after their deadline.
    let idle: Vec<TcpStream> = (0..100)
        .map(|_| TcpStream::connect(address).unwrap())
        .collect();
    wait_for("free slots", || async { worker.status("/livez") == 200 }).await;
    drop(idle);
    assert!(worker.child.try_wait().unwrap().is_none());
    stop(&mut worker).await;
    db.drop_schema().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn metrics_report_jobs_failures_and_backlogs_and_logs_are_json_without_secrets() {
    let Some(db) = Db::create("wk_metrics").await else {
        return;
    };
    // A lock on an item whose owner is unreadable can never be swept.
    trademaster_pg::stmt::query(&format!(
        "INSERT INTO {}.item_instances \
            (instance_id, realm_id, template_id, account_id, container_id, quantity, binding_policy, \
             lock_kind, lock_ref, lock_expires_at) \
         VALUES (gen_random_uuid(), 'eu', 'ore', '', 'bag', 1, 'unbound', 'mail', 'm', now() - interval '1 hour')",
        db.schema
    ))
    .execute(db.econ.pool())
    .await
    .unwrap();
    db.econ.outbox().register("web\"hooks").await.unwrap();
    db.grant("someone", 10, "g").await;
    seed_overdue_locks_and_trade(&db, true).await;

    let mut worker = Worker::start(&db.url, &db.schema, &["--log-format", "json"]);
    let mut metrics = String::new();
    wait_for("figures", || {
        metrics = worker.get("/metrics").map(|r| r.1).unwrap_or_default();
        let complete = metrics.contains("trademaster_sweep_failures 1\n")
            && metrics.contains("job=\"sweep_trades\"} 1\n")
            && !metrics.contains("job_runs_total{job=\"risk_poll\"} 0\n")
            && !metrics.contains("job_runs_total{job=\"maintenance\"} 0\n");
        async move { complete }
    })
    .await;
    for expected in [
        "# TYPE trademaster_worker_job_runs_total counter",
        "trademaster_worker_job_failures_total{job=\"risk_poll\"} 0",
        "trademaster_worker_job_last_success_timestamp_seconds{job=\"maintenance\"} 1",
        "trademaster_database_up 1",
        "trademaster_schema_current 1",
        "trademaster_risk_dead_letters 0",
        "trademaster_oldest_write_transaction_age_seconds ",
        "trademaster_outbox_pending_events{consumer=\"web\\\"hooks\"} ",
        "trademaster_outbox_oldest_pending_age_seconds{consumer=\"web\\\"hooks\"} ",
        "trademaster_outbox_pending_events{consumer=\"risk:default\"} ",
    ] {
        assert!(metrics.contains(expected), "{expected}\n{metrics}");
    }
    stop(&mut worker).await;

    let logs = worker.logs();
    let password = db
        .url
        .split_once("://")
        .and_then(|(_, rest)| rest.rsplit_once('@'))
        .and_then(|(user, _)| user.split_once(':'))
        .map(|(_, password)| password.to_string())
        .unwrap();
    assert!(!logs.contains(&password) && !metrics.contains(&password));
    assert!(logs.lines().count() >= 3, "{logs}");
    for line in logs.lines() {
        let entry: Value =
            serde_json::from_str(line).unwrap_or_else(|e| panic!("not JSON ({e}): {line}"));
        assert!(entry["level"].is_string(), "{line}");
    }
    db.drop_schema().await;
}
