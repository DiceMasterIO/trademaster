//! A caller may give up at any moment, also exactly while its transaction is being opened. The
//! next user of the connection must not notice.
#![allow(clippy::unwrap_used, clippy::expect_used)]

mod common;

use common::*;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration as StdDuration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Notify;

/// Announces when a chosen piece of SQL leaves for the server.
#[derive(Default)]
struct Watch {
    needle: Mutex<Option<&'static str>>,
    /// Milliseconds the answer to it takes, if the server is to be slow.
    answer_after: AtomicU64,
    seen: Notify,
}

async fn watching_proxy(server: String, watch: Arc<Watch>) -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        while let Ok((mut client, _)) = listener.accept().await {
            let mut upstream = TcpStream::connect(&server).await.unwrap();
            client.set_nodelay(true).unwrap();
            upstream.set_nodelay(true).unwrap();
            let watch = watch.clone();
            tokio::spawn(async move {
                let (mut out, mut back) = (vec![0; 65_536], vec![0; 65_536]);
                let mut answer_after = 2;
                loop {
                    tokio::select! {
                        n = client.read(&mut out) => {
                            let Ok(n @ 1..) = n else { return };
                            if upstream.write_all(&out[..n]).await.is_err() { return }
                            let mut needle = watch.needle.lock().unwrap();
                            if needle.is_some_and(|x| String::from_utf8_lossy(&out[..n]).contains(x)) {
                                *needle = None;
                                answer_after = watch.answer_after.load(Ordering::SeqCst).max(2);
                                watch.seen.notify_one();
                            }
                        }
                        n = upstream.read(&mut back) => {
                            let Ok(n @ 1..) = n else { return };
                            // Leaves the caller time to give up before the answer arrives.
                            tokio::time::sleep(StdDuration::from_millis(answer_after)).await;
                            answer_after = 2;
                            if client.write_all(&back[..n]).await.is_err() { return }
                        }
                    }
                }
            });
        }
    });
    port
}

struct Rig {
    econ: PgEconomy,
    /// Has a single connection, so the next call gets the one the last call left behind.
    single: PgEconomy,
    watch: Arc<Watch>,
}

impl Rig {
    async fn new(url: &str) -> Self {
        Self::with(url, false, config("abandon").acquire_timeout_ms).await
    }

    /// With `from_pool`, `single` uses a pool the host made with the defaults of sqlx.
    async fn with(url: &str, from_pool: bool, acquire_timeout_ms: u64) -> Self {
        let mut cfg = config("abandon");
        let econ = migrated(url, cfg.clone()).await;
        let server = url.split('@').nth(1).unwrap().split('/').next().unwrap();
        let watch = Arc::new(Watch::default());
        let port = watching_proxy(server.to_string(), watch.clone()).await;
        cfg.max_connections = 1;
        let proxied = url.replace(server, &format!("127.0.0.1:{port}"))
            + "?sslmode=disable&options=-c%20synchronous_commit%3Don";
        cfg.acquire_timeout_ms = acquire_timeout_ms;
        let single = if from_pool {
            let pool = sqlx::postgres::PgPoolOptions::new().max_connections(1);
            PgEconomy::from_pool(pool.connect(&proxied).await.unwrap(), cfg).unwrap()
        } else {
            connect(&proxied, cfg).await
        };
        grant(&econ, "a", 1_000).await.unwrap();
        balance(&single, "a").await;
        Self {
            econ,
            single,
            watch,
        }
    }

    /// Drops `call` the moment SQL containing `needle` has been sent.
    async fn give_up<T>(&self, needle: &'static str, call: impl Future<Output = T>) {
        *self.watch.needle.lock().unwrap() = Some(needle);
        tokio::select! {
            biased;
            () = self.watch.seen.notified() => {}
            _ = call => panic!("finished before `{needle}` was seen"),
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_write_after_an_abandoned_read_is_a_normal_write() {
    let url = require_db!();
    let rig = Rig::new(&url).await;
    for _ in 0..10 {
        rig.give_up("READ ONLY", balance(&rig.single, "a")).await;
        transfer(&rig.single, "a", "b", 1).await.unwrap();
    }
    assert_eq!(balance(&rig.econ, "b").await, 10);
    drop_schema(&rig.econ).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn money_is_never_moved_with_the_settings_or_age_of_an_abandoned_transaction() {
    let url = require_db!();
    let rig = Rig::new(&url).await;
    exec(
        &rig.econ,
        "CREATE TABLE {{S}}.seen (durable TEXT, age_ms INT); \
         CREATE FUNCTION {{S}}.note() RETURNS TRIGGER LANGUAGE plpgsql AS $$ BEGIN \
             INSERT INTO {{S}}.seen VALUES (current_setting('synchronous_commit'), \
                 EXTRACT(EPOCH FROM clock_timestamp() - now()) * 1000); \
             RETURN NULL; END $$; \
         CREATE TRIGGER note AFTER INSERT ON {{S}}.ledger_entries \
             FOR EACH STATEMENT EXECUTE FUNCTION {{S}}.note()",
    )
    .await
    .unwrap();
    for _ in 0..3 {
        // Fails for lack of money; the note of that is written without waiting for the disk.
        rig.give_up(
            "synchronous_commit = off",
            transfer(&rig.single, "a", "b", 1_000_000),
        )
        .await;
        tokio::time::sleep(StdDuration::from_millis(1_500)).await;
        transfer(&rig.single, "a", "b", 1).await.unwrap();
    }
    let wrong = "SELECT count(*) FROM {{S}}.seen WHERE durable <> 'on' OR age_ms > 1000";
    assert_eq!(count(&rig.econ, wrong).await, 0);
    drop_schema(&rig.econ).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_begin_answered_after_everyone_gave_up_leaves_nothing_behind() {
    let url = require_db!();
    for from_pool in [false, true] {
        let rig = Rig::with(&url, from_pool, 400).await;
        rig.watch.answer_after.store(900, Ordering::SeqCst);
        *rig.watch.needle.lock().unwrap() = Some("READ ONLY");
        // The engine gives up after 400 ms, the caller after 600, the answer comes after 900.
        let account = account("a");
        let (realm, currency) = (realm(), gold());
        let player = rig.single.player();
        let read = player.spendable_balance(&realm, &account, None, &currency);
        let _ = tokio::time::timeout(StdDuration::from_millis(600), read).await;
        tokio::time::sleep(StdDuration::from_millis(1_500)).await;
        let next = transfer(&rig.single, "a", "b", 1).await;
        assert!(next.is_ok(), "from_pool {from_pool}: {next:?}");
        drop_schema(&rig.econ).await;
    }
}
