//! What callers see when connections, servers, or whole machines disappear.
#![allow(clippy::unwrap_used, clippy::expect_used)]

mod common;

use common::wire::Wire;
use common::*;
use std::time::{Duration as StdDuration, Instant};
use trademaster_pg::PgCurrencyTransferResult;

async fn pay(
    econ: &PgEconomy,
    from: &str,
    to: &str,
    amount: i64,
    key: &IdempotencyKey,
) -> Result<PgCurrencyTransferResult> {
    econ.player()
        .transfer_currency(
            &realm(),
            &account(from),
            None,
            &account(to),
            None,
            &gold(),
            amount,
            SpendPriority::default(),
            key,
        )
        .await
}

/// An engine behind a [`Wire`], and one with a connection of its own.
async fn behind_wire(
    prefix: &str,
    adjust: impl Fn(&mut PgConfig),
) -> Option<(Wire, PgEconomy, PgEconomy)> {
    let url = common::database_url()?;
    let mut cfg = config(prefix);
    let direct = migrated(&url, cfg.clone()).await;
    adjust(&mut cfg);
    let wire = Wire::start(&url).await;
    let econ = connect(&wire.url, cfg).await;
    grant(&direct, "a", 1_000).await.unwrap();
    Some((wire, econ, direct))
}

#[tokio::test(flavor = "multi_thread")]
async fn a_connection_lost_in_mid_operation_is_reported_as_busy() {
    let Some((wire, econ, direct)) = behind_wire("cutmid", |_| {}).await else {
        return;
    };
    // The payment waits for this lock, so it is certainly in the middle when the cut comes.
    let (mut blocker, _) = direct.begin_tx().await.unwrap();
    stmt::query(&direct.sql("SELECT 1 FROM {{S}}.currency_accounts FOR UPDATE"))
        .execute(&mut *blocker)
        .await
        .unwrap();
    let key = key();
    let waiting = tokio::spawn({
        let (econ, key) = (econ.clone(), key.clone());
        async move { pay(&econ, "a", "b", 10, &key).await }
    });
    tokio::time::sleep(StdDuration::from_millis(500)).await;
    wire.cut();
    let err = waiting.await.unwrap().unwrap_err();
    assert_eq!(err.code(), "Busy", "{err}");
    assert!(err.is_retryable());

    blocker.rollback().await.unwrap();
    pay(&econ, "a", "b", 10, &key).await.unwrap();
    assert_eq!(balance(&direct, "b").await, 10);
    drop_schema(&direct).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn an_operation_whose_answer_was_lost_takes_effect_once() {
    let Some((wire, econ, direct)) = behind_wire("lostack", |_| {}).await else {
        return;
    };
    let key = key();
    // Not the first use of the engine, so the next COMMIT is that of the payment.
    balance(&econ, "a").await;
    wire.lose_next_commit();
    let err = pay(&econ, "a", "b", 10, &key).await.unwrap_err();
    assert_eq!(err.code(), "Busy", "{err}");
    assert_eq!(balance(&direct, "b").await, 10, "the server did commit");

    pay(&econ, "a", "b", 10, &key).await.unwrap();
    pay(&econ, "a", "b", 10, &key).await.unwrap();
    assert_eq!(balance(&direct, "b").await, 10);
    assert_eq!(balance(&direct, "a").await, 990);
    drop_schema(&direct).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn connections_that_died_while_idle_are_replaced_without_an_error() {
    let Some((wire, econ, direct)) = behind_wire("idle", |cfg| cfg.max_connections = 8).await
    else {
        return;
    };
    for round in 0..3 {
        // Fills the pool.
        let mut open = Vec::new();
        for _ in 0..8 {
            open.push(econ.begin_read_tx().await.unwrap());
        }
        for (tx, _) in open {
            tx.commit().await.unwrap();
        }
        tokio::time::sleep(StdDuration::from_millis(200)).await;
        if round == 1 {
            stmt::query(
                "SELECT pg_terminate_backend(pid) FROM pg_stat_activity \
                 WHERE pid <> pg_backend_pid() AND query LIKE '%' || $1 || '%'",
            )
            .bind(&econ.config().schema)
            .execute(direct.pool())
            .await
            .unwrap();
        }
        wire.cut();
        for _ in 0..8 {
            pay(&econ, "a", "b", 1, &key()).await.unwrap();
        }
    }
    assert_eq!(balance(&econ, "b").await, 24);
    drop_schema(&direct).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_short_absence_of_the_server_is_bridged() {
    let Some((wire, econ, direct)) = behind_wire("bridge", |_| {}).await else {
        return;
    };
    balance(&econ, "a").await;
    wire.close_early(true);
    wire.cut();
    let paying = tokio::spawn({
        let econ = econ.clone();
        async move { pay(&econ, "a", "b", 10, &key()).await }
    });
    tokio::time::sleep(StdDuration::from_secs(2)).await;
    assert!(!paying.is_finished());
    wire.close_early(false);
    paying.await.unwrap().unwrap();
    drop_schema(&direct).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_forwarder_without_a_server_behind_it_is_reported_as_busy() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("postgres://u:p@{}/d", listener.local_addr().unwrap());
    tokio::spawn(async move {
        while let Ok((mut socket, _)) = listener.accept().await {
            // Reads the request, then closes the connection in an orderly way.
            let _ = tokio::io::AsyncReadExt::read(&mut socket, &mut [0; 64]).await;
        }
    });
    let Err(err) = PgEconomy::connect(&url, PgConfig::default()).await else {
        panic!("connected to nothing");
    };
    assert_eq!(err.code(), "Busy", "{err}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_server_that_ends_the_session_is_reported_as_busy() {
    let Some((_wire, econ, direct)) = behind_wire("endsess", |_| {}).await else {
        return;
    };
    let (mut tx, _) = econ.begin_tx().await.unwrap();
    let pid: i32 = stmt::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *tx)
        .await
        .unwrap();
    stmt::query("SELECT pg_terminate_backend($1)")
        .bind(pid)
        .execute(direct.pool())
        .await
        .unwrap();
    let err = stmt::query("SELECT 1").execute(&mut *tx).await.unwrap_err();
    let err = trademaster_pg::error::map_sqlx_error(err);
    assert_eq!(err.code(), "Busy", "{err}");
    drop_schema(&direct).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_server_that_went_silent_does_not_hang_players_forever() {
    let Some((wire, econ, direct)) = behind_wire("silent", |cfg| {
        cfg.max_connections = 2;
        cfg.player_operation_timeout_ms = 1_500;
        cfg.idle_in_transaction_timeout_ms = 2_000;
        cfg.acquire_timeout_ms = 1_000;
    })
    .await
    else {
        return;
    };
    let key = key();
    pay(&econ, "a", "b", 1, &IdempotencyKey::new("warm").unwrap())
        .await
        .unwrap();
    // Holds the payment up until its server has gone silent.
    let (mut blocker, _) = direct.begin_tx().await.unwrap();
    stmt::query(&direct.sql("SELECT 1 FROM {{S}}.currency_accounts FOR UPDATE"))
        .execute(&mut *blocker)
        .await
        .unwrap();
    let started = Instant::now();
    let waiting = tokio::spawn({
        let (econ, key) = (econ.clone(), key.clone());
        async move { pay(&econ, "a", "b", 10, &key).await }
    });
    tokio::time::sleep(StdDuration::from_millis(500)).await;
    wire.silence();
    let err = waiting.await.unwrap().unwrap_err();
    assert_eq!(err.code(), "Busy", "{err}");
    assert!(
        started.elapsed() < StdDuration::from_secs(5),
        "took {:?}",
        started.elapsed()
    );
    blocker.rollback().await.unwrap();

    // The dead connections must not occupy the pool until the kernel gives up on them.
    let recovered = Instant::now();
    while let Err(err) = pay(&econ, "a", "b", 10, &key).await {
        assert_eq!(err.code(), "Busy", "{err}");
        assert!(
            recovered.elapsed() < StdDuration::from_secs(20),
            "the pool did not recover"
        );
    }
    assert_eq!(balance(&econ, "b").await, 11);
    drop_schema(&direct).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_vanished_client_does_not_keep_its_locks() {
    let Some((wire, econ, direct)) = behind_wire("ghost", |cfg| {
        cfg.idle_in_transaction_timeout_ms = 1_000;
    })
    .await
    else {
        return;
    };
    let (mut ghost, _) = econ.begin_tx().await.unwrap();
    stmt::query(&econ.sql("SELECT 1 FROM {{S}}.currency_accounts FOR UPDATE"))
        .execute(&mut *ghost)
        .await
        .unwrap();
    wire.silence();
    // Below the default lock timeout of 5 s: the server has let go of the ghost's locks.
    pay(&direct, "a", "b", 10, &key()).await.unwrap();
    drop(ghost);
    drop_schema(&direct).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_payment_needs_few_round_trips() {
    for (pooled, most) in [(true, 24), (false, 15)] {
        let Some((wire, econ, direct)) = behind_wire("trips", |cfg| {
            cfg.max_connections = 1;
            cfg.pgbouncer_transaction_pooling = pooled;
        })
        .await
        else {
            return;
        };
        for _ in 0..3 {
            pay(&econ, "a", "b", 1, &key()).await.unwrap();
        }
        let before = wire.round_trips();
        for _ in 0..10 {
            pay(&econ, "a", "b", 1, &key()).await.unwrap();
        }
        // Lets the pool finish checking the connection it got back.
        balance(&direct, "a").await;
        let each = (wire.round_trips() - before) / 10;
        assert!(each <= most, "{each} round trips, pooled: {pooled}");
        drop_schema(&direct).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn only_marked_transactions_commit_without_waiting_for_the_disk() {
    let Some((_wire, econ, direct)) = behind_wire("durable", |_| {}).await else {
        return;
    };
    let setting = async |tx: &mut sqlx::Transaction<'_, sqlx::Postgres>| -> String {
        stmt::query_scalar("SELECT current_setting('synchronous_commit')")
            .fetch_one(&mut **tx)
            .await
            .unwrap()
    };
    let (mut tx, _) = econ.begin_tx().await.unwrap();
    let usual = setting(&mut tx).await;
    assert_ne!(usual, "off");
    tx.commit().await.unwrap();

    let (mut tx, _) = econ.begin_forgettable_tx().await.unwrap();
    assert_eq!(setting(&mut tx).await, "off");
    econ.make_durable(&mut tx).await.unwrap();
    assert_eq!(setting(&mut tx).await, usual);
    tx.commit().await.unwrap();
    drop_schema(&direct).await;
}

#[test]
fn connection_settings_are_validated() {
    let rejects = |field: &str, adjust: &dyn Fn(&mut PgConfig)| {
        let mut cfg = PgConfig::default();
        adjust(&mut cfg);
        match cfg.validate() {
            Err(EconomyError::InvalidInput { field: found, .. }) => assert_eq!(found, field),
            other => panic!("{field}: {other:?}"),
        }
    };
    assert!(PgConfig::default().validate().is_ok());
    rejects("max_connections", &|c| c.max_connections = 0);
    rejects("min_connections", &|c| {
        c.max_connections = 4;
        c.min_connections = 5;
    });
    rejects("acquire_timeout_ms", &|c| c.acquire_timeout_ms = 0);
    rejects("idle_connection_timeout_ms", &|c| {
        c.idle_connection_timeout_ms = 0;
    });
    rejects("max_connection_lifetime_ms", &|c| {
        c.max_connection_lifetime_ms = 0;
    });
    rejects("idle_in_transaction_timeout_ms", &|c| {
        c.idle_in_transaction_timeout_ms = 0;
    });
    rejects("player_operation_timeout_ms", &|c| {
        c.player_operation_timeout_ms = 0;
    });
}

/// Hosts run many of these inside futures of their own, on worker threads with 2 MiB of stack.
/// Unoptimized builds copy a future several times on the way.
#[tokio::test]
async fn operations_are_small_futures() {
    let pool = sqlx::postgres::PgPoolOptions::new()
        .connect_lazy("postgres://u:p@127.0.0.1:1/d")
        .unwrap();
    let econ = PgEconomy::from_pool(pool, PgConfig::default()).unwrap();
    let (key, player) = (key(), econ.player());
    let (realm, one, bag) = (realm(), account("a"), bag());
    let listing = ListingId::from_uuid(Uuid::new_v4());
    let bid = player.place_bid(
        &realm,
        listing,
        &one,
        None,
        &bag,
        1,
        SpendPriority::default(),
        &key,
    );
    let sizes = [
        ("pay", size_of_val(&pay(&econ, "a", "b", 1, &key))),
        ("bid", size_of_val(&bid)),
        ("read", size_of_val(&player.get_auction(&realm, listing))),
        ("sweep", size_of_val(&econ.sweeper().sweep_all(1))),
    ];

    for (what, size) in sizes {
        assert!(size < 6 * 1024, "{sizes:?}: {what} is too large");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_migration_against_a_silent_server_gives_its_connections_back() {
    let Some((wire, econ, direct)) = behind_wire("slots", |cfg| {
        cfg.max_connections = 4;
        cfg.acquire_timeout_ms = 1_000;
        cfg.player_operation_timeout_ms = 1_500;
    })
    .await
    else {
        return;
    };
    let mut open = Vec::new();
    for _ in 0..4 {
        open.push(econ.begin_read_tx().await.unwrap().0);
    }
    for tx in open {
        tx.commit().await.unwrap();
    }
    tokio::time::sleep(StdDuration::from_millis(300)).await;
    // The connections there are fall silent; new ones work.
    wire.silence();
    for _ in 0..4 {
        let _ = econ.migrate().await;
    }
    let started = Instant::now();
    while (econ.player())
        .spendable_balance(&realm(), &account("a"), None, &gold())
        .await
        .is_err()
    {
        assert!(started.elapsed() < StdDuration::from_secs(20));
    }
    drop_schema(&direct).await;
}
