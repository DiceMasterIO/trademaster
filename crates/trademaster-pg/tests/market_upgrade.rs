//! Upgrading a populated version 3 schema to the market schema.
#![allow(clippy::unwrap_used, clippy::expect_used)]

mod common;

use common::*;
use trademaster_pg::migrate::run_migrations_up_to;

#[tokio::test(flavor = "multi_thread")]
async fn populated_v3_schema_upgrades_with_open_trades_bids_and_a_paused_realm() {
    let url = require_db!();
    let clock = Arc::new(VirtualClock::new(Utc::now()));
    let econ = connect(&url, config("upg3"))
        .await
        .with_clock(clock.clone());
    run_migrations_up_to(econ.pool(), econ.config(), 3)
        .await
        .unwrap();
    for who in ["alice", "carol"] {
        grant(&econ, who, 500).await.unwrap();
    }
    let trade = legacy::open_trade(&econ, "alice", "bob", 100).await;
    let sword = mint(&econ, "seller").await;
    let listing = legacy::listing_with_bid(&econ, &sword, "carol", 40).await;
    let bricked = mint(&econ, "alice").await;
    exec(
        &econ,
        &format!(
            "UPDATE {{{{S}}}}.item_instances SET lock_kind = 'custom:', lock_ref = 'q' WHERE instance_id = '{}'; \
             INSERT INTO {{{{S}}}}.circuit_breakers VALUES \
                ('eu', NULL, 'incident', now() - interval '30 minutes'), \
                ('us', 'exploit', NULL, now())",
            bricked.instance_id
        ),
    )
    .await
    .unwrap();
    assert!(econ.admin().verify_invariants().await.unwrap().is_ok());
    let fingerprint = "SELECT format('%s %s %s', sum(balance), sum(abs(balance)), count(*)) \
                       FROM {{S}}.currency_accounts";
    let before = texts(&econ, fingerprint).await;

    econ.migrate().await.unwrap();
    assert_eq!(texts(&econ, fingerprint).await, before);
    assert_eq!(
        texts(
            &econ,
            "SELECT realm_id FROM {{S}}.circuit_breakers WHERE auctions_paused_at = updated_at"
        )
        .await,
        ["eu"]
    );

    // The old trade still occupies the slot of both sides.
    let open = async |from: &str, to: &str| {
        econ.player()
            .open_trade(
                &realm(),
                &account(from),
                None,
                &account(to),
                None,
                Duration::hours(1),
                &key(),
            )
            .await
    };
    assert_eq!(open("bob", "dave").await.unwrap_err().code(), "CapExceeded");
    econ.player()
        .cancel_trade(&realm(), &account("bob"), trade, &key())
        .await
        .unwrap();
    assert_eq!(balance(&econ, "alice").await, 500);
    let fresh = open("alice", "bob").await.unwrap();
    assert!(!fresh.counterparty.engaged);
    open("bob", "dave").await.unwrap();

    // The item with an empty lock tag can be read and unlocked again.
    econ.player()
        .unlock_item(
            &realm(),
            &account("alice"),
            bricked.instance_id,
            &LockRef::new("q").unwrap(),
            &key(),
        )
        .await
        .unwrap();

    // The listing got the half hour back and settles from its old escrow.
    econ.admin()
        .set_auctions_paused(&admin(), &realm(), false)
        .await
        .unwrap();
    clock.advance(Duration::minutes(75));
    assert_eq!(econ.sweeper().sweep_expired_auctions(5).await.unwrap(), 0);
    clock.advance(Duration::minutes(20));
    assert_eq!(econ.sweeper().sweep_expired_auctions(5).await.unwrap(), 1);
    assert_eq!(balance(&econ, "seller").await, 40);
    let sold = econ
        .player()
        .get_auction(&realm(), listing)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(sold.status, AuctionStatus::Sold);
    let report = econ.admin().verify_invariants().await.unwrap();
    assert!(report.is_ok(), "{:?}", report.violations);
    drop_schema(&econ).await;
}
