//! Upgrading a populated version 3 schema whose risk worker is part way through the outbox.
#![allow(clippy::unwrap_used, clippy::expect_used)]

#[path = "../../trademaster-pg/tests/common/mod.rs"]
mod common;
mod support;

use common::*;
use sqlx::PgConnection;
use support::*;
use trademaster_pg::migrate::run_migrations_up_to;
use trademaster_risk::ConfidenceLevel;

fn player(n: u128) -> Uuid {
    Uuid::from_u128(0x0190_a000_0000_7000_8000_0000_0000_0000 + n)
}

/// A transfer event `minute` minutes into the last hours, in the caller's transaction.
async fn payment(
    econ: &PgEconomy,
    conn: &mut PgConnection,
    start: DateTime<Utc>,
    minute: i64,
    (from, to): (u128, u128),
    amount: i64,
) -> (DateTime<Utc>, Uuid) {
    let (at, id) = (start + Duration::minutes(minute), Uuid::now_v7());
    let leg = |who: u128, delta: i64| json!({ "account_key": format!("player:eu:{}:_:gold:free:none", player(who)), "delta": delta });
    stmt::query(&econ.sql(
        "INSERT INTO {{S}}.outbox_events \
         (outbox_id, schema_version, occurred_at, realm_id, event_type, aggregate_type, aggregate_id, payload) \
         VALUES ($1, 1, $2, 'eu', 'CurrencyTransferred', 'account', $3, $4)",
    ))
    .bind(id)
    .bind(at)
    .bind(player(from).to_string())
    .bind(json!({
        "event_id": Uuid::now_v7(),
        "tx_id": Uuid::now_v7(),
        "state_after": {
            "currency_id": "gold",
            "amount": amount,
            "postings": [leg(from, -amount), leg(to, amount)],
        },
    }))
    .execute(conn)
    .await
    .unwrap();
    (at, id)
}

async fn set_old_cursor(econ: &PgEconomy, consumer: &str, at: Option<(DateTime<Utc>, Uuid)>) {
    stmt::query(&econ.sql("INSERT INTO {{S}}.risk_consumer_state VALUES ($1, $2, $3, now())"))
        .bind(consumer)
        .bind(at.map(|a| a.0))
        .bind(at.map(|a| a.1))
        .execute(econ.pool())
        .await
        .unwrap();
}

/// Senders of the flagged gifts, as player numbers.
fn senders(flags: &[trademaster_risk::RiskFlag]) -> Vec<u128> {
    let mut found: Vec<u128> = with_rule(flags, "P2P_PURE_CURRENCY")
        .iter()
        .map(|f| Uuid::parse_str(&f.involved_accounts[0]).unwrap().as_u128() - player(0).as_u128())
        .collect();
    found.sort_unstable();
    found
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_worker_continues_after_the_upgrade_without_losing_or_repeating_an_event() {
    let url = require_db!();
    let econ = connect(&url, config("upgrade")).await;
    run_migrations_up_to(econ.pool(), econ.config(), 3)
        .await
        .unwrap();
    let start = Utc::now() - Duration::hours(6);
    let big = 80_000;

    // The order of transactions differs from the order of time on both sides of the cursor.
    let mut in_flight = econ.pool().begin().await.unwrap();
    payment(&econ, &mut in_flight, start, 12, (1, 101), big).await;
    let mut conn = econ.pool().acquire().await.unwrap();
    payment(&econ, &mut conn, start, 10, (2, 102), big).await;
    payment(&econ, &mut conn, start, 50, (3, 103), big).await;
    payment(&econ, &mut conn, start, 11, (4, 104), big).await;
    let cursor = payment(&econ, &mut conn, start, 20, (5, 105), big).await;
    payment(&econ, &mut conn, start, 15, (6, 106), big).await;
    payment(&econ, &mut conn, start, 60, (7, 107), big).await;
    // Two of three structured payments happen before the cursor.
    payment(&econ, &mut conn, start, 16, (8, 108), 20_000).await;
    payment(&econ, &mut conn, start, 17, (8, 108), 20_000).await;
    set_old_cursor(&econ, "worker", Some(cursor)).await;
    set_old_cursor(&econ, "registered_only", None).await;
    exec(
        &econ,
        "INSERT INTO {{S}}.risk_flags VALUES \
            (gen_random_uuid(), 'eu', 'p2p_trade', 'old', '{}', 35, 'medium', '{P2P_PURE_CURRENCY}', '{}', \
             'open', 'none', now()), \
            (gen_random_uuid(), 'eu', 'p2p_trade', 'old', '{}', 35, 'medium', '{P2P_PURE_CURRENCY}', '{}', \
             'open', 'none', now()); \
         INSERT INTO {{S}}.market_price_baselines \
            (realm_id, template_id, currency_id, med_median_price, med_sample_size, med_unique_buyers, \
             confidence_level, discovery_until, updated_at) VALUES \
            ('eu', 'patched', 'gold', NULL, 0, 0, 'unpriced', now() + interval '5 hours', now()), \
            ('eu', 'normal', 'gold', 70, 20, 10, 'high', NULL, now())",
    )
    .await
    .unwrap();

    econ.migrate().await.unwrap();
    in_flight.commit().await.unwrap();
    payment(&econ, &mut conn, start, 70, (8, 108), 20_000).await;
    payment(&econ, &mut conn, start, 5, (9, 109), big).await;
    drop(conn);

    let engine = risk(&econ);
    let flags = drain(&econ, &engine, "worker").await;
    assert_eq!(
        senders(&flags),
        [1, 3, 7, 9],
        "events the old cursor had passed are not evaluated again, all others are"
    );
    let structured = with_rule(&flags, "PAIR_STRUCTURING");
    assert_eq!(
        structured.len(),
        1,
        "payments from before the upgrade count"
    );
    assert_eq!(structured[0].evidence_json["pair_net_value"], "60000");
    assert!(drain(&econ, &engine, "worker").await.is_empty());

    assert_eq!(
        senders(&drain(&econ, &engine, "registered_only").await),
        [1, 2, 3, 4, 5, 6, 7, 9]
    );
    assert_eq!(
        count(&econ, "SELECT count(*) FROM {{S}}.risk_consumer_state").await,
        0,
        "old positions would hold back outbox pruning for ever"
    );
    assert_eq!(
        texts(
            &econ,
            "SELECT consumer_id FROM {{S}}.outbox_consumers ORDER BY consumer_id"
        )
        .await,
        ["risk:registered_only", "risk:worker"]
    );

    // Old flags and prices survive; an open discovery window now covers every currency.
    assert_eq!(
        engine.list_flags(&realm(), None, 500).await.unwrap().len(),
        {
            2 + count(
                &econ,
                "SELECT count(*) FROM {{S}}.risk_flags WHERE consumer_id IS NOT NULL",
            )
            .await as usize
        }
    );
    let level = async |tpl: &str, cur: &str| {
        engine
            .get_baseline(&realm(), &template(tpl), "default", &currency(cur))
            .await
            .unwrap()
            .map(|b| b.confidence_level)
    };
    assert_eq!(level("normal", "gold").await, Some(ConfidenceLevel::High));
    assert_eq!(level("normal", "gems").await, None);
    for cur in ["gold", "gems"] {
        assert_eq!(level("patched", cur).await, Some(ConfidenceLevel::Unpriced));
    }
    drop_schema(&econ).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_kind_of_transfer_from_before_the_upgrade_is_known_afterwards() {
    let url = require_db!();
    // The same activity, once before and once after the upgrade, has to give the same edges.
    let mut edges = Vec::new();
    for upgraded_later in [true, false] {
        let econ = connect(&url, unscreened("backfill")).await;
        // The current engine cannot write to schemas older than version 5.
        let version = if upgraded_later { 6 } else { i32::MAX };
        run_migrations_up_to(econ.pool(), econ.config(), version)
            .await
            .unwrap();
        pay(&econ, "a", "b", "gold", 5_000).await;
        trade(&econ, "a", None, &[("gold", 700), ("gems", 9)], "b", None).await;
        let offer = Offer {
            seller: "a",
            tpl: "sword",
            cur: "gold",
            price: 300,
            bucket: None,
        };
        for buyer in ["b", "c"] {
            let sold = list(&econ, &offer, Utc::now()).await;
            grant(&econ, buyer, 300).await.unwrap();
            buy(&econ, sold, buyer).await;
        }
        let last_sale: Uuid = stmt::query_scalar(&econ.sql(
            "SELECT tx_id FROM {{S}}.economy_event_log WHERE event_type = 'AuctionBuyout' \
             ORDER BY event_id DESC LIMIT 1",
        ))
        .fetch_one(econ.pool())
        .await
        .unwrap();
        econ.admin()
            .rollback_tx(
                &admin(),
                &realm(),
                TxId::from_uuid(last_sale),
                RollbackMode::Strict,
                &key(),
            )
            .await
            .unwrap();
        if upgraded_later {
            econ.migrate().await.unwrap();
        } else {
            drain(&econ, &risk(&econ), "c").await;
        }
        edges.push(
            texts(
                &econ,
                "SELECT format('%s %s>%s %s one_sided=%s auction=%s same_event=%s', e.currency_id, \
                        f.external_account_id, t.external_account_id, e.amount, e.one_sided, e.auction, \
                        o.occurred_at = e.occurred_at AND o.payload ->> 'tx_id' = e.tx_id::TEXT) \
                 FROM {{S}}.risk_transfer_edges e \
                 JOIN {{S}}.outbox_events o ON o.outbox_id = e.source_outbox_id \
                 JOIN {{S}}.subject_identities f ON f.subject_id = e.from_subject \
                 JOIN {{S}}.subject_identities t ON t.subject_id = e.to_subject ORDER BY 1",
            )
            .await,
        );
        drop_schema(&econ).await;
    }
    // The sale that was rolled back is not among them.
    assert_eq!(edges[0].len(), 4, "{edges:?}");
    assert_eq!(edges[0], edges[1]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn events_judged_before_the_upgrade_stay_judged_when_the_database_moves() {
    let url = require_db!();
    let econ = connect(&url, config("moved")).await;
    run_migrations_up_to(econ.pool(), econ.config(), 3)
        .await
        .unwrap();
    let start = Utc::now() - Duration::hours(6);
    let mut conn = econ.pool().acquire().await.unwrap();
    payment(&econ, &mut conn, start, 1, (1, 101), 80_000).await;
    let cursor = payment(&econ, &mut conn, start, 2, (2, 102), 80_000).await;
    payment(&econ, &mut conn, start, 3, (3, 103), 80_000).await;
    set_old_cursor(&econ, "worker", Some(cursor)).await;
    // The old release flagged the first gift and an operator dismissed it.
    exec(
        &econ,
        "INSERT INTO {{S}}.risk_flags VALUES \
            (gen_random_uuid(), 'eu', 'p2p_trade', 'old', '{}', 35, 'medium', '{P2P_PURE_CURRENCY}', '{}', \
             'dismissed', 'none', now())",
    )
    .await
    .unwrap();
    econ.migrate().await.unwrap();
    let engine = risk(&econ);
    assert_eq!(senders(&drain(&econ, &engine, "worker").await), [3]);
    payment(&econ, &mut conn, start, 4, (4, 104), 80_000).await;

    // Restored into another server, where the outbox delivers everything from the beginning.
    exec(
        &econ,
        "UPDATE {{S}}.outbox_origin SET system_identifier = '1'",
    )
    .await
    .unwrap();
    assert_eq!(
        senders(&drain(&econ, &engine, "worker").await),
        [4],
        "only what nobody has judged yet"
    );
    assert_eq!(
        senders(&drain(&econ, &engine, "newcomer").await),
        [1, 2, 3, 4],
        "a consumer that never ran before judges everything"
    );
    drop(conn);
    drop_schema(&econ).await;
}
