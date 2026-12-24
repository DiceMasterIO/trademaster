//! Helpers shared by the risk engine's PostgreSQL tests.
#![allow(dead_code)]

use crate::common::*;
use serde_json::Value;
use std::time::{Duration as StdDuration, Instant};
use trademaster_risk::{RiskConfig, RiskEngine, RiskFlag};

/// A sale settles its payout at once, whatever screening the auction house applies.
pub fn unscreened(prefix: &str) -> PgConfig {
    let mut cfg = config(prefix);
    cfg.payout_screening.enabled = false;
    cfg
}

pub fn risk(econ: &PgEconomy) -> RiskEngine {
    RiskEngine::new(econ.clone(), RiskConfig::default())
}

pub fn currency(id: &str) -> CurrencyId {
    CurrencyId::new(id).unwrap()
}

pub fn template(id: &str) -> TemplateId {
    TemplateId::new(id).unwrap()
}

/// Waits until every committed outbox event is deliverable: other tests on the server may
/// still have older transactions open.
pub async fn settle(econ: &PgEconomy) {
    let deadline = Instant::now() + StdDuration::from_secs(240);
    while count(
        econ,
        "SELECT count(*) FROM {{S}}.outbox_events \
         WHERE tx_xid >= pg_snapshot_xmin(pg_current_snapshot())",
    )
    .await
        > 0
    {
        assert!(Instant::now() < deadline, "outbox never became deliverable");
        tokio::time::sleep(StdDuration::from_millis(10)).await;
    }
}

/// Polls until nothing committed so far is waiting for `consumer`. A poll may end early on a
/// busy server, so counting polls would prove nothing; an event that is lost still shows.
pub async fn drain(econ: &PgEconomy, risk: &RiskEngine, consumer: &str) -> Vec<RiskFlag> {
    let mut flags = Vec::new();
    for _ in 0..200 {
        settle(econ).await;
        let poll = risk
            .poll_outbox_fallible(consumer, 500, |_: &RealmId, _: &[String]| {
                Ok::<_, ()>(trademaster_risk::ContextTags::default())
            })
            .await
            .unwrap();
        flags.extend(poll.flags);
        if let Some(reason) = poll.interrupted_by {
            println!("poll interrupted after {}: {reason}", poll.evaluated);
        }
        let waiting = count(
            econ,
            &format!(
                "SELECT count(*) FROM {{{{S}}}}.outbox_events o JOIN {{{{S}}}}.outbox_consumers c \
                 ON c.last_tx_xid IS NULL \
                    OR (o.tx_xid, o.outbox_id) > (c.last_tx_xid, c.last_outbox_id) \
                 WHERE c.consumer_id = 'risk:{consumer}'"
            ),
        )
        .await;
        if waiting == 0 {
            return flags;
        }
        println!(
            "{waiting} events still waiting after a poll of {}",
            poll.evaluated
        );
    }
    panic!("the consumer never caught up");
}

pub fn rules(flags: &[RiskFlag]) -> Vec<String> {
    flags.iter().flat_map(|f| f.rule_ids.clone()).collect()
}

pub fn with_rule<'a>(flags: &'a [RiskFlag], rule: &str) -> Vec<&'a RiskFlag> {
    flags
        .iter()
        .filter(|f| f.rule_ids.iter().any(|r| r == rule))
        .collect()
}

pub async fn grant_in(econ: &PgEconomy, who: &str, cur: &str, amount: i64) {
    econ.admin()
        .grant_currency(
            &admin(),
            &realm(),
            &account(who),
            None,
            &currency(cur),
            CurrencyBucket::Free,
            None,
            amount,
            &key(),
        )
        .await
        .unwrap();
}

/// Funds `from` and transfers the money to `to`.
pub async fn pay(econ: &PgEconomy, from: &str, to: &str, cur: &str, amount: i64) -> TxId {
    grant_in(econ, from, cur, amount).await;
    econ.player()
        .transfer_currency(
            &realm(),
            &account(from),
            None,
            &account(to),
            None,
            &currency(cur),
            amount,
            SpendPriority::default(),
            &key(),
        )
        .await
        .unwrap()
        .tx_id
}

pub async fn mint_of(econ: &PgEconomy, who: &str, tpl: &str) -> ItemInstance {
    econ.admin()
        .mint_item(
            &admin(),
            &realm(),
            &template(tpl),
            &account(who),
            None,
            &bag(),
            1,
            BindingPolicy::Unbound,
            json!({}),
            &key(),
        )
        .await
        .unwrap()
}

pub struct Offer<'a> {
    pub seller: &'a str,
    pub tpl: &'a str,
    pub cur: &'a str,
    pub price: i64,
    pub bucket: Option<&'a str>,
}

/// Lists a freshly minted item for buyout, expiring `now + 2h` on the engine's clock.
pub async fn list(econ: &PgEconomy, offer: &Offer<'_>, now: DateTime<Utc>) -> ListingId {
    let item = mint_of(econ, offer.seller, offer.tpl).await;
    econ.player()
        .create_auction(
            &PostAuctionRequest {
                realm_id: realm(),
                seller_account_id: account(offer.seller),
                seller_character_id: None,
                instance_id: item.instance_id,
                valuation_bucket: offer.bucket.map(str::to_string),
                currency_id: currency(offer.cur),
                starting_bid: offer.price,
                min_increment: 1,
                buyout_price: Some(offer.price),
                listing_deposit: 0,
                deposit_spend_priority: SpendPriority::default(),
                tax_bps: 0,
                extend_on_late_bid_secs: 0,
                expires_at: now + Duration::hours(2),
            },
            &key(),
        )
        .await
        .unwrap()
        .listing_id
}

pub async fn buy(econ: &PgEconomy, listing: ListingId, buyer: &str) {
    econ.player()
        .buyout_auction(
            &realm(),
            listing,
            &account(buyer),
            None,
            &bag(),
            SpendPriority::default(),
            &key(),
        )
        .await
        .unwrap();
}

/// A complete sale between two players used only for this sale.
pub async fn sell(econ: &PgEconomy, tpl: &str, cur: &str, price: i64, now: DateTime<Utc>) {
    let tag = Uuid::new_v4().simple().to_string();
    let (seller, buyer) = (format!("s{tag}"), format!("b{tag}"));
    let offer = Offer {
        seller: &seller,
        tpl,
        cur,
        price,
        bucket: None,
    };
    let listing = list(econ, &offer, now).await;
    grant_in(econ, &buyer, cur, price).await;
    buy(econ, listing, &buyer).await;
}

/// Three cheap listings and a sale at 1,000 times their price, flagged as critical.
pub async fn order_book_skip(
    econ: &PgEconomy,
    now: DateTime<Utc>,
    before_sale: impl AsyncFnOnce(ListingId),
) -> ListingId {
    for i in 0..3 {
        let seller = format!("honest{i}");
        let offer = Offer {
            seller: &seller,
            tpl: "sword",
            cur: "gold",
            price: 100,
            bucket: None,
        };
        list(econ, &offer, now).await;
    }
    let offer = Offer {
        seller: "gold_seller",
        tpl: "sword",
        cur: "gold",
        price: 100_000,
        bucket: None,
    };
    let listing = list(econ, &offer, now).await;
    before_sale(listing).await;
    grant_in(econ, "rmt_buyer", "gold", 100_000).await;
    buy(econ, listing, "rmt_buyer").await;
    listing
}

pub async fn listing(econ: &PgEconomy, id: ListingId) -> AuctionListing {
    econ.player()
        .get_auction(&realm(), id)
        .await
        .unwrap()
        .unwrap()
}

/// Swaps one item each way plus currency given by `a`.
pub async fn trade(
    econ: &PgEconomy,
    a: &str,
    a_item: Option<InstanceId>,
    a_gives: &[(&str, i64)],
    b: &str,
    b_item: Option<InstanceId>,
) {
    exchange(econ, (a, a_item, a_gives), (b, b_item, &[])).await;
}

/// What a participant of [`exchange`] is called and gives.
pub type Side<'a> = (&'a str, Option<InstanceId>, &'a [(&'a str, i64)]);

pub async fn exchange(
    econ: &PgEconomy,
    (a, a_item, a_gives): Side<'_>,
    (b, b_item, b_gives): Side<'_>,
) {
    let player = econ.player();
    let open = player
        .open_trade(
            &realm(),
            &account(a),
            None,
            &account(b),
            None,
            Duration::minutes(5),
            &key(),
        )
        .await
        .unwrap();
    let id = open.trade_id;
    let mut revision = open.revision;
    for (who, item) in [(a, a_item), (b, b_item)] {
        if let Some(item) = item {
            revision = player
                .add_trade_item(&realm(), &account(who), id, item, &key())
                .await
                .unwrap()
                .revision;
        }
    }
    let money = a_gives.iter().map(|m| (a, m));
    for (who, (cur, amount)) in money.chain(b_gives.iter().map(|m| (b, m))) {
        grant_in(econ, who, cur, *amount).await;
        revision = player
            .set_trade_currency(
                &realm(),
                &account(who),
                id,
                &currency(cur),
                *amount,
                SpendPriority::default(),
                &key(),
            )
            .await
            .unwrap()
            .revision;
    }
    for who in [a, b] {
        player
            .confirm_trade(&realm(), &account(who), id, revision, &key())
            .await
            .unwrap();
    }
    player
        .commit_trade(&realm(), &account(a), id, revision, &key())
        .await
        .unwrap();
}

/// Writes an outbox row as another process would, including rows this release cannot read.
pub async fn raw_event(econ: &PgEconomy, event_type: &str, state_after: Value) -> Uuid {
    let id = Uuid::now_v7();
    stmt::query(&econ.sql(
        "INSERT INTO {{S}}.outbox_events \
         (outbox_id, schema_version, occurred_at, realm_id, event_type, aggregate_type, aggregate_id, payload) \
         VALUES ($1, 1, now(), 'eu', $2, 'listing', $3, $4)",
    ))
    .bind(id)
    .bind(event_type)
    .bind(Uuid::now_v7().to_string())
    .bind(json!({ "event_id": Uuid::now_v7(), "tx_id": Uuid::now_v7(), "state_after": state_after }))
    .execute(econ.pool())
    .await
    .unwrap();
    id
}
