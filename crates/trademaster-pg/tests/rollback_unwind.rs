//! Random histories of sales, trades, crafts and transfers, partly paid with promotional currency,
//! are undone by strict rollbacks: any one that nothing later depends on, and in the end all of
//! them, newest first.
#![allow(clippy::unwrap_used, clippy::expect_used)]

mod common;
use common::rollback::World;
use common::*;
use rand::{Rng, SeedableRng, rngs::StdRng};
use std::collections::{BTreeMap, BTreeSet};

const WHO: [&str; 4] = ["a", "b", "c", "smith"];
struct Done {
    tx: TxId,
    what: String,
    items: BTreeSet<InstanceId>,
    before: BTreeMap<String, String>,
    undone: bool,
}

async fn owned(w: &World) -> Vec<(InstanceId, String, String, i64)> {
    let r: Vec<(Uuid, String, String, i64)> = stmt::query_as(&w.econ.sql(
        "SELECT instance_id, account_id, template_id, quantity FROM {{S}}.item_instances WHERE lock_kind IS NULL ORDER BY 1"))
        .fetch_all(w.econ.pool()).await.unwrap();
    r.into_iter()
        .map(|(i, a, t, q)| (InstanceId::from_uuid(i), a, t, q))
        .collect()
}
async fn trade2(
    w: &World,
    from: &str,
    to: &str,
    item: InstanceId,
    extra: Option<InstanceId>,
    g1: i64,
    g2: i64,
) -> TxId {
    let (t, _) = w.open_trade(from, to).await;
    w.offer_item(t.trade_id, from, item).await;
    if let Some(e) = extra {
        w.offer_item(t.trade_id, to, e).await;
    }
    if g1 > 0 {
        w.offer_gold(t.trade_id, from, g1).await;
    }
    if g2 > 0 {
        w.offer_gold(t.trade_id, to, g2).await;
    }
    w.commit_trade(t.trade_id, from, to).await
}

async fn run(url: &str, seed: u64) {
    let mut rng = StdRng::seed_from_u64(seed);
    let mut cfg = config("revunw");
    cfg.max_connections = 4;
    if seed.is_multiple_of(2) {
        cfg.auction_payout_review_window = Duration::minutes(40);
    }
    let w = World::with_config(url, cfg).await;
    for who in WHO {
        w.grant(who, 1_000_000).await;
        for m in [90, 300, 3000] {
            w.econ
                .admin()
                .grant_currency(
                    &admin(),
                    &realm(),
                    &account(who),
                    None,
                    &gold(),
                    CurrencyBucket::PromoExpiring,
                    Some(w.now() + Duration::minutes(m)),
                    500,
                    &key(),
                )
                .await
                .unwrap();
        }
    }
    let start = w.assets().await;
    let mut log: Vec<Done> = vec![];
    for step in 0..28 {
        w.clock.advance(Duration::seconds(rng.random_range(1..600)));
        w.econ
            .sweeper()
            .sweep_due_auction_payouts(50)
            .await
            .unwrap();
        let before = w.assets().await;
        let items = owned(&w).await;
        let pick = if items.is_empty() {
            None
        } else {
            Some(items[rng.random_range(0..items.len())].clone())
        };
        let to = |own: &str, r: &mut StdRng| -> &'static str {
            loop {
                let t = WHO[r.random_range(0..4)];
                if t != own {
                    return t;
                }
            }
        };
        let what = rng.random_range(0..12);
        let (tx, name, touched): (TxId, String, Vec<InstanceId>) = match (what, pick) {
            (0 | 1, _) | (_, None) => {
                let tpl = if rng.random_bool(0.6) { "ore" } else { "sword" };
                let i = w
                    .mint(
                        WHO[rng.random_range(0..4)],
                        tpl,
                        if tpl == "ore" { 10 } else { 1 },
                    )
                    .await;
                (
                    w.last_tx(EventType::ItemMinted).await,
                    "mint".into(),
                    vec![i],
                )
            }
            (2 | 3, Some((i, own, _, _))) => {
                let t = to(&own, &mut rng);
                (
                    w.move_item(&own, i, t).await.unwrap(),
                    format!("move {own}->{t}"),
                    vec![i],
                )
            }
            (4 | 5, Some((i, own, _, _))) => {
                let t = to(&own, &mut rng);
                let extra = items
                    .iter()
                    .find(|x| x.1 == t && x.0 != i)
                    .map(|x| x.0)
                    .filter(|_| rng.random_bool(0.6));
                let tx = trade2(
                    &w,
                    &own,
                    t,
                    i,
                    extra,
                    rng.random_range(0..700),
                    rng.random_range(0..700),
                )
                .await;
                (
                    tx,
                    format!("trade {own}<->{t}"),
                    std::iter::once(i).chain(extra).collect(),
                )
            }
            (6 | 7, Some((i, own, _, _))) => {
                let t = to(&own, &mut rng);
                let l = w.list_item(&own, i, rng.random_range(50..900)).await;
                (
                    w.buyout(l.listing_id, t).await,
                    format!("buyout {own}->{t}"),
                    vec![i],
                )
            }
            (8, Some((i, own, _, _))) => {
                let t = to(&own, &mut rng);
                let l = w.list_item(&own, i, 100).await;
                w.bid(l.listing_id, t, rng.random_range(100..190)).await;
                w.clock
                    .advance(Duration::minutes(rng.random_range(61..200)));
                w.econ.sweeper().sweep_expired_auctions(10).await.unwrap();
                let id: Uuid = stmt::query_scalar(&w.econ.sql("SELECT e.tx_id FROM {{S}}.economy_event_log e JOIN {{S}}.event_entity_refs r USING (event_id, occurred_at) WHERE r.entity_id = $1 AND e.event_type = 'AuctionExpired'"))
                    .bind(l.listing_id.to_string()).fetch_one(w.econ.pool()).await.unwrap();
                (TxId::from_uuid(id), format!("sweep {own}->{t}"), vec![i])
            }
            (9 | 10, Some(_)) => {
                let Some(o) = items.iter().find(|x| x.1 == "smith" && x.2 == "ore") else {
                    continue;
                };
                let n = if rng.random_bool(0.4) {
                    o.3
                } else {
                    rng.random_range(1..=o.3)
                };
                w.craft(o.0, n, 7).await.unwrap();
                let tx = w.last_tx(EventType::ItemCrafted).await;
                let new: Vec<InstanceId> = owned(&w)
                    .await
                    .into_iter()
                    .map(|x| x.0)
                    .filter(|x| !items.iter().any(|y| y.0 == *x))
                    .collect();
                (
                    tx,
                    format!("craft {n}/{}", o.3),
                    std::iter::once(o.0).chain(new).collect(),
                )
            }
            _ => {
                // out-of-order strict rollback of a random live tx
                let live: Vec<usize> = (0..log.len()).filter(|i| !log[*i].undone).collect();
                if live.is_empty() {
                    continue;
                }
                let k = live[rng.random_range(0..live.len())];
                let blocked = log[k + 1..]
                    .iter()
                    .any(|d| !d.undone && d.items.intersection(&log[k].items).next().is_some());
                let r = w.rollback(log[k].tx, RollbackMode::Strict).await;
                match (&r, blocked) {
                    (Ok(_), true) => panic!(
                        "seed {seed} step {step}: strict took {} although later: {:?}",
                        log[k].what,
                        log[k + 1..]
                            .iter()
                            .filter(|d| !d.undone
                                && d.items.intersection(&log[k].items).next().is_some())
                            .map(|d| &d.what)
                            .collect::<Vec<_>>()
                    ),
                    (Err(e), false) => {
                        panic!("seed {seed} step {step}: refused {}: {e}", log[k].what)
                    }
                    (Ok(_), false) => {
                        log[k].undone = true;
                        // snapshots of later ones are now off
                        for d in &mut log {
                            d.before.clear();
                        }
                    }
                    _ => {}
                }
                continue;
            }
        };
        log.push(Done {
            tx,
            what: name,
            items: touched.into_iter().collect(),
            before,
            undone: false,
        });
    }
    let kinds: Vec<String> = log.iter().map(|d| d.what.clone()).collect();
    for d in log.iter().rev().filter(|d| !d.undone) {
        w.clock.advance(Duration::seconds(5));
        if let Err(e) = w.rollback(d.tx, RollbackMode::Strict).await {
            panic!("seed {seed}: unwinding refused {}: {e}\n{kinds:?}", d.what);
        }
        if !d.before.is_empty() {
            let (now, before) = (w.assets().await, d.before.clone());
            let (now, before) = (regardless_of_expiry(&now), regardless_of_expiry(&before));
            if seed % 2 == 1 {
                assert_eq!(
                    now, before,
                    "seed {seed}: after undoing {}: {kinds:?}",
                    d.what
                );
            }
        }
    }
    let end = w.assets().await;
    let (end, start) = (regardless_of_expiry(&end), regardless_of_expiry(&start));
    assert_eq!(end, start, "seed {seed}: {kinds:?}");
    w.finish().await;
}

/// Assets without the expiry of promotional buckets, which reversing a held sale moves.
fn regardless_of_expiry(assets: &BTreeMap<String, String>) -> BTreeMap<String, String> {
    let mut merged: BTreeMap<String, String> = BTreeMap::new();
    for (key, value) in assets {
        match (key.split_once(":promo_expiring:"), value.parse::<i64>()) {
            (Some((wallet, _)), Ok(balance)) => {
                let sum = merged
                    .entry(wallet.to_string())
                    .or_insert_with(|| "0".to_string());
                *sum = (sum.parse::<i64>().unwrap() + balance).to_string();
            }
            _ => {
                merged.insert(key.clone(), value.clone());
            }
        }
    }
    merged.retain(|_, v| v != "0");
    merged
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn histories_with_promos_and_held_payouts_unwind_newest_first() {
    let url = require_db!();
    let mut set = tokio::task::JoinSet::new();
    let mut failures = Vec::new();
    for seed in 0..24 {
        if set.len() >= 8 {
            failures.extend(set.join_next().await.unwrap().err());
        }
        let url = url.clone();
        set.spawn(async move { run(&url, seed).await });
    }
    while let Some(done) = set.join_next().await {
        failures.extend(done.err());
    }
    assert!(
        failures.is_empty(),
        "{} of 24: {failures:#?}",
        failures.len()
    );
}
