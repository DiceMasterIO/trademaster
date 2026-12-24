//! The same random history and the same rollbacks on PostgreSQL and the in-memory reference.
#![allow(clippy::unwrap_used, clippy::expect_used)]

mod common;

use common::rollback::{World, tpl};
use common::*;
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use std::collections::BTreeMap;
use trademaster_domain::memory::{MemoryConfig, MemoryEngine};

const PLAYERS: [&str; 4] = ["a", "b", "c", "d"];
const STEPS: usize = 220;

/// Both engines plus the pairs of ids each gave to the same thing.
struct Pair {
    pg: World,
    mem: MemoryEngine,
    next_key: usize,
    items: Vec<(InstanceId, InstanceId)>,
    listings: Vec<(ListingId, ListingId)>,
    txs: Vec<(TxId, TxId)>,
    providers: usize,
    /// Player behind each opaque owner key of the in-memory engine.
    mem_players: BTreeMap<String, String>,
    rolled_back: BTreeMap<&'static str, usize>,
}

/// Outcome of one operation reduced to what both engines must agree on.
fn outcome<T>(result: &Result<T>) -> &'static str {
    result.as_ref().map_or_else(|e| e.code(), |_| "ok")
}

impl Pair {
    fn key(&mut self) -> IdempotencyKey {
        self.next_key += 1;
        IdempotencyKey::new(format!("k{}", self.next_key)).unwrap()
    }

    fn mem_tx(&self, k: &IdempotencyKey) -> TxId {
        let event = self
            .mem
            .events()
            .iter()
            .find(|e| e.idempotency_key.as_ref() == Some(k));
        event.unwrap().tx_id
    }

    async fn remember_tx(&mut self, k: &IdempotencyKey) {
        let pair = (self.pg.tx_of(k).await, self.mem_tx(k));
        self.txs.push(pair);
    }

    /// Compares results and remembers the transaction when the operation succeeded.
    async fn agree<A, B>(&mut self, what: &str, k: &IdempotencyKey, pg: &Result<A>, mem: &Result<B>)
    where
        A: std::fmt::Debug,
        B: std::fmt::Debug,
    {
        assert_eq!(outcome(pg), outcome(mem), "{what}: {pg:?} / {mem:?}");
        if pg.is_ok() {
            self.remember_tx(k).await;
        }
    }

    fn item_label(&self, pg: bool, id: InstanceId) -> usize {
        let same = |pair: &&(InstanceId, InstanceId)| if pg { pair.0 == id } else { pair.1 == id };
        let found = self.items.iter().position(|pair| same(&pair));
        found.unwrap()
    }

    /// Items by label and wallets by owner, without anything random.
    async fn compare_state(&self, context: &str) {
        let describe = |pg: bool, i: &ItemInstance| {
            let tainted = i.metadata.get("tainted").is_some();
            let mut metadata = i.metadata.clone();
            metadata.as_object_mut().unwrap().remove("tainted_by_tx");
            format!(
                "{} {} {:?} {} x{} {:?} locked={} v{} tainted={tainted} {metadata}",
                self.item_label(pg, i.instance_id),
                i.account_id,
                i.character_id,
                i.container_id,
                i.quantity,
                i.binding_policy,
                i.lock.is_some(),
                i.version,
            )
        };
        let mut pg_items = Vec::new();
        for (id, _) in &self.items {
            pg_items.extend(self.pg.item(*id).await.map(|i| describe(true, &i)));
        }
        pg_items.sort();
        let mut mem_items: Vec<_> = self
            .mem
            .items()
            .values()
            .map(|i| describe(false, i))
            .collect();
        mem_items.sort();
        assert_eq!(pg_items, mem_items, "{context}");

        let pg_wallets: BTreeMap<String, String> =
            stmt::query_as::<(String, String)>(&self.pg.econ.sql(
                "SELECT concat_ws(' ', s.external_account_id, c.bucket, \
                                  NULLIF(substring(c.account_key FROM '[^:]*$'), 'none')), \
                        sum(c.balance) || ' ' || bool_or(c.allow_negative) \
                 FROM {{S}}.currency_accounts c \
                 JOIN {{S}}.subject_identities s ON s.subject_id::TEXT = c.account_id \
                 GROUP BY 1",
            ))
            .fetch_all(self.pg.econ.pool())
            .await
            .unwrap()
            .into_iter()
            .collect();
        let mem_wallets: BTreeMap<String, String> = self
            .mem
            .currency_accounts()
            .values()
            .filter_map(|a| {
                let name = self.mem_players.get(a.account_id.as_str())?;
                Some((
                    match a.expires_at {
                        Some(t) => format!("{name} {} {}", a.bucket, t.timestamp_millis()),
                        None => format!("{name} {}", a.bucket),
                    },
                    format!("{} {}", a.balance, a.allow_negative),
                ))
            })
            .collect();
        // PostgreSQL creates some wallets before knowing whether they will be paid into.
        let used = |mut wallets: BTreeMap<String, String>| {
            wallets.retain(|_, state| state != "0 false");
            wallets
        };
        assert_eq!(used(pg_wallets), used(mem_wallets), "{context}");
    }

    async fn start_with(&mut self, who: &str) {
        let (k, r, g) = (self.key(), realm(), gold());
        let (gm, free, to) = (admin(), CurrencyBucket::Free, account(who));
        let ops = self.pg.econ.admin();
        let pg = ops
            .grant_currency(&gm, &r, &to, None, &g, free, None, 100, &k)
            .await;
        let mem = self
            .mem
            .admin()
            .grant_currency(&gm, &r, &to, None, &g, free, None, 100, &k);
        let wallet = &mem.as_ref().unwrap().postings[1].account_key;
        let owner = parse_player_currency_account_key(wallet).unwrap().owner_key;
        self.mem_players.insert(owner, who.to_string());
        self.agree("first grant", &k, &pg, &mem).await;
    }

    async fn step(&mut self, rng: &mut StdRng) -> String {
        let who = PLAYERS[rng.random_range(0..PLAYERS.len())];
        let other = PLAYERS[rng.random_range(0..PLAYERS.len())];
        let amount = rng.random_range(1..60);
        let k = self.key();
        let (r, from, to) = (realm(), account(who), account(other));
        let item = (!self.items.is_empty()).then(|| {
            // Mostly recent items, so that operations build on each other.
            let back = rng.random_range(0..self.items.len().min(12));
            self.items[self.items.len() - 1 - back]
        });
        match (rng.random_range(0..100), item) {
            (0..10, _) => {
                let (bucket, until) = match rng.random_range(0..4) {
                    0 => (CurrencyBucket::Free, None),
                    1 => (CurrencyBucket::Paid, None),
                    _ => {
                        let life = Duration::minutes(rng.random_range(100..900));
                        (CurrencyBucket::PromoExpiring, Some(self.pg.now() + life))
                    }
                };
                let (gm, g) = (admin(), gold());
                let ops = self.pg.econ.admin();
                let pg = ops
                    .grant_currency(&gm, &r, &from, None, &g, bucket, until, amount, &k)
                    .await;
                let mem = self
                    .mem
                    .admin()
                    .grant_currency(&gm, &r, &from, None, &g, bucket, until, amount, &k);
                self.agree("grant", &k, &pg, &mem).await;
                format!("grant {amount} to {who}")
            }
            (10..15, _) => {
                self.providers += 1;
                let provider = ProviderTxId::new(format!("iap{}", self.providers)).unwrap();
                let (gm, g) = (admin(), gold());
                let (bucket, until) = if rng.random_bool(0.3) {
                    (CurrencyBucket::Paid, None)
                } else {
                    let life = Duration::minutes(rng.random_range(100..900));
                    (CurrencyBucket::PromoExpiring, Some(self.pg.now() + life))
                };
                let ops = self.pg.econ.admin();
                let pg = ops
                    .grant_currency_with_provider(
                        &gm, &r, &provider, &from, None, &g, bucket, until, amount, &k,
                    )
                    .await;
                let mem = self.mem.admin().grant_currency_with_provider(
                    &gm, &r, provider, &from, None, &g, bucket, until, amount, &k,
                );
                self.agree("provider grant", &k, &pg, &mem).await;
                format!("iap{} {amount} to {who}", self.providers)
            }
            (15..18, _) if self.providers > 0 => self.charge_back(rng, &k).await,
            (18..30, _) | (_, None) => {
                let ore = rng.random_bool(0.6);
                let (template, quantity) = if ore {
                    ("ore", rng.random_range(2..8))
                } else {
                    ("sword", 1)
                };
                let (gm, t, free) = (admin(), tpl(template), BindingPolicy::Unbound);
                let ops = self.pg.econ.admin();
                let pg = ops
                    .mint_item(
                        &gm,
                        &r,
                        &t,
                        &from,
                        None,
                        &bag(),
                        quantity,
                        free,
                        json!({}),
                        &k,
                    )
                    .await;
                let mem = self.mem.admin().mint_item(
                    &gm,
                    &r,
                    t,
                    from,
                    None,
                    bag(),
                    quantity,
                    free,
                    json!({}),
                    &k,
                );
                self.items.push((
                    pg.as_ref().unwrap().instance_id,
                    mem.as_ref().unwrap().instance_id,
                ));
                self.agree("mint", &k, &pg, &mem).await;
                format!("mint {quantity} {template} for {who}")
            }
            (30..42, _) => {
                let (g, any) = (gold(), SpendPriority::default());
                let player = self.pg.econ.player();
                let pg = player
                    .transfer_currency(&r, &from, None, &to, None, &g, amount, any, &k)
                    .await;
                let mem = self
                    .mem
                    .player()
                    .transfer_currency(&r, &from, None, &to, None, &g, amount, any, &k);
                self.agree("pay", &k, &pg, &mem).await;
                format!("{who} pays {other} {amount}: {}", outcome(&pg))
            }
            // There and back again, by trade and by transfer.
            (42..47, Some(item)) => {
                let owner = self.pg.item(item.0).await.map_or(from, |i| i.account_id);
                // The transaction through which the owner got the item in the first place.
                let gave = |tx: &&(TxId, TxId)| self.given_to(tx.1, item.1).is_some();
                let obtained = self.txs.iter().rev().find(gave).copied();
                let known = self.txs.len();
                let first = self.trade(item, &owner, &to, amount).await;
                let back = self.key();
                let home = ContainerId::new("vault").unwrap();
                let player = self.pg.econ.player();
                let pg = player
                    .transfer_item(&r, &to, item.0, &owner, None, &home, None, &back)
                    .await;
                let mem = self
                    .mem
                    .player()
                    .transfer_item(&r, &to, item.1, &owner, None, home, None, &back);
                self.agree("give back", &back, &pg, &mem).await;
                let mut done = format!("{first}, then back: {}", outcome(&pg));
                let Some(target) = obtained else {
                    return done;
                };
                // Either straight at the first transaction, or the later ones before it.
                let mut chain = vec![target];
                let newest_first = rng.random_bool(0.6);
                if newest_first {
                    let later = self.txs[known..].iter();
                    chain.extend(later.filter(|tx| self.given_to(tx.1, item.1).is_some()));
                }
                let mut undone = 0;
                for target in chain.iter().rev() {
                    let k = self.key();
                    let before: usize = self.rolled_back.values().sum();
                    done += &format!(", {}", self.undo_tx(rng, *target, &k).await);
                    let after: usize = self.rolled_back.values().sum();
                    undone += usize::from(after == before + 1);
                }
                if chain.len() == 3 && undone == 3 {
                    *self.rolled_back.entry("chain unwound").or_default() += 1;
                }
                done
            }
            (47..54, Some(item)) => {
                let owner = self.pg.item(item.0).await.map_or(from, |i| i.account_id);
                let vault = ContainerId::new("vault").unwrap();
                let player = self.pg.econ.player();
                let pg = player
                    .transfer_item(&r, &owner, item.0, &to, None, &vault, None, &k)
                    .await;
                let mem = self
                    .mem
                    .player()
                    .transfer_item(&r, &owner, item.1, &to, None, vault, None, &k);
                self.agree("move", &k, &pg, &mem).await;
                format!("{owner} gives item to {other}: {}", outcome(&pg))
            }
            (54..66, Some(item)) => {
                let owner = self.pg.item(item.0).await.map_or(from, |i| i.account_id);
                let request = |id: InstanceId| CraftRequest {
                    account_id: owner.clone(),
                    ..common::rollback::craft_request(id, 1 + amount % 4, 1 + amount % 9)
                };
                let pg = self.pg.econ.player().craft(&request(item.0), &k).await;
                let mem = self.mem.player().craft(&request(item.1), &k);
                if let (Ok(p), Ok(m)) = (&pg, &mem) {
                    self.items.push((
                        p.minted_outputs[0].instance_id,
                        m.minted_outputs[0].instance_id,
                    ));
                }
                self.agree("craft", &k, &pg, &mem).await;
                format!("{owner} crafts: {}", outcome(&pg))
            }
            (66..70, Some(item)) => {
                let ops = self.pg.econ.admin();
                let pg = ops.burn_item(&admin(), &r, item.0, 1, &k).await;
                let mem = self.mem.admin().burn_item(&admin(), &r, item.1, 1, &k);
                self.agree("burn", &k, &pg, &mem).await;
                format!("burn: {}", outcome(&pg))
            }
            (70..80, Some(item)) => self.sell(rng, item, other, amount, &k).await,
            (80..83, _) => {
                self.pg
                    .clock
                    .advance(Duration::minutes(rng.random_range(30..240)));
                let swept = self.sweep().await;
                format!("sweep {swept:?}")
            }
            (83..88, Some(item)) => self.sell_across_a_pause(rng, item, other, amount).await,
            _ => self.undo(rng, &k).await,
        }
    }

    /// Takes one of the latest purchases back on both engines and compares where from.
    async fn charge_back(&mut self, rng: &mut StdRng, k: &IdempotencyKey) -> String {
        if self.providers == 0 {
            return "nothing to take back".to_string();
        }
        let id = self.providers - rng.random_range(0..self.providers.min(4));
        let (r, provider) = (realm(), ProviderTxId::new(format!("iap{id}")).unwrap());
        let short = |of: &ChargebackResult| {
            let postings: Vec<_> = (of.postings.iter())
                .filter(|p| is_player_account_key(&p.account_key))
                .map(|p| (account_key_expiry(&p.account_key), p.delta))
                .collect();
            (postings, of.resulting_balance)
        };
        let ops = self.pg.econ.admin();
        let pg = ops
            .execute_chargeback_clawback(&admin(), &r, &provider, false, k)
            .await;
        let mut ops = self.mem.admin();
        let mem = ops.execute_chargeback_clawback(&admin(), &r, &provider, false, k);
        self.agree("chargeback", k, &pg, &mem).await;
        if let (Ok(p), Ok(m)) = (&pg, &mem) {
            assert_eq!(short(p), short(m), "chargeback iap{id}");
            if m.postings.len() > 2 {
                *self.rolled_back.entry("split chargeback").or_default() += 1;
            }
        }
        format!("chargeback iap{id}: {}", outcome(&pg))
    }

    /// Lists an item and gets a bid on it, then pauses auctions for a while. The next sweeps
    /// settle it from escrow whose expiry the pause has moved.
    async fn sell_across_a_pause(
        &mut self,
        rng: &mut StdRng,
        item: (InstanceId, InstanceId),
        bidder: &str,
        price: i64,
    ) -> String {
        let (r, k) = (realm(), self.key());
        let ids = match self.post(item, price, &k).await {
            Ok(ids) => ids,
            Err(refused) => return refused,
        };
        let (k, who, any) = (self.key(), account(bidder), SpendPriority::default());
        let player = self.pg.econ.player();
        let pg = player
            .place_bid(&r, ids.0, &who, None, &bag(), price, any, &k)
            .await;
        let mut mem = self.mem.player();
        let mem = mem.place_bid(&r, ids.1, &who, None, bag(), price, any, &k);
        self.agree("bid", &k, &pg, &mem).await;
        if rng.random_bool(0.3) {
            let k = self.key();
            self.charge_back(rng, &k).await;
        }
        let minutes = rng.random_range(10..200);
        for paused in [true, false] {
            let ops = self.pg.econ.admin();
            ops.set_auctions_paused(&admin(), &r, paused).await.unwrap();
            self.mem.admin().set_auctions_paused(&admin(), &r, paused);
            if paused {
                self.pg.clock.advance(Duration::minutes(minutes));
            }
        }
        if rng.random_bool(0.3) {
            let k = self.key();
            self.charge_back(rng, &k).await;
        }
        if pg.is_err() {
            return format!("{bidder} cannot bid {price}");
        }
        if rng.random_bool(0.5) {
            let until = self.pg.now() + Duration::hours(6);
            let ops = self.pg.econ.admin();
            ops.set_auction_payout_hold(&admin(), &r, ids.0, until)
                .await
                .unwrap();
            let mut ops = self.mem.admin();
            ops.set_auction_payout_hold(&admin(), &r, ids.1, until)
                .unwrap();
        }
        let wait = Duration::minutes(rng.random_range(110..400));
        self.pg.clock.advance(wait);
        self.sweep().await;

        // Sweeps have no idempotency key, so the sale is found through its listing.
        let sale = |event: &&EconomyEvent| {
            let after = event.state_after.as_ref();
            event.event_type == EventType::AuctionExpired
                && after.is_some_and(|a| a["listing"]["listing_id"] == ids.1.to_string())
        };
        let Some(sale) = self.mem.events().iter().find(sale).map(|e| e.tx_id) else {
            return format!("{bidder} waits for the sale");
        };
        let same: Uuid = stmt::query_scalar(&self.pg.econ.sql(
            "SELECT tx_id FROM {{S}}.economy_event_log \
             WHERE event_type = 'AuctionExpired' AND state_after->'listing'->>'listing_id' = $1",
        ))
        .bind(ids.0.to_string())
        .fetch_one(self.pg.econ.pool())
        .await
        .unwrap();
        let wait = Duration::minutes(rng.random_range(1..300));
        self.pg.clock.advance(wait);
        let k = self.key();
        let undone = self.undo_tx(rng, (TxId::from_uuid(same), sale), &k).await;
        format!("{bidder} buys for {price} across a pause of {minutes} minutes, {undone}")
    }

    async fn sweep(&mut self) -> (usize, usize) {
        let pg = self.pg.econ.sweeper();
        let swept = (
            pg.sweep_expired_auctions(50).await.unwrap(),
            pg.sweep_due_auction_payouts(50).await.unwrap(),
        );
        let mut mem = self.mem.sweeper();
        let expected = (
            mem.sweep_expired_auctions(50).unwrap(),
            mem.sweep_due_auction_payouts(50).unwrap(),
        );
        assert_eq!(swept, expected);
        swept
    }

    /// Trades an item for gold, as far as both engines let it go.
    async fn trade(
        &mut self,
        item: (InstanceId, InstanceId),
        from: &AccountId,
        to: &AccountId,
        price: i64,
    ) -> String {
        let (r, g, any) = (realm(), gold(), SpendPriority::default());
        let hour = Duration::hours(1);
        let k = self.key();
        let player = self.pg.econ.player();
        let pg = player.open_trade(&r, from, None, to, None, hour, &k).await;
        let mem = (self.mem.player()).open_trade(&r, from, None, to, None, hour, &k);
        self.agree("open trade", &k, &pg, &mem).await;
        let (Ok(p), Ok(m)) = (pg, mem) else {
            return "no trade".to_string();
        };
        let ids = (p.trade_id, m.trade_id);

        let k = self.key();
        let player = self.pg.econ.player();
        let pg = player.add_trade_item(&r, from, ids.0, item.0, &k).await;
        let mem = (self.mem.player()).add_trade_item(&r, from, ids.1, item.1, &k);
        self.agree("offer item", &k, &pg, &mem).await;
        let k2 = self.key();
        let player = self.pg.econ.player();
        let paid = player
            .set_trade_currency(&r, to, ids.0, &g, price, any, &k2)
            .await;
        let mem = (self.mem.player()).set_trade_currency(&r, to, ids.1, &g, price, any, &k2);
        self.agree("offer gold", &k2, &paid, &mem).await;

        let k = self.key();
        if pg.is_err() || paid.is_err() {
            let player = self.pg.econ.player();
            let pg = player.cancel_trade(&r, from, ids.0, &k).await;
            let mem = self.mem.player().cancel_trade(&r, from, ids.1, &k);
            self.agree("cancel trade", &k, &pg, &mem).await;
            return "trade cancelled".to_string();
        }
        let revision = paid.map_or(0, |t| t.revision);
        for who in [from, to] {
            let k = self.key();
            let player = self.pg.econ.player();
            let pg = player.confirm_trade(&r, who, ids.0, revision, &k).await;
            let mem = (self.mem.player()).confirm_trade(&r, who, ids.1, revision, &k);
            self.agree("confirm", &k, &pg, &mem).await;
        }
        let player = self.pg.econ.player();
        let pg = player.commit_trade(&r, from, ids.0, revision, &k).await;
        let mem = (self.mem.player()).commit_trade(&r, from, ids.1, revision, &k);
        self.agree("commit", &k, &pg, &mem).await;
        format!("{from} trades item to {to}: {}", outcome(&pg))
    }

    /// Lists an item for two hours, or says why it cannot be.
    async fn post(
        &mut self,
        item: (InstanceId, InstanceId),
        price: i64,
        k: &IdempotencyKey,
    ) -> std::result::Result<(ListingId, ListingId), String> {
        let owner = self.pg.item(item.0).await;
        let seller = owner.map_or(account("a"), |i| i.account_id);
        let request = |instance_id| PostAuctionRequest {
            realm_id: realm(),
            seller_account_id: seller.clone(),
            seller_character_id: None,
            instance_id,
            valuation_bucket: None,
            currency_id: gold(),
            starting_bid: price,
            min_increment: 1,
            buyout_price: Some(price),
            listing_deposit: price % 3,
            deposit_spend_priority: SpendPriority::default(),
            tax_bps: 1_000,
            extend_on_late_bid_secs: 0,
            expires_at: self.pg.now() + Duration::hours(2),
        };
        let pg = self
            .pg
            .econ
            .player()
            .create_auction(&request(item.0), k)
            .await;
        let mem = self.mem.player().create_auction(&request(item.1), k);
        self.agree("post", k, &pg, &mem).await;
        let (Ok(p), Ok(m)) = (pg, mem) else {
            return Err(format!("{seller} cannot list"));
        };
        self.listings.push((p.listing_id, m.listing_id));
        Ok((p.listing_id, m.listing_id))
    }

    /// Lists an item and has it bought, with the payout held half of the time.
    async fn sell(
        &mut self,
        rng: &mut StdRng,
        item: (InstanceId, InstanceId),
        buyer: &str,
        price: i64,
        k: &IdempotencyKey,
    ) -> String {
        let r = realm();
        let ids = match self.post(item, price, k).await {
            Ok(ids) => ids,
            Err(refused) => return refused,
        };
        let held = rng.random_bool(0.5);
        if held {
            let until = self.pg.now() + Duration::hours(1);
            let ops = self.pg.econ.admin();
            ops.set_auction_payout_hold(&admin(), &r, ids.0, until)
                .await
                .unwrap();
            self.mem
                .admin()
                .set_auction_payout_hold(&admin(), &r, ids.1, until)
                .unwrap();
        }
        let (k, buyer, any) = (self.key(), account(buyer), SpendPriority::default());
        let player = self.pg.econ.player();
        let pg = player
            .buyout_auction(&r, ids.0, &buyer, None, &bag(), any, &k)
            .await;
        let mem = self
            .mem
            .player()
            .buyout_auction(&r, ids.1, &buyer, None, bag(), any, &k);
        self.agree("buyout", &k, &pg, &mem).await;
        format!("{buyer} buys for {price}, held={held}: {}", outcome(&pg))
    }

    /// Buckets the buyer of a sale paid from, on the in-memory engine.
    fn payment_keys(&self, tx: TxId) -> Vec<String> {
        let events = self.mem.events().iter().filter(|e| e.tx_id == tx);
        let mut legs = events.filter_map(|e| {
            let legs = e.state_after.as_ref()?.get("buyer_payment_legs")?.clone();
            serde_json::from_value::<Vec<AccountAmount>>(legs).ok()
        });
        let legs = legs.next().unwrap_or_default();
        legs.into_iter().map(|l| l.account_key).collect()
    }

    /// Player to whom a transaction of the in-memory engine gave an item.
    fn given_to(&self, tx: TxId, item: InstanceId) -> Option<SubjectId> {
        let item = item.to_string();
        let events = self.mem.events().iter().filter(|e| e.tx_id == tx);
        let mut states = events.filter_map(|e| e.state_after.as_ref());
        states.find_map(|state| {
            let moves = state["item_moves"].as_array().cloned().unwrap_or_default();
            let of_move = moves.iter().find(|m| m["instance_id"] == item.as_str());
            let owner =
                of_move.map_or(&state["owner_subject_id"], |m| &m["after_owner_subject_id"]);
            owner.as_str()?.parse().ok()
        })
    }

    /// Rolls back a random earlier transaction on both engines and compares the reports.
    async fn undo(&mut self, rng: &mut StdRng, k: &IdempotencyKey) -> String {
        if self.txs.is_empty() {
            return "nothing to undo".to_string();
        }
        let back = rng.random_range(0..self.txs.len().min(25));
        let target = self.txs[self.txs.len() - 1 - back];
        self.undo_tx(rng, target, k).await
    }

    async fn undo_tx(
        &mut self,
        rng: &mut StdRng,
        target: (TxId, TxId),
        k: &IdempotencyKey,
    ) -> String {
        let r = realm();
        let mode = if rng.random_bool(0.5) {
            RollbackMode::Strict
        } else {
            RollbackMode::Compensating
        };
        let kind = self
            .mem
            .events()
            .iter()
            .find(|e| e.tx_id == target.1 && e.event_type != EventType::ItemUnlocked)
            .unwrap()
            .event_type;
        let context = format!("{mode} rollback of {kind:?}");
        // Tainted although its owner is the one the target gave it to.
        let mut came_back = false;
        let (mut renewed, mut warned) = (false, false);
        for mode in [RollbackMode::DryRun, mode] {
            let ops = self.pg.econ.admin();
            let pg = ops.rollback_tx(&admin(), &r, target.0, mode, k).await;
            let mem = self
                .mem
                .admin()
                .rollback_tx(&admin(), &r, target.1, mode, k);
            assert_eq!(outcome(&pg), outcome(&mem), "{context}: {pg:?} / {mem:?}");
            let (Ok(p), Ok(m)) = (pg, mem) else {
                return format!("{context} refused");
            };
            let summary = |pg: bool, report: &RollbackReport| {
                let label = |ids: &[InstanceId]| -> Vec<usize> {
                    ids.iter().map(|id| self.item_label(pg, *id)).collect()
                };
                let items: Vec<_> = (report.items.iter())
                    .map(|i| (self.item_label(pg, i.instance_id), i.status))
                    .collect();
                let mut money: Vec<_> = (report.currency_reversals.iter())
                    .map(|d| (d.reversal_delta, d.would_go_negative))
                    .collect();
                money.sort_unstable();
                // Only PostgreSQL mentions, for a held sale that was reversed already, that the
                // seller's bucket was never created.
                let count = |reasons: &[String]| {
                    let of_account =
                        |r: &&String| r.starts_with("account `") && r.ends_with("no longer exists");
                    reasons.len() - reasons.iter().filter(of_account).count()
                };
                format!(
                    "{} {items:?} {money:?} {:?} {:?} {:?} blocked={} hard={} warnings={}",
                    report.executed,
                    label(&report.tainted_items),
                    label(&report.removed_items),
                    label(&report.restored_items),
                    count(&report.blocking_reasons),
                    count(&report.hard_blocking_reasons),
                    report.warnings.len(),
                )
            };
            assert_eq!(summary(true, &p), summary(false, &m), "{context}");
            warned = !m.warnings.is_empty();
            let paid_from = self.payment_keys(target.1);
            renewed = !paid_from.is_empty()
                && (m.currency_reversals.iter()).any(|d| {
                    d.reversal_delta > 0
                        && is_player_account_key(&d.account_key)
                        && !paid_from.contains(&d.account_key)
                });
            came_back = (m.items.iter()).any(|i| {
                i.status == RollbackItemStatus::MovedDownstream
                    && self.given_to(target.1, i.instance_id) == i.current_owner_subject
            });
        }
        for (what, happened) in [("money renewed", renewed), ("money expired", warned)] {
            if happened {
                *self.rolled_back.entry(what).or_default() += 1;
            }
        }
        self.remember_tx(k).await;
        *self.rolled_back.entry(kind.as_str()).or_default() += 1;
        if came_back {
            *self.rolled_back.entry("moved on").or_default() += 1;
        }
        context
    }
}

async fn compare(url: &str, seed: u64) -> BTreeMap<&'static str, usize> {
    let pg = World::new(url, "rbparity").await;
    let mem = MemoryEngine::new(pg.clock.clone(), MemoryConfig::default());
    let mut pair = Pair {
        pg,
        mem,
        next_key: 0,
        items: Vec::new(),
        listings: Vec::new(),
        txs: Vec::new(),
        providers: 0,
        mem_players: BTreeMap::new(),
        rolled_back: BTreeMap::new(),
    };
    for who in PLAYERS {
        pair.start_with(who).await;
    }
    let mut rng = StdRng::seed_from_u64(seed);
    let mut history = Vec::new();
    for step in 0..STEPS {
        history.push(pair.step(&mut rng).await);
        let recent = &history[history.len().saturating_sub(8)..];
        pair.compare_state(&format!("seed {seed} step {step}: {recent:#?}"))
            .await;
        // Ledger order within one virtual instant is not what is being compared.
        pair.pg.clock.advance(Duration::seconds(1));
    }
    assert!(pair.mem.verify_invariants().is_ok());
    pair.pg.finish().await;
    pair.rolled_back
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn random_histories_roll_back_the_same_on_postgres_and_in_memory() {
    let url = require_db!();
    let mut seeds = tokio::task::JoinSet::new();
    for seed in 0..10 {
        let url = url.clone();
        seeds.spawn(async move { compare(&url, seed).await });
    }
    let mut total: BTreeMap<&str, usize> = BTreeMap::new();
    while let Some(done) = seeds.join_next().await {
        for (kind, times) in done.unwrap() {
            *total.entry(kind).or_default() += times;
        }
    }
    eprintln!("executed rollbacks: {total:?}");
    for kind in [
        "CurrencyGranted",
        "CurrencyTransferred",
        "ItemMinted",
        "ItemMovedContainer",
        "ItemCrafted",
        "AuctionBuyout",
        "TradeCommitted",
        "moved on",
        "chain unwound",
        "AuctionExpired",
        "money renewed",
        "money expired",
        "split chargeback",
    ] {
        assert!(total.contains_key(kind), "never rolled back a {kind}");
    }
}
