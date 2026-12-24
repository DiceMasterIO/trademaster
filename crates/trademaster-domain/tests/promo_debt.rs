//! Whatever players do with promotional currency before it is taken back, they never owe more
//! than what they really gave away, and never pay for it with other kinds of currency.
#![allow(clippy::unwrap_used, clippy::expect_used)]

mod common;

use chrono::{DateTime, Duration, Utc};
use common::*;
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use std::collections::BTreeMap;
use std::sync::Arc;
use trademaster_domain::memory::{MemoryConfig, MemoryEngine};
use trademaster_domain::*;

const PLAYERS: [&str; 4] = ["a", "b", "c", "d"];
const PROMO: CurrencyBucket = CurrencyBucket::PromoExpiring;

struct Market {
    engine: MemoryEngine,
    clock: Arc<VirtualClock>,
    rng: StdRng,
    keys: usize,
    /// Purchases that were not charged back yet, with their amounts.
    receipts: Vec<(ProviderTxId, i64)>,
    trades: Vec<TradeId>,
    paused: bool,
    /// Promotional currency that left each wallet for good, by owner.
    given_away: BTreeMap<String, i64>,
}

/// Owner of a player account key.
fn owner(account_key: &str) -> Option<String> {
    let key = parse_player_currency_account_key(account_key).ok()?;
    Some(key.owner_key)
}

impl Market {
    fn new(seed: u64) -> Self {
        let mut rng = StdRng::seed_from_u64(seed);
        let clock = Arc::new(VirtualClock::new(t0()));
        let config = MemoryConfig {
            auction_payout_review_window: Duration::hours(rng.random_range(0..=1) * 5),
            max_active_listings_per_account: 1_000,
            max_open_trades_per_character: 1_000,
            ..MemoryConfig::default()
        };
        let mut market = Self {
            engine: MemoryEngine::new(clock.clone(), config),
            clock,
            rng,
            keys: 0,
            receipts: Vec::new(),
            trades: Vec::new(),
            paused: false,
            given_away: BTreeMap::new(),
        };
        for who in PLAYERS {
            let (k, free) = (market.key(), CurrencyBucket::Free);
            let mut admin = market.engine.admin();
            admin
                .grant_currency(
                    &gm(),
                    &realm(),
                    &acct(who),
                    None,
                    &gold(),
                    free,
                    None,
                    300,
                    &k,
                )
                .unwrap();
        }
        market
    }

    fn key(&mut self) -> IdempotencyKey {
        self.keys += 1;
        IdempotencyKey::new(format!("op{}", self.keys)).unwrap()
    }

    fn now(&self) -> DateTime<Utc> {
        self.clock.now()
    }

    fn player(&mut self) -> AccountId {
        acct(PLAYERS[self.rng.random_range(0..PLAYERS.len())])
    }

    fn any<T: Clone>(&mut self, from: &[T]) -> Option<T> {
        (!from.is_empty()).then(|| from[self.rng.random_range(0..from.len())].clone())
    }

    fn active(&mut self) -> Option<AuctionListing> {
        let active: Vec<_> = (self.engine.auctions().values())
            .filter(|l| l.status == AuctionStatus::Active)
            .cloned()
            .collect();
        self.any(&active)
    }

    /// Promotional currency each player has, counting what would be refunded to them.
    fn promos(&self) -> BTreeMap<String, i64> {
        let mut sums = BTreeMap::new();
        let accounts = self.engine.currency_accounts().values();
        let mut add = |key: &str, amount: i64| {
            if let Some(owner) = owner(key).filter(|_| promo_wallet(key).is_some()) {
                *sums.entry(owner).or_default() += amount;
            }
        };
        for a in accounts {
            add(&a.account_key, a.balance);
        }
        for l in self.engine.auctions().values() {
            for leg in l.bid_escrow_legs.iter().chain(&l.deposit_escrow_legs) {
                add(&leg.source_account_key, leg.amount);
            }
        }
        for t in self.engine.trades().values() {
            for side in [&t.initiator, &t.counterparty] {
                for leg in side.escrow_legs.values().flatten() {
                    add(&leg.source_account_key, leg.amount);
                }
            }
        }
        sums
    }

    fn permanent(&self) -> BTreeMap<String, i64> {
        (self.engine.currency_accounts().values())
            .filter(|a| a.expires_at.is_none() && is_player_account_key(&a.account_key))
            .map(|a| (a.account_key.clone(), a.balance))
            .collect()
    }

    fn check(&self, context: &str) {
        let mut debts: BTreeMap<String, i64> = BTreeMap::new();
        for a in self.engine.currency_accounts().values() {
            if promo_wallet(&a.account_key).is_some() && a.balance < 0 {
                *debts.entry(owner(&a.account_key).unwrap()).or_default() -= a.balance;
            }
        }
        // Taking money back while it is in escrow leaves a debt until it is refunded.
        for l in self.engine.auctions().values() {
            for leg in l.bid_escrow_legs.iter().chain(&l.deposit_escrow_legs) {
                self.forgive(&mut debts, leg);
            }
        }
        for t in self.engine.trades().values() {
            for side in [&t.initiator, &t.counterparty] {
                for leg in side.escrow_legs.values().flatten() {
                    self.forgive(&mut debts, leg);
                }
            }
        }
        for (owner, debt) in debts {
            let given = self.given_away.get(&owner).copied().unwrap_or(0);
            assert!(
                debt <= given,
                "{context}: {owner} owes {debt} but gave away {given}"
            );
        }
        let report = self.engine.verify_invariants();
        assert!(report.is_ok(), "{context}: {:?}", report.violations);
    }

    fn forgive(&self, debts: &mut BTreeMap<String, i64>, leg: &EscrowCurrencyLeg) {
        let key = &leg.source_account_key;
        if promo_wallet(key).is_some()
            && let Some(debt) = debts.get_mut(&owner(key).unwrap())
        {
            *debt -= leg.amount;
        }
    }

    fn step(&mut self) -> &'static str {
        let (before, permanent) = (self.promos(), self.permanent());
        let what = self.act();
        let taken_back = matches!(what, "chargeback" | "rollback");
        if what == "chargeback" {
            assert_eq!(self.permanent(), permanent, "a promo was taken from others");
        }
        if !taken_back {
            let after = self.promos();
            for (owner, had) in before {
                let less = had - after.get(&owner).copied().unwrap_or(0);
                *self.given_away.entry(owner).or_default() += less.max(0);
            }
        }
        what
    }

    fn act(&mut self) -> &'static str {
        let (r, k, now) = (realm(), self.key(), self.now());
        let (who, other) = (self.player(), self.player());
        let amount = self.rng.random_range(1..300);
        let any = SpendPriority::default();
        let done = |ok: bool, what| if ok { what } else { "nothing" };
        match self.rng.random_range(0..100) {
            0..12 => {
                let until = now + Duration::minutes(self.rng.random_range(70..1_200));
                let receipt = ProviderTxId::new(k.to_string()).unwrap();
                let bought = self.engine.admin().grant_currency_with_provider(
                    &gm(),
                    &r,
                    receipt.clone(),
                    &who,
                    None,
                    &gold(),
                    PROMO,
                    Some(until),
                    amount,
                    &k,
                );
                bought.unwrap();
                self.receipts.push((receipt, amount));
                "purchase"
            }
            12..18 => {
                let mut player = self.engine.player();
                let paid = player.transfer_currency(
                    &r,
                    &who,
                    None,
                    &other,
                    None,
                    &gold(),
                    amount,
                    any,
                    &k,
                );
                done(paid.is_ok(), "transfer")
            }
            18..30 => {
                let sword = TemplateId::new("sword").unwrap();
                let (free, none) = (BindingPolicy::Unbound, serde_json::json!({}));
                let mut admin = self.engine.admin();
                let item = admin
                    .mint_item(
                        &gm(),
                        &r,
                        sword,
                        who.clone(),
                        None,
                        bag(),
                        1,
                        free,
                        none,
                        &k,
                    )
                    .unwrap();
                let request = PostAuctionRequest {
                    realm_id: r,
                    seller_account_id: who,
                    seller_character_id: None,
                    instance_id: item.instance_id,
                    valuation_bucket: None,
                    currency_id: gold(),
                    starting_bid: 20,
                    min_increment: 1,
                    buyout_price: self.rng.random_bool(0.4).then_some(200),
                    listing_deposit: self.rng.random_range(0..=1) * 40,
                    deposit_spend_priority: any,
                    tax_bps: 500,
                    extend_on_late_bid_secs: 0,
                    expires_at: now + Duration::minutes(self.rng.random_range(5..500)),
                };
                let k = self.key();
                let listed = self.engine.player().create_auction(&request, &k);
                done(listed.is_ok(), "listing")
            }
            30..45 => {
                let Some(l) = self.active() else {
                    return "nothing";
                };
                let price = l.minimum_next_bid().unwrap() + amount / 3;
                let mut player = self.engine.player();
                let bid = player.place_bid(&r, l.listing_id, &who, None, bag(), price, any, &k);
                let outbid = l.highest_bid.is_some();
                done(bid.is_ok(), if outbid { "outbid" } else { "bid" })
            }
            45..49 => {
                let Some(l) = self.active() else {
                    return "nothing";
                };
                let mut player = self.engine.player();
                let bought = player.buyout_auction(&r, l.listing_id, &who, None, bag(), any, &k);
                done(bought.is_ok(), "buyout")
            }
            49..58 => {
                // One at a time: what a player gives away in one sale must not be hidden by
                // what they get in another.
                let mut sweeper = self.engine.sweeper();
                let swept = match amount % 4 {
                    0 => sweeper.sweep_due_auction_payouts(1),
                    1 => sweeper.sweep_expired_trades(1),
                    _ => sweeper.sweep_expired_auctions(1),
                };
                let swept = swept.unwrap();
                done(swept > 0, "sweep")
            }
            58..63 => {
                let hour = Duration::hours(1);
                let mut player = self.engine.player();
                let Ok(trade) = player.open_trade(&r, &who, None, &other, None, hour, &k) else {
                    return "nothing";
                };
                let k = self.key();
                let mut player = self.engine.player();
                let id = trade.trade_id;
                let offer = player.set_trade_currency(&r, &who, id, &gold(), amount, any, &k);
                self.trades.push(id);
                done(offer.is_ok(), "offer")
            }
            63..69 => {
                let trades = self.trades.clone();
                let Some(id) = self.any(&trades) else {
                    return "nothing";
                };
                let owner = self.engine.trades()[&id].initiator.account_id.clone();
                let mut player = self.engine.player();
                if amount % 2 == 0 {
                    let cancelled = player.cancel_trade(&r, &owner, id, &k);
                    return done(cancelled.is_ok(), "cancelled trade");
                }
                let lowered = player.set_trade_currency(&r, &owner, id, &gold(), 5, any, &k);
                done(lowered.is_ok(), "lowered offer")
            }
            69..77 => {
                let paused = !self.paused;
                let mut admin = self.engine.admin();
                admin.set_auctions_paused(&gm(), &r, paused);
                self.paused = paused;
                if paused { "pause" } else { "resume" }
            }
            77..84 => {
                let open = self.receipts.clone();
                let Some((receipt, granted)) = self.any(&open) else {
                    return "nothing";
                };
                let mut admin = self.engine.admin();
                let Ok(taken) = admin.execute_chargeback_clawback(&gm(), &r, &receipt, false, &k)
                else {
                    return "nothing";
                };
                let charged: i64 = (taken.postings.iter())
                    .filter(|p| is_player_account_key(&p.account_key))
                    .map(|p| -p.delta)
                    .sum();
                assert_eq!(charged, granted);
                self.receipts.retain(|(id, _)| *id != receipt);
                "chargeback"
            }
            84..89 => {
                // Not of a grant: that is what a chargeback does.
                let targets: Vec<_> = (self.engine.events().iter().rev().take(60))
                    .filter(|e| {
                        matches!(
                            e.event_type,
                            EventType::CurrencyTransferred
                                | EventType::AuctionBuyout
                                | EventType::AuctionExpired
                        )
                    })
                    .map(|e| e.tx_id)
                    .collect();
                let Some(target) = self.any(&targets) else {
                    return "nothing";
                };
                let mode = RollbackMode::Compensating;
                let undone = self.engine.admin().rollback_tx(&gm(), &r, target, mode, &k);
                done(undone.is_ok(), "rollback")
            }
            _ => {
                let minutes = [10, 60, 400][self.rng.random_range(0..3)];
                let wait = Duration::minutes(self.rng.random_range(1..=minutes));
                self.clock.advance(wait);
                "wait"
            }
        }
    }
}

#[test]
fn nobody_owes_more_promotional_currency_than_they_gave_away() {
    let mut done: BTreeMap<&str, usize> = BTreeMap::new();
    for seed in 0..60 {
        let mut market = Market::new(seed);
        let mut history = Vec::new();
        for step in 0..400 {
            history.push(market.step());
            let recent = &history[history.len().saturating_sub(10)..];
            market.check(&format!("seed {seed} step {step} {recent:?}"));
        }
        for what in history {
            *done.entry(what).or_default() += 1;
        }
    }
    println!("{done:?}");
    for what in [
        "chargeback",
        "rollback",
        "outbid",
        "buyout",
        "sweep",
        "resume",
        "cancelled trade",
        "lowered offer",
    ] {
        assert!(done.get(what).is_some_and(|n| *n >= 40), "{what}: {done:?}");
    }
}
