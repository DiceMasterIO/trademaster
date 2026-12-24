//! Players who work together to keep expiring currency alive never gain more lifetime than the
//! time the engine itself kept the money from them.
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

/// Latest expiry each piece of money may honestly have: its first one plus every period in which
/// the engine kept it back.
#[derive(Default)]
struct Entitlement {
    /// By account key.
    wallets: BTreeMap<String, DateTime<Utc>>,
    bids: BTreeMap<ListingId, DateTime<Utc>>,
    deposits: BTreeMap<ListingId, DateTime<Utc>>,
    /// Money of a sale with the time of that sale.
    held: BTreeMap<ListingId, (DateTime<Utc>, DateTime<Utc>)>,
}

struct Ring {
    engine: MemoryEngine,
    clock: Arc<VirtualClock>,
    rng: StdRng,
    seed: u64,
    keys: usize,
    due: Entitlement,
    paused_at: Option<DateTime<Utc>>,
    listings: Vec<ListingId>,
    done: BTreeMap<&'static str, usize>,
}

impl Ring {
    fn new(seed: u64) -> Self {
        let mut rng = StdRng::seed_from_u64(seed);
        let clock = Arc::new(VirtualClock::new(t0()));
        let config = MemoryConfig {
            auction_payout_review_window: Duration::hours(rng.random_range(0..=1) * 5),
            max_active_listings_per_account: 1_000,
            ..MemoryConfig::default()
        };
        Self {
            engine: MemoryEngine::new(clock.clone(), config),
            clock,
            rng,
            seed,
            keys: 0,
            due: Entitlement::default(),
            paused_at: None,
            listings: Vec::new(),
            done: BTreeMap::new(),
        }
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

    fn balances(&self) -> BTreeMap<String, i64> {
        let accounts = self.engine.currency_accounts().values();
        accounts
            .filter(|a| a.expires_at.is_some())
            .map(|a| (a.account_key.clone(), a.balance))
            .collect()
    }

    fn listing(&self, id: ListingId) -> AuctionListing {
        self.engine.auctions()[&id].clone()
    }

    fn entitled(&self, keys: impl IntoIterator<Item = String>) -> Option<DateTime<Utc>> {
        keys.into_iter()
            .filter_map(|k| self.due.wallets.get(&k).copied())
            .max()
    }

    fn entitle(&mut self, key: String, until: Option<DateTime<Utc>>) {
        if let Some(until) = until {
            let slot = self.due.wallets.entry(key).or_insert(until);
            *slot = (*slot).max(until);
        }
    }

    /// Entitles every bucket credited since `before`, other than those of `except`, to `until`.
    fn entitle_credited(
        &mut self,
        before: &BTreeMap<String, i64>,
        except: &[EscrowCurrencyLeg],
        until: Option<DateTime<Utc>>,
    ) {
        for (key, balance) in self.balances() {
            if balance > before.get(&key).copied().unwrap_or(0)
                && except.iter().all(|l| l.source_account_key != key)
            {
                self.entitle(key, until);
            }
        }
    }

    fn legs_entitled(&mut self, legs: &[EscrowCurrencyLeg], until: Option<DateTime<Utc>>) {
        for leg in legs.iter().filter(|l| l.expires_at.is_some()) {
            self.entitle(leg.source_account_key.clone(), until);
        }
    }

    fn check(&self, what: &str) {
        for a in self.engine.currency_accounts().values() {
            let Some(expires_at) = a.expires_at.filter(|_| a.balance > 0) else {
                continue;
            };
            let entitled = self.due.wallets.get(&a.account_key);
            assert!(
                entitled.is_some_and(|until| expires_at <= *until),
                "seed {}: after {what}, {} of `{}` live until {expires_at} instead of {entitled:?}",
                self.seed,
                a.balance,
                a.account_key
            );
        }
        // Expiring money never becomes permanent: nobody was ever given anything else.
        let permanent = (self.engine.currency_accounts().values())
            .filter(|a| a.account_key.starts_with("player:") && a.expires_at.is_none());
        assert_eq!(permanent.map(|a| a.balance).sum::<i64>(), 0, "{what}");
        let report = self.engine.verify_invariants();
        assert!(report.is_ok(), "{what}: {:?}", report.violations);
    }

    fn payment_keys(&self, listing: ListingId) -> Vec<String> {
        let sale = (self.engine.events().iter().rev())
            .find(|e| {
                e.event_type == EventType::AuctionBuyout
                    && e.state_after.as_ref().unwrap()["listing"]["listing_id"]
                        == listing.to_string()
            })
            .unwrap();
        let legs = sale.state_after.as_ref().unwrap()["buyer_payment_legs"].clone();
        let legs: Vec<AccountAmount> = serde_json::from_value(legs).unwrap();
        legs.into_iter().map(|l| l.account_key).collect()
    }

    /// Records what a sale settled now did with money entitled to `paid`.
    fn sold(
        &mut self,
        was: &AuctionListing,
        before: &BTreeMap<String, i64>,
        paid: Option<DateTime<Utc>>,
    ) {
        let id = was.listing_id;
        let deposit = self.due.deposits.remove(&id);
        self.legs_entitled(&was.deposit_escrow_legs, deposit);
        if self.listing(id).payout_status == PayoutStatus::Held {
            if let Some(paid) = paid {
                self.due.held.insert(id, (paid, self.now()));
            }
        } else {
            let mut refunds = was.deposit_escrow_legs.clone();
            refunds.extend(was.bid_escrow_legs.clone());
            self.entitle_credited(before, &refunds, paid);
        }
    }

    fn step(&mut self) -> &'static str {
        let (r, k, now) = (realm(), self.key(), self.now());
        let before = self.balances();
        match self.rng.random_range(0..100) {
            0..6 => {
                let who = self.player();
                let until = now + Duration::minutes(self.rng.random_range(70..1_200));
                let promo = CurrencyBucket::PromoExpiring;
                self.engine
                    .admin()
                    .grant_currency(&gm(), &r, &who, None, &gold(), promo, Some(until), 500, &k)
                    .unwrap();
                self.entitle_credited(&before, &[], Some(until));
                "grant"
            }
            6..12 => {
                let (from, to) = (self.player(), self.player());
                let amount = self.rng.random_range(1..400);
                let paid = self.engine.player().transfer_currency(
                    &r,
                    &from,
                    None,
                    &to,
                    None,
                    &gold(),
                    amount,
                    SpendPriority::default(),
                    &k,
                );
                let Ok(paid) = paid else { return "nothing" };
                for pair in paid.postings.chunks(2) {
                    let until = self.entitled([pair[0].account_key.clone()]);
                    self.entitle(pair[1].account_key.clone(), until);
                }
                "transfer"
            }
            12..32 => {
                let seller = self.player();
                let item = self
                    .engine
                    .admin()
                    .mint_item(
                        &gm(),
                        &r,
                        TemplateId::new("sword").unwrap(),
                        seller.clone(),
                        None,
                        bag(),
                        1,
                        BindingPolicy::Unbound,
                        serde_json::json!({}),
                        &k,
                    )
                    .unwrap();
                // Mostly as late as somebody's money allows, which is when renewing it pays.
                let expiries: Vec<_> = (self.engine.currency_accounts().values())
                    .filter(|a| a.balance > 0)
                    .filter_map(|a| a.expires_at)
                    .filter(|t| *t > now + Duration::minutes(61))
                    .collect();
                let deadline = if expiries.is_empty() || self.rng.random_bool(0.3) {
                    now + Duration::minutes(self.rng.random_range(1..600))
                } else {
                    let margin = [1, 1_800, 3_600, 3_601][self.rng.random_range(0..4)];
                    let expiry = expiries[self.rng.random_range(0..expiries.len())];
                    expiry - Duration::seconds(margin)
                };
                let start = self.rng.random_range(1..100);
                let request = PostAuctionRequest {
                    realm_id: r,
                    seller_account_id: seller,
                    seller_character_id: None,
                    instance_id: item.instance_id,
                    valuation_bucket: None,
                    currency_id: gold(),
                    starting_bid: start,
                    min_increment: 1,
                    buyout_price: self.rng.random_bool(0.4).then_some(start + 50),
                    listing_deposit: self.rng.random_range(0..=1) * 40,
                    deposit_spend_priority: SpendPriority::default(),
                    tax_bps: self.rng.random_range(0..=1) * 500,
                    extend_on_late_bid_secs: self.rng.random_range(0..=1) * 1_200,
                    expires_at: deadline,
                };
                let k = self.key();
                let Ok(listing) = self.engine.player().create_auction(&request, &k) else {
                    return "nothing";
                };
                let id = listing.listing_id;
                let legs = listing.deposit_escrow_legs.iter();
                let until = self.entitled(legs.map(|l| l.source_account_key.clone()));
                if let Some(until) = until {
                    self.due.deposits.insert(id, until);
                }
                self.listings.push(id);
                "listing"
            }
            32..52 => {
                let Some(id) = self.pick(|l| l.status == AuctionStatus::Active) else {
                    return "nothing";
                };
                let (who, was) = (self.player(), self.listing(id));
                let amount = was.minimum_next_bid().unwrap() + self.rng.random_range(0..150);
                let placed = self.engine.player().place_bid(
                    &r,
                    id,
                    &who,
                    None,
                    bag(),
                    amount,
                    SpendPriority::default(),
                    &k,
                );
                let Ok(placed) = placed else { return "nothing" };
                let outbid = self.due.bids.remove(&id);
                self.legs_entitled(&was.bid_escrow_legs, outbid);
                let legs = placed.listing.bid_escrow_legs.iter();
                let until = self.entitled(legs.map(|l| l.source_account_key.clone()));
                self.due.bids.insert(id, until.unwrap());
                if outbid.is_some() { "outbid" } else { "bid" }
            }
            52..60 => {
                let open = |l: &AuctionListing| {
                    l.status == AuctionStatus::Active && l.buyout_price.is_some()
                };
                let Some(id) = self.pick(open) else {
                    return "nothing";
                };
                let (who, was) = (self.player(), self.listing(id));
                let bought = self.engine.player().buyout_auction(
                    &r,
                    id,
                    &who,
                    None,
                    bag(),
                    SpendPriority::default(),
                    &k,
                );
                if bought.is_err() {
                    return "nothing";
                }
                let outbid = self.due.bids.remove(&id);
                self.legs_entitled(&was.bid_escrow_legs, outbid);
                let paid = self.entitled(self.payment_keys(id));
                self.sold(&was, &before, paid);
                "buyout"
            }
            60..70 => {
                // One listing at a time, so that it is known whose money moved.
                let was: Vec<_> = self.engine.auctions().values().cloned().collect();
                if self.engine.sweeper().sweep_expired_auctions(1).unwrap() == 0 {
                    return "nothing";
                }
                let settled = was
                    .into_iter()
                    .find(|l| {
                        l.status == AuctionStatus::Active
                            && self.listing(l.listing_id).status != AuctionStatus::Active
                    })
                    .unwrap();
                // Late by however long the sweep took, without pauses counted already.
                let late = now - settled.escrow_due_at.unwrap_or(settled.expires_at);
                let bid = self.due.bids.remove(&settled.listing_id);
                if self.listing(settled.listing_id).status == AuctionStatus::Sold {
                    self.sold(&settled, &before, bid.map(|until| until + late));
                    return "sweep";
                }
                "unsold"
            }
            70..78 => {
                let held: Vec<_> = self.due.held.clone().into_iter().collect();
                if self.engine.sweeper().sweep_due_auction_payouts(1).unwrap() == 0 {
                    return "nothing";
                }
                let released = held
                    .into_iter()
                    .find(|(id, _)| self.listing(*id).payout_status == PayoutStatus::Settled);
                let (id, (until, sold_at)) = released.unwrap();
                self.due.held.remove(&id);
                self.entitle_credited(&before, &[], Some(until + (now - sold_at)));
                "release"
            }
            78..84 => {
                let sold = |l: &AuctionListing| l.status == AuctionStatus::Sold;
                let Some(id) = self.pick(sold) else {
                    return "nothing";
                };
                let sale = (self.engine.events().iter())
                    .find(|e| {
                        matches!(
                            e.event_type,
                            EventType::AuctionBuyout | EventType::AuctionExpired
                        ) && e.state_after.as_ref().unwrap()["listing"]["listing_id"]
                            == id.to_string()
                    })
                    .unwrap()
                    .tx_id;
                let mode = RollbackMode::Compensating;
                let undone = self.engine.admin().rollback_tx(&gm(), &r, sale, mode, &k);
                if undone.is_err() {
                    return "nothing";
                }
                match self.due.held.remove(&id) {
                    Some((until, sold_at)) => {
                        self.entitle_credited(&before, &[], Some(until + (now - sold_at)));
                        "reversal of a held sale"
                    }
                    // Back to the buckets it came from, which are known already.
                    None => "reversal of a paid sale",
                }
            }
            84..90 => {
                let resume = self.paused_at.take();
                let was: Vec<_> = self.engine.auctions().values().cloned().collect();
                let mut admin = self.engine.admin();
                admin.set_auctions_paused(&gm(), &r, resume.is_none());
                let Some(paused_at) = resume else {
                    self.paused_at = Some(now);
                    return "pause";
                };
                for l in was {
                    // Money in a listing that had ended by then waited for the sweep as well.
                    if l.status != AuctionStatus::Active {
                        continue;
                    }
                    for due in [&mut self.due.bids, &mut self.due.deposits] {
                        if let Some(until) = due.get_mut(&l.listing_id) {
                            *until += now - paused_at;
                        }
                    }
                    // The money now belongs to buckets its owners may not have used before.
                    let (id, is) = (l.listing_id, self.listing(l.listing_id));
                    let (bid, deposit) = (self.due.bids.get(&id), self.due.deposits.get(&id));
                    let (bid, deposit) = (bid.copied(), deposit.copied());
                    self.legs_entitled(&is.bid_escrow_legs, bid);
                    self.legs_entitled(&is.deposit_escrow_legs, deposit);
                }
                "resume"
            }
            _ => {
                let seconds = [30, 600, 3_600, 7_200, 20_000][self.rng.random_range(0..5)];
                self.clock
                    .advance(Duration::seconds(self.rng.random_range(1..=seconds)));
                "wait"
            }
        }
    }

    fn pick(&mut self, wanted: impl Fn(&AuctionListing) -> bool) -> Option<ListingId> {
        let recent = self.listings.iter().rev().take(12).copied();
        let ids: Vec<_> = recent.filter(|id| wanted(&self.listing(*id))).collect();
        (!ids.is_empty()).then(|| ids[self.rng.random_range(0..ids.len())])
    }
}

#[test]
fn colluding_players_cannot_make_expiring_currency_last_longer() {
    let mut done: BTreeMap<&str, usize> = BTreeMap::new();
    for seed in 0..100 {
        let mut ring = Ring::new(seed);
        for _ in 0..500 {
            let what = ring.step();
            ring.check(what);
            *ring.done.entry(what).or_default() += 1;
        }
        for (what, n) in ring.done {
            *done.entry(what).or_default() += n;
        }
    }
    println!("{done:?}");
    for what in [
        "transfer",
        "bid",
        "outbid",
        "buyout",
        "sweep",
        "release",
        "resume",
        "reversal of a held sale",
        "reversal of a paid sale",
    ] {
        assert!(
            done.get(what).is_some_and(|n| *n >= 100),
            "{what}: {done:?}"
        );
    }
}
