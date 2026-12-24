//! Randomized check that every refused operation leaves the engine exactly as it was, that money
//! always reconciles, and that rollbacks undo what they claim to undo.
//!
//! `TM_FUZZ_SEEDS` and `TM_FUZZ_FIRST_SEED` select the seeds, for long runs outside CI.

#![allow(clippy::unwrap_used, clippy::expect_used)]

mod common;

use chrono::Duration;
use common::{gm, key, t0, tpl};
use rand::rngs::StdRng;
use rand::seq::IndexedRandom;
use rand::{Rng, SeedableRng};
use serde_json::json;
use std::collections::BTreeMap;
use std::sync::Arc;
use trademaster_domain::memory::{MemoryConfig, MemoryEngine};
use trademaster_domain::*;

/// Identifiers that would collide in account keys if they were not escaped.
const PLAYERS: [&str; 5] = ["a:b", "a", "_", "%3A", "b%"];
const CHARACTERS: [Option<&str>; 4] = [None, Some("_"), Some("b:gold"), Some("%5F")];
const CURRENCIES: [&str; 2] = ["gold", "b:gold"];
const TEMPLATES: [&str; 3] = ["ore", "sword:x", "ring"];

#[derive(Debug, Default)]
struct Coverage {
    ok: BTreeMap<&'static str, u32>,
    failed: BTreeMap<&'static str, u32>,
    reversed: BTreeMap<&'static str, u32>,
}

struct Fuzz {
    clock: Arc<VirtualClock>,
    engine: MemoryEngine,
    rng: StdRng,
    realm: RealmId,
    step: usize,
    last_reversed: Option<&'static str>,
}

type Outcome = (&'static str, Result<()>);

impl Fuzz {
    fn new(seed: u64) -> Self {
        let clock = Arc::new(VirtualClock::new(t0()));
        let mut rng = StdRng::seed_from_u64(seed);
        let config = MemoryConfig {
            max_open_trades_per_character: 2,
            max_active_listings_per_account: 4,
            auction_payout_review_window: Duration::minutes(rng.random_range(0..3)),
            payout_screening: PayoutScreening {
                min_cheaper_listings: 1,
                min_price_ratio_bps: 15_000,
                hold_secs: 120,
                ..PayoutScreening::default()
            },
            ..MemoryConfig::default()
        };
        let mut fuzz = Self {
            engine: MemoryEngine::with_token_key(clock.clone(), config, [3; TOKEN_KEY_LEN]),
            clock,
            rng,
            realm: RealmId::new("eu:1_%").unwrap(),
            step: 0,
            last_reversed: None,
        };
        for (i, player) in PLAYERS.into_iter().enumerate() {
            for (j, currency) in CURRENCIES.into_iter().enumerate() {
                fuzz.engine
                    .admin()
                    .grant_currency(
                        &gm(),
                        &fuzz.realm,
                        &AccountId::new(player).unwrap(),
                        None,
                        &CurrencyId::new(currency).unwrap(),
                        CurrencyBucket::Free,
                        None,
                        1_000,
                        &key(format!("seed-{i}-{j}")),
                    )
                    .unwrap();
            }
        }
        fuzz
    }

    fn player(&mut self) -> AccountId {
        AccountId::new(*PLAYERS.choose(&mut self.rng).unwrap()).unwrap()
    }

    fn character(&mut self) -> Option<CharacterId> {
        CHARACTERS
            .choose(&mut self.rng)
            .unwrap()
            .map(|c| CharacterId::new(c).unwrap())
    }

    fn currency(&mut self) -> CurrencyId {
        CurrencyId::new(*CURRENCIES.choose(&mut self.rng).unwrap()).unwrap()
    }

    fn priority(&mut self) -> SpendPriority {
        *[
            SpendPriority::SoonestExpiringFirst,
            SpendPriority::FreeBeforePaid,
            SpendPriority::PaidBeforeFree,
        ]
        .choose(&mut self.rng)
        .unwrap()
    }

    /// A wallet that can spend `currency` most of the time, otherwise any wallet.
    fn wallet(&mut self, currency: &CurrencyId) -> (AccountId, Option<CharacterId>) {
        let mut funded = Vec::new();
        for player in PLAYERS {
            for character in CHARACTERS {
                let player = AccountId::new(player).unwrap();
                let character = character.map(|c| CharacterId::new(c).unwrap());
                let balance = self.engine.spendable_balance(
                    &self.realm,
                    &player,
                    character.as_ref(),
                    currency,
                );
                if balance > 0 {
                    funded.push((player, character));
                }
            }
        }
        match funded.choose(&mut self.rng) {
            Some(wallet) if self.rng.random_bool(0.85) => wallet.clone(),
            _ => (self.player(), self.character()),
        }
    }

    /// Mostly ordinary amounts, sometimes zero, negative, or near the integer limits.
    fn amount(&mut self) -> i64 {
        match self.rng.random_range(0..40) {
            0 => i64::MAX - self.rng.random_range(0..3),
            1 => i64::MIN,
            2 => 0,
            3 => -5,
            _ => self.rng.random_range(1..300),
        }
    }

    fn item(&mut self) -> Option<ItemInstance> {
        let items: Vec<_> = self.engine.items().values().cloned().collect();
        items.choose(&mut self.rng).cloned()
    }

    fn trade(&mut self) -> Option<TradeSession> {
        let open: Vec<_> = self
            .engine
            .trades()
            .values()
            .filter(|t| t.status == TradeStatus::Open)
            .cloned()
            .collect();
        open.choose(&mut self.rng).cloned()
    }

    fn listing(&mut self) -> Option<AuctionListing> {
        let listings: Vec<_> = self.engine.auctions().values().cloned().collect();
        let live: Vec<_> = listings
            .iter()
            .filter(|l| l.status == AuctionStatus::Active)
            .collect();
        if self.rng.random_bool(0.8) && !live.is_empty() {
            return live.choose(&mut self.rng).map(|l| (*l).clone());
        }
        listings.choose(&mut self.rng).cloned()
    }

    fn bag(&self) -> ContainerId {
        ContainerId::new("bag").unwrap()
    }

    /// The owner most of the time, otherwise anyone.
    fn actor(&mut self, owner: &AccountId) -> AccountId {
        if self.rng.random_bool(0.9) {
            owner.clone()
        } else {
            self.player()
        }
    }

    #[allow(clippy::too_many_lines)]
    fn run_operation(&mut self, k: &IdempotencyKey) -> Option<Outcome> {
        let r = self.realm.clone();
        let bag = self.bag();
        Some(match self.rng.random_range(0..34) {
            0..=2 => {
                let (who, c, currency) = (self.player(), self.character(), self.currency());
                let (bucket, expires) = match self.rng.random_range(0..3) {
                    0 => (CurrencyBucket::Paid, None),
                    1 => (CurrencyBucket::Free, None),
                    _ => (
                        CurrencyBucket::PromoExpiring,
                        Some(self.clock.now() + Duration::seconds(self.rng.random_range(1..400))),
                    ),
                };
                let amount = self.amount();
                let res = if self.rng.random_bool(0.4) {
                    let provider = format!("tx{}", self.rng.random_range(0..30));
                    self.engine
                        .admin()
                        .grant_currency_with_provider(
                            &gm(),
                            &r,
                            ProviderTxId::new(provider).unwrap(),
                            &who,
                            c,
                            &currency,
                            bucket,
                            expires,
                            amount,
                            k,
                        )
                        .map(drop)
                } else {
                    self.engine
                        .admin()
                        .grant_currency(&gm(), &r, &who, c, &currency, bucket, expires, amount, k)
                        .map(drop)
                };
                ("grant", res)
            }
            3 => {
                let provider = format!("tx{}", self.rng.random_range(0..30));
                let quarantine = self.rng.random_bool(0.1);
                let res = self.engine.admin().execute_chargeback_clawback(
                    &gm(),
                    &r,
                    &ProviderTxId::new(provider).unwrap(),
                    quarantine,
                    k,
                );
                ("chargeback", res.map(drop))
            }
            4..=6 => self.spend_around_the_limit(k),
            7 | 8 => {
                let (who, c) = (self.player(), self.character());
                let template = *TEMPLATES.choose(&mut self.rng).unwrap();
                let binding = match self.rng.random_range(0..6) {
                    0 => BindingPolicy::AccountBound,
                    1 | 2 => BindingPolicy::BindOnEquip,
                    _ => BindingPolicy::Unbound,
                };
                let quantity = self.amount();
                let res = self.engine.admin().mint_item(
                    &gm(),
                    &r,
                    tpl(template),
                    who,
                    c,
                    bag,
                    quantity,
                    binding,
                    json!({ "t": 1 }),
                    k,
                );
                ("mint", res.map(drop))
            }
            9 | 10 => {
                let item = self.item()?;
                let (actor, to, c) = (
                    self.actor(&item.account_id),
                    self.player(),
                    self.character(),
                );
                let prepared = self.engine.player().prepare_transfer_item(
                    &r,
                    &actor,
                    item.instance_id,
                    &to,
                    c,
                    bag,
                );
                let res = prepared.and_then(|mut token| {
                    if self.rng.random_bool(0.1) {
                        token.to_account = self.player();
                    }
                    self.engine
                        .player()
                        .commit_prepared_transfer(&token, k)
                        .map(drop)
                });
                ("transfer_item", res)
            }
            11 => {
                let item = self.item()?;
                let units = self.rng.random_range(0..=item.quantity.min(300));
                let res = self.engine.player().split_item(
                    &r,
                    &item.account_id,
                    item.instance_id,
                    units,
                    k,
                );
                ("split", res.map(drop))
            }
            12 => {
                let (a, b) = (self.item()?, self.item()?);
                let res = self.engine.player().merge_items(
                    &r,
                    &a.account_id,
                    a.instance_id,
                    b.instance_id,
                    k,
                );
                ("merge", res.map(drop))
            }
            13 => {
                let item = self.item()?;
                let character = item.character_id.clone().or_else(|| self.character())?;
                let actor = self.actor(&item.account_id);
                let res =
                    self.engine
                        .player()
                        .bind_item(&r, &actor, item.instance_id, &character, k);
                ("bind", res.map(drop))
            }
            14 => {
                let item = self.item()?;
                let tag = *["mail", " ", "x "].choose(&mut self.rng).unwrap();
                let res = self.engine.player().lock_item(
                    &r,
                    &item.account_id,
                    item.instance_id,
                    LockKind::Custom(tag.to_string()),
                    LockRef::new("ref").unwrap(),
                    Some(self.clock.now() + Duration::seconds(20)),
                    k,
                );
                ("lock", res.map(drop))
            }
            15 | 16 => self.craft(k)?,
            17 => {
                let (a, b, ca, cb) = (
                    self.player(),
                    self.player(),
                    self.character(),
                    self.character(),
                );
                let currency = self.currency();
                let (a, ca) = if self.rng.random_bool(0.5) {
                    self.wallet(&currency)
                } else {
                    (a, ca)
                };
                let ttl = Duration::seconds(self.rng.random_range(-1..300));
                let res = self.engine.player().open_trade(&r, &a, ca, &b, cb, ttl, k);
                ("open_trade", res.map(drop))
            }
            18 => {
                let trade = self.trade()?;
                let side = if self.rng.random_bool(0.5) {
                    trade.initiator
                } else {
                    trade.counterparty
                };
                let offerable: Vec<_> = self
                    .engine
                    .items()
                    .values()
                    .filter(|i| {
                        i.account_id == side.account_id && i.character_id == side.character_id
                    })
                    .cloned()
                    .collect();
                let item = match offerable.choose(&mut self.rng) {
                    Some(item) if self.rng.random_bool(0.8) => item.clone(),
                    _ => self.item()?,
                };
                let res = self.engine.player().add_trade_item(
                    &r,
                    &item.account_id,
                    trade.trade_id,
                    item.instance_id,
                    k,
                );
                ("add_trade_item", res.map(drop))
            }
            19 | 20 => {
                let trade = self.trade()?;
                let actor = if self.rng.random_bool(0.5) {
                    trade.initiator.account_id
                } else {
                    trade.counterparty.account_id
                };
                let (currency, amount, priority) =
                    (self.currency(), self.amount(), self.priority());
                let res = self.engine.player().set_trade_currency(
                    &r,
                    &actor,
                    trade.trade_id,
                    &currency,
                    amount,
                    priority,
                    k,
                );
                ("set_trade_currency", res.map(drop))
            }
            21 | 22 => {
                let trade = self.trade()?;
                let (id, revision) = (trade.trade_id, trade.revision);
                if self.rng.random_bool(0.1) {
                    let who = self.player();
                    let res = self.engine.player().commit_trade(&r, &who, id, revision, k);
                    return Some(("early_commit", res.map(drop)));
                }
                let parties = [&trade.initiator.account_id, &trade.counterparty.account_id];
                for (i, who) in parties.into_iter().enumerate() {
                    let k = key(format!("{k}-{i}"));
                    self.engine
                        .player()
                        .confirm_trade(&r, who, id, revision, &k)
                        .ok()?;
                }
                let res = self
                    .engine
                    .player()
                    .commit_trade(&r, parties[0], id, revision, k);
                ("commit_trade", res.map(drop))
            }
            23 | 24 => {
                let free: Vec<_> = self
                    .engine
                    .items()
                    .values()
                    .filter(|i| i.lock.is_none() && i.binding_policy <= BindingPolicy::BindOnEquip)
                    .cloned()
                    .collect();
                let item = match free.choose(&mut self.rng) {
                    Some(item) if self.rng.random_bool(0.8) => item.clone(),
                    _ => self.item()?,
                };
                let seller = self.actor(&item.account_id);
                let starting_bid = self.rng.random_range(1..100);
                let request = PostAuctionRequest {
                    realm_id: r,
                    seller_account_id: seller,
                    seller_character_id: item.character_id.clone(),
                    instance_id: item.instance_id,
                    valuation_bucket: None,
                    currency_id: self.currency(),
                    starting_bid,
                    min_increment: 5,
                    buyout_price: self
                        .rng
                        .random_bool(0.7)
                        .then(|| starting_bid + self.rng.random_range(0..200)),
                    listing_deposit: [0, 0, 0, 7][self.rng.random_range(0..4)],
                    deposit_spend_priority: self.priority(),
                    tax_bps: self.rng.random_range(0..=10_000),
                    extend_on_late_bid_secs: self.rng.random_range(0..200),
                    expires_at: self.clock.now()
                        + Duration::seconds(self.rng.random_range(30..400)),
                };
                let res = self.engine.player().create_auction(&request, k);
                ("post_auction", res.map(drop))
            }
            25 | 26 => {
                let listing = self.listing()?;
                let (who, c) = self.wallet(&listing.currency_id);
                let priority = self.priority();
                let bid = listing.minimum_next_bid().unwrap() + self.rng.random_range(-2..60);
                let res = self.engine.player().place_bid(
                    &r,
                    listing.listing_id,
                    &who,
                    c,
                    bag,
                    bid,
                    priority,
                    k,
                );
                ("bid", res.map(drop))
            }
            27 | 28 => {
                let listing = self.listing()?;
                let (who, c) = self.wallet(&listing.currency_id);
                let priority = self.priority();
                let res = self.engine.player().buyout_auction(
                    &r,
                    listing.listing_id,
                    &who,
                    c,
                    bag,
                    priority,
                    k,
                );
                ("buyout", res.map(drop))
            }
            29 => {
                let listing = self.listing()?;
                let until = self.clock.now() + Duration::seconds(self.rng.random_range(-10..300));
                let extend = self.rng.random_bool(0.5);
                let mut admin = self.engine.admin();
                let res = if extend {
                    admin.extend_auction_payout_hold(&gm(), &r, listing.listing_id, until)
                } else {
                    admin.set_auction_payout_hold(&gm(), &r, listing.listing_id, until)
                };
                ("payout_hold", res.map(drop))
            }
            30 => {
                if let Some(trade) = self.trade().filter(|_| self.rng.random_bool(0.5)) {
                    let who = trade.initiator.account_id;
                    let res = self
                        .engine
                        .player()
                        .cancel_trade(&r, &who, trade.trade_id, k);
                    ("cancel_trade", res.map(drop))
                } else {
                    let listing = self.listing()?;
                    let res = self.engine.player().cancel_auction(
                        &r,
                        listing.listing_id,
                        &listing.seller_account_id,
                        k,
                    );
                    ("cancel_auction", res.map(drop))
                }
            }
            _ => {
                let events = self.engine.events();
                let from = events.len().saturating_sub(60);
                let candidates: Vec<_> = events[from..]
                    .iter()
                    .map(|e| (e.tx_id, e.event_type.is_reversible()))
                    .collect();
                let reversible: Vec<_> = candidates.iter().filter(|c| c.1).copied().collect();
                let (tx, _) = if self.rng.random_bool(0.7) && !reversible.is_empty() {
                    *reversible.choose(&mut self.rng)?
                } else {
                    *candidates.choose(&mut self.rng)?
                };
                self.rollback(tx, k)
            }
        })
    }

    /// Tries to spend just around the balance: exactly the amounts up to it must succeed, also
    /// for wallets in debt or holding expired money.
    fn spend_around_the_limit(&mut self, k: &IdempotencyKey) -> Outcome {
        let r = self.realm.clone();
        let (currency, priority) = (self.currency(), self.priority());
        let (from, c) = self.wallet(&currency);
        let (to, to_c) = (self.player(), self.character());
        let spendable = self
            .engine
            .spendable_balance(&r, &from, c.as_ref(), &currency);
        let amount = if self.rng.random_bool(0.6) {
            self.rng.random_range(1..60)
        } else {
            spendable.saturating_add(self.rng.random_range(-1..=1))
        };
        let quarantined = self
            .engine
            .core_state()
            .breakers()
            .get(&r)
            .is_some_and(|b| b.quarantined_accounts.contains_key(&from));
        let distinct = from != to || c != to_c;
        let res = self
            .engine
            .player()
            .transfer_currency(&r, &from, c, &to, to_c, &currency, amount, priority, k);
        match &res {
            Ok(_) => assert!(amount <= spendable, "spent {amount} of {spendable}"),
            Err(EconomyError::Overflow { .. }) => {}
            Err(err) => assert!(
                amount > spendable || amount <= 0 || quarantined || !distinct,
                "refused {amount} of {spendable}: {err}"
            ),
        }
        ("spend", res.map(drop))
    }

    fn craft(&mut self, k: &IdempotencyKey) -> Option<Outcome> {
        let item = self.item()?;
        let tool = self.item()?;
        let catalyst = CraftCatalyst {
            instance_id: tool.instance_id,
            required_template_id: tool.template_id.clone(),
        };
        let request = CraftRequest {
            realm_id: self.realm.clone(),
            account_id: item.account_id.clone(),
            character_id: item.character_id.clone(),
            recipe_id: "r".to_string(),
            inputs: vec![CraftItemInput {
                template_id: item.template_id.clone(),
                instance_ids: vec![item.instance_id],
                total_quantity: self.rng.random_range(1..=item.quantity.min(20)),
            }],
            catalysts: match self.rng.random_range(0..6) {
                0 => vec![catalyst],
                1 => vec![catalyst.clone(), catalyst],
                _ => vec![],
            },
            currency_fees: (0..self.rng.random_range(0..3))
                .map(|_| CraftCurrencyFee {
                    currency_id: self.currency(),
                    amount: self.rng.random_range(1..40),
                    priority: self.priority(),
                })
                .collect(),
            outputs: vec![CraftOutputSpec {
                template_id: tpl(TEMPLATES[self.rng.random_range(0..3)]),
                quantity: 2,
                binding_policy: BindingPolicy::Unbound,
                container_id: self.bag(),
                metadata: json!({}),
            }],
            rng_seed: None,
        };
        let res = self.engine.player().craft(&request, k);
        Some(("craft", res.map(drop)))
    }

    fn rollback(&mut self, tx: TxId, k: &IdempotencyKey) -> Outcome {
        let r = self.realm.clone();
        let before = self.engine.core_state();
        let dry = self
            .engine
            .admin()
            .rollback_tx(&gm(), &r, tx, RollbackMode::DryRun, k)
            .unwrap();
        assert!(before == self.engine.core_state(), "dry run wrote state");
        let (mode, name) = if self.rng.random_bool(0.5) {
            (RollbackMode::Strict, "rollback_strict")
        } else {
            (RollbackMode::Compensating, "rollback_compensating")
        };
        let res = self.engine.admin().rollback_tx(&gm(), &r, tx, mode, k);
        let blockers = match mode {
            RollbackMode::Strict => &dry.blocking_reasons,
            _ => &dry.hard_blocking_reasons,
        };
        match &res {
            Ok(report) => {
                assert!(blockers.is_empty() && report.executed);
                let events = self.engine.events();
                self.last_reversed = events
                    .iter()
                    .find(|e| e.tx_id == tx && e.event_type.is_reversible())
                    .map(|e| e.event_type.as_str());
                assert!(events.iter().filter(|e| e.tx_id == tx).all(|e| !matches!(
                    e.event_type.rollback_support(),
                    RollbackSupport::Unsupported(_)
                )));
                if mode == RollbackMode::Strict {
                    for delta in &report.currency_reversals {
                        let end = self.engine.currency_accounts()[&delta.account_key].balance;
                        assert!(!is_player_account_key(&delta.account_key) || end >= 0);
                    }
                }
            }
            Err(EconomyError::Overflow { .. }) => {}
            Err(err) => assert!(!blockers.is_empty(), "unexplained refusal: {err}"),
        }
        (name, res.map(drop))
    }

    /// Wallets and items as players see them, ignoring concurrency versions and empty accounts.
    fn holdings(&self) -> (BTreeMap<String, i64>, Vec<ItemInstance>) {
        let wallets = self
            .engine
            .currency_accounts()
            .values()
            .filter(|a| is_player_account_key(&a.account_key) && a.balance != 0)
            .map(|a| (a.account_key.clone(), a.balance))
            .collect();
        let items = self
            .engine
            .items()
            .values()
            .map(|i| ItemInstance {
                version: 0,
                lock: i.active_lock_at(self.clock.now()).cloned(),
                ..i.clone()
            })
            .collect();
        (wallets, items)
    }

    fn check_books(&self) {
        let report = self.engine.verify_invariants();
        assert!(report.is_ok(), "{:?}", report.violations);
        let mut sums: BTreeMap<&str, i128> = BTreeMap::new();
        let snapshot = self.engine.snapshot();
        for entry in &snapshot.ledger_entries {
            *sums.entry(&entry.account_key).or_default() += i128::from(entry.delta);
        }
        let mut wallets = BTreeMap::new();
        for account in &snapshot.currency_accounts {
            let ledger = sums
                .remove(account.account_key.as_str())
                .unwrap_or_default();
            assert_eq!(i128::from(account.balance), ledger, "{account:?}");
            if is_player_account_key(&account.account_key) {
                let parsed = parse_player_currency_account_key(&account.account_key).unwrap();
                assert_eq!(parsed.realm_id, account.realm_id);
                assert_eq!(parsed.owner_key, account.account_id.as_str());
                assert_eq!(parsed.character_id, account.character_id);
                assert_eq!(parsed.currency_id, account.currency_id);
                let identity = (
                    account.account_id.clone(),
                    account.character_id.clone(),
                    account.currency_id.clone(),
                    account.bucket,
                    parsed.expires_at_ms,
                );
                assert_eq!(wallets.insert(identity, &account.account_key), None);
            }
        }
        assert!(sums.is_empty(), "ledger rows without an account: {sums:?}");
    }

    fn step(&mut self, seed: u64, coverage: &mut Coverage) {
        self.step += 1;
        let k = key(format!("{seed}-{}", self.step));
        if self.rng.random_bool(0.12) {
            self.clock
                .advance(Duration::seconds(self.rng.random_range(1..90)));
            let mut sweeper = self.engine.sweeper();
            sweeper.sweep_expired_trades(20).unwrap();
            sweeper.sweep_expired_locks();
            sweeper.sweep_expired_auctions(20).unwrap();
            sweeper.sweep_due_auction_payouts(20).unwrap();
        }
        if self.rng.random_bool(0.03) {
            let paused = self.rng.random_bool(0.4);
            self.engine
                .admin()
                .set_auctions_paused(&gm(), &self.realm, paused);
        }

        let before = self.engine.core_state();
        let holdings = self.holdings();
        let events = self.engine.events().len();
        let Some((name, res)) = self.run_operation(&k) else {
            return;
        };
        if let Err(err) = &res {
            *coverage.failed.entry(name).or_default() += 1;
            // Confirmations preceding a refused commit are operations of their own.
            assert!(
                name == "commit_trade" || before == self.engine.core_state(),
                "seed {seed} step {}: failed {name} changed state: {err}",
                self.step
            );
        } else {
            *coverage.ok.entry(name).or_default() += 1;
            if let Some(target) = self.last_reversed.take() {
                *coverage.reversed.entry(target).or_default() += 1;
            }
            if matches!(name, "grant" | "spend" | "mint" | "transfer_item" | "craft")
                && self.engine.events().len() > events
                && self.rng.random_bool(0.3)
            {
                let tx = self.engine.events()[events].tx_id;
                let undo = key(format!("{k}-undo"));
                let res = self.engine.admin().rollback_tx(
                    &gm(),
                    &self.realm,
                    tx,
                    RollbackMode::Strict,
                    &undo,
                );
                match res {
                    Ok(_) => {
                        *coverage.ok.entry("exact_undo").or_default() += 1;
                        assert!(
                            holdings == self.holdings(),
                            "seed {seed} step {}: undoing {name} did not restore holdings",
                            self.step
                        );
                    }
                    Err(err) => assert_eq!(err.code(), "RollbackBlocked", "{name}: {err}"),
                }
            }
        }
        self.check_books();
    }
}

fn setting(name: &str, default: u64) -> u64 {
    std::env::var(name)
        .ok()
        .map_or(default, |v| v.parse().expect("numeric setting"))
}

#[test]
fn refused_operations_change_nothing_and_books_always_balance() {
    let first = setting("TM_FUZZ_FIRST_SEED", 0);
    let mut coverage = Coverage::default();
    for seed in first..first + setting("TM_FUZZ_SEEDS", 60) {
        let mut fuzz = Fuzz::new(seed);
        for _ in 0..250 {
            fuzz.step(seed, &mut coverage);
        }
    }
    println!("{coverage:#?}");
    for name in [
        "grant",
        "chargeback",
        "spend",
        "mint",
        "transfer_item",
        "split",
        "merge",
        "bind",
        "lock",
        "craft",
        "open_trade",
        "add_trade_item",
        "set_trade_currency",
        "commit_trade",
        "post_auction",
        "bid",
        "buyout",
        "payout_hold",
        "cancel_trade",
        "cancel_auction",
        "rollback_strict",
        "rollback_compensating",
        "exact_undo",
    ] {
        assert!(coverage.ok.contains_key(name), "{name} never succeeded");
        assert!(
            matches!(name, "exact_undo" | "cancel_trade" | "commit_trade")
                || coverage.failed.contains_key(name),
            "{name} never failed"
        );
    }
    for &event in EventType::ALL {
        assert!(
            !event.is_reversible() || coverage.reversed.contains_key(event.as_str()),
            "{event:?} was never rolled back"
        );
    }
}
