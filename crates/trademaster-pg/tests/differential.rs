//! Runs the same random operations against the in-memory reference engine and PostgreSQL and
//! requires the same results, the same errors, and the same state after every step.
//!
//! Set `DIFFERENTIAL_SEED` to repeat one sequence and `DIFFERENTIAL_STEPS` to change its length.
#![allow(clippy::unwrap_used, clippy::expect_used)]

mod common;

use common::market::whole_second_now;
use common::*;
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use serde::Serialize;
use serde_json::Value;
use std::collections::{BTreeMap, HashMap, VecDeque};
use trademaster_domain::memory::{MemoryConfig, MemoryEngine};

const SEEDS: u64 = 12;
const STEPS: usize = 500;

/// Ids with separators and the character `_`, which wallet keys must keep apart.
const REALMS: [&str; 2] = ["eu", "us:1"];
const PLAYERS: [&str; 5] = ["ann", "bob", "cy:d", "dan%", "eve"];
const CHARACTERS: [Option<&str>; 3] = [None, Some("knight"), Some("_")];
const CURRENCIES: [&str; 2] = ["gold", "gems"];
const TEMPLATES: [&str; 3] = ["ore", "sword", "ring"];
const LOCK_REFS: [&str; 2] = ["m1", "m2"];

type Who = (usize, usize);

#[derive(Debug, Clone)]
enum Op {
    Grant {
        realm: usize,
        who: Who,
        currency: usize,
        bucket: CurrencyBucket,
        hours: Option<i64>,
        amount: i64,
    },
    Purchase {
        realm: usize,
        who: Who,
        currency: usize,
        /// Promotional currency for that long, or permanent currency.
        hours: Option<i64>,
        amount: i64,
        receipt: usize,
    },
    Chargeback {
        realm: usize,
        receipt: usize,
    },
    Mint {
        realm: usize,
        who: Who,
        template: usize,
        quantity: i64,
        policy: BindingPolicy,
        metadata: Value,
    },
    Burn {
        item: usize,
        quantity: i64,
    },
    MoveItem {
        actor: usize,
        item: usize,
        to: Who,
        version: Option<i64>,
        prepared: bool,
    },
    Pay {
        realm: usize,
        from: Who,
        to: Who,
        currency: usize,
        amount: i64,
        priority: SpendPriority,
    },
    Split {
        actor: usize,
        item: usize,
        quantity: i64,
    },
    Merge {
        actor: usize,
        source: usize,
        target: usize,
    },
    Patch {
        actor: usize,
        item: usize,
        version: i64,
        quantity: Option<i64>,
        patch: MetadataPatch,
    },
    Lock {
        actor: usize,
        item: usize,
        kind: LockKind,
        reference: usize,
        hours: Option<i64>,
    },
    Unlock {
        actor: usize,
        item: usize,
        reference: usize,
    },
    ForceUnlock {
        item: usize,
    },
    Bind {
        actor: usize,
        item: usize,
        character: usize,
    },
    OpenTrade {
        realm: usize,
        from: Who,
        to: Who,
        minutes: i64,
    },
    OfferItem {
        actor: usize,
        trade: usize,
        item: usize,
    },
    WithdrawItem {
        actor: usize,
        trade: usize,
        item: usize,
    },
    OfferCurrency {
        actor: usize,
        trade: usize,
        currency: usize,
        amount: i64,
        priority: SpendPriority,
    },
    Confirm {
        actor: usize,
        trade: usize,
        revision: i64,
    },
    Commit {
        actor: usize,
        trade: usize,
        revision: i64,
        prepared: bool,
    },
    Craft {
        realm: usize,
        who: Who,
        currency: usize,
        fee: i64,
        input: Option<usize>,
        prepared: bool,
    },
    CommitAgain {
        token: usize,
    },
    Reverse {
        listing: usize,
        mode: RollbackMode,
    },
    CancelTrade {
        actor: usize,
        trade: usize,
    },
    Post {
        seller: Who,
        item: usize,
        currency: usize,
        start: i64,
        step: i64,
        buyout: Option<i64>,
        deposit: i64,
        tax: i32,
        extend: i64,
        minutes: i64,
        priority: SpendPriority,
    },
    Bid {
        bidder: Who,
        listing: usize,
        amount: i64,
        priority: SpendPriority,
    },
    Buyout {
        buyer: Who,
        listing: usize,
        priority: SpendPriority,
        prepared: bool,
    },
    CancelListing {
        actor: usize,
        listing: usize,
    },
    Hold {
        listing: usize,
        hours: i64,
        extend: bool,
    },
    PauseAuctions {
        realm: usize,
        paused: bool,
    },
    PauseTrading {
        realm: usize,
        paused: bool,
    },
    Quarantine {
        realm: usize,
        player: usize,
        on: bool,
    },
    Rule {
        realm: usize,
        template: usize,
        max_stack: i64,
        policy: BindingPolicy,
        retired: bool,
        frozen: bool,
    },
    Sweep,
    Search {
        realm: usize,
        template: Option<usize>,
        currency: Option<usize>,
        max_buyout: Option<i64>,
        metadata: Option<Value>,
        limit: usize,
    },
    Balance {
        realm: usize,
        who: Who,
        currency: usize,
    },
    Advance {
        seconds: i64,
    },
}

/// Replaces every generated id of one engine by a name both engines share.
#[derive(Default)]
struct Names(HashMap<String, String>);

impl Names {
    fn add(&mut self, id: impl ToString, name: &str) {
        self.0.insert(id.to_string(), name.to_string());
    }

    fn text(&self, raw: &str) -> String {
        let mut out = String::new();
        let mut rest = raw;
        while let Some(c) = rest.chars().next() {
            if let Some(id) = rest.get(..36)
                && Uuid::parse_str(id).is_ok()
            {
                out.push_str(self.0.get(id).map_or("<new id>", String::as_str));
                rest = &rest[36..];
            } else {
                out.push(c);
                rest = &rest[c.len_utf8()..];
            }
        }
        if out.starts_with("system:") {
            // The stripe is random.
            let end = out.rfind(':').unwrap();
            out.truncate(end);
        }
        out
    }

    /// Also sorts arrays, whose order depends on ids or on storage.
    fn value(&self, value: &Value) -> Value {
        match value {
            Value::String(s) => Value::String(self.text(s)),
            Value::Array(items) => {
                let mut items: Vec<Value> = items.iter().map(|v| self.value(v)).collect();
                items.sort_by_key(Value::to_string);
                Value::Array(items)
            }
            Value::Object(map) => map
                .iter()
                .map(|(k, v)| (self.text(k), self.value(v)))
                .collect(),
            other => other.clone(),
        }
    }
}

/// A prepared token of both engines, kept to commit it again.
#[derive(Clone)]
enum Token {
    Transfer(Box<[PreparedTransferToken; 2]>),
    Trade(AccountId, Box<[PreparedTradeCommitToken; 2]>),
    Craft(Box<[PreparedCraftToken; 2]>),
    Buyout(SpendPriority, Box<[PreparedAuctionBuyoutToken; 2]>),
}

struct Pair {
    tokens: Vec<Token>,
    memory: MemoryEngine,
    pg: PgEconomy,
    clock: Arc<VirtualClock>,
    rng: StdRng,
    seed: u64,
    memory_names: Names,
    pg_names: Names,
    items: Vec<(InstanceId, InstanceId)>,
    trades: Vec<(TradeId, TradeId)>,
    listings: Vec<(ListingId, ListingId)>,
    receipts: usize,
    keyed: Vec<(IdempotencyKey, Op)>,
    recent: VecDeque<String>,
    succeeded: BTreeMap<String, usize>,
    refused: BTreeMap<String, usize>,
}

fn realm_id(i: usize) -> RealmId {
    RealmId::new(REALMS[i]).unwrap()
}
fn player(i: usize) -> AccountId {
    account(PLAYERS[i])
}
fn character(i: usize) -> Option<CharacterId> {
    CHARACTERS[i].map(|c| CharacterId::new(c).unwrap())
}
fn currency(i: usize) -> CurrencyId {
    CurrencyId::new(CURRENCIES[i]).unwrap()
}
fn template(i: usize) -> TemplateId {
    TemplateId::new(TEMPLATES[i]).unwrap()
}
fn lock_ref(i: usize) -> LockRef {
    LockRef::new(LOCK_REFS[i]).unwrap()
}
fn receipt(i: usize) -> ProviderTxId {
    ProviderTxId::new(format!("receipt-{i}")).unwrap()
}
fn millis(t: Option<DateTime<Utc>>) -> String {
    t.map_or_else(|| "-".into(), |t| t.timestamp_millis().to_string())
}

/// For results that introduce no ids.
fn nothing<M, P>(_: &mut Pair, _: &M, _: &P) {}

/// Everything about an error except the wording of an invalid-input reason.
fn error_fields(err: &EconomyError) -> Value {
    let mut fields = serde_json::to_value(err).unwrap();
    match err {
        EconomyError::InvalidInput { .. } => {
            fields.as_object_mut().unwrap().remove("reason");
        }
        // The engines create empty wallets at different moments, so only one of them may miss
        // the wallet of a seller who was never paid. The sale was reversed before in that case.
        EconomyError::RollbackBlocked { reason, .. } => {
            let reasons = reason.split("; ");
            let same: Vec<_> = reasons
                .filter(|r| !r.ends_with("no longer exists"))
                .collect();
            fields["reason"] = json!(same.join("; "));
        }
        _ => {}
    }
    fields
}

/// What an operation returned on both engines, once compared.
enum Agreed<M, P> {
    Ok(M, P),
    Err,
}

impl Pair {
    async fn new(url: &str, seed: u64) -> Self {
        let mut rng = StdRng::seed_from_u64(seed);
        let clock = Arc::new(VirtualClock::new(whole_second_now()));
        let mut pg_config = config("diff");
        pg_config.max_connections = 3;
        pg_config.max_open_trades_per_character = rng.random_range(1..=2);
        pg_config.max_active_listings_per_account = 4;
        pg_config.auction_payout_review_window = Duration::hours(rng.random_range(0..=1) * 2);
        pg_config.payout_screening.min_cheaper_listings = rng.random_range(1..=2);
        pg_config.payout_screening.min_price_ratio_bps = 20_000;
        pg_config.payout_screening.hold_secs = 10_800;
        let memory_config = MemoryConfig {
            max_open_trades_per_character: pg_config.max_open_trades_per_character,
            max_active_listings_per_account: pg_config.max_active_listings_per_account,
            auction_payout_review_window: pg_config.auction_payout_review_window,
            payout_screening: pg_config.payout_screening,
            ..MemoryConfig::default()
        };
        let pg = connect(url, pg_config).await.with_clock(clock.clone());
        pg.migrate().await.unwrap();
        let mut pair = Self {
            memory: MemoryEngine::new(clock.clone(), memory_config),
            pg,
            clock,
            rng,
            seed,
            memory_names: Names::default(),
            pg_names: Names::default(),
            items: Vec::new(),
            trades: Vec::new(),
            listings: Vec::new(),
            receipts: 0,
            keyed: Vec::new(),
            tokens: Vec::new(),
            recent: VecDeque::new(),
            succeeded: BTreeMap::new(),
            refused: BTreeMap::new(),
        };
        pair.learn_subjects().await;
        pair
    }

    /// Gives every player some gold; the wallet key in the result reveals their subject id.
    async fn learn_subjects(&mut self) {
        let subject = |postings: &[CurrencyPosting]| {
            let wallet = postings.iter().find(|p| p.delta > 0).unwrap();
            parse_player_currency_account_key(&wallet.account_key)
                .unwrap()
                .owner_key
        };
        for (r, realm_name) in REALMS.iter().enumerate() {
            for (p, player_name) in PLAYERS.iter().enumerate() {
                let (free, k) = (CurrencyBucket::Free, key());
                let m = self
                    .memory
                    .admin()
                    .grant_currency(
                        &admin(),
                        &realm_id(r),
                        &player(p),
                        None,
                        &currency(0),
                        free,
                        None,
                        500,
                        &k,
                    )
                    .unwrap();
                let g = self
                    .pg
                    .admin()
                    .grant_currency(
                        &admin(),
                        &realm_id(r),
                        &player(p),
                        None,
                        &currency(0),
                        free,
                        None,
                        500,
                        &k,
                    )
                    .await
                    .unwrap();
                let name = format!("subject({realm_name},{player_name})");
                self.memory_names.add(subject(&m.postings), &name);
                self.pg_names.add(subject(&g.postings), &name);
            }
        }
    }

    fn fail(&self, what: &str, memory: &str, pg: &str) -> ! {
        let history: Vec<_> = self.recent.iter().map(String::as_str).collect();
        panic!(
            "seed {}: engines disagree on {what}\n  memory:   {memory}\n  postgres: {pg}\nlast operations:\n  {}",
            self.seed,
            history.join("\n  ")
        );
    }

    /// Compares two results after `register` named the ids they introduced.
    fn compare<M: Serialize, P: Serialize>(
        &mut self,
        memory: Result<M>,
        pg: Result<P>,
        register: impl FnOnce(&mut Self, &M, &P),
    ) -> Agreed<M, P> {
        let op = self.recent.back().cloned().unwrap();
        let kind = op
            .split([' ', '{'])
            .find(|word| word.starts_with(char::is_uppercase))
            .unwrap()
            .to_string();
        match (memory, pg) {
            (Ok(m), Ok(p)) => {
                register(self, &m, &p);
                let left = self.memory_names.value(&serde_json::to_value(&m).unwrap());
                let right = self.pg_names.value(&serde_json::to_value(&p).unwrap());
                if left != right {
                    self.fail("the result", &left.to_string(), &right.to_string());
                }
                *self.succeeded.entry(kind).or_default() += 1;
                Agreed::Ok(m, p)
            }
            (Err(m), Err(p)) => {
                let left = self.memory_names.value(&error_fields(&m));
                let right = self.pg_names.value(&error_fields(&p));
                if m.code() != p.code() || left != right {
                    self.fail("the error", &left.to_string(), &right.to_string());
                }
                let used = m == token_already_used();
                let what = if used { "used token" } else { m.code() };
                *self.refused.entry(what.to_string()).or_default() += 1;
                Agreed::Err
            }
            (Ok(m), Err(p)) => {
                let m = serde_json::to_string(&m).unwrap();
                self.fail("whether it succeeds", &m, &p.to_string())
            }
            (Err(m), Ok(p)) => {
                let p = serde_json::to_string(&p).unwrap();
                self.fail("whether it succeeds", &m.to_string(), &p)
            }
        }
    }

    fn name_item(&mut self, memory: InstanceId, pg: InstanceId) {
        if self.items.iter().any(|(m, _)| *m == memory) {
            return;
        }
        let name = format!("item{}", self.items.len());
        self.memory_names.add(memory, &name);
        self.pg_names.add(pg, &name);
        self.items.push((memory, pg));
    }

    fn name_outputs(&mut self, memory: &CraftResult, pg: &CraftResult) {
        for (m, p) in memory.minted_outputs.iter().zip(&pg.minted_outputs) {
            self.name_item(m.instance_id, p.instance_id);
        }
    }

    /// Due listings and payouts that will pay out currency past its original expiry.
    fn late_proceeds(&self) -> [usize; 2] {
        let now = self.clock.now();
        let state = self.memory.core_state();
        let late = |legs: &[EscrowCurrencyLeg]| {
            legs.iter().any(|l| l.expires_at.is_some_and(|t| t <= now))
        };
        let (mut swept, mut released) = (0, 0);
        for l in self.memory.auctions().values() {
            let breakers = state.breakers().get(&l.realm_id);
            if breakers.is_some_and(|b| b.auctions_paused_reason.is_some()) {
                continue;
            }
            let due = l.status == AuctionStatus::Active && l.expires_at <= now;
            swept += usize::from(due && late(&l.bid_escrow_legs));
            let due = l.payout_hold_until.is_some_and(|t| t <= now);
            released += usize::from(due && late(&l.payout_escrow_legs));
        }
        [swept, released]
    }

    fn realm_of_item(&self, item: usize) -> RealmId {
        // Items that no longer exist are looked for in the first realm.
        self.memory
            .items()
            .get(&self.items[item].0)
            .map_or_else(|| realm_id(0), |i| i.realm_id.clone())
    }

    async fn apply(&mut self, op: &Op, k: &IdempotencyKey) {
        let now = self.clock.now();
        let hours = |h: i64| now + Duration::hours(h);
        let ctx = admin();
        let pg = self.pg.clone();
        macro_rules! both {
            ($surface:ident . $method:ident, ($($m:expr),*), ($($p:expr),*)) => {
                both!($surface . $method, ($($m),*), ($($p),*), nothing)
            };
            ($surface:ident . $method:ident, ($($m:expr),*), ($($p:expr),*), $register:expr) => {{
                let memory = self.memory.$surface().$method($($m),*);
                let postgres = pg.$surface().$method($($p),*).await;
                self.compare(memory, postgres, $register)
            }};
        }
        match op.clone() {
            Op::Grant {
                realm,
                who,
                currency: c,
                bucket,
                hours: h,
                amount,
            } => {
                let (r, a, ch, c, e) = (
                    realm_id(realm),
                    player(who.0),
                    character(who.1),
                    currency(c),
                    h.map(hours),
                );
                both!(
                    admin.grant_currency,
                    (&ctx, &r, &a, ch.clone(), &c, bucket, e, amount, k),
                    (&ctx, &r, &a, ch.as_ref(), &c, bucket, e, amount, k)
                );
            }
            Op::Purchase {
                realm,
                who,
                currency: c,
                hours: h,
                amount,
                receipt: n,
            } => {
                let (r, a, ch, c, n) = (
                    realm_id(realm),
                    player(who.0),
                    character(who.1),
                    currency(c),
                    receipt(n),
                );
                let (bucket, e) = match h {
                    Some(h) => (CurrencyBucket::PromoExpiring, Some(hours(h))),
                    None => (CurrencyBucket::Paid, None),
                };
                both!(
                    admin.grant_currency_with_provider,
                    (
                        &ctx,
                        &r,
                        n.clone(),
                        &a,
                        ch.clone(),
                        &c,
                        bucket,
                        e,
                        amount,
                        k
                    ),
                    (&ctx, &r, &n, &a, ch.as_ref(), &c, bucket, e, amount, k)
                );
            }
            Op::Chargeback { realm, receipt: n } => {
                let (r, n) = (realm_id(realm), receipt(n));
                both!(
                    admin.execute_chargeback_clawback,
                    (&ctx, &r, &n, false, k),
                    (&ctx, &r, &n, false, k)
                );
            }
            Op::Mint {
                realm,
                who,
                template: t,
                quantity,
                policy,
                metadata,
            } => {
                let (r, a, ch, t) = (
                    realm_id(realm),
                    player(who.0),
                    character(who.1),
                    template(t),
                );
                both!(
                    admin.mint_item,
                    (
                        &ctx,
                        &r,
                        t.clone(),
                        a.clone(),
                        ch.clone(),
                        bag(),
                        quantity,
                        policy,
                        metadata.clone(),
                        k
                    ),
                    (
                        &ctx,
                        &r,
                        &t,
                        &a,
                        ch.as_ref(),
                        &bag(),
                        quantity,
                        policy,
                        metadata.clone(),
                        k
                    ),
                    |s: &mut Self, m: &ItemInstance, p: &ItemInstance| s
                        .name_item(m.instance_id, p.instance_id)
                );
            }
            Op::Burn { item, quantity } => {
                let (r, i) = (self.realm_of_item(item), self.items[item]);
                both!(
                    admin.burn_item,
                    (&ctx, &r, i.0, quantity, k),
                    (&ctx, &r, i.1, quantity, k)
                );
            }
            Op::MoveItem {
                actor,
                item,
                to,
                version,
                prepared,
            } => {
                let (r, i, a, t, ch) = (
                    self.realm_of_item(item),
                    self.items[item],
                    player(actor),
                    player(to.0),
                    character(to.1),
                );
                if prepared {
                    let memory = self.memory.player().prepare_transfer_item(
                        &r,
                        &a,
                        i.0,
                        &t,
                        ch.clone(),
                        bag(),
                    );
                    let postgres = pg
                        .player()
                        .prepare_transfer_item(&r, &a, i.1, &t, ch.as_ref(), &bag())
                        .await;
                    if let Agreed::Ok(m, p) = self.compare_tokens(memory, postgres) {
                        self.tokens
                            .push(Token::Transfer(Box::new([m.clone(), p.clone()])));
                        both!(player.commit_prepared_transfer, (&m, k), (&p, k));
                    }
                } else {
                    both!(
                        player.transfer_item,
                        (&r, &a, i.0, &t, ch.clone(), bag(), version, k),
                        (&r, &a, i.1, &t, ch.as_ref(), &bag(), version, k)
                    );
                }
            }
            Op::Pay {
                realm,
                from,
                to,
                currency: c,
                amount,
                priority,
            } => {
                let (r, a, ac, b, bc, c) = (
                    realm_id(realm),
                    player(from.0),
                    character(from.1),
                    player(to.0),
                    character(to.1),
                    currency(c),
                );
                both!(
                    player.transfer_currency,
                    (&r, &a, ac.clone(), &b, bc.clone(), &c, amount, priority, k),
                    (
                        &r,
                        &a,
                        ac.as_ref(),
                        &b,
                        bc.as_ref(),
                        &c,
                        amount,
                        priority,
                        k
                    )
                );
            }
            Op::Split {
                actor,
                item,
                quantity,
            } => {
                let (r, i, a) = (self.realm_of_item(item), self.items[item], player(actor));
                let memory = self.memory.player().split_item(&r, &a, i.0, quantity, k);
                let postgres = pg.player().split_item(&r, &a, i.1, quantity, k).await;
                self.compare(memory, postgres, |s, m, p| {
                    s.name_item(m.child.instance_id, p.child.instance_id)
                });
            }
            Op::Merge {
                actor,
                source,
                target,
            } => {
                let (r, a, x, y) = (
                    self.realm_of_item(source),
                    player(actor),
                    self.items[source],
                    self.items[target],
                );
                both!(
                    player.merge_items,
                    (&r, &a, x.0, y.0, k),
                    (&r, &a, x.1, y.1, k)
                );
            }
            Op::Patch {
                actor,
                item,
                version,
                quantity,
                patch,
            } => {
                let (r, i, a) = (self.realm_of_item(item), self.items[item], player(actor));
                both!(
                    player.update_metadata,
                    (&r, &a, i.0, version, quantity, patch.clone(), k),
                    (&r, &a, i.1, version, quantity, patch.clone(), k),
                    |s: &mut Self, m: &ItemInstance, p: &ItemInstance| s
                        .name_item(m.instance_id, p.instance_id)
                );
            }
            Op::Lock {
                actor,
                item,
                kind,
                reference,
                hours: h,
            } => {
                let (r, i, a, l, e) = (
                    self.realm_of_item(item),
                    self.items[item],
                    player(actor),
                    lock_ref(reference),
                    h.map(hours),
                );
                both!(
                    player.lock_item,
                    (&r, &a, i.0, kind.clone(), l.clone(), e, k),
                    (&r, &a, i.1, kind.clone(), &l, e, k)
                );
            }
            Op::Unlock {
                actor,
                item,
                reference,
            } => {
                let (r, i, a, l) = (
                    self.realm_of_item(item),
                    self.items[item],
                    player(actor),
                    lock_ref(reference),
                );
                both!(
                    player.unlock_item,
                    (&r, &a, i.0, &l, k),
                    (&r, &a, i.1, &l, k)
                );
            }
            Op::ForceUnlock { item } => {
                let (r, i) = (self.realm_of_item(item), self.items[item]);
                both!(admin.force_unlock_item, (&ctx, &r, i.0), (&ctx, &r, i.1));
            }
            Op::Bind {
                actor,
                item,
                character: c,
            } => {
                let (r, i, a, c) = (
                    self.realm_of_item(item),
                    self.items[item],
                    player(actor),
                    character(c).unwrap(),
                );
                both!(player.bind_item, (&r, &a, i.0, &c, k), (&r, &a, i.1, &c, k));
            }
            Op::OpenTrade {
                realm,
                from,
                to,
                minutes,
            } => {
                let (r, a, ac, b, bc) = (
                    realm_id(realm),
                    player(from.0),
                    character(from.1),
                    player(to.0),
                    character(to.1),
                );
                let ttl = Duration::minutes(minutes);
                both!(
                    player.open_trade,
                    (&r, &a, ac.clone(), &b, bc.clone(), ttl, k),
                    (&r, &a, ac.as_ref(), &b, bc.as_ref(), ttl, k),
                    |s: &mut Self, m: &TradeSession, p: &TradeSession| {
                        if s.trades.iter().all(|(t, _)| *t != m.trade_id) {
                            let name = format!("trade{}", s.trades.len());
                            s.memory_names.add(m.trade_id, &name);
                            s.pg_names.add(p.trade_id, &name);
                            s.trades.push((m.trade_id, p.trade_id));
                        }
                    }
                );
            }
            Op::OfferItem { actor, trade, item } => {
                let (r, a, t, i) = (
                    self.trade(trade).realm_id.clone(),
                    player(actor),
                    self.trades[trade],
                    self.items[item],
                );
                both!(
                    player.add_trade_item,
                    (&r, &a, t.0, i.0, k),
                    (&r, &a, t.1, i.1, k)
                );
            }
            Op::WithdrawItem { actor, trade, item } => {
                let (r, a, t, i) = (
                    self.trade(trade).realm_id.clone(),
                    player(actor),
                    self.trades[trade],
                    self.items[item],
                );
                both!(
                    player.remove_trade_item,
                    (&r, &a, t.0, i.0, k),
                    (&r, &a, t.1, i.1, k)
                );
            }
            Op::OfferCurrency {
                actor,
                trade,
                currency: c,
                amount,
                priority,
            } => {
                let (r, a, t, c) = (
                    self.trade(trade).realm_id.clone(),
                    player(actor),
                    self.trades[trade],
                    currency(c),
                );
                both!(
                    player.set_trade_currency,
                    (&r, &a, t.0, &c, amount, priority, k),
                    (&r, &a, t.1, &c, amount, priority, k)
                );
            }
            Op::Confirm {
                actor,
                trade,
                revision,
            } => {
                let (r, a, t) = (
                    self.trade(trade).realm_id.clone(),
                    player(actor),
                    self.trades[trade],
                );
                both!(
                    player.confirm_trade,
                    (&r, &a, t.0, revision, k),
                    (&r, &a, t.1, revision, k)
                );
            }
            Op::Commit {
                actor,
                trade,
                revision,
                prepared,
            } => {
                let (r, a, t) = (
                    self.trade(trade).realm_id.clone(),
                    player(actor),
                    self.trades[trade],
                );
                if prepared {
                    let memory = self.memory.player().prepare_trade_commit(&r, t.0, revision);
                    let postgres = pg.player().prepare_trade_commit(&r, t.1, revision).await;
                    if let Agreed::Ok(m, p) = self.compare_tokens(memory, postgres) {
                        self.tokens
                            .push(Token::Trade(a.clone(), Box::new([m.clone(), p.clone()])));
                        both!(player.commit_prepared_trade, (&a, &m, k), (&a, &p, k));
                    }
                } else {
                    both!(
                        player.commit_trade,
                        (&r, &a, t.0, revision, k),
                        (&r, &a, t.1, revision, k)
                    );
                }
            }
            Op::Craft {
                realm,
                who,
                currency: c,
                fee,
                input,
                prepared,
            } => {
                let kind = input
                    .and_then(|i| self.memory.items().get(&self.items[i].0))
                    .map_or_else(|| template(0), |i| i.template_id.clone());
                let request = |instance_id: Option<InstanceId>| CraftRequest {
                    realm_id: realm_id(realm),
                    account_id: player(who.0),
                    character_id: character(who.1),
                    recipe_id: "ring".to_string(),
                    inputs: instance_id
                        .map(|id| CraftItemInput {
                            template_id: kind.clone(),
                            instance_ids: vec![id],
                            total_quantity: 1,
                        })
                        .into_iter()
                        .collect(),
                    catalysts: vec![],
                    currency_fees: vec![CraftCurrencyFee {
                        currency_id: currency(c),
                        amount: fee,
                        priority: SpendPriority::default(),
                    }],
                    outputs: vec![CraftOutputSpec {
                        template_id: template(2),
                        quantity: 1,
                        binding_policy: BindingPolicy::Unbound,
                        container_id: bag(),
                        metadata: json!({}),
                    }],
                    rng_seed: None,
                };
                let ids = input.map(|i| self.items[i]);
                let (m, p) = (request(ids.map(|i| i.0)), request(ids.map(|i| i.1)));
                if prepared {
                    let memory = self.memory.player().prepare_craft(m);
                    let postgres = pg.player().prepare_craft(p).await;
                    if let Agreed::Ok(m, p) = self.compare_tokens(memory, postgres) {
                        self.tokens
                            .push(Token::Craft(Box::new([m.clone(), p.clone()])));
                        both!(
                            player.commit_prepared_craft,
                            (&m, k),
                            (&p, k),
                            Pair::name_outputs
                        );
                    }
                } else {
                    both!(player.craft, (&m, k), (&p, k), Pair::name_outputs);
                }
            }
            Op::CommitAgain { token } => match self.tokens[token].clone() {
                Token::Transfer(t) => {
                    both!(player.commit_prepared_transfer, (&t[0], k), (&t[1], k));
                }
                Token::Trade(actor, t) => {
                    both!(
                        player.commit_prepared_trade,
                        (&actor, &t[0], k),
                        (&actor, &t[1], k)
                    );
                }
                Token::Craft(t) => {
                    both!(
                        player.commit_prepared_craft,
                        (&t[0], k),
                        (&t[1], k),
                        Pair::name_outputs
                    );
                }
                Token::Buyout(priority, t) => {
                    both!(
                        player.commit_prepared_auction_buyout,
                        (&t[0], priority, k),
                        (&t[1], priority, k)
                    );
                }
            },
            Op::Reverse { listing, mode } => {
                let l = self.listings[listing];
                let r = self.listing(listing).realm_id.clone();
                let sale = self.memory.events().iter().find(|e| {
                    let after = e.state_after.as_ref();
                    after.is_some_and(|a| {
                        a.get("buyer_payment_legs").is_some()
                            && a["listing"]["listing_id"] == l.0.to_string()
                    })
                });
                let Some(sale) = sale.map(|e| e.tx_id) else {
                    return;
                };
                let same: Uuid = stmt::query_scalar(&pg.sql(
                    "SELECT tx_id FROM {{S}}.economy_event_log \
                     WHERE state_after ? 'buyer_payment_legs' \
                       AND state_after->'listing'->>'listing_id' = $1",
                ))
                .bind(l.1.to_string())
                .fetch_one(pg.pool())
                .await
                .unwrap();
                let memory = self.memory.admin().rollback_tx(&ctx, &r, sale, mode, k);
                let same = TxId::from_uuid(same);
                let mut postgres = pg.admin().rollback_tx(&ctx, &r, same, mode, k).await;
                if let Ok(report) = &mut postgres {
                    // See `error_fields`.
                    let kept = |reason: &String| !reason.ends_with("no longer exists");
                    report.blocking_reasons.retain(kept);
                    report.hard_blocking_reasons.retain(kept);
                }
                self.compare(memory, postgres, nothing);
            }
            Op::CancelTrade { actor, trade } => {
                let (r, a, t) = (
                    self.trade(trade).realm_id.clone(),
                    player(actor),
                    self.trades[trade],
                );
                both!(player.cancel_trade, (&r, &a, t.0, k), (&r, &a, t.1, k));
            }
            Op::Post {
                seller,
                item,
                currency: c,
                start,
                step,
                buyout,
                deposit,
                tax,
                extend,
                minutes,
                priority,
            } => {
                let i = self.items[item];
                let request = |instance_id| PostAuctionRequest {
                    realm_id: self.realm_of_item(item),
                    seller_account_id: player(seller.0),
                    seller_character_id: character(seller.1),
                    instance_id,
                    valuation_bucket: None,
                    currency_id: currency(c),
                    starting_bid: start,
                    min_increment: step,
                    buyout_price: buyout,
                    listing_deposit: deposit,
                    deposit_spend_priority: priority,
                    tax_bps: tax,
                    extend_on_late_bid_secs: extend,
                    expires_at: now + Duration::minutes(minutes),
                };
                let (m, p) = (request(i.0), request(i.1));
                both!(
                    player.create_auction,
                    (&m, k),
                    (&p, k),
                    |s: &mut Self, m: &AuctionListing, p: &AuctionListing| {
                        if s.listings.iter().all(|(l, _)| *l != m.listing_id) {
                            let name = format!("listing{}", s.listings.len());
                            s.memory_names.add(m.listing_id, &name);
                            s.pg_names.add(p.listing_id, &name);
                            s.listings.push((m.listing_id, p.listing_id));
                        }
                    }
                );
            }
            Op::Bid {
                bidder,
                listing,
                amount,
                priority,
            } => {
                let (r, a, ch, l) = (
                    self.listing(listing).realm_id.clone(),
                    player(bidder.0),
                    character(bidder.1),
                    self.listings[listing],
                );
                both!(
                    player.place_bid,
                    (&r, l.0, &a, ch.clone(), bag(), amount, priority, k),
                    (&r, l.1, &a, ch.as_ref(), &bag(), amount, priority, k)
                );
            }
            Op::Buyout {
                buyer,
                listing,
                priority,
                prepared,
            } => {
                let (r, a, ch, l) = (
                    self.listing(listing).realm_id.clone(),
                    player(buyer.0),
                    character(buyer.1),
                    self.listings[listing],
                );
                if prepared {
                    let memory = self.memory.player().prepare_auction_buyout(
                        &r,
                        l.0,
                        a.clone(),
                        ch.clone(),
                        bag(),
                    );
                    let postgres = pg
                        .player()
                        .prepare_auction_buyout(&r, l.1, a, ch, bag())
                        .await;
                    if let Agreed::Ok(m, p) = self.compare_tokens(memory, postgres) {
                        self.tokens
                            .push(Token::Buyout(priority, Box::new([m.clone(), p.clone()])));
                        both!(
                            player.commit_prepared_auction_buyout,
                            (&m, priority, k),
                            (&p, priority, k)
                        );
                    }
                } else {
                    both!(
                        player.buyout_auction,
                        (&r, l.0, &a, ch.clone(), bag(), priority, k),
                        (&r, l.1, &a, ch.as_ref(), &bag(), priority, k)
                    );
                }
            }
            Op::CancelListing { actor, listing } => {
                let (r, a, l) = (
                    self.listing(listing).realm_id.clone(),
                    player(actor),
                    self.listings[listing],
                );
                both!(player.cancel_auction, (&r, l.0, &a, k), (&r, l.1, &a, k));
            }
            Op::Hold {
                listing,
                hours: h,
                extend,
            } => {
                let (r, l) = (
                    self.listing(listing).realm_id.clone(),
                    self.listings[listing],
                );
                if extend {
                    both!(
                        admin.extend_auction_payout_hold,
                        (&ctx, &r, l.0, hours(h)),
                        (&ctx, &r, l.1, hours(h))
                    );
                } else {
                    both!(
                        admin.set_auction_payout_hold,
                        (&ctx, &r, l.0, hours(h)),
                        (&ctx, &r, l.1, hours(h))
                    );
                }
            }
            Op::PauseAuctions { realm, paused } => {
                self.memory
                    .admin()
                    .set_auctions_paused(&ctx, &realm_id(realm), paused);
                pg.admin()
                    .set_auctions_paused(&ctx, &realm_id(realm), paused)
                    .await
                    .unwrap();
            }
            Op::PauseTrading { realm, paused } => {
                self.memory
                    .admin()
                    .set_trading_paused(&ctx, &realm_id(realm), paused);
                pg.admin()
                    .set_trading_paused(&ctx, &realm_id(realm), paused)
                    .await
                    .unwrap();
            }
            Op::Quarantine {
                realm,
                player: p,
                on,
            } => {
                self.memory
                    .admin()
                    .set_account_quarantine(&ctx, &realm_id(realm), &player(p), on);
                pg.admin()
                    .set_account_quarantine(&ctx, &realm_id(realm), &player(p), on)
                    .await
                    .unwrap();
            }
            Op::Rule {
                realm,
                template: t,
                max_stack,
                policy,
                retired,
                frozen,
            } => {
                let rule = TemplateRule {
                    realm_id: realm_id(realm),
                    template_id: template(t),
                    max_stack_size: max_stack,
                    binding_policy: policy,
                    retired,
                    frozen,
                };
                both!(admin.set_template_rule, (&ctx, rule.clone()), (&ctx, &rule));
            }
            Op::Sweep => {
                let late = self.late_proceeds();
                let mut sweeper = self.memory.sweeper();
                let memory = [
                    sweeper.sweep_expired_trades(1_000).unwrap(),
                    sweeper.sweep_expired_auctions(1_000).unwrap(),
                    sweeper.sweep_due_auction_payouts(1_000).unwrap(),
                    sweeper.sweep_expired_locks(),
                ];
                let done = pg.sweeper().sweep_all(1_000).await;
                assert!(done.is_ok(), "seed {}: {done:?}", self.seed);
                let postgres = [
                    done.trades.completed,
                    done.auctions.completed,
                    done.payouts.completed,
                    done.locks.completed,
                ];
                self.compare(Ok(memory), Ok(postgres), nothing);
                for (what, n) in ["late sales", "late payouts"].into_iter().zip(late) {
                    *self.succeeded.entry(what.to_string()).or_default() += n;
                }
                for (what, n) in [
                    "swept trades",
                    "swept auctions",
                    "swept payouts",
                    "swept locks",
                ]
                .into_iter()
                .zip(memory)
                {
                    *self.succeeded.entry(what.to_string()).or_default() += n;
                }
            }
            Op::Search {
                realm,
                template: t,
                currency: c,
                max_buyout,
                metadata,
                limit,
            } => {
                let mut filter = AuctionSearchFilter::new(realm_id(realm));
                filter.template_id = t.map(template);
                filter.currency_id = c.map(currency);
                filter.max_buyout_price = max_buyout;
                filter.metadata_contains = metadata;
                // Rows of equal price and deadline are ordered by id, which the engines choose
                // themselves, so pages are only comparable as a whole.
                filter.limit = limit;
                let mut everything = [Vec::new(), Vec::new()];
                let mut after = [None, None];
                loop {
                    filter.after = after[0];
                    let memory = self.memory.player().search_auctions(&filter);
                    filter.after = after[1];
                    let postgres = pg.player().search_auctions(&filter).await.unwrap();
                    if memory.len() != postgres.len() {
                        self.fail(
                            "a page",
                            &memory.len().to_string(),
                            &postgres.len().to_string(),
                        );
                    }
                    if memory.is_empty() {
                        break;
                    }
                    after = [memory.last(), postgres.last()]
                        .map(|row| row.map(AuctionSearchRow::cursor));
                    let [m, p] = &mut everything;
                    m.extend(memory);
                    p.extend(postgres);
                }
                let [memory, postgres] = everything;
                self.compare(Ok(memory), Ok(postgres), nothing);
            }
            Op::Balance {
                realm,
                who,
                currency: c,
            } => {
                let (r, a, ch, c) = (
                    realm_id(realm),
                    player(who.0),
                    character(who.1),
                    currency(c),
                );
                let memory = self.memory.spendable_balance(&r, &a, ch.as_ref(), &c);
                let postgres = pg.player().spendable_balance(&r, &a, ch.as_ref(), &c).await;
                self.compare(Ok(memory), postgres, nothing);
            }
            Op::Advance { seconds } => {
                self.clock.advance(Duration::seconds(seconds));
            }
        }
    }

    /// Tokens differ in ids and signature, so only success and errors are compared.
    fn compare_tokens<T>(&mut self, memory: Result<T>, pg: Result<T>) -> Agreed<T, T> {
        match (memory, pg) {
            (Ok(m), Ok(p)) => Agreed::Ok(m, p),
            (Err(m), Err(p)) => {
                self.compare(Err::<(), _>(m), Err::<(), _>(p), nothing);
                Agreed::Err
            }
            (m, p) => {
                let show = |r: Result<T>| r.map_or_else(|e| e.to_string(), |_| "a token".into());
                self.fail("whether a token is issued", &show(m), &show(p))
            }
        }
    }

    fn trade(&self, i: usize) -> &TradeSession {
        &self.memory.trades()[&self.trades[i].0]
    }

    fn listing(&self, i: usize) -> &AuctionListing {
        &self.memory.auctions()[&self.listings[i].0]
    }

    // ---- State ----

    fn memory_state(&self) -> Vec<String> {
        let mut lines = Vec::new();
        let mut system: BTreeMap<String, i64> = BTreeMap::new();
        for a in self.memory.currency_accounts().values() {
            let key = self.memory_names.text(&a.account_key);
            if a.account_id.as_str() == "system" {
                *system.entry(key).or_default() += a.balance;
            } else if a.balance != 0 {
                lines.push(format!(
                    "account {key} {} {} {}",
                    a.bucket,
                    millis(a.expires_at),
                    a.balance
                ));
            }
        }
        lines.extend(
            system
                .into_iter()
                .filter(|(_, sum)| *sum != 0)
                .map(|(key, sum)| format!("system {key} {sum}")),
        );
        for i in self.memory.items().values() {
            let lock = i.lock.as_ref().map_or_else(
                || "-".to_string(),
                |l| {
                    format!(
                        "{} {} {}",
                        l.kind.to_db_str(),
                        l.lock_ref,
                        millis(l.expires_at)
                    )
                },
            );
            lines.push(format!(
                "item {} {} {} {} {} {} {} {} v{} {lock}",
                i.instance_id,
                i.realm_id,
                i.template_id,
                i.account_id,
                i.character_id.as_ref().map_or("-", CharacterId::as_str),
                i.container_id,
                i.quantity,
                i.binding_policy,
                i.version
            ));
        }
        for t in self.memory.trades().values() {
            lines.push(format!(
                "trade {} {} r{} {} {} {} {}",
                t.trade_id,
                t.status,
                t.revision,
                millis(Some(t.expires_at)),
                t.initiator.confirmed,
                t.counterparty.confirmed,
                t.counterparty.engaged
            ));
            for (name, side) in [
                ("initiator", &t.initiator),
                ("counterparty", &t.counterparty),
            ] {
                for item in &side.item_offers {
                    lines.push(format!("offer {} {name} {item}", t.trade_id));
                }
                for (currency, amount) in &side.currency_offers {
                    lines.push(format!("offer {} {name} {currency} {amount}", t.trade_id));
                }
                for (currency, legs) in &side.escrow_legs {
                    for l in legs {
                        lines.push(format!(
                            "leg {} {name} {currency} {} {}",
                            t.trade_id, l.source_account_key, l.amount
                        ));
                    }
                }
            }
        }
        for l in self.memory.auctions().values() {
            lines.push(format!(
                "listing {} {} {} {} {} {} {} {} v{} {} {} {}",
                l.listing_id,
                l.status,
                l.payout_status,
                l.payout_amount,
                millis(l.payout_hold_until),
                l.highest_bidder_account_id
                    .as_ref()
                    .map_or("-", AccountId::as_str),
                l.highest_bidder_character_id
                    .as_ref()
                    .map_or("-", CharacterId::as_str),
                l.highest_bid.unwrap_or(0),
                l.version,
                millis(Some(l.expires_at)),
                millis(l.closed_at),
                millis(l.escrow_due_at)
            ));
            for (kind, legs) in [
                ("bid", &l.bid_escrow_legs),
                ("deposit", &l.deposit_escrow_legs),
                ("payout", &l.payout_escrow_legs),
            ] {
                for (n, leg) in legs.iter().enumerate() {
                    lines.push(format!(
                        "leg {} {kind} {n} {} {}",
                        l.listing_id, leg.source_account_key, leg.amount
                    ));
                }
            }
            if l.status == AuctionStatus::Active {
                lines.push(format!(
                    "projection {} {} {}",
                    l.listing_id,
                    l.highest_bid.unwrap_or(l.starting_bid),
                    millis(Some(l.expires_at))
                ));
            }
        }
        let mut lines: Vec<String> = lines.iter().map(|l| self.memory_names.text(l)).collect();
        lines.sort();
        lines
    }

    async fn pg_state(&self) -> Vec<String> {
        const MS: &str = "CREATE FUNCTION pg_temp.ms(t TIMESTAMPTZ) RETURNS TEXT LANGUAGE sql AS \
             $$ SELECT COALESCE((extract(epoch FROM t) * 1000)::BIGINT::TEXT, '-') $$";
        let mut tx = self.pg.pool().begin().await.unwrap();
        stmt::query(MS).execute(&mut *tx).await.unwrap();
        let rows: Vec<String> = stmt::query_scalar(&self.pg.sql(
            "SELECT 'account ' || account_key || ' ' || bucket || ' ' || pg_temp.ms(expires_at) || ' ' || balance \
               FROM {{S}}.currency_accounts WHERE account_id <> 'system' AND balance <> 0 \
             UNION ALL SELECT 'system ' || regexp_replace(account_key, ':[^:]*$', '') || ' ' || sum(balance) \
               FROM {{S}}.currency_accounts WHERE account_id = 'system' \
               GROUP BY regexp_replace(account_key, ':[^:]*$', '') HAVING sum(balance) <> 0 \
             UNION ALL SELECT concat_ws(' ', 'item', instance_id, realm_id, template_id, account_id, \
                 COALESCE(character_id, '-'), container_id, quantity, binding_policy, 'v' || version, \
                 CASE WHEN lock_kind IS NULL THEN '-' \
                      ELSE lock_kind || ' ' || lock_ref || ' ' || pg_temp.ms(lock_expires_at) END) \
               FROM {{S}}.item_instances \
             UNION ALL SELECT concat_ws(' ', 'trade', trade_id, status, 'r' || revision, pg_temp.ms(expires_at), \
                 initiator_confirmed::TEXT, counterparty_confirmed::TEXT, counterparty_engaged::TEXT) \
               FROM {{S}}.trade_sessions \
             UNION ALL SELECT concat_ws(' ', 'offer', trade_id, side, instance_id) FROM {{S}}.trade_item_offers \
             UNION ALL SELECT concat_ws(' ', 'offer', trade_id, side, currency_id, amount) FROM {{S}}.trade_currency_offers \
             UNION ALL SELECT concat_ws(' ', 'leg', trade_id, side, currency_id, source_account_key, amount) \
               FROM {{S}}.trade_currency_escrow_legs \
             UNION ALL SELECT concat_ws(' ', 'listing', listing_id, status, payout_status, payout_amount, \
                 pg_temp.ms(payout_hold_until), COALESCE(highest_bidder_account_id, '-'), \
                 COALESCE(highest_bidder_character_id, '-'), COALESCE(highest_bid, 0), 'v' || version, \
                 pg_temp.ms(expires_at), pg_temp.ms(closed_at), pg_temp.ms(escrow_due_at)) \
               FROM {{S}}.auction_listings \
             UNION ALL SELECT concat_ws(' ', 'leg', listing_id, escrow_kind, position, source_account_key, amount) \
               FROM {{S}}.auction_escrow_legs \
             UNION ALL SELECT concat_ws(' ', 'projection', listing_id, current_price, pg_temp.ms(expires_at)) \
               FROM {{S}}.auction_search_projection",
        ))
        .fetch_all(&mut *tx)
        .await
        .unwrap();
        tx.rollback().await.unwrap();
        // `text` drops the stripe of keys that start a line, so system rows are handled in SQL.
        let mut lines: Vec<String> = rows.iter().map(|l| self.pg_names.text(l)).collect();
        lines.sort();
        lines
    }

    async fn compare_state(&self) {
        let (memory, pg) = (self.memory_state(), self.pg_state().await);
        if memory != pg {
            let only = |a: &[String], b: &[String]| {
                let lines: Vec<_> = a.iter().filter(|l| !b.contains(l)).cloned().collect();
                lines.join("\n            ")
            };
            self.fail("the state", &only(&memory, &pg), &only(&pg, &memory));
        }
    }

    /// Complete items and listings through the public API, and the kinds of events written.
    async fn compare_everything(&mut self) {
        for (m, p) in self.items.clone() {
            let memory = self.memory.items().get(&m).cloned();
            let realm = memory
                .as_ref()
                .map_or_else(|| realm_id(0), |i| i.realm_id.clone());
            let pg = self.pg.player().get_item(&realm, p).await;
            self.compare(Ok(memory), pg, nothing);
        }
        for (m, p) in self.listings.clone() {
            let memory = self.memory.auctions().get(&m).cloned();
            let realm = memory.as_ref().unwrap().realm_id.clone();
            let pg = self.pg.player().get_auction(&realm, p).await;
            self.compare(Ok(memory), pg, nothing);
        }
        let mut kinds: BTreeMap<String, usize> = BTreeMap::new();
        for event in self.memory.events() {
            *kinds
                .entry(event.event_type.as_str().to_string())
                .or_default() += 1;
        }
        let memory: Vec<String> = kinds.iter().map(|(k, n)| format!("{k} {n}")).collect();
        let mut pg = texts(
            &self.pg,
            "SELECT event_type || ' ' || count(*) FROM {{S}}.economy_event_log GROUP BY event_type",
        )
        .await;
        pg.sort();
        assert_eq!(memory, pg, "seed {}: events", self.seed);
        // What each sale was compared with, which risk rules read later.
        let mut memory: Vec<String> = self
            .memory
            .events()
            .iter()
            .filter_map(|e| e.state_after.as_ref())
            .filter(|after| after.get("cheaper_active_count").is_some())
            .map(|after| {
                let lowest = &after["min_active_market_price"];
                let price = &after["sale_price"];
                format!("{price} {} {lowest}", after["cheaper_active_count"])
            })
            .collect();
        memory.sort();
        for source in [
            "SELECT concat_ws(' ', total_price, cheaper_active_count, COALESCE(min_active_market_price::TEXT, 'null')) \
             FROM {{S}}.auction_sales_history",
            "SELECT concat_ws(' ', state_after->>'sale_price', state_after->>'cheaper_active_count', \
                              state_after->'min_active_market_price') \
             FROM {{S}}.economy_event_log WHERE state_after ? 'cheaper_active_count'",
        ] {
            let mut pg = texts(&self.pg, source).await;
            pg.sort();
            if memory != pg {
                self.fail(
                    "the order book of sales",
                    &memory.join("; "),
                    &pg.join("; "),
                );
            }
        }
        let report = self.pg.admin().verify_invariants().await.unwrap();
        assert!(
            report.is_ok(),
            "seed {}: {:?}",
            self.seed,
            report.violations
        );
        let report = self.memory.verify_invariants();
        assert!(
            report.is_ok(),
            "seed {}: {:?}",
            self.seed,
            report.violations
        );
    }

    // ---- Generation ----

    fn chance(&mut self, percent: u32) -> bool {
        self.rng.random_range(0..100) < percent
    }

    fn who(&mut self) -> Who {
        let character = if self.chance(75) {
            0
        } else {
            self.rng.random_range(0..CHARACTERS.len())
        };
        (self.rng.random_range(0..PLAYERS.len()), character)
    }

    fn amount(&mut self) -> i64 {
        match self.rng.random_range(0..20) {
            0 => 0,
            1 => -5,
            2 => i64::MAX,
            _ => self.rng.random_range(1..=200),
        }
    }

    fn priority(&mut self) -> SpendPriority {
        [
            SpendPriority::SoonestExpiringFirst,
            SpendPriority::FreeBeforePaid,
            SpendPriority::PaidBeforeFree,
        ][self.rng.random_range(0..3)]
    }

    fn policy(&mut self) -> BindingPolicy {
        [
            BindingPolicy::Unbound,
            BindingPolicy::Unbound,
            BindingPolicy::Unbound,
            BindingPolicy::BindOnEquip,
            BindingPolicy::AccountBound,
            BindingPolicy::CharacterBound,
        ][self.rng.random_range(0..6)]
    }

    fn metadata(&mut self) -> Value {
        match self.rng.random_range(0..8) {
            0 => json!({ "level": 1 }),
            1 => json!({ "level": 2, "runes": ["a", "b"] }),
            2 => json!({ "level": null, "nested": { "x": 1.5 } }),
            3 => json!({ "bad": "nul\0" }),
            4 => json!({ "appraised_value": 400 }),
            _ => json!({}),
        }
    }

    /// The index of `account`, or usually-wrong company with a small probability.
    fn acting_for(&mut self, account: &AccountId) -> usize {
        let owner = PLAYERS.iter().position(|p| *p == account.as_str()).unwrap();
        if self.chance(90) {
            owner
        } else {
            self.rng.random_range(0..PLAYERS.len())
        }
    }

    fn some_item(&mut self) -> Option<(usize, Option<ItemInstance>)> {
        if self.items.is_empty() {
            return None;
        }
        // Prefer recent items; old ones are mostly gone or stuck somewhere.
        let recent = self.items.len().saturating_sub(12);
        let index = if self.chance(80) {
            self.rng.random_range(recent..self.items.len())
        } else {
            self.rng.random_range(0..self.items.len())
        };
        Some((
            index,
            self.memory.items().get(&self.items[index].0).cloned(),
        ))
    }

    fn some_trade(&mut self) -> Option<(usize, TradeSession)> {
        let now = self.clock.now();
        let open: Vec<usize> = (0..self.trades.len())
            .filter(|i| {
                let t = self.trade(*i);
                t.status == TradeStatus::Open && (t.expires_at > now || i % 5 == 0)
            })
            .collect();
        let index = if open.is_empty() || self.chance(5) {
            (!self.trades.is_empty()).then(|| self.rng.random_range(0..self.trades.len()))?
        } else {
            open[self.rng.random_range(0..open.len())]
        };
        Some((index, self.trade(index).clone()))
    }

    fn some_listing(&mut self) -> Option<(usize, AuctionListing)> {
        let now = self.clock.now();
        let active: Vec<usize> = (0..self.listings.len())
            .filter(|i| {
                let l = self.listing(*i);
                l.status == AuctionStatus::Active && (l.expires_at > now || i % 5 == 0)
            })
            .collect();
        let index = if active.is_empty() || self.chance(10) {
            (!self.listings.is_empty()).then(|| self.rng.random_range(0..self.listings.len()))?
        } else {
            active[self.rng.random_range(0..active.len())]
        };
        Some((index, self.listing(index).clone()))
    }

    /// Undoes a random pause, quarantine, or strict template rule, if any is in force.
    fn relief(&mut self) -> Option<Op> {
        let state = self.memory.core_state();
        let mut undo = Vec::new();
        for (realm, name) in REALMS.iter().enumerate() {
            let Some(breakers) = state.breakers().get(&RealmId::new(*name).unwrap()) else {
                continue;
            };
            if breakers.auctions_paused_reason.is_some() {
                undo.push(Op::PauseAuctions {
                    realm,
                    paused: false,
                });
            }
            if breakers.trading_paused_reason.is_some() {
                undo.push(Op::PauseTrading {
                    realm,
                    paused: false,
                });
            }
            for quarantined in breakers.quarantined_accounts.keys() {
                let player = PLAYERS
                    .iter()
                    .position(|p| *p == quarantined.as_str())
                    .unwrap();
                undo.push(Op::Quarantine {
                    realm,
                    player,
                    on: false,
                });
            }
            for frozen in &breakers.frozen_templates {
                undo.push(Op::Rule {
                    realm,
                    template: TEMPLATES
                        .iter()
                        .position(|t| *t == frozen.as_str())
                        .unwrap(),
                    max_stack: 20,
                    policy: BindingPolicy::Unbound,
                    retired: false,
                    frozen: false,
                });
            }
        }
        (!undo.is_empty()).then(|| undo.swap_remove(self.rng.random_range(0..undo.len())))
    }

    fn next_op(&mut self) -> Op {
        if self.chance(6)
            && let Some(op) = self.relief()
        {
            return op;
        }
        loop {
            if let Some(op) = self.try_op() {
                return op;
            }
        }
    }

    fn try_op(&mut self) -> Option<Op> {
        let realm = usize::from(self.chance(20));
        let currency = usize::from(self.chance(20));
        let owner_index = |item: &Option<ItemInstance>, this: &mut Self| match item {
            Some(i) => this.acting_for(&i.account_id),
            None => this.rng.random_range(0..PLAYERS.len()),
        };
        Some(match self.rng.random_range(0..214) {
            0..=15 => {
                let bucket = [
                    CurrencyBucket::Free,
                    CurrencyBucket::Paid,
                    CurrencyBucket::PromoExpiring,
                ][self.rng.random_range(0..3)];
                let expiring = bucket == CurrencyBucket::PromoExpiring && self.chance(95);
                Op::Grant {
                    realm,
                    who: self.who(),
                    currency,
                    bucket,
                    hours: expiring.then(|| self.rng.random_range(1..=12)),
                    amount: self.amount().min(1_000),
                }
            }
            16..=19 => {
                self.receipts += 1;
                let promotional = self.chance(75);
                Op::Purchase {
                    realm,
                    who: self.who(),
                    currency,
                    hours: promotional.then(|| self.rng.random_range(1..=12)),
                    amount: self.amount().min(1_000),
                    receipt: self.receipts,
                }
            }
            20..=23 => Op::Chargeback {
                realm,
                receipt: self.rng.random_range(0..=self.receipts),
            },
            24..=38 => Op::Mint {
                realm,
                who: self.who(),
                template: self.rng.random_range(0..TEMPLATES.len()),
                quantity: self.rng.random_range(0..=10),
                policy: self.policy(),
                metadata: self.metadata(),
            },
            39 => {
                let (item, _) = self.some_item()?;
                Op::Burn {
                    item,
                    quantity: self.rng.random_range(0..=6),
                }
            }
            40..=48 => {
                let (item, found) = self.some_item()?;
                let version = found
                    .as_ref()
                    .map(|i| i.version)
                    .filter(|_| self.chance(30));
                Op::MoveItem {
                    actor: owner_index(&found, self),
                    item,
                    to: self.who(),
                    version: if self.chance(5) { Some(99) } else { version },
                    prepared: self.chance(30),
                }
            }
            49..=62 => Op::Pay {
                realm,
                from: self.who(),
                to: self.who(),
                currency,
                amount: self.amount(),
                priority: self.priority(),
            },
            63..=66 => {
                let (item, found) = self.some_item()?;
                Op::Split {
                    actor: owner_index(&found, self),
                    item,
                    quantity: self.rng.random_range(0..=6),
                }
            }
            67..=70 => {
                let (source, found) = self.some_item()?;
                let same = found.as_ref().and_then(|s| {
                    (0..self.items.len()).find(|i| {
                        *i != source
                            && self.memory.items().get(&self.items[*i].0).is_some_and(|t| {
                                t.template_id == s.template_id
                                    && t.account_id == s.account_id
                                    && t.realm_id == s.realm_id
                                    && t.metadata == s.metadata
                                    && t.character_id == s.character_id
                                    && t.binding_policy == s.binding_policy
                            })
                    })
                });
                let target = match same {
                    Some(i) if self.chance(85) => i,
                    _ => self.some_item()?.0,
                };
                Op::Merge {
                    actor: owner_index(&found, self),
                    source,
                    target,
                }
            }
            71..=74 => {
                let (item, found) = self.some_item()?;
                let value = self.metadata();
                Op::Patch {
                    actor: owner_index(&found, self),
                    item,
                    version: found.as_ref().map_or(1, |i| i.version) + i64::from(self.chance(5)),
                    quantity: self.chance(40).then(|| self.rng.random_range(0..=6)),
                    patch: if self.chance(50) {
                        MetadataPatch::Replace(value)
                    } else {
                        MetadataPatch::MergePatch(value)
                    },
                }
            }
            75..=79 => {
                let (item, found) = self.some_item()?;
                let kind = [
                    LockKind::Mail,
                    LockKind::GuildBank,
                    LockKind::Custom(" quest ".into()),
                    LockKind::Custom(" ".into()),
                    LockKind::Trade,
                    LockKind::Mail,
                ][self.rng.random_range(0..6)]
                .clone();
                Op::Lock {
                    actor: owner_index(&found, self),
                    item,
                    kind,
                    reference: self.rng.random_range(0..LOCK_REFS.len()),
                    hours: self.chance(70).then(|| self.rng.random_range(0..=3)),
                }
            }
            80..=83 => {
                let locked = (0..self.items.len()).rev().find(|i| {
                    self.memory
                        .items()
                        .get(&self.items[*i].0)
                        .is_some_and(|item| item.active_lock_at(self.clock.now()).is_some())
                });
                let (item, found) = match locked {
                    Some(i) if self.chance(70) => {
                        (i, self.memory.items().get(&self.items[i].0).cloned())
                    }
                    _ => self.some_item()?,
                };
                Op::Unlock {
                    actor: owner_index(&found, self),
                    item,
                    reference: self.rng.random_range(0..LOCK_REFS.len()),
                }
            }
            84 => Op::ForceUnlock {
                item: self.some_item()?.0,
            },
            85..=88 => {
                let bindable = (0..self.items.len()).rev().find(|i| {
                    self.memory
                        .items()
                        .get(&self.items[*i].0)
                        .is_some_and(|item| {
                            item.binding_policy == BindingPolicy::BindOnEquip && item.lock.is_none()
                        })
                });
                let (item, found) = match bindable {
                    Some(i) if self.chance(60) => {
                        (i, self.memory.items().get(&self.items[i].0).cloned())
                    }
                    _ => self.some_item()?,
                };
                Op::Bind {
                    actor: owner_index(&found, self),
                    item,
                    character: self.rng.random_range(1..CHARACTERS.len()),
                }
            }
            89..=97 => Op::OpenTrade {
                realm,
                from: self.who(),
                to: self.who(),
                minutes: if self.chance(5) {
                    24 * 60 + 1
                } else {
                    self.rng.random_range(0..=240)
                },
            },
            98..=106 => {
                let (trade, session) = self.some_trade()?;
                let side = if self.chance(50) {
                    session.initiator.clone()
                } else {
                    session.counterparty.clone()
                };
                let owned = (0..self.items.len()).rev().find(|i| {
                    self.memory
                        .items()
                        .get(&self.items[*i].0)
                        .is_some_and(|item| {
                            item.account_id == side.account_id
                                && item.character_id == side.character_id
                                && item.realm_id == session.realm_id
                                && item.lock.is_none()
                        })
                });
                let item = match owned {
                    Some(i) if self.chance(90) => i,
                    _ => self.some_item()?.0,
                };
                Op::OfferItem {
                    actor: self.acting_for(&side.account_id),
                    trade,
                    item,
                }
            }
            107..=109 => {
                let (trade, session) = self.some_trade()?;
                let side = if self.chance(50) {
                    session.initiator.clone()
                } else {
                    session.counterparty.clone()
                };
                let offered = side
                    .item_offers
                    .first()
                    .and_then(|i| self.items.iter().position(|(m, _)| m == i));
                let item = match offered {
                    Some(i) => i,
                    None => self.some_item()?.0,
                };
                Op::WithdrawItem {
                    actor: self.acting_for(&side.account_id),
                    trade,
                    item,
                }
            }
            110..=122 => {
                let (trade, session) = self.some_trade()?;
                let side = if self.chance(50) {
                    session.initiator
                } else {
                    session.counterparty
                };
                Op::OfferCurrency {
                    actor: self.acting_for(&side.account_id),
                    trade,
                    currency,
                    amount: if self.chance(15) { 0 } else { self.amount() },
                    priority: self.priority(),
                }
            }
            123..=134 => {
                // Mostly the confirmation that is still missing, so that trades get done.
                let half_done = (0..self.trades.len()).rev().find(|i| {
                    let t = self.trade(*i);
                    t.status == TradeStatus::Open
                        && t.expires_at > self.clock.now()
                        && t.initiator.confirmed != t.counterparty.confirmed
                });
                let (trade, session) = match half_done {
                    Some(i) if self.chance(85) => (i, self.trade(i).clone()),
                    _ => self.some_trade()?,
                };
                let side = if session.initiator.confirmed || self.chance(20) {
                    session.counterparty
                } else {
                    session.initiator
                };
                Op::Confirm {
                    actor: self.acting_for(&side.account_id),
                    trade,
                    revision: session.revision - i64::from(self.chance(5)),
                }
            }
            135..=142 => {
                let ready = (0..self.trades.len()).find(|i| {
                    let t = self.trade(*i);
                    t.status == TradeStatus::Open
                        && t.initiator.confirmed
                        && t.counterparty.confirmed
                });
                let trade = match ready {
                    Some(i) => i,
                    None if self.chance(20) => self.some_trade()?.0,
                    None => return None,
                };
                let session = self.trade(trade).clone();
                Op::Commit {
                    actor: self.acting_for(&session.initiator.account_id),
                    trade,
                    revision: session.revision,
                    prepared: self.chance(40),
                }
            }
            143..=145 => {
                let (trade, session) = self.some_trade()?;
                Op::CancelTrade {
                    actor: self.acting_for(&session.counterparty.account_id),
                    trade,
                }
            }
            146..=156 => {
                let (item, found) = self.some_item()?;
                let start = self.rng.random_range(1..=80);
                let seller = (owner_index(&found, self), self.who().1);
                Op::Post {
                    seller,
                    item,
                    currency,
                    start,
                    step: self.rng.random_range(1..=10),
                    buyout: self
                        .chance(65)
                        .then(|| start + self.rng.random_range(-1..=300)),
                    deposit: if self.chance(50) {
                        self.rng.random_range(0..=60)
                    } else {
                        0
                    },
                    tax: [0, 250, 3_333, 10_000][self.rng.random_range(0..4)],
                    extend: [0, 0, 600, 7_200, 86_401][self.rng.random_range(0..5)],
                    minutes: if self.chance(4) {
                        31 * 24 * 60
                    } else {
                        self.rng.random_range(0..=480)
                    },
                    priority: self.priority(),
                }
            }
            157..=171 => {
                let (listing, found) = self.some_listing()?;
                let least = found.minimum_next_bid().unwrap();
                Op::Bid {
                    bidder: self.who(),
                    listing,
                    amount: if self.chance(10) {
                        least - 1
                    } else {
                        least + self.rng.random_range(0..=60)
                    },
                    priority: self.priority(),
                }
            }
            172..=178 => {
                let (listing, _) = self.some_listing()?;
                Op::Buyout {
                    buyer: self.who(),
                    listing,
                    priority: self.priority(),
                    prepared: self.chance(40),
                }
            }
            179..=180 => {
                let (listing, found) = self.some_listing()?;
                Op::CancelListing {
                    actor: self.acting_for(&found.seller_account_id),
                    listing,
                }
            }
            181..=183 => {
                let held = (0..self.listings.len())
                    .find(|i| self.listing(*i).payout_status == PayoutStatus::Held);
                let listing = match held {
                    Some(i) if self.chance(60) => i,
                    _ => self.some_listing()?.0,
                };
                Op::Hold {
                    listing,
                    hours: self.rng.random_range(-1..=6),
                    extend: self.chance(50),
                }
            }
            184 => Op::PauseAuctions {
                realm,
                paused: self.chance(40),
            },
            185 => Op::PauseTrading {
                realm,
                paused: self.chance(30),
            },
            186 => Op::Quarantine {
                realm,
                player: self.rng.random_range(0..PLAYERS.len()),
                on: self.chance(30),
            },
            187 => Op::Rule {
                realm,
                template: self.rng.random_range(0..TEMPLATES.len()),
                max_stack: self.rng.random_range(0..=20),
                policy: if self.chance(80) {
                    BindingPolicy::Unbound
                } else {
                    self.policy()
                },
                retired: self.chance(10),
                frozen: self.chance(10),
            },
            188..=191 => Op::Sweep,
            192..=193 => Op::Search {
                realm,
                template: self
                    .chance(40)
                    .then(|| self.rng.random_range(0..TEMPLATES.len())),
                currency: self.chance(40).then_some(currency),
                max_buyout: self.chance(30).then(|| self.rng.random_range(1..=300)),
                metadata: self.chance(30).then(|| json!({ "level": 1 })),
                limit: self.rng.random_range(0..=4),
            },
            200..=205 => {
                let input = self.some_item().filter(|(_, found)| found.is_some());
                let input = input.filter(|_| self.chance(60));
                let (realm, who) = match input.as_ref().and_then(|(_, found)| found.as_ref()) {
                    Some(item) => {
                        let holder = item.character_id.as_ref().map(CharacterId::as_str);
                        let character = CHARACTERS.iter().position(|c| *c == holder).unwrap();
                        let realm = REALMS.iter().position(|r| *r == item.realm_id.as_str());
                        let owner = self.acting_for(&item.account_id);
                        (realm.unwrap(), (owner, character))
                    }
                    None => (realm, self.who()),
                };
                Op::Craft {
                    realm,
                    who,
                    currency,
                    fee: self.rng.random_range(1..=40),
                    input: input.map(|(i, _)| i),
                    prepared: self.chance(70),
                }
            }
            210..=213 => {
                let sold: Vec<usize> = (0..self.listings.len())
                    .filter(|i| self.listing(*i).status == AuctionStatus::Sold)
                    .collect();
                if sold.is_empty() {
                    return None;
                }
                // Recent sales, whose payout may still be held.
                let recent = &sold[sold.len().saturating_sub(4)..];
                Op::Reverse {
                    listing: recent[self.rng.random_range(0..recent.len())],
                    mode: [
                        RollbackMode::DryRun,
                        RollbackMode::Strict,
                        RollbackMode::Compensating,
                    ][self.rng.random_range(0..3)],
                }
            }
            206..=209 => {
                if self.tokens.is_empty() {
                    return None;
                }
                // Mostly before the token expires.
                let recent = self.tokens.len().saturating_sub(3);
                Op::CommitAgain {
                    token: self.rng.random_range(recent..self.tokens.len()),
                }
            }
            194 => Op::Balance {
                realm,
                who: self.who(),
                currency,
            },
            _ => Op::Advance {
                seconds: if self.chance(70) {
                    self.rng.random_range(1..=1_800)
                } else {
                    self.rng.random_range(1_800..=14_400)
                },
            },
        })
    }

    async fn perform(&mut self, step: &str, op: &Op, k: &IdempotencyKey) {
        if self.recent.len() == 25 {
            self.recent.pop_front();
        }
        self.recent.push_back(format!("{step}: {op:?}"));
        self.apply(op, k).await;
        self.compare_state().await;
    }

    /// Sells one item for money that expires before the sale is swept, and another for money that
    /// expires while its payout is held.
    async fn stage_late_proceeds(&mut self) {
        let priority = SpendPriority::SoonestExpiringFirst;
        let (buyer, realm, currency) = ((4, 0), 0, 0);
        // Two cheap offers of one seller, which count as one against the sales below.
        for _ in 0..2 {
            let mint = Op::Mint {
                realm,
                who: (2, 0),
                template: 2,
                quantity: 1,
                policy: BindingPolicy::Unbound,
                metadata: json!({}),
            };
            self.perform("end", &mint, &key()).await;
            let post = Op::Post {
                seller: (2, 0),
                item: self.items.len() - 1,
                currency,
                start: 50,
                step: 1,
                buyout: Some(50),
                deposit: 0,
                tax: 0,
                extend: 0,
                minutes: 300,
                priority,
            };
            self.perform("end", &post, &key()).await;
        }
        for (seller, held) in [((0, 0), false), ((1, 0), true)] {
            let grant = Op::Grant {
                realm,
                who: buyer,
                currency,
                bucket: CurrencyBucket::PromoExpiring,
                hours: Some(3),
                amount: 900,
            };
            let mint = Op::Mint {
                realm,
                who: seller,
                template: 2,
                quantity: 1,
                policy: BindingPolicy::Unbound,
                metadata: json!({}),
            };
            for op in [grant, mint] {
                self.perform("end", &op, &key()).await;
            }
            let post = Op::Post {
                seller,
                item: self.items.len() - 1,
                currency,
                start: 700,
                step: 1,
                buyout: Some(700),
                deposit: 0,
                tax: 250,
                extend: 0,
                minutes: 60,
                priority,
            };
            self.perform("end", &post, &key()).await;
            let listing = self.listings.len() - 1;
            let sale = if held {
                let hold = Op::Hold {
                    listing,
                    hours: 40,
                    extend: false,
                };
                self.perform("end", &hold, &key()).await;
                Op::Buyout {
                    buyer,
                    listing,
                    priority,
                    prepared: false,
                }
            } else {
                Op::Bid {
                    bidder: buyer,
                    listing,
                    amount: 700,
                    priority,
                }
            };
            self.perform("end", &sale, &key()).await;
        }
        // The first sale is still open: its bid lives through a pause before it is swept. The
        // same buyer's money in a third, held sale comes back by reversing that.
        for op in [
            Op::PauseAuctions {
                realm,
                paused: true,
            },
            Op::Advance { seconds: 5_000 },
            Op::PauseAuctions {
                realm,
                paused: false,
            },
            Op::Reverse {
                listing: self.listings.len() - 1,
                mode: RollbackMode::DryRun,
            },
        ] {
            self.perform("end", &op, &key()).await;
        }
    }

    async fn run(mut self, steps: usize) -> (BTreeMap<String, usize>, BTreeMap<String, usize>) {
        for step in 0..steps {
            // Now and then a client retries a request, or reuses a key for another one.
            let (op, k) = match self.rng.random_range(0..100) {
                0..=3 if !self.keyed.is_empty() => {
                    let recent = self.keyed.len().saturating_sub(20);
                    let (k, op) =
                        self.keyed[self.rng.random_range(recent..self.keyed.len())].clone();
                    (op, k)
                }
                4 if !self.keyed.is_empty() => {
                    let k = self.keyed[self.keyed.len() - 1].0.clone();
                    (self.next_op(), k)
                }
                _ => (self.next_op(), key()),
            };
            self.perform(&step.to_string(), &op, &k).await;
            self.keyed.push((k, op));
        }
        // Whatever is still open must come to the same end: first deadlines, then payout holds.
        while let Some(op) = self.relief() {
            self.perform("end", &op, &key()).await;
        }
        self.stage_late_proceeds().await;
        for seconds in [2 * 86_400, 8 * 3_600] {
            for op in [Op::Advance { seconds }, Op::Sweep] {
                self.perform("end", &op, &key()).await;
            }
        }
        self.compare_everything().await;
        drop_schema(&self.pg).await;
        (self.succeeded, self.refused)
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn both_engines_agree_on_random_market_activity() {
    let url = require_db!();
    let number = |name: &str| std::env::var(name).ok().map(|v| v.parse::<u64>().unwrap());
    let steps = number("DIFFERENTIAL_STEPS").map_or(STEPS, |n| usize::try_from(n).unwrap());
    let seeds: Vec<u64> = match number("DIFFERENTIAL_SEED") {
        Some(seed) => vec![seed],
        // Fixed seeds keep a failure reproducible; the last ones explore something new each run.
        None => (0..SEEDS - 2)
            .chain((0..2).map(|_| rand::rng().random()))
            .collect(),
    };
    let complete = seeds.len() > 1 && steps >= STEPS;
    let runs: Vec<_> = seeds
        .into_iter()
        .map(|seed| {
            let url = url.clone();
            tokio::spawn(async move { Pair::new(&url, seed).await.run(steps).await })
        })
        .collect();
    let (mut succeeded, mut refused) = (BTreeMap::new(), BTreeMap::new());
    let mut disagreements = 0;
    for run in runs {
        let Ok((ok, err)) = run.await else {
            disagreements += 1;
            continue;
        };
        for (total, part) in [(&mut succeeded, ok), (&mut refused, err)] {
            for (name, n) in part {
                *total.entry(name).or_insert(0) += n;
            }
        }
    }
    println!("succeeded: {succeeded:?}\nrefused: {refused:?}");
    assert_eq!(disagreements, 0, "see the panics above");

    // Agreement only means something if the operations actually happened.
    if complete {
        for op in [
            "Pay",
            "MoveItem",
            "Merge",
            "Bind",
            "OpenTrade",
            "OfferItem",
            "OfferCurrency",
            "Commit",
            "Post",
            "Bid",
            "Buyout",
            "CancelListing",
            "Hold",
            "Sweep",
            "Chargeback",
            "Search",
            "Craft",
            "Reverse",
            "late sales",
            "late payouts",
            "swept trades",
            "swept auctions",
            "swept payouts",
            "swept locks",
        ] {
            assert!(
                succeeded.get(op).is_some_and(|n| *n >= 1),
                "{op} never ran: {succeeded:?}"
            );
        }
        for code in [
            "InsufficientFunds",
            "CapExceeded",
            "CircuitBreakerActive",
            "AccountFrozen",
            "BidTooLow",
            "ItemBound",
            "ItemAlreadyLocked",
            "InvalidAuctionState",
            "InvalidTradeState",
            "IdempotencyConflict",
            "used token",
        ] {
            assert!(
                refused.contains_key(code),
                "{code} never happened: {refused:?}"
            );
        }
    }
}
