//! The people of the story, and act one: what the library does on an ordinary day.
//!
//! The code between `// film:` and `// cut` is what the page shows next to its result. It is cut
//! from this file when the demo is built, so the code on screen is the code that ran.

use crate::fleet::Fleet;
use crate::log::{Log, unix_us};
use anyhow::{Context, Result, bail};
use chrono::{Duration, Utc};
use serde::Serialize;
use serde_json::{Value, json};
use sqlx::PgPool;
use std::future::Future;
use std::sync::Arc;
use trademaster_domain::{
    AccountId, AdminContext, AuctionSearchFilter, BindingPolicy, CharacterId, ContainerId,
    CraftCatalyst, CraftCurrencyFee, CraftItemInput, CraftOutputSpec, CraftRequest, CurrencyBucket,
    CurrencyId, EconomyError, IdempotencyKey, InstanceId, ListingId, LockKind, LockRef,
    MetadataPatch, OperatorId, PostAuctionRequest, ProviderTxId, RealmId, SpendPriority,
    TemplateId, TemplateRule, TimelineEntry, TxId,
};
use trademaster_pg::{PgConfig, PgEconomy, stmt};

/// The realm of the named characters. The simulated players have one of their own in the same
/// database, so that their books can be checked against what they were told.
pub const WORLD: &str = "vale";

/// Engine settings of the demo: the defaults, on direct connections.
pub fn engine_config(schema: &str) -> PgConfig {
    let mut config = PgConfig::with_schema(schema);
    config.pgbouncer_transaction_pooling = false;
    config
}

/// Everything a chapter needs.
pub struct World {
    /// Where everything is recorded.
    pub log: Arc<Log>,
    /// The engine, used by the named characters and the operator.
    pub econ: PgEconomy,
    /// Connection for counting, which bypasses the engine.
    pub raw: PgPool,
    /// Address of the database.
    pub url: String,
    /// Schema of the engine.
    pub schema: String,
    /// The game servers.
    pub fleet: Fleet,
    /// How long a pause of one second really takes. Below 1 in tests.
    pub pace: f64,
    /// Rounds of the double-spending attack.
    pub rounds: usize,
    /// Simulated players.
    pub players: usize,
    /// Game servers in normal operation.
    pub servers: usize,
    /// Game servers at the end of the scaling chapter.
    pub most_servers: usize,
    /// The sword everybody wants, once it is made.
    pub sword: Option<InstanceId>,
}

/// Shorthands for the values every call needs.
pub struct Cast {
    pub realm: RealmId,
    pub mira: AccountId,
    pub tobin: AccountId,
    pub isolde: AccountId,
    pub gold: CurrencyId,
    pub gems: CurrencyId,
    pub bag: ContainerId,
    pub gm: AdminContext,
}

/// An account of the story's realm.
pub fn account(name: &str) -> Result<AccountId> {
    Ok(AccountId::new(name)?)
}

fn template(name: &str) -> Result<TemplateId> {
    Ok(TemplateId::new(name)?)
}

fn minutes(n: i64) -> Duration {
    Duration::minutes(n)
}

/// An operator with a reason, both of which end up in the audit log.
pub fn operator(reason: &str) -> Result<AdminContext> {
    Ok(AdminContext::new(OperatorId::new("gm_ada")?, reason)?)
}

impl Cast {
    /// The people and things of the story.
    pub fn new() -> Result<Self> {
        Ok(Self {
            realm: RealmId::new(WORLD)?,
            mira: account("mira")?,
            tobin: account("tobin")?,
            isolde: account("isolde")?,
            gold: CurrencyId::new("gold")?,
            gems: CurrencyId::new("gems")?,
            bag: ContainerId::new("backpack")?,
            gm: operator("demo")?,
        })
    }
}

/// A key that has not been used before.
pub fn fresh(what: &str) -> Result<IdempotencyKey> {
    let id = uuid::Uuid::new_v4().simple().to_string();
    Ok(IdempotencyKey::new(format!("{what}-{}", &id[..8]))?)
}

impl World {
    /// Lets time pass on screen.
    pub async fn beat(&self, secs: f64) {
        tokio::time::sleep(std::time::Duration::from_secs_f64(secs * self.pace)).await;
    }

    /// Marks a moment the film refers to.
    pub fn mark(&self, name: &str, fact: Value) {
        self.log.now("mark", json!({ "id": name, "v": fact }));
    }

    fn record<T: Serialize>(
        &self,
        id: &str,
        began: u64,
        result: &trademaster_domain::Result<T>,
    ) -> Result<()> {
        #[allow(clippy::cast_precision_loss)]
        let ms = unix_us().saturating_sub(began) as f64 / 1_000.0;
        let mut line = json!({ "id": id, "ms": ms, "ok": result.is_ok() });
        if let Value::Object(line) = &mut line {
            match result {
                Ok(value) => {
                    line.insert("res".to_string(), serde_json::to_value(value)?);
                }
                Err(err) => {
                    line.insert("code".to_string(), err.code().into());
                    line.insert("msg".to_string(), err.to_string().into());
                }
            }
        }
        self.log.put(began, "call", line);
        Ok(())
    }

    /// Makes a call of the story and records its answer.
    pub async fn call<T: Serialize>(
        &self,
        id: &str,
        call: impl Future<Output = trademaster_domain::Result<T>>,
    ) -> Result<T> {
        let began = unix_us();
        let result = call.await;
        self.record(id, began, &result)?;
        result.with_context(|| format!("the call `{id}` failed"))
    }

    /// Makes a call and records its answer, whatever that is.
    pub async fn record_call<T: Serialize>(
        &self,
        id: &str,
        call: impl Future<Output = trademaster_domain::Result<T>>,
    ) -> Result<trademaster_domain::Result<T>> {
        let began = unix_us();
        let result = call.await;
        self.record(id, began, &result)?;
        Ok(result)
    }

    /// Makes a call that must be refused, and records the refusal.
    pub async fn refused<T: Serialize>(
        &self,
        id: &str,
        call: impl Future<Output = trademaster_domain::Result<T>>,
    ) -> Result<EconomyError> {
        let began = unix_us();
        let result = call.await;
        self.record(id, began, &result)?;
        match result {
            Ok(_) => bail!("the call `{id}` succeeded although it must be refused"),
            Err(err) => Ok(err),
        }
    }

    /// Gives somebody money without showing it.
    pub async fn fund(
        &self,
        who: &str,
        currency: &str,
        bucket: CurrencyBucket,
        amount: i64,
    ) -> Result<()> {
        let c = Cast::new()?;
        let expires =
            (bucket == CurrencyBucket::PromoExpiring).then(|| Utc::now() + Duration::days(2));
        self.econ
            .admin()
            .grant_currency(
                &operator("welcome")?,
                &c.realm,
                &account(who)?,
                None,
                &CurrencyId::new(currency)?,
                bucket,
                expires,
                amount,
                &fresh("fund")?,
            )
            .await?;
        Ok(())
    }

    /// Gives somebody an item without showing it.
    pub async fn hand(
        &self,
        who: &str,
        what: &str,
        quantity: i64,
        policy: BindingPolicy,
        metadata: Value,
    ) -> Result<InstanceId> {
        let c = Cast::new()?;
        Ok(self
            .econ
            .admin()
            .mint_item(
                &operator("welcome")?,
                &c.realm,
                &template(what)?,
                &account(who)?,
                None,
                &c.bag,
                quantity,
                policy,
                metadata,
                &fresh("hand")?,
            )
            .await?
            .instance_id)
    }

    /// What `who` can spend.
    pub async fn purse(&self, who: &str, currency: &str) -> Result<i64> {
        let c = Cast::new()?;
        Ok(self
            .econ
            .player()
            .spendable_balance(&c.realm, &account(who)?, None, &CurrencyId::new(currency)?)
            .await?)
    }

    /// Who owns `item` now.
    pub async fn owner(&self, item: InstanceId) -> Result<String> {
        let c = Cast::new()?;
        let item = self.econ.player().get_item(&c.realm, item).await?;
        Ok(item.context("the item is gone")?.account_id.to_string())
    }

    /// Transaction in which a call took effect.
    pub async fn tx_of(&self, key: &IdempotencyKey) -> Result<TxId> {
        let (mut tx, _) = self
            .econ
            .begin_read_tx()
            .await
            .map_err(EconomyError::from)?;
        let id: uuid::Uuid =
            stmt::query_scalar(&self.econ.sql(
                "SELECT tx_id FROM {{S}}.economy_event_log WHERE idempotency_key = $1 LIMIT 1",
            ))
            .bind(key.as_str())
            .fetch_one(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok(TxId::from_uuid(id))
    }

    /// A listing nobody has to look at.
    pub async fn list(
        &self,
        seller: &str,
        item: InstanceId,
        start: i64,
        buyout: i64,
    ) -> Result<ListingId> {
        let request = PostAuctionRequest {
            realm_id: RealmId::new(WORLD)?,
            seller_account_id: account(seller)?,
            seller_character_id: None,
            instance_id: item,
            valuation_bucket: None,
            currency_id: CurrencyId::new("gold")?,
            starting_bid: start,
            min_increment: 5,
            buyout_price: Some(buyout),
            listing_deposit: 0,
            deposit_spend_priority: SpendPriority::default(),
            tax_bps: 500,
            extend_on_late_bid_secs: 0,
            expires_at: Utc::now() + Duration::hours(6),
        };
        let listing = self
            .econ
            .player()
            .create_auction(&request, &fresh("list")?)
            .await?;
        Ok(listing.listing_id)
    }

    /// Hands out what the story needs before it begins.
    pub async fn prepare_story(&self) -> Result<()> {
        use CurrencyBucket::{Free, Paid};
        for (who, amount) in [("mira", 120), ("tobin", 900), ("isolde", 1_500)] {
            self.fund(who, "gold", Free, amount).await?;
        }
        self.fund("isolde", "gold", Paid, 200).await?;
        self.fund("isolde", "gems", Paid, 40).await?;
        let c = Cast::new()?;
        self.econ
            .admin()
            .set_template_rule(
                &c.gm,
                &TemplateRule {
                    realm_id: c.realm.clone(),
                    template_id: template("longsword")?,
                    max_stack_size: 1,
                    binding_policy: BindingPolicy::Unbound,
                    retired: false,
                    frozen: false,
                },
            )
            .await?;
        // Other things on the market, so that a search finds more than one.
        for (seller, what, name, start, buyout) in [
            ("osric", "shield", "Oak Shield", 60, 140),
            ("wenna", "longsword", "Plain Longsword", 90, 210),
            ("halvar", "longsword", "Militia Blade", 120, 260),
        ] {
            let item = self
                .hand(
                    seller,
                    what,
                    1,
                    BindingPolicy::Unbound,
                    json!({ "name": name }),
                )
                .await?;
            self.list(seller, item, start, buyout).await?;
        }
        Ok(())
    }

    /// Act one.
    pub async fn ordinary_day(&mut self) -> Result<()> {
        self.mark("day", json!({}));
        self.loot_and_craft().await?;
        self.trade().await?;
        self.auction().await?;
        self.belongings().await?;
        self.studio().await?;
        self.mark("day.end", json!({}));
        Ok(())
    }

    async fn loot_and_craft(&mut self) -> Result<()> {
        let Cast {
            realm,
            mira,
            gold,
            bag,
            ..
        } = &Cast::new()?;
        let gm = &operator("loot:wolf_den")?;
        let (admin, player) = (self.econ.admin(), self.econ.player());
        let hammer = self
            .hand(
                "mira",
                "smith_hammer",
                1,
                BindingPolicy::AccountBound,
                json!({}),
            )
            .await?;
        let (ore, sword) = (&template("iron_ore")?, template("longsword")?);
        let unbound = BindingPolicy::Unbound;
        let key = &fresh("loot")?;
        // film: loot.mint
        let drop = admin.mint_item(gm, realm, ore, mira, None, bag, 12, unbound, json!({}), key);
        // cut
        let ore = self.call("loot.mint", drop).await?;
        self.beat(0.4).await;
        let key = &fresh("split")?;
        // film: loot.split
        let split = player.split_item(realm, mira, ore.instance_id, 5, key);
        // cut
        let split = self.call("loot.split", split).await?;
        self.beat(0.4).await;
        let (part, whole, key) = (split.child, split.parent, &fresh("merge")?);
        // film: loot.merge
        let merge = player.merge_items(realm, mira, part.instance_id, whole.instance_id, key);
        // cut
        let ore = self.call("loot.merge", merge).await?;
        self.beat(0.4).await;

        let key = &fresh("craft")?;
        let recipe = CraftRequest {
            realm_id: realm.clone(),
            account_id: mira.clone(),
            character_id: None,
            recipe_id: "forge_longsword".to_string(),
            // film: craft
            inputs: vec![CraftItemInput {
                template_id: ore.template_id.clone(),
                instance_ids: vec![ore.instance_id],
                total_quantity: 8,
            }],
            catalysts: vec![CraftCatalyst {
                instance_id: hammer, // needed, not used up
                required_template_id: template("smith_hammer")?,
            }],
            currency_fees: vec![CraftCurrencyFee {
                currency_id: gold.clone(),
                amount: 25,
                priority: SpendPriority::FreeBeforePaid,
            }],
            // skip
            outputs: vec![CraftOutputSpec {
                template_id: sword,
                quantity: 1,
                binding_policy: unbound,
                container_id: bag.clone(),
                metadata: json!({ "name": "Greywake", "damage": 41, "made_by": "Mira" }),
            }],
            rng_seed: Some("wolf-den-7".to_string()),
            // cut
        };
        let made = self.call("craft", player.craft(&recipe, key)).await?;
        let sword = made.minted_outputs.first().context("no sword was made")?;
        self.sword = Some(sword.instance_id);
        self.mark("sword", json!({ "id": sword.instance_id.to_string() }));
        self.beat(0.5).await;
        Ok(())
    }

    /// The sword of the story.
    pub fn greywake(&self) -> Result<InstanceId> {
        self.sword.context("the sword has not been made yet")
    }

    async fn trade(&self) -> Result<()> {
        let Cast {
            realm,
            mira,
            tobin,
            gold,
            ..
        } = &Cast::new()?;
        let (player, sword) = (self.econ.player(), self.greywake()?);
        let order = SpendPriority::SoonestExpiringFirst;
        let key = &fresh("open")?;
        // film: trade.open
        let open = player.open_trade(realm, mira, None, tobin, None, minutes(5), key);
        // cut
        let id = self.call("trade.open", open).await?.trade_id;
        self.beat(0.6).await;
        let key = &fresh("item")?;
        // film: trade.item
        let offer = player.add_trade_item(realm, mira, id, sword, key);
        // cut
        self.call("trade.item", offer).await?;
        self.beat(0.6).await;
        let key = &fresh("gold")?;
        // film: trade.gold
        let offer = player.set_trade_currency(realm, tobin, id, gold, 400, order, key);
        // cut
        let agreed = self.call("trade.gold", offer).await?;
        self.beat(0.6).await;
        let (revision, key) = (agreed.revision, &fresh("confirm")?);
        // film: trade.confirm
        let yes = player.confirm_trade(realm, mira, id, revision, key);
        // cut
        self.call("trade.confirm", yes).await?;
        self.beat(0.6).await;
        // Tobin changes his offer after Mira has said yes.
        let key = &fresh("lower")?;
        // film: trade.lower
        let less = player.set_trade_currency(realm, tobin, id, gold, 40, order, key);
        // cut
        let lowered = self.call("trade.lower", less).await?;
        self.beat(0.4).await;
        let key = &fresh("hurry")?;
        // film: trade.stale
        let hurry = player.commit_trade(realm, tobin, id, revision, key);
        // cut
        self.refused("trade.stale", hurry).await?;
        self.beat(0.6).await;
        let key = &fresh("again")?;
        let back = player.set_trade_currency(realm, tobin, id, gold, 400, order, key);
        let agreed = self.call("trade.restore", back).await?;
        anyhow::ensure!(
            agreed.revision > lowered.revision,
            "the revision did not move"
        );
        let revision = agreed.revision;
        for (who, step) in [(mira, "trade.yes1"), (tobin, "trade.yes2")] {
            let key = &fresh("yes")?;
            let yes = player.confirm_trade(realm, who, id, revision, key);
            self.call(step, yes).await?;
            self.beat(0.3).await;
        }
        let key = &fresh("swap")?;
        // film: trade.commit
        let swap = player.commit_trade(realm, mira, id, revision, key);
        // cut
        self.call("trade.commit", swap).await?;
        let purse = json!({ "mira": self.purse("mira", "gold").await?,
                            "tobin": self.purse("tobin", "gold").await?,
                            "owner": self.owner(sword).await? });
        self.mark("trade.after", purse);
        self.beat(0.6).await;
        Ok(())
    }

    async fn auction(&self) -> Result<()> {
        let Cast {
            realm,
            mira,
            tobin,
            isolde,
            gold,
            bag,
            ..
        } = &Cast::new()?;
        let (player, sword) = (&self.econ.player(), self.greywake()?);
        let order = SpendPriority::FreeBeforePaid;
        let ends = Utc::now() + Duration::seconds(9);
        let request = &PostAuctionRequest {
            realm_id: realm.clone(),
            seller_account_id: tobin.clone(),
            seller_character_id: None,
            // film: auction.list
            instance_id: sword,
            starting_bid: 300,
            min_increment: 10,
            listing_deposit: 10,        // refundable
            tax_bps: 500,               // 5 %
            extend_on_late_bid_secs: 5, // no sniping
            expires_at: ends,
            // cut
            valuation_bucket: None,
            currency_id: gold.clone(),
            buyout_price: None,
            deposit_spend_priority: order,
        };
        let key = &fresh("list")?;
        let listed = self
            .call("auction.list", player.create_auction(request, key))
            .await?;
        let id = listed.listing_id;
        self.beat(0.3).await;
        // film: auction.search
        let mut wanted = AuctionSearchFilter::new(realm.clone());
        wanted.template_id = Some(TemplateId::new("longsword")?);
        let search = player.search_auctions(&wanted);
        // cut
        self.call("auction.search", search).await?;
        // Listed is locked: Tobin cannot hand it to somebody else on the side.
        let key = &fresh("aside")?;
        // film: auction.locked
        let aside = player.transfer_item(realm, tobin, sword, mira, None, bag, None, key);
        // cut
        self.refused("auction.locked", aside).await?;
        self.beat(0.3).await;
        let bid = |who: &'static str, amount: i64, step: &'static str| async move {
            let (who, key) = (&account(who)?, &fresh("bid")?);
            // film: auction.bid
            let bid = player.place_bid(realm, id, who, None, bag, amount, order, key);
            // cut
            self.call(step, bid).await
        };
        bid("isolde", 420, "auction.bid1").await?;
        self.mark(
            "auction.bid1",
            json!({ "isolde": self.purse("isolde", "gold").await? }),
        );
        self.beat(0.6).await;
        bid("mira", 450, "auction.bid2").await?;
        self.mark(
            "auction.bid2",
            json!({ "isolde": self.purse("isolde", "gold").await? }),
        );
        // Isolde waits until almost the last moment.
        let late = ends - Duration::milliseconds(2_500) - Utc::now();
        tokio::time::sleep(late.to_std().unwrap_or_default()).await;
        let last = bid("isolde", 500, "auction.bid3").await?;
        anyhow::ensure!(
            last.soft_close_extended,
            "the late bid did not extend the auction"
        );
        let ends = last.listing.expires_at - Utc::now() + Duration::milliseconds(300);
        tokio::time::sleep(ends.to_std().unwrap_or_default()).await;
        // Every game server sweeps; whoever comes first settles the sale.
        self.econ.sweeper().sweep_expired_auctions(100).await?;
        let sold = loop {
            let shown = player.get_auction(realm, id).await?.context("no listing")?;
            if shown.highest_bid.is_some() && shown.closed_at.is_some() {
                break shown;
            }
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        };
        self.mark(
            "auction.sold",
            json!({ "listing": sold, "owner": self.owner(sword).await?,
                    "tobin": self.purse("tobin", "gold").await?,
                    "isolde": self.purse("isolde", "gold").await?,
                    "mira": self.purse("mira", "gold").await? }),
        );
        self.beat(0.5).await;

        // The short way: buy it now, in two steps with a check by the game in between.
        let shield = self
            .hand(
                "mira",
                "shield",
                1,
                BindingPolicy::Unbound,
                json!({ "name": "Ash Buckler" }),
            )
            .await?;
        let shield = self.list("mira", shield, 80, 160).await?;
        let (tobin, bag) = (tobin.clone(), bag.clone());
        let key = &fresh("buy")?;
        // film: auction.buyout
        let offer = player
            .prepare_auction_buyout(realm, shield, tobin, None, bag)
            .await?;
        // your own checks run here, no locks held
        let buy = player.commit_prepared_auction_buyout(&offer, order, key);
        // cut
        self.call("auction.buyout", buy).await?;
        let _ = (mira, isolde);
        self.beat(0.5).await;
        Ok(())
    }

    /// Wallets, binding, locks and notes on items.
    async fn belongings(&self) -> Result<()> {
        let Cast {
            realm,
            mira,
            tobin,
            isolde,
            gold,
            bag,
            ..
        } = &Cast::new()?;
        let (player, sword) = (self.econ.player(), self.greywake()?);
        // A gift from the festival, good for two days.
        self.fund("isolde", "gold", CurrencyBucket::PromoExpiring, 100)
            .await?;
        let purse = self.wallet("isolde").await?;
        self.mark("wallet.before", purse);
        let (key, order) = (&fresh("spend")?, SpendPriority::SoonestExpiringFirst);
        // film: wallet.spend
        let pay = player.transfer_currency(realm, isolde, None, tobin, None, gold, 150, order, key);
        // cut
        self.call("wallet.spend", pay).await?;
        self.mark("wallet.after", self.wallet("isolde").await?);
        self.beat(0.5).await;

        let ring = self
            .hand(
                "isolde",
                "warden_ring",
                1,
                BindingPolicy::BindOnEquip,
                json!({ "name": "Warden's Ring" }),
            )
            .await?;
        let (hero, key) = (&CharacterId::new("isolde_knight")?, &fresh("equip")?);
        // film: bind
        let equip = player.bind_item(realm, isolde, ring, hero, key);
        // cut
        self.call("bind", equip).await?;
        let offer = &PostAuctionRequest {
            realm_id: realm.clone(),
            seller_account_id: isolde.clone(),
            seller_character_id: Some(hero.clone()),
            instance_id: ring,
            valuation_bucket: None,
            currency_id: gold.clone(),
            starting_bid: 100,
            min_increment: 5,
            buyout_price: None,
            listing_deposit: 0,
            deposit_spend_priority: order,
            tax_bps: 500,
            extend_on_late_bid_secs: 0,
            expires_at: Utc::now() + Duration::hours(1),
        };
        let key = &fresh("sell-ring")?;
        // film: bind.refused
        let sale = player.create_auction(offer, key); // the ring
        // cut
        self.refused("bind.refused", sale).await?;
        self.beat(0.4).await;

        let held = player.get_item(realm, sword).await?.context("no sword")?;
        let (key, note) = (
            &fresh("engrave")?,
            json!({ "engraving": "for the long road" }),
        );
        let patch = MetadataPatch::MergePatch(note);
        // film: metadata
        let engrave = player.update_metadata(realm, isolde, sword, held.version, None, patch, key);
        // cut
        self.call("metadata", engrave).await?;
        let (kind, note) = (
            LockKind::Custom("repair".to_string()),
            &LockRef::new("anvil-3")?,
        );
        let (key, until) = (&fresh("repair")?, Some(Utc::now() + minutes(1)));
        // film: lock
        let repair = player.lock_item(realm, isolde, sword, kind, note, until, key);
        // cut
        self.call("lock", repair).await?;
        let key = &fresh("locked")?;
        let gift = player.transfer_item(realm, isolde, sword, mira, None, bag, None, key);
        self.refused("lock.refused", gift).await?;
        let key = &fresh("repaired")?;
        self.call(
            "unlock",
            player.unlock_item(realm, isolde, sword, note, key),
        )
        .await?;
        self.beat(0.4).await;
        Ok(())
    }

    /// Balances of one player by currency and bucket.
    async fn wallet(&self, who: &str) -> Result<Value> {
        let (mut tx, _) = self
            .econ
            .begin_read_tx()
            .await
            .map_err(EconomyError::from)?;
        let rows: Vec<(String, String, i64)> = stmt::query_as(&self.econ.sql(
            "SELECT a.currency_id, a.bucket, sum(a.balance)::BIGINT \
             FROM {{S}}.currency_accounts a JOIN {{S}}.subject_identities s \
               ON s.realm_id = a.realm_id AND s.subject_id::TEXT = a.account_id \
             WHERE a.realm_id = $1 AND s.external_account_id = $2 GROUP BY 1, 2 ORDER BY 1, 2",
        ))
        .bind(WORLD)
        .bind(who)
        .fetch_all(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(json!(rows))
    }

    /// What the people who run the game do.
    async fn studio(&self) -> Result<()> {
        let Cast {
            realm,
            mira,
            isolde,
            gems,
            bag,
            ..
        } = &Cast::new()?;
        let (admin, player, sword) = (self.econ.admin(), self.econ.player(), self.greywake()?);
        // film: trace
        let debug = self.econ.debug();
        let story = debug.trace_item(realm, sword, None, 100).await?;
        // cut
        let mut steps = Vec::new();
        for entry in &story.items {
            if let TimelineEntry::Committed(e) = entry {
                steps.push(json!({ "at": e.occurred_at, "what": e.event_type,
                                   "node": e.server_node_id, "key": e.idempotency_key }));
            } else if let TimelineEntry::Rejected(r) = entry {
                steps
                    .push(json!({ "at": r.occurred_at, "what": "rejected", "code": r.error_code }));
            }
        }
        self.mark("trace", json!(steps));
        self.beat(0.3).await;

        let gm = &operator("sword balance bug")?;
        let mut rule = TemplateRule {
            realm_id: realm.clone(),
            template_id: template("longsword")?,
            max_stack_size: 1,
            binding_policy: BindingPolicy::Unbound,
            retired: false,
            frozen: true,
        };
        // film: rule
        rule.frozen = true; // no longsword changes hands until we know more
        admin.set_template_rule(gm, &rule).await?;
        // cut
        let key = &fresh("frozen")?;
        let gift = player.transfer_item(realm, isolde, sword, mira, None, bag, None, key);
        self.refused("rule.refused", gift).await?;
        rule.frozen = false;
        admin.set_template_rule(gm, &rule).await?;
        // film: pause
        admin.set_trading_paused(gm, realm, true).await?;
        // cut
        let key = &fresh("paused")?;
        let gift = player.transfer_item(realm, isolde, sword, mira, None, bag, None, key);
        self.refused("pause.refused", gift).await?;
        let held = player.get_item(realm, sword).await?.context("no sword")?;
        let patch = MetadataPatch::MergePatch(json!({ "polished": true }));
        let key = &fresh("polish")?;
        let polish = player.update_metadata(realm, isolde, sword, held.version, None, patch, key);
        self.call("pause.others", polish).await?;
        admin.set_trading_paused(gm, realm, false).await?;
        self.beat(0.3).await;

        let gm = &operator("card dispute")?;
        let order = ProviderTxId::new(format!("store-{}", fresh("order")?))?;
        let order = &order;
        let key = &fresh("gems")?;
        let paid = CurrencyBucket::Paid;
        admin
            .grant_currency_with_provider(
                gm, realm, order, isolde, None, gems, paid, None, 500, key,
            )
            .await?;
        let key = &fresh("dispute")?;
        // film: chargeback
        let dispute = admin.execute_chargeback_clawback(gm, realm, order, false, key);
        // cut
        self.call("chargeback", dispute).await?;
        self.beat(0.3).await;

        self.fund("edric", "gold", CurrencyBucket::Free, 75).await?;
        let (gm, player) = (&operator("GDPR request")?, &account("edric")?);
        // film: erase
        let erase = admin.anonymize_subject(gm, realm, player);
        // cut
        self.call("erase", erase).await?;
        self.beat(0.3).await;

        let mut ours: Vec<Value> = Vec::new();
        let mut read = 0;
        let outbox = self.econ.outbox();
        loop {
            // film: events
            let events = outbox.poll("quest-service", 500).await?;
            // grant achievements, feed analytics ..
            if let Some(last) = events.last() {
                outbox.ack("quest-service", &last.cursor).await?;
            }
            // cut
            read += events.len();
            ours.extend(
                events
                    .iter()
                    .filter(|e| e.event.realm_id.as_str() == WORLD)
                    .map(|e| json!(e.event.event_type)),
            );
            if events.len() < 500 {
                break;
            }
        }
        self.mark("events", json!({ "read": read, "ours": ours }));
        outbox.unregister("quest-service").await?;
        self.beat(0.3).await;
        Ok(())
    }
}
