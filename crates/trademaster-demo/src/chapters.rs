//! Act two, what goes wrong in real games, and act three, what the numbers say.
//!
//! Every chapter ends with a `proof` in the log: what was checked, and whether it held.

use crate::attack::{Attempt, Round, Target, duel};
use crate::db::Database;
use crate::ledger;
use crate::naive::Naive;
use crate::story::{Cast, WORLD, World, account, fresh, operator};
use anyhow::{Context, Result, ensure};
use serde_json::{Value, json};
use std::collections::{BTreeMap, HashSet};
use std::time::{Duration, Instant};
use trademaster_domain::{
    BindingPolicy, CurrencyBucket, IdempotencyKey, InstanceId, RollbackMode, SpendPriority, TxId,
};
use trademaster_loadtest::audit::{self, Model};
use trademaster_loadtest::proxy::{self, Proxy};
use trademaster_pg::PgEconomy;
use trademaster_pg::stmt;
use trademaster_risk::{RiskConfig, RiskEngine};

/// Name, and what it shows.
pub const CHAPTERS: [(&str, &str); 11] = [
    ("day", "What it does, on an ordinary day"),
    ("dupe", "One sword, two buyers, the same instant"),
    ("retry", "The same request, sent five times"),
    ("kill", "A game server dies in the middle of a trade"),
    ("database", "The database dies"),
    ("rolling", "Every server is replaced while people play"),
    ("sellers", "Gold sellers"),
    ("stolen", "A stolen sword, sold on twice"),
    ("scale", "From one server to many"),
    ("tamper", "Is the counter real?"),
    ("audit", "The books"),
];

/// Two accomplices of the thief.
const CROOKS: [&str; 2] = ["crow", "jackdaw"];

fn ensure_ok(ok: bool, what: &str, facts: &Value) -> Result<()> {
    ensure!(ok, "{what}: {facts}");
    Ok(())
}

impl World {
    /// Records the outcome of a chapter and fails when it did not hold.
    fn proof(&self, chapter: &str, ok: bool, facts: Value) -> Result<()> {
        self.log.now(
            "proof",
            json!({ "id": chapter, "ok": ok, "v": facts.clone() }),
        );
        ensure_ok(ok, chapter, &facts)
    }

    /// Runs one chapter by name, and before it those it goes on from, if they are still missing.
    /// The audit needs everything the players were told, and stops the world, so it comes last.
    pub async fn chapter(
        &mut self,
        name: &str,
        db: &mut Database,
        model: &mut Option<Model>,
    ) -> Result<()> {
        loop {
            let mut next = name;
            while let Some(first) = self.missing_before(next).await? {
                next = first;
            }
            self.play(next, db, model).await?;
            // Looked at again each time, because only now it shows what else is missing.
            if next == name {
                return Ok(());
            }
        }
    }

    /// The chapter whose outcome `name` starts from and does not find.
    async fn missing_before(&self, name: &str) -> Result<Option<&'static str>> {
        if name == "day" {
            return Ok(None);
        }
        let Ok(sword) = self.greywake() else {
            return Ok(Some("day"));
        };
        Ok(match name {
            "dupe" if self.owner(sword).await?.as_str() != "isolde" => Some("day"),
            // The thief is whoever got the sword in the attack.
            "stolen" if !CROOKS.contains(&self.owner(sword).await?.as_str()) => Some("dupe"),
            "tamper" if self.magpie().await?.is_none() => Some("sellers"),
            _ => None,
        })
    }

    /// Whose wallet is tampered with: the buyer among the gold sellers.
    async fn magpie(&self) -> Result<Option<uuid::Uuid>> {
        Ok(stmt::query_scalar(&format!(
            "SELECT subject_id FROM {}.subject_identities \
             WHERE realm_id = $1 AND external_account_id = 'magpie'",
            self.schema
        ))
        .bind(WORLD)
        .fetch_optional(&self.raw)
        .await?)
    }

    async fn play(
        &mut self,
        name: &str,
        db: &mut Database,
        model: &mut Option<Model>,
    ) -> Result<()> {
        self.log
            .now("chapter", json!({ "id": name, "st": "begin" }));
        let result = match name {
            "day" => self.ordinary_day().await,
            "dupe" => self.dupe().await,
            "retry" => self.retry().await,
            "kill" => self.kill_server().await,
            "database" => self.kill_database(db).await,
            "rolling" => self.rolling().await,
            "sellers" => self.sellers().await,
            "stolen" => self.stolen().await,
            "scale" => self.scale().await,
            "tamper" => self.tamper().await,
            "audit" => {
                self.audit(model.take().context("the audit runs once")?)
                    .await
            }
            other => anyhow::bail!("unknown chapter `{other}`"),
        };
        let error = result.as_ref().err().map(|e| format!("{e:#}"));
        self.log.now(
            "chapter",
            json!({ "id": name, "st": "end", "error": error }),
        );
        self.fleet.check_alive()?;
        result
    }

    async fn dupe(&mut self) -> Result<()> {
        // The story's sword is the first of them. The others belong to other players.
        let sword = self.greywake()?;
        let gap = Duration::from_millis(6);
        let naive = Naive::connect(&self.url).await?;
        naive.migrate().await?;
        let run = uuid::Uuid::new_v4().simple().to_string();
        let prefix = format!("sword-{}-", &run[..6]);
        let owner = |n: usize| match n {
            0 => "isolde".to_string(),
            n => format!("owner-{}-{n}", &run[..6]),
        };
        let owners: Vec<String> = (0..self.rounds).map(owner).collect();
        let names: Vec<String> = (0..self.rounds).map(|n| format!("{prefix}{n}")).collect();
        naive.stock(&owners, &names).await?;
        let to = |n: usize| match n {
            0 => CROOKS.map(str::to_string),
            n => CROOKS.map(|who| format!("{who}-{}", n % 200)),
        };
        let plan = |items: &[String]| -> Vec<Round> {
            let rounds = items.iter().zip(&owners).enumerate();
            rounds
                .map(|(n, (item, from))| Round {
                    item: item.clone(),
                    from: from.clone(),
                    to: to(n),
                })
                .collect()
        };
        for who in CROOKS {
            // A first coin makes them known to the world.
            self.fund(who, "gold", CurrencyBucket::Free, 1).await?;
        }
        let swords = self.forge(&owners[1..]).await?;
        self.mark(
            "dupe.ready",
            json!({ "rounds": self.rounds, "gap_ms": gap.as_millis() }),
        );

        let [a, b] = duel(&self.url, &self.schema, Target::Naive, &plan(&names), gap).await?;
        let twice = self.report("naive", &a, &b);
        let after = naive.count(&prefix).await?;
        // The round shown slowly: the first duplicate in which both looked before either saved.
        let first = twice.iter().copied().find(|n| {
            let (Some(a), Some(b)) = (a[*n].steps, b[*n].steps) else {
                return false;
            };
            a[0].max(b[0]) < a[2].min(b[2])
        });
        let holders = match first {
            Some(round) => naive.holders(&names[round]).await?,
            None => Vec::new(),
        };
        let before = i64::try_from(self.rounds)?;
        self.mark(
            "dupe.naive",
            json!({ "before": before, "after": after, "twice": twice.len(), "hero": first,
                    "holders": holders }),
        );
        self.beat(1.0).await;

        let mut ids = vec![sword.to_string()];
        ids.extend(swords.iter().map(ToString::to_string));
        let [a, b] = duel(&self.url, &self.schema, Target::Engine, &plan(&ids), gap).await?;
        let twice = self.report("engine", &a, &b);
        let neither = a
            .iter()
            .zip(&b)
            .filter(|(a, b)| a.code != "ok" && b.code != "ok")
            .count();
        let mut refusals: BTreeMap<&str, usize> = BTreeMap::new();
        for attempt in a.iter().chain(&b).filter(|a| a.code != "ok") {
            *refusals.entry(&attempt.code).or_default() += 1;
        }
        let retries: u32 = a.iter().chain(&b).map(|a| a.retries).sum();
        let ids: Vec<uuid::Uuid> = ids.iter().map(|id| id.parse()).collect::<Result<_, _>>()?;
        let held: i64 = stmt::query_scalar(&format!(
            "SELECT count(*) FROM {}.item_instances i \
             WHERE instance_id = ANY($1) AND account_id ~ $2",
            self.schema
        ))
        .bind(&ids)
        .bind(format!("^({})", CROOKS.join("|")))
        .fetch_one(&self.raw)
        .await?;
        let owner = self.owner(sword).await?;
        self.proof(
            "dupe",
            twice.is_empty() && neither == 0 && held == before,
            json!({ "attempts": 2 * self.rounds, "delivered": held, "twice": twice.len(),
                    "neither": neither, "retries": retries, "refusals": refusals, "owner": owner }),
        )
    }

    /// Makes a plain sword for each of `owners`.
    async fn forge(&self, owners: &[String]) -> Result<Vec<InstanceId>> {
        let mut made = Vec::with_capacity(owners.len());
        for batch in owners.chunks(24) {
            let swords = batch
                .iter()
                .map(|owner| self.hand(owner, "longsword", 1, BindingPolicy::Unbound, json!({})));
            for sword in join_all(swords).await {
                made.push(sword?);
            }
        }
        Ok(made)
    }

    /// Logs every round and returns those in which both attempts succeeded.
    fn report(&self, side: &str, a: &[Attempt], b: &[Attempt]) -> Vec<usize> {
        let mut twice = Vec::new();
        for (a, b) in a.iter().zip(b) {
            let row = |x: &Attempt| {
                json!({ "a": self.log.at(x.start), "b": self.log.at(x.end), "c": x.code,
                        "m": x.message, "r": x.retries, "st": x.steps.map(|s| s.map(|us| self.log.at(us))) })
            };
            if a.code == "ok" && b.code == "ok" {
                twice.push(a.round);
            }
            self.log.put(
                a.start.min(b.start),
                "duel",
                json!({ "side": side, "n": a.round, "x": row(a), "y": row(b) }),
            );
        }
        twice
    }

    async fn retry(&self) -> Result<()> {
        let Cast {
            realm,
            tobin,
            mira,
            gold,
            ..
        } = &Cast::new()?;
        self.fund("tobin", "gold", CurrencyBucket::Free, 500)
            .await?;
        let before = self.purse("tobin", "gold").await?;
        // The first request goes through a connection that is cut before the answer is back.
        let proxy = Proxy::start(proxy::upstream(&self.url)?).await?;
        let mut config = crate::story::engine_config(&self.schema);
        config.max_connections = 2;
        // So that the caller hears of the loss instead of the engine trying again by itself.
        config.max_transient_retries = 0;
        let fragile = PgEconomy::connect(&proxy.url_through(&self.url)?, config).await?;
        fragile
            .player()
            .spendable_balance(realm, tobin, None, gold)
            .await?;
        let player = &self.econ.player();
        let order = SpendPriority::default();
        let key = &IdempotencyKey::new(format!("tobin-pays-mira-{}", fresh("order")?))?;
        let first = async {
            let (fragile, realm, order) = (fragile.player(), realm, order);
            let pay =
                fragile.transfer_currency(realm, tobin, None, mira, None, gold, 100, order, key);
            self.record_call("retry.lost", pay).await
        };
        let cut = async {
            tokio::time::sleep(Duration::from_millis(12)).await;
            proxy.cut();
            self.mark("retry.cut", json!({}));
        };
        let (first, ()) = tokio::join!(first, cut);
        let lost = first?.is_err_and(|e| e.is_retryable());
        // Long enough for the database to finish or drop what was cut off.
        self.beat(0.5).await;
        let happened = !self.took_effect(&[key.to_string()]).await?.is_empty();
        self.mark("retry.lost", json!({ "lost": lost, "happened": happened }));
        let sends = (0..5).map(|n| async move {
            // film: retry
            let pay =
                player.transfer_currency(realm, tobin, None, mira, None, gold, 100, order, key);
            // cut
            let result = self.call(&format!("retry.{n}"), pay).await?;
            anyhow::Ok(result.tx_id)
        });
        let mut ids: Vec<TxId> = Vec::new();
        for id in join_all(sends).await {
            ids.push(id?);
        }
        let distinct: HashSet<TxId> = ids.iter().copied().collect();
        let after = self.purse("tobin", "gold").await?;
        let other = player.transfer_currency(realm, tobin, None, mira, None, gold, 999, order, key);
        let conflict = self.refused("retry.conflict", other).await?;
        self.proof(
            "retry",
            distinct.len() == 1
                && before - after == 100
                && conflict.code() == "IdempotencyConflict",
            json!({ "sent": ids.len(), "lost": lost, "happened": happened,
                    "transactions": distinct.len(), "before": before,
                    "after": after, "tx": ids.first() }),
        )
    }

    async fn kill_server(&mut self) -> Result<()> {
        let slot = 1;
        self.beat(3.0).await;
        let (at, open) = self.fleet.kill_mid_trade(slot).await?;
        let keys: Vec<String> = open.iter().map(|(key, _)| key.clone()).collect();
        // Long enough for the database to finish or abandon what the dead process had sent.
        self.beat(2.0).await;
        let happened = self.took_effect(&keys).await?;
        let calls: Vec<Value> = open
            .iter()
            .map(|(key, op)| {
                json!({ "key": key, "op": op, "name": op.name(),
                        "happened": happened.contains_key(key) })
            })
            .collect();
        self.mark(
            "kill.open",
            json!({ "at": self.log.at(at), "calls": calls }),
        );
        self.beat(1.5).await;
        self.fleet.rescue(slot).await?;
        self.beat(1.0).await;
        let after = self.took_effect(&keys).await?;
        let twice = after.values().filter(|n| **n > 1).count();
        self.mark("kill.settled", json!({ "keys": after }));
        self.beat(4.0).await;
        self.fleet.start(slot).await?;
        self.fleet.balance().await?;
        self.beat(3.0).await;
        self.proof(
            "kill",
            twice == 0 && !keys.is_empty(),
            json!({ "open": keys.len(), "before": happened.len(), "now": after.len(),
                    "refused": keys.len() - after.len(), "twice": twice }),
        )
    }

    /// In how many transactions each of `keys` took effect, leaving out those that did not.
    async fn took_effect(&self, keys: &[String]) -> Result<BTreeMap<String, i64>> {
        let rows: Vec<(String, i64)> = stmt::query_as(&format!(
            "SELECT idempotency_key, count(DISTINCT tx_id) FROM {}.economy_event_log \
             WHERE idempotency_key = ANY($1) GROUP BY 1",
            self.schema
        ))
        .bind(keys)
        .fetch_all(&self.raw)
        .await?;
        Ok(rows.into_iter().collect())
    }

    async fn kill_database(&mut self, db: &mut Database) -> Result<()> {
        self.beat(3.0).await;
        let known = self.fleet.confirmed();
        self.log.now("db", json!({ "st": "killed" }));
        let killed = Instant::now();
        db.kill().await?;
        self.log.now("db", json!({ "st": "down" }));
        self.beat(2.5).await;
        self.log.now("db", json!({ "st": "starting" }));
        db.revive()?;
        while ledger::count(&self.raw, &self.schema).await.is_err() {
            ensure!(
                killed.elapsed() < Duration::from_secs(120),
                "the database did not return"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        let down = killed.elapsed();
        self.log.now(
            "db",
            json!({ "st": "up", "secs": down.as_secs_f64(), "log": db.recovery_log() }),
        );
        let stored: HashSet<String> = stmt::query_scalar(&format!(
            "SELECT idempotency_key FROM {}.idempotency_keys WHERE status = 'completed'",
            self.schema
        ))
        .fetch_all(&self.raw)
        .await?
        .into_iter()
        .collect();
        let lost = known.difference(&stored).count();
        self.beat(6.0).await;
        self.proof(
            "database",
            lost == 0,
            json!({ "confirmed": known.len(), "lost": lost, "secs": down.as_secs_f64() }),
        )
    }

    async fn rolling(&mut self) -> Result<()> {
        self.beat(2.0).await;
        let began = Instant::now();
        let slots = self.fleet.slots();
        for slot in &slots {
            self.fleet.retire(*slot).await?;
            self.beat(0.8).await;
            self.fleet.start(*slot).await?;
            self.fleet.balance().await?;
            self.beat(1.0).await;
        }
        let secs = began.elapsed().as_secs_f64();
        self.beat(2.0).await;
        self.proof(
            "rolling",
            true,
            json!({ "servers": slots.len(), "secs": secs }),
        )
    }

    async fn sellers(&mut self) -> Result<()> {
        let c = Cast::new()?;
        for (n, seller) in ["osric", "wenna", "halvar", "edda"].into_iter().enumerate() {
            let herb = self
                .hand(
                    seller,
                    "silverleaf",
                    1,
                    BindingPolicy::Unbound,
                    json!({ "name": "Silverleaf" }),
                )
                .await?;
            self.list(seller, herb, 30, 40 + 2 * i64::try_from(n)?)
                .await?;
        }
        self.fund("magpie", "gold", CurrencyBucket::Free, 100_000)
            .await?;
        let herb = self
            .hand(
                "rook",
                "silverleaf",
                1,
                BindingPolicy::Unbound,
                json!({ "name": "Silverleaf" }),
            )
            .await?;
        let listing = self.list("rook", herb, 900, 900).await?;
        self.mark(
            "sellers.listed",
            json!({ "price": 900, "others": [40, 42, 44, 46] }),
        );
        self.beat(1.0).await;
        let (realm, magpie, bag, player) =
            (&c.realm, &account("magpie")?, &c.bag, self.econ.player());
        let (order, key) = (SpendPriority::default(), &fresh("buyout")?);
        // film: sellers.buyout
        let buy = player.buyout_auction(realm, listing, magpie, None, bag, order, key);
        // cut
        let sale = self.call("sellers.buyout", buy).await?;
        let rook = self.purse("rook", "gold").await?;

        // Money sent round in a circle, to look like trade.
        for (from, to) in [
            ("magpie", "starling"),
            ("starling", "wren"),
            ("wren", "magpie"),
        ] {
            let (from, to) = (&account(from)?, &account(to)?);
            let key = &fresh("ring")?;
            player
                .transfer_currency(realm, from, None, to, None, &c.gold, 30_000, order, key)
                .await?;
        }
        // The game servers run the risk rules in the background. This only waits for them.
        let risk = RiskEngine::new(self.econ.clone(), RiskConfig::default());
        let began = Instant::now();
        let flags = loop {
            let flags = risk.list_flags(realm, None, 50).await?;
            let has = |rule: &str| flags.iter().any(|f| f.rule_ids.iter().any(|r| r == rule));
            if has("AH_ORDERBOOK_SKIP") && has("WASH_CYCLE") {
                break flags;
            }
            ensure!(
                began.elapsed() < Duration::from_secs(60),
                "no flags were raised: {flags:?}"
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        };
        self.mark("sellers.flags", json!(flags));
        let by_rule: Vec<(String, i64)> = stmt::query_as(&format!(
            "SELECT array_to_string(rule_ids, ','), count(*) FROM {}.risk_flags \
             WHERE realm_id = 'load' GROUP BY 1 ORDER BY 2 DESC",
            self.schema
        ))
        .fetch_all(&self.raw)
        .await?;
        let ordinary: (i64, i64) = stmt::query_as(&format!(
            "SELECT (SELECT count(*) FROM {0}.risk_flags WHERE realm_id = 'load'), \
                    (SELECT count(*) FROM {0}.economy_event_log WHERE realm_id = 'load' \
                      AND event_type IN ('TradeCommitted', 'CurrencyTransferred', 'AuctionBuyout'))",
            self.schema
        ))
        .fetch_one(&self.raw)
        .await?;
        self.beat(1.0).await;
        self.proof(
            "sellers",
            sale.payout_held && rook == 0,
            json!({ "held": sale.payout_held, "until": sale.listing.payout_hold_until,
                    "reasons": sale.payout_hold_reasons, "rook": rook,
                    "others_flagged": ordinary.0, "others_rules": by_rule, "others_trades": ordinary.1 }),
        )
    }

    /// Sells `item` in a trade and returns the transaction in which it changed hands.
    async fn sell(&self, item: InstanceId, from: &str, to: &str, price: i64) -> Result<TxId> {
        let c = Cast::new()?;
        let (from, to, player) = (&account(from)?, &account(to)?, self.econ.player());
        let ttl = chrono::Duration::minutes(5);
        let id = player
            .open_trade(&c.realm, from, None, to, None, ttl, &fresh("open")?)
            .await?
            .trade_id;
        player
            .add_trade_item(&c.realm, from, id, item, &fresh("item")?)
            .await?;
        let order = SpendPriority::default();
        let revision = player
            .set_trade_currency(&c.realm, to, id, &c.gold, price, order, &fresh("gold")?)
            .await?
            .revision;
        for who in [from, to] {
            player
                .confirm_trade(&c.realm, who, id, revision, &fresh("yes")?)
                .await?;
        }
        let key = fresh("swap")?;
        player
            .commit_trade(&c.realm, from, id, revision, &key)
            .await?;
        self.tx_of(&key).await
    }

    async fn stolen(&mut self) -> Result<()> {
        let sword = self.greywake()?;
        let Cast { realm, .. } = &Cast::new()?;
        // The thief is whoever got the sword in the attack.
        let thief = self.owner(sword).await?;
        ensure!(
            CROOKS.contains(&thief.as_str()),
            "the sword belongs to {thief}"
        );
        self.fund("tobin", "gold", CurrencyBucket::Free, 900)
            .await?;
        self.fund("mira", "gold", CurrencyBucket::Free, 1_200)
            .await?;
        let theft: uuid::Uuid = stmt::query_scalar(&format!(
            "SELECT e.tx_id FROM {0}.economy_event_log e JOIN {0}.event_entity_refs r \
               ON r.event_id = e.event_id AND r.occurred_at = e.occurred_at \
             WHERE r.realm_id = $1 AND r.entity_type = 'item' AND r.entity_id = $2 \
               AND e.event_type = 'ItemMovedContainer' ORDER BY e.occurred_at DESC LIMIT 1",
            self.schema
        ))
        .bind(WORLD)
        .bind(sword.to_string())
        .fetch_one(&self.raw)
        .await?;
        let theft = TxId::from_uuid(theft);
        let purses = || async {
            anyhow::Ok(json!({ "thief": self.purse(&thief, "gold").await?,
                               "tobin": self.purse("tobin", "gold").await?,
                               "mira": self.purse("mira", "gold").await? }))
        };
        let before = purses().await?;
        self.mark("stolen.before", json!({ "thief": thief, "purses": before }));
        let first = self.sell(sword, &thief, "tobin", 700).await?;
        self.mark(
            "stolen.sold1",
            json!({ "from": thief, "to": "tobin", "price": 700 }),
        );
        self.beat(1.0).await;
        let second = self.sell(sword, "tobin", "mira", 950).await?;
        self.mark(
            "stolen.sold2",
            json!({ "from": "tobin", "to": "mira", "price": 950,
                                           "purses": purses().await? }),
        );
        self.beat(1.0).await;

        let (gm, admin) = (&operator("ticket 4711: stolen account")?, self.econ.admin());
        let (strict, key) = (RollbackMode::Strict, &fresh("undo")?);
        // film: stolen.refused
        let undo = admin.rollback_tx(gm, realm, theft, strict, key);
        // cut
        let refusal = self.refused("stolen.refused", undo).await?;
        self.beat(1.0).await;
        for (step, tx) in [("second", second), ("first", first), ("theft", theft)] {
            let key = &fresh("undo")?;
            // film: stolen.undo
            let undo = admin.rollback_tx(gm, realm, tx, strict, key);
            // cut
            self.call(&format!("stolen.{step}"), undo).await?;
            let owner = self.owner(sword).await?;
            self.mark(&format!("stolen.{step}"), json!({ "owner": owner }));
            self.beat(1.0).await;
        }
        let (owner, after) = (self.owner(sword).await?, purses().await?);
        self.proof(
            "stolen",
            owner == "isolde" && before == after && refusal.code() == "RollbackBlocked",
            json!({ "owner": owner, "before": before, "after": after }),
        )
    }

    async fn scale(&mut self) -> Result<()> {
        // Down to one server, and players who do not pause.
        for slot in self.fleet.slots().into_iter().skip(1) {
            self.fleet.retire(slot).await?;
        }
        self.fleet.think(0, 0).await?;
        let window = Duration::from_secs_f64((7.0 * self.pace).max(1.5));
        let mut results = Vec::new();
        let mut running = 1;
        loop {
            // Leaves out the time in which players move and connections open.
            self.beat(2.0).await;
            let from = self.log.at(crate::log::unix_us());
            tokio::time::sleep(window).await;
            let to = self.log.at(crate::log::unix_us());
            tokio::time::sleep(Duration::from_millis(60)).await;
            let rate = self.calls_between(from, to);
            results.push(json!({ "servers": running, "rate": rate, "from": from, "to": to }));
            self.mark(
                "scale.step",
                json!({ "servers": running, "rate": rate, "from": from, "to": to }),
            );
            if running >= self.most_servers {
                break;
            }
            let wanted = (running * 2).min(self.most_servers);
            for slot in running..wanted {
                self.fleet.start(slot).await?;
            }
            self.fleet.think(0, 0).await?;
            self.fleet.balance().await?;
            running = wanted;
        }
        self.fleet.think(5_000, 10_000).await?;
        for slot in self.fleet.slots().into_iter().skip(self.servers) {
            self.fleet.retire(slot).await?;
        }
        self.beat(2.0).await;
        self.proof(
            "scale",
            true,
            json!({ "steps": results, "players": self.players }),
        )
    }

    /// Calls per second answered between two times of the log.
    fn calls_between(&self, from: f64, to: f64) -> f64 {
        let (lines, _) = self.log.follow();
        let answered = lines
            .iter()
            .rev()
            .take(400_000)
            .filter(|l| l.contains("\"k\":\"op\""))
            .filter_map(|l| serde_json::from_str::<Value>(l).ok())
            .filter_map(|l| Some(l["t"].as_f64()? + l["d"].as_f64()?))
            .filter(|end| (from..to).contains(end))
            .count();
        #[allow(clippy::cast_precision_loss)]
        let rate = answered as f64 / ((to - from) / 1_000.0);
        rate
    }

    async fn tamper(&self) -> Result<()> {
        let edit = format!(
            "UPDATE {}.ledger_entries SET delta = delta * 10",
            self.schema
        );
        let refusal = match stmt::query(&edit).execute(&self.raw).await {
            Ok(_) => anyhow::bail!("the ledger could be edited"),
            Err(err) => err
                .as_database_error()
                .map_or_else(|| err.to_string(), |e| e.message().to_string()),
        };
        self.mark(
            "tamper.ledger",
            json!({ "sql": "UPDATE ledger_entries SET delta = delta * 10",
            "error": refusal.replace(&format!("{}.", self.schema), "") }),
        );
        self.beat(1.0).await;
        let subject = self.magpie().await?.context("there is no Magpie")?;
        let (pool, subject) = (&self.raw, &subject);
        let add = |amount: i64| {
            let sql = format!(
                "UPDATE {}.currency_accounts SET balance = balance + $1 \
                 WHERE realm_id = $2 AND account_id = $3 AND currency_id = 'gold' \
                   AND bucket = 'free'",
                self.schema
            );
            async move {
                let done = stmt::query(&sql)
                    .bind(amount)
                    .bind(WORLD)
                    .bind(subject.to_string())
                    .execute(pool)
                    .await?;
                ensure!(
                    done.rows_affected() == 1,
                    "{} wallets changed",
                    done.rows_affected()
                );
                anyhow::Ok(())
            }
        };
        add(1_000_000).await?;
        self.mark(
            "tamper.edit",
            json!({ "amount": 1_000_000, "who": "magpie" }),
        );
        let counted = ledger::count(&self.raw, &self.schema).await?;
        // film: tamper.verify
        let report = self.econ.admin().verify_invariants().await?;
        // cut
        self.mark(
            "tamper.found",
            json!({ "missing": counted.gold_missing(),
            "violations": report.violations, "entries": report.ledger_entries_checked }),
        );
        self.beat(3.0).await;
        add(-1_000_000).await?;
        self.mark("tamper.undone", json!({}));
        let clean = ledger::count(&self.raw, &self.schema).await?;
        self.beat(2.0).await;
        self.proof(
            "tamper",
            counted.gold_missing() == -1_000_000 && !report.is_ok() && clean.gold_missing() == 0,
            json!({ "found": -counted.gold_missing(), "after": clean.gold_missing() }),
        )
    }

    async fn audit(&mut self, mut model: Model) -> Result<()> {
        self.beat(1.0).await;
        self.fleet.stop_all().await?;
        self.mark("audit.stopped", json!({}));
        let journals = self.fleet.journals().to_path_buf();
        model.read_journals(&journals, |_, _| {})?;
        let (confirmed, refused) = model.answered();
        self.mark(
            "audit.read",
            json!({ "confirmed": confirmed, "refused": refused }),
        );
        let sum = ledger::count(&self.raw, &self.schema).await?;
        let audit = audit::run(&self.econ, model).await?;
        for problem in &audit.problems {
            self.log.now("problem", json!({ "what": problem }));
        }
        self.proof(
            "audit",
            audit.problems.is_empty() && sum.gold_missing() == 0 && sum.swords_too_many() == 0,
            json!({ "confirmed": confirmed, "refused": refused,
                    "entries": audit.ledger_entries, "problems": audit.problems.len(),
                    "gold": sum.gold_created, "missing": sum.gold_missing(),
                    "swords": sum.swords_in_world, "dupes": sum.swords_too_many() }),
        )
    }
}

/// Runs futures side by side on this task and returns their results in order.
async fn join_all<F: Future>(futures: impl IntoIterator<Item = F>) -> Vec<F::Output> {
    let mut futures: Vec<_> = futures.into_iter().map(|f| (Box::pin(f), None)).collect();
    std::future::poll_fn(|cx| {
        let mut waiting = false;
        for (future, done) in &mut futures {
            if done.is_none() {
                match future.as_mut().poll(cx) {
                    std::task::Poll::Ready(value) => *done = Some(value),
                    std::task::Poll::Pending => waiting = true,
                }
            }
        }
        if waiting {
            std::task::Poll::Pending
        } else {
            std::task::Poll::Ready(())
        }
    })
    .await;
    futures.into_iter().filter_map(|(_, done)| done).collect()
}
