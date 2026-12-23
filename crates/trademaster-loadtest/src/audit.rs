//! Compares what the players were told with what the database holds.

use crate::journal::{self, Entry, Outcome};
use crate::ops::{Answer, CRAFT_FEE, CRAFT_ORE, Op, TAX_BPS};
use anyhow::{Context, Result};
use chrono::{Duration, Utc};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::Path;
use std::sync::Arc;
use trademaster_domain::{InstanceId, ListingId, VirtualClock};
use trademaster_pg::error::map_sqlx_error;
use trademaster_pg::{PgEconomy, stmt};
use uuid::Uuid;

/// Most differences printed of each kind.
const SHOWN: usize = 10;

struct Listing {
    seller: String,
    item: InstanceId,
    deposit: i64,
    best_bid: Option<(i64, String)>,
    bought: Vec<(String, i64)>,
    cancelled: bool,
}

/// Belongings derived only from what was seeded and what players were told.
#[derive(Default)]
pub struct Model {
    gold: BTreeMap<String, i64>,
    /// How often an item came to an account minus how often it left. An item's history can be
    /// journaled out of order, but every account except its owner ends at zero.
    items: HashMap<InstanceId, HashMap<String, i64>>,
    ore: HashMap<InstanceId, i64>,
    listings: HashMap<ListingId, Listing>,
    /// Keys of every call the engine confirmed.
    confirmed: HashSet<String>,
    refused: HashSet<String>,
    problems: Vec<String>,
}

impl Model {
    /// Records seeded gold.
    pub fn seed_gold(&mut self, who: &str, amount: i64) {
        *self.gold.entry(who.to_string()).or_default() += amount;
    }

    /// Records a seeded sword.
    pub fn seed_sword(&mut self, who: &str, item: InstanceId) {
        self.move_item(item, None, who);
    }

    /// Records a seeded stack of ore.
    pub fn seed_ore(&mut self, who: &str, item: InstanceId, quantity: i64) {
        self.ore.insert(item, quantity);
        self.move_item(item, None, who);
    }

    /// Records the key of a seeding call.
    pub fn seeded(&mut self, key: String) {
        self.confirmed.insert(key);
    }

    /// Records a confirmed call.
    pub fn confirm(&mut self, key: String, op: Op, answer: &Answer) {
        self.confirmed.insert(key);
        match op {
            Op::Pay { from, to, amount } => {
                self.seed_gold(&from, -amount);
                self.seed_gold(&to, amount);
            }
            Op::Give { from, to, item } => self.move_item(item, Some(&from), &to),
            Op::TradeCommit {
                seller,
                buyer,
                item,
                amount,
                ..
            } => {
                self.move_item(item, Some(&seller), &buyer);
                self.seed_gold(&seller, amount);
                self.seed_gold(&buyer, -amount);
            }
            Op::Post {
                who, item, deposit, ..
            } => match answer.listing {
                Some(id) => {
                    self.listings.insert(
                        id,
                        Listing {
                            seller: who,
                            item,
                            deposit,
                            best_bid: None,
                            bought: Vec::new(),
                            cancelled: false,
                        },
                    );
                }
                None => self.problems.push("a posted auction had no id".to_string()),
            },
            Op::Craft { who, ore } => {
                self.seed_gold(&who, -CRAFT_FEE);
                *self.ore.entry(ore).or_default() -= CRAFT_ORE;
                match answer.item {
                    Some(item) => self.move_item(item, None, &who),
                    None => self.problems.push("a craft made nothing".to_string()),
                }
            }
            // Applied to their listing once every journal has been read.
            Op::Bid { .. } | Op::Buyout { .. } | Op::Cancel { .. } => {}
            _ => {}
        }
    }

    fn move_item(&mut self, item: InstanceId, from: Option<&str>, to: &str) {
        let owners = self.items.entry(item).or_default();
        if let Some(from) = from {
            *owners.entry(from.to_string()).or_default() -= 1;
        }
        *owners.entry(to.to_string()).or_default() += 1;
    }

    fn apply_to_listing(&mut self, op: Op, price: Option<i64>) {
        let (Op::Bid { listing, .. } | Op::Buyout { listing, .. } | Op::Cancel { listing, .. }) =
            &op
        else {
            return;
        };
        let Some(entry) = self.listings.get_mut(listing) else {
            self.problems.push(format!("{op:?} on an unknown listing"));
            return;
        };
        match op {
            Op::Bid { who, amount, .. } => {
                if entry
                    .best_bid
                    .as_ref()
                    .is_none_or(|(best, _)| amount > *best)
                {
                    entry.best_bid = Some((amount, who));
                }
            }
            Op::Buyout { who, .. } => entry.bought.push((who, price.unwrap_or(0))),
            _ => entry.cancelled = true,
        }
    }

    /// Reads every journal in `dir`, passing each entry on to `also`.
    pub fn read_journals(&mut self, dir: &Path, mut also: impl FnMut(&str, &Entry)) -> Result<()> {
        let mut open: HashMap<String, Op> = HashMap::new();
        let mut on_listings = Vec::new();
        // First, because a call may be answered in the journal of another server.
        for path in journal::list(dir, None)? {
            journal::read(&path, |entry| {
                if let Entry::Intent { key, op } = entry {
                    open.insert(key, op);
                }
                Ok(())
            })
            .with_context(|| format!("cannot read {}", path.display()))?;
        }
        for path in journal::list(dir, None)? {
            journal::read(&path, |entry| {
                let mut name = "";
                if let Entry::Final { key, outcome, .. } = &entry {
                    match open.remove(key) {
                        None => self.problems.push(format!("two answers for call {key}")),
                        Some(op) => {
                            name = op.name();
                            match outcome {
                                Outcome::Done(answer) => {
                                    if matches!(
                                        op,
                                        Op::Bid { .. } | Op::Buyout { .. } | Op::Cancel { .. }
                                    ) {
                                        on_listings.push((op.clone(), answer.price));
                                    }
                                    self.confirm(key.clone(), op, answer);
                                }
                                Outcome::Refused(_) => {
                                    self.refused.insert(key.clone());
                                }
                            }
                        }
                    }
                }
                also(name, &entry);
                Ok(())
            })
            .with_context(|| format!("cannot read {}", path.display()))?;
        }
        for (key, op) in open.iter().take(SHOWN) {
            self.problems.push(format!("never answered: {key} {op:?}"));
        }
        for (op, price) in on_listings {
            self.apply_to_listing(op, price);
        }
        Ok(())
    }

    /// Number of confirmed and refused calls.
    pub fn answered(&self) -> (usize, usize) {
        (self.confirmed.len(), self.refused.len())
    }

    /// Ends every auction the way the players' bids say it must end.
    fn close_auctions(&mut self) {
        for (id, listing) in std::mem::take(&mut self.listings) {
            let sale = match (listing.bought.as_slice(), listing.cancelled) {
                ([], true) => None,
                ([], false) => listing.best_bid.map(|(price, who)| (who, price)),
                ([sale], false) => Some(sale.clone()),
                _ => {
                    self.problems.push(format!(
                        "listing {id} ended more than once: {:?}, cancelled: {}",
                        listing.bought, listing.cancelled
                    ));
                    None
                }
            };
            // The deposit comes back with a sale and is lost otherwise.
            match sale {
                Some((buyer, price)) => {
                    let tax = i64::try_from(i128::from(price) * i128::from(TAX_BPS) / 10_000)
                        .unwrap_or(i64::MAX);
                    self.seed_gold(&buyer, -price);
                    self.seed_gold(&listing.seller, price - tax);
                    self.move_item(listing.item, Some(&listing.seller), &buyer);
                }
                None => self.seed_gold(&listing.seller, -listing.deposit),
            }
        }
    }
}

/// Reports the first few of `all` as problems.
fn note(problems: &mut Vec<String>, what: &str, all: Vec<String>) {
    if !all.is_empty() {
        problems.push(format!("{}: {}", all.len(), what));
        problems.extend(
            all.into_iter()
                .take(SHOWN)
                .map(|line| format!("    {line}")),
        );
    }
}

/// Checks that confirmed calls, and only those, took effect, each exactly once.
async fn check_calls(econ: &PgEconomy, model: &Model, problems: &mut Vec<String>) -> Result<()> {
    let (mut tx, _) = econ
        .begin_maintenance_tx()
        .await
        .map_err(trademaster_domain::EconomyError::from)?;
    let stored: HashSet<String> = stmt::query_scalar(&econ.sql(
        "SELECT idempotency_key FROM {{S}}.idempotency_keys \
         WHERE realm_id = 'load' AND status = 'completed'",
    ))
    .fetch_all(&mut *tx)
    .await?
    .into_iter()
    .collect();
    note(
        problems,
        "calls confirmed to players are not in the database",
        model.confirmed.difference(&stored).cloned().collect(),
    );
    note(
        problems,
        "calls took effect although players were told otherwise",
        stored.difference(&model.confirmed).cloned().collect(),
    );
    let twice: Vec<String> = stmt::query_scalar(&econ.sql(
        "SELECT idempotency_key FROM {{S}}.economy_event_log WHERE idempotency_key IS NOT NULL \
         GROUP BY idempotency_key HAVING count(DISTINCT tx_id) > 1",
    ))
    .fetch_all(&mut *tx)
    .await?;
    note(problems, "calls took effect more than once", twice);
    let logged: HashSet<String> = stmt::query_scalar(&econ.sql(
        "SELECT DISTINCT idempotency_key FROM {{S}}.economy_event_log \
         WHERE idempotency_key IS NOT NULL",
    ))
    .fetch_all(&mut *tx)
    .await?
    .into_iter()
    .collect();
    note(
        problems,
        "confirmed calls left no event",
        model.confirmed.difference(&logged).cloned().collect(),
    );
    tx.commit().await?;
    Ok(())
}

async fn check_invariants(
    econ: &PgEconomy,
    when: &str,
    problems: &mut Vec<String>,
) -> Result<usize> {
    let report = econ.admin().verify_invariants().await?;
    if !report.is_ok() {
        note(
            problems,
            &format!("invariant violations {when}: {:?}", report.violation_counts),
            report.violations.iter().map(|v| format!("{v:?}")).collect(),
        );
    }
    Ok(report.ledger_entries_checked)
}

/// Lets every open trade, auction, and payout run out by moving the engine's clock.
async fn settle_everything(econ: &PgEconomy, problems: &mut Vec<String>) -> Result<()> {
    let clock = Arc::new(VirtualClock::new(Utc::now()));
    let later = econ.clone().with_clock(clock.clone());
    // Payouts can be held for a day after a sale, which the sweep itself may complete.
    for _ in 0..4 {
        clock.advance(Duration::hours(25));
        loop {
            let done = later.sweeper().sweep_all(5_000).await;
            if !done.is_ok() {
                problems.push(format!("the final sweep failed: {done:?}"));
                return Ok(());
            }
            if done.trades.completed + done.auctions.completed + done.payouts.completed == 0 {
                break;
            }
        }
    }
    Ok(())
}

async fn check_belongings(
    econ: &PgEconomy,
    model: &mut Model,
    problems: &mut Vec<String>,
) -> Result<()> {
    model.close_auctions();
    let (mut tx, _) = econ
        .begin_maintenance_tx()
        .await
        .map_err(trademaster_domain::EconomyError::from)?;
    let balances: Vec<(String, i64)> = stmt::query_as(&econ.sql(
        "SELECT s.external_account_id, sum(a.balance)::BIGINT \
         FROM {{S}}.currency_accounts a \
         JOIN {{S}}.subject_identities s \
           ON s.realm_id = a.realm_id AND s.subject_id::TEXT = a.account_id \
         WHERE a.realm_id = 'load' GROUP BY 1",
    ))
    .fetch_all(&mut *tx)
    .await?;
    let actual: BTreeMap<String, i64> = balances.into_iter().collect();
    let everyone: HashSet<&String> = actual.keys().chain(model.gold.keys()).collect();
    note(
        problems,
        "accounts hold a different amount of gold than their owners were told",
        everyone
            .into_iter()
            .filter_map(|who| {
                let have = actual.get(who).copied().unwrap_or(0);
                let want = model.gold.get(who).copied().unwrap_or(0);
                (have != want).then(|| format!("{who}: has {have}, should have {want}"))
            })
            .collect(),
    );
    let escrow: Vec<String> = stmt::query_scalar(&econ.sql(
        "SELECT account_key FROM {{S}}.currency_accounts WHERE account_id = 'escrow' AND balance <> 0",
    ))
    .fetch_all(&mut *tx)
    .await?;
    note(problems, "escrow accounts are not empty at the end", escrow);

    let rows: Vec<(Uuid, String, i64)> = stmt::query_as(&econ.sql(
        "SELECT instance_id, account_id, quantity FROM {{S}}.item_instances WHERE realm_id = 'load'",
    ))
    .fetch_all(&mut *tx)
    .await?;
    tx.commit().await?;
    let mut wrong = Vec::new();
    let mut seen = HashSet::new();
    for (id, owner, quantity) in rows {
        let id = InstanceId::from_uuid(id);
        seen.insert(id);
        let Some(owners) = model.items.get(&id) else {
            wrong.push(format!(
                "{id} belongs to {owner} but was never given to anyone"
            ));
            continue;
        };
        let held: Vec<_> = owners.iter().filter(|(_, n)| **n != 0).collect();
        if held != [(&owner, &1)] {
            wrong.push(format!(
                "{id} belongs to {owner}, players were told {held:?}"
            ));
        }
        let expected = model.ore.get(&id).copied().unwrap_or(1);
        if quantity != expected {
            wrong.push(format!(
                "{id} has quantity {quantity}, should be {expected}"
            ));
        }
    }
    wrong.extend(
        model
            .items
            .keys()
            .filter(|id| !seen.contains(id) && model.ore.get(id) != Some(&0))
            .map(|id| format!("{id} is gone")),
    );
    note(problems, "items are not where players were told", wrong);
    Ok(())
}

/// Result of the audit.
pub struct Audit {
    /// Everything that is wrong. Empty when the books balance.
    pub problems: Vec<String>,
    /// Ledger rows checked.
    pub ledger_entries: usize,
}

/// Runs the whole audit. Every pod must have stopped.
pub async fn run(econ: &PgEconomy, mut model: Model) -> Result<Audit> {
    let mut problems = std::mem::take(&mut model.problems);
    check_calls(econ, &model, &mut problems)
        .await
        .context("cannot check calls")?;
    check_invariants(econ, "after the run", &mut problems).await?;
    settle_everything(econ, &mut problems).await?;
    let ledger_entries = check_invariants(econ, "after settling", &mut problems).await?;
    check_belongings(econ, &mut model, &mut problems)
        .await
        .map_err(|err| match err.downcast::<sqlx::Error>() {
            Ok(err) => map_sqlx_error(err).into(),
            Err(err) => err,
        })?;
    problems.append(&mut model.problems);
    Ok(Audit {
        problems,
        ledger_entries,
    })
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[test]
    fn a_sale_moves_price_minus_tax_and_returns_the_deposit() {
        let mut model = Model::default();
        let (item, listing) = (
            InstanceId::from_uuid(Uuid::new_v4()),
            ListingId::from_uuid(Uuid::new_v4()),
        );
        model.seed_gold("a", 100);
        model.seed_gold("b", 1_000);
        model.seed_sword("a", item);
        let post = Op::Post {
            who: "a".to_string(),
            item,
            start: 5,
            buyout: None,
            deposit: 7,
            expires_at: Utc::now(),
        };
        let answer = Answer {
            listing: Some(listing),
            ..Answer::default()
        };
        model.confirm("k".to_string(), post, &answer);
        for (who, amount) in [("b", 200), ("c", 150)] {
            let who = who.to_string();
            model.apply_to_listing(
                Op::Bid {
                    who,
                    listing,
                    amount,
                },
                None,
            );
        }
        model.close_auctions();
        assert_eq!(model.gold["a"], 100 + 190);
        assert_eq!(model.gold["b"], 800);
        assert_eq!(model.items[&item]["b"], 1);
        assert_eq!(model.items[&item]["a"], 0);
        assert!(model.problems.is_empty());
    }
}
